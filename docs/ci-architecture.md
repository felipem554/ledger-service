# CI / Deployment Architecture (multi-repo)

How the two repositories fit together, and why the app repo does **not** deploy.

## The two repos

| Repo | Owns | Holds secrets |
|------|------|---------------|
| **ledger-api** (this repo) | The application: build, test, and **publish a container image**. Also holds the load suites (`load-tests/`, `src/loadtest`) | GHCR publish only (built-in `GITHUB_TOKEN`) |
| **ledger-infra** | Deployment: Helm chart, Kubernetes manifests, environments, post-deploy smoke test | **Cluster / kube credentials** |

Two repos is the right separation: the boundary that matters is who holds cluster
credentials. Load tests live with the API they exercise, so a contract change and its
scenario change land in one PR. The problem to avoid is *wiring* them so that
one repo reaches into another's files or credentials.

## Principle: artifacts & events, not cross-repo checkouts

Repos communicate through a **published image tag** and **trigger events**, never by
checking out each other's source. Concretely:

- `ledger-api` builds and pushes `ghcr.io/<owner>/ledger-api:<sha>`. Done.
- `ledger-infra` deploys that tag (it owns the chart *and* the kube credentials).
- The load suites in `load-tests/` run against any target URL, on demand.

Why this matters:

- **No credential sprawl.** The app repo — which many people push to — holds no
  kube credentials and no broad cross-repo token. Deploy credentials live only in
  `ledger-infra`. This shrinks the blast radius of a leaked secret, a compromised
  action, or a malicious dependency.
- **Loose coupling.** The contract is a stable image tag, not file paths. Any repo
  can restructure internally without breaking another's pipeline.
- **Clear ownership.** Build failures are the app's; deploy and smoke failures are
  infra's.

### Anti-pattern (what we deliberately removed)

The app pipeline previously checked out `ledger-infra` (for the Helm chart) and
the former `ledger-load-tests` repo (for k6) with a broad `CI_REPOS_TOKEN` PAT, and ran `helm`
with `KUBE_CONFIG_STAGING`. That coupled the app to the other repos' layouts and
put cluster credentials in the app repo. Removed in favour of the flow below.

## Target flow

```
 ledger-api                     ledger-infra
 ──────────                     ────────────
 push to main
   │ test
   │ build image
   ▼
 GHCR  ledger-api:<sha> ──(image tag)──►  deploy (owns KUBE creds)
                                              │  helm upgrade
                                              ▼
                                           staging ──►  k6 smoke test

 load-tests/ (k6, Kafka) ──(target URL, on demand)──►  any environment
```

The `(image tag)` handoff is one-way and carries no source. It needs at most a
narrow "trigger a workflow" token, never "clone everything".

## What is implemented now

- **ledger-api** (this repo):
  - `.github/workflows/pr-checks.yml` — PR quality gate: lint, unit tests,
    integration tests (Testcontainers), Trivy. Self-contained.
  - `.github/workflows/build-and-publish.yml` — on push to `main`: test, then build
    and push the image to GHCR. **No deploy, no kube creds, no cross-repo token.**

## To wire later

1. **Deploy — in `ledger-infra`.**
   - The workflows exist (`deploy-staging.yml`, `release-prod.yml`), but nothing
     triggers staging automatically yet. Send the `image-published`
     `repository_dispatch` from this repo with the new image tag, using a
     **fine-grained, trigger-only** token (or let image automation bump the tag). The app repo never gains cluster access.
   - **North star:** GitOps (Argo CD / Flux) — a controller in the cluster watches
     `ledger-infra` + the registry and reconciles. Then **no** CI holds kube
     credentials at all (pull-based).
2. **Load runs — in this repo.**
   - A `workflow_dispatch`/scheduled workflow that takes a target URL and runs the
     suites in `load-tests/`. It needs no cluster credentials. The post-deploy smoke
     test stays in `ledger-infra`.
3. **Version tags for production.** `release-prod.yml` deploys the image tagged with
   the release version (`v1.2.0` → `1.2.0`), but this repo only publishes `<sha>` and
   `latest`. Publish a version tag for the already-built image before the first release.

## Environments and promotion

| Environment | Updated by | Gate |
|-------------|------------|------|
| Local | Docker Compose | none |
| CI | every PR | no human access |
| Staging (shared URL for client validation and demos) | `main`, once the trigger is wired | PR checks, then smoke test |
| Production | `v*` tag on `ledger-infra` | manual approval (needs required reviewers on the `production` GitHub environment), post-deploy smoke test |

- `feature/*` → PR to `main`; `main` is always deployable.
- Every deployment maps to a commit SHA and an immutable image tag. Production reuses
  the image that was tested, never a rebuild.

### Quality gates (target)

Gates wanted before a build is promoted. Not all are automated yet.

- **Correctness:** idempotency, hot-account concurrency, and outbox publishing tests.
- **Performance:** k6 baseline budget (p95/p99 latency, error rate); optional nightly stress run.
- **Security and reliability:** SAST, dependency and secret scanning, migration compatibility checks.

### Staging SLOs to publish (targets not set yet)

API availability (e.g. 99.5%), p95 latency of the core transaction endpoint, error
rate, and Kafka → projection lag.

### Rollback

Deploys use `helm upgrade --atomic`. To roll back by hand: roll back the Helm release,
verify API health and lag metrics, then communicate status and ETA. PostgreSQL, Kafka
and MongoDB are managed separately from the chart.

### Secrets

Never store plain secrets in Git. Prefer an external secret manager. Keep PR pipelines
read-only where possible and scope deploy pipelines to their target namespace.

## Note: where the load tooling lives

The Kafka command-stream load generator lives in `src/loadtest` because it reuses the
app's command contract DTOs (`CommandEnvelope`, `TransactionRequest`) via a Gradle
source set, which guarantees the load payloads match the real schema. The k6 HTTP
scenarios live in `load-tests/k6`. They were imported, with history, from the former
`ledger-load-tests` repo.
