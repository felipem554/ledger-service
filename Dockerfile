# --- Build stage: compile the Spring Boot fat jar -------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

WORKDIR /build
# Copy the build definition first and pre-resolve dependencies so this layer is
# cached and only re-runs when the build files change (not on every source edit).
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle/ gradle/
RUN chmod +x gradlew && ./gradlew dependencies --no-daemon 2>/dev/null || true
COPY src/ src/
RUN ./gradlew bootJar --no-daemon -x test

# --- Runtime stage --------------------------------------------------------
# NOTE: this MUST be a glibc image, not Alpine/musl. The app compresses Kafka
# messages with Snappy (spring.kafka.producer compression.type=snappy), and
# snappy-java ships a glibc-linked native library. On Alpine it fails at runtime
# with "Could not initialize class org.xerial.snappy.Snappy", breaking the outbox
# publisher and command result publishing. Temurin's Ubuntu (jammy) image is glibc.
FROM eclipse-temurin:21-jre-jammy AS runtime

# Non-root runtime user, plus curl for the container healthcheck.
RUN groupadd --gid 1001 ledger \
 && useradd --uid 1001 --gid ledger --system --no-create-home ledger \
 && apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /build/build/libs/ledger-api-*.jar app.jar
RUN chown -R ledger:ledger /app

USER ledger

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=40s --retries=3 \
  CMD curl -fsS http://localhost:8080/healthz || exit 1

ENTRYPOINT ["java", \
  "-XX:+UseG1GC", \
  "-XX:MaxGCPauseMillis=100", \
  "-XX:+UseStringDeduplication", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
