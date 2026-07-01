package com.ledger.config

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.listener.ContainerProperties

/**
 * Kafka wiring for the **inbound command** consumer.
 *
 * This is deliberately a *separate* configuration from [KafkaConfig] (which
 * powers the read-side projection consumer). The two consumers must not share a
 * group id, container factory, or error policy:
 *
 *  - the projection consumer reads our own emitted events to build the Mongo
 *    read model, and
 *  - this command consumer accepts external *commands* and drives writes through
 *    the existing `TransactionService` / `BatchTransactionService`.
 *
 * Only created when `ledger.kafka.command-ingest.enabled=true`, so the app can
 * ship with ingestion dormant and enable it per environment.
 *
 * NOTE (see docs/kafka.md): because we define an explicit [ConsumerFactory], the
 * `spring.kafka.consumer.properties.*` fetch tuning in `application.yml` does NOT
 * apply to this listener. Any fetch/poll tuning we want must be set here.
 */
@Configuration
@ConditionalOnProperty("ledger.kafka.command-ingest.enabled", havingValue = "true")
class CommandKafkaConfig(
    @Value("\${spring.kafka.bootstrap-servers}") private val bootstrapServers: String,
    @Value("\${ledger.kafka.command-ingest.group-id}") private val groupId: String,
    @Value("\${ledger.kafka.command-ingest.concurrency}") private val concurrency: Int
) {

    @Bean
    fun commandConsumerFactory(): ConsumerFactory<String, String> {
        val props = mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG to groupId,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            // Manual acks: an offset is only committed after the command reaches a
            // terminal outcome (handled, replayed, or DLQ'd).
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            // Only read committed ledger events; commands are produced with the
            // idempotent producer, so this keeps us consistent with the read side.
            ConsumerConfig.ISOLATION_LEVEL_CONFIG to "read_committed",
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG to 500,
            ConsumerConfig.FETCH_MIN_BYTES_CONFIG to 1,
            ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG to 250,
            ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG to 15000,
            ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG to 3000,
            ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG to 300000
        )
        return DefaultKafkaConsumerFactory(props)
    }

    @Bean
    fun commandKafkaListenerContainerFactory(): ConcurrentKafkaListenerContainerFactory<String, String> {
        val factory = ConcurrentKafkaListenerContainerFactory<String, String>()
        factory.consumerFactory = commandConsumerFactory()
        factory.containerProperties.ackMode = ContainerProperties.AckMode.MANUAL
        // One consumer thread per partition (cap at the command topic's partition
        // count; 32 in prod/staging). Retry/backoff and DLQ routing are handled
        // inside the listener, so no container-level error handler is configured.
        factory.setConcurrency(concurrency)
        return factory
    }
}
