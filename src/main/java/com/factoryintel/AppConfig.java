package com.factoryintel;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * Central configuration loader for the Factory Intelligence Platform.
 *
 * <p>Reads {@code application.properties} from the classpath on first access
 * and exposes typed getters for every configuration key.  System properties and
 * environment variables can override file values (ENV wins over file, file wins
 * over compiled defaults).
 *
 * <h2>Priority</h2>
 * <pre>
 *   Environment variable  >  application.properties  >  hard-coded default
 * </pre>
 *
 * <h2>Environment-variable override format</h2>
 * Replace dots with underscores and upper-case, e.g.:
 * {@code kafka.bootstrap.servers} → {@code KAFKA_BOOTSTRAP_SERVERS}
 */
public final class AppConfig {

    private static final Logger LOG = Logger.getLogger(AppConfig.class.getName());
    private static final String PROPS_FILE = "/application.properties";

    // Singleton
    private static final AppConfig INSTANCE = new AppConfig();
    private final Properties props = new Properties();

    private AppConfig() {
        try (InputStream is = AppConfig.class.getResourceAsStream(PROPS_FILE)) {
            if (is != null) {
                props.load(is);
                LOG.info("[AppConfig] Loaded " + PROPS_FILE);
            } else {
                LOG.warning("[AppConfig] " + PROPS_FILE + " not found - using defaults.");
            }
        } catch (IOException e) {
            LOG.warning("[AppConfig] Failed to load properties: " + e.getMessage());
        }
    }

    /** @return the singleton instance */
    public static AppConfig get() { return INSTANCE; }

    // ── Generic accessors ─────────────────────────────────────────────────────

    /**
     * Returns the string value of a property, trying the environment first.
     *
     * @param key          property key (e.g. {@code "kafka.bootstrap.servers"})
     * @param defaultValue fallback value
     * @return resolved value
     */
    public String getString(String key, String defaultValue) {
        // Check env variable (e.g. KAFKA_BOOTSTRAP_SERVERS)
        String envKey = key.toUpperCase().replace('.', '_');
        String envVal = System.getenv(envKey);
        if (envVal != null && !envVal.isBlank()) return envVal;
        return props.getProperty(key, defaultValue);
    }

    /**
     * Returns the long value of a property.
     *
     * @param key          property key
     * @param defaultValue fallback
     * @return resolved long value
     */
    public long getLong(String key, long defaultValue) {
        try {
            return Long.parseLong(getString(key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Returns the int value of a property.
     *
     * @param key          property key
     * @param defaultValue fallback
     * @return resolved int value
     */
    public int getInt(String key, int defaultValue) {
        try {
            return Integer.parseInt(getString(key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    // ── Typed shortcuts ───────────────────────────────────────────────────────

    /** Kafka bootstrap server list. */
    public String kafkaBootstrapServers() {
        return getString("kafka.bootstrap.servers",
                         "localhost:9092,localhost:9093,localhost:9094");
    }

    /** Kafka machine-data topic name. */
    public String kafkaMachineDataTopic() {
        return getString("kafka.topic.machine.data", "machine-data");
    }

    /** Kafka producer {@code acks} setting. */
    public String kafkaProducerAcks() {
        return getString("kafka.producer.acks", "all");
    }

    /** Kafka producer max retries. */
    public int kafkaProducerRetries() {
        return getInt("kafka.producer.retries", 3);
    }

    /** Kafka producer request timeout (ms). */
    public int kafkaProducerRequestTimeoutMs() {
        return getInt("kafka.producer.request.timeout.ms", 10_000);
    }

    /** Kafka consumer group ID. */
    public String kafkaConsumerGroupId() {
        return getString("kafka.consumer.group.id", "fi-ingestion-service");
    }

    /** Kafka consumer poll timeout (ms). */
    public long kafkaConsumerPollTimeoutMs() {
        return getLong("kafka.consumer.poll.timeout.ms", 500);
    }

    /** PostgreSQL master JDBC URL. */
    public String dbMasterUrl() {
        return getString("db.master.url",
                         "jdbc:postgresql://localhost:5432/fi_platform");
    }

    /** PostgreSQL slave JDBC URL. */
    public String dbSlaveUrl() {
        return getString("db.slave.url",
                         "jdbc:postgresql://localhost:5433/fi_platform");
    }

    /** PostgreSQL username. */
    public String dbUser() {
        return getString("db.master.user", "fi_admin");
    }

    /** PostgreSQL password. */
    public String dbPassword() {
        return getString("db.master.password", "fi_secret");
    }

    /** Max JDBC connections in pool. */
    public int dbPoolMaxConnections() {
        return getInt("db.pool.max.connections", 10);
    }

    /** Analytics engine run interval (ms). */
    public long analyticsIntervalMs() {
        return getLong("analytics.interval.ms", 30_000);
    }

    /**
     * Per-machine stale threshold (ms).
     * A machine with no data newer than this is flagged as offline.
     */
    public long analyticsMachineStaleThresholdMs() {
        return getLong("analytics.machine.stale.threshold.ms", 60_000);
    }

    /**
     * Global stale threshold (ms).
     * If NO machine sends data for this long, the ingestion service is flagged.
     */
    public long analyticsGlobalStaleThresholdMs() {
        return getLong("analytics.global.stale.threshold.ms", 120_000);
    }

    /** Edge-node poll interval (ms). */
    public long edgePollIntervalMs() {
        return getLong("edge.poll.interval.ms", 500);
    }

    /** Edge-node Kafka publish timeout (ms). */
    public long edgeKafkaPublishTimeoutMs() {
        return getLong("edge.kafka.publish.timeout.ms", 10_000);
    }

    /** Edge-node offline retry interval (ms). */
    public long edgeRetryIntervalMs() {
        return getLong("edge.retry.interval.ms", 30_000);
    }

    /** Edge-node batch size (number of readings per Kafka message). */
    public int edgeBatchSize() {
        return getInt("edge.batch.size", 10);
    }

    /** Edge-node maximum offline buffer size (records). */
    public int edgeBufferMaxRecords() {
        return getInt("edge.buffer.max.records", 1_209_600);
    }

    /**
     * DB write latency threshold (ms) above which the ingestion consumer
     * pauses its Kafka partitions to apply backpressure.
     */
    public long ingestionBackpressureThresholdMs() {
        return getLong("ingestion.backpressure.threshold.ms", 500);
    }

    /**
     * How long the ingestion consumer pauses Kafka partition delivery when
     * backpressure is triggered (ms).
     */
    public long ingestionBackpressurePauseMs() {
        return getLong("ingestion.backpressure.pause.ms", 1000);
    }
}
