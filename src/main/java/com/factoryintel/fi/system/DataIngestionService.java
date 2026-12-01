package com.factoryintel.fi.system;

import com.factoryintel.AppConfig;
import com.factoryintel.machine.MachineMetrics;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Cloud-side data ingestion service.
 *
 * <p>Implements the full ingestion pipeline:
 *
 * <ol>
 *   <li><b>Consume</b> – dedicated thread polls the Kafka {@code machine-data}
 *       topic using a {@link KafkaConsumer} with <em>manual offset commit</em>
 *       for at-least-once delivery.</li>
 *   <li><b>Validate</b> – schema and sensor-range checks; invalid batches are
 *       skipped without committing the offset.</li>
 *   <li><b>Idempotency</b> – {@code ON CONFLICT (batch_id, machine_id) DO NOTHING}
 *       on the PostgreSQL {@code machine_metrics} table prevents duplicate rows
 *       on message redelivery.</li>
 *   <li><b>Store</b> – valid metrics are written to the PostgreSQL master via
 *       JDBC batch insert; slaves replicate asynchronously.</li>
 *   <li><b>Commit offset</b> – Kafka offset committed only <em>after</em> the
 *       successful DB write (at-least-once guarantee).</li>
 * </ol>
 */
public class DataIngestionService {

    private static final Logger LOG =
            Logger.getLogger(DataIngestionService.class.getName());

    private final AppConfig cfg = AppConfig.get();

    // ── Valid sensor ranges ───────────────────────────────────────────────────
    private static final Map<String, double[]> SENSOR_RANGES;
    static {
        Map<String, double[]> m = new LinkedHashMap<>();
        m.put("temperature",         new double[]{0, 1000});
        m.put("pressure",            new double[]{0, 5000});
        m.put("spindle_speed",       new double[]{0, 20_000});
        m.put("vibration",           new double[]{0, 50});
        m.put("coolant_temp",        new double[]{0, 100});
        m.put("feed_rate",           new double[]{0, 500});
        m.put("mold_temperature",    new double[]{0, 400});
        m.put("injection_pressure",  new double[]{0, 5000});
        m.put("clamp_force",         new double[]{0, 5000});
        m.put("cycle_time",          new double[]{0, 300});
        m.put("press_force",         new double[]{0, 5000});
        m.put("ram_speed",           new double[]{0, 500});
        m.put("die_temperature",     new double[]{0, 300});
        m.put("chamber_temp",        new double[]{0, 1200});
        m.put("door_position",       new double[]{0, 1});
        m.put("conveyor_speed",      new double[]{0, 10});
        m.put("signal_voltage",      new double[]{0, 12});
        m.put("current",             new double[]{0, 100});
        SENSOR_RANGES = Collections.unmodifiableMap(m);
    }

    // ── Kafka consumer (owned by single thread) ───────────────────────────────
    private KafkaConsumer<String, String> consumer;
    private final ExecutorService consumerThread =
            Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "ingestion-consumer");
                t.setDaemon(true);
                return t;
            });
    private volatile boolean running;

    // ── Counters ──────────────────────────────────────────────────────────────
    private volatile long totalRecordsIngested = 0;
    private volatile long totalBatchesRejected = 0;

    // ────────────────────────────────────────────────────────────────────────
    // Lifecycle
    // ────────────────────────────────────────────────────────────────────────

    /** Starts the Kafka consumer loop. */
    public synchronized void start() {
        if (running) return;
        running  = true;
        consumer = buildConsumer();
        consumer.subscribe(List.of(cfg.kafkaMachineDataTopic()));
        consumerThread.submit(this::consumeLoop);
        LOG.info("[DataIngestionService] Started - topic: "
                + cfg.kafkaMachineDataTopic());
    }

    /** Stops the consumer gracefully. */
    public synchronized void stop() {
        if (!running) return;
        running = false;
        if (consumer != null) consumer.wakeup();
        consumerThread.shutdown();
        try {
            if (!consumerThread.awaitTermination(10, TimeUnit.SECONDS))
                consumerThread.shutdownNow();
        } catch (InterruptedException e) {
            consumerThread.shutdownNow();
            Thread.currentThread().interrupt();
        }
        if (consumer != null) try { consumer.close(); } catch (Exception ignored) {}
        LOG.info("[DataIngestionService] Stopped. Ingested=" + totalRecordsIngested
                + " Rejected=" + totalBatchesRejected);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Kafka consumer loop
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Main consumer loop – runs on the dedicated consumer thread.
     * Offset is committed only after a successful DB write.
     *
     * <p><b>Backpressure</b>: after each poll batch the DB write latency is
     * measured.  If it exceeds {@link AppConfig#ingestionBackpressureThresholdMs()}
     * the consumer pauses all its partitions and sleeps for
     * {@link AppConfig#ingestionBackpressurePauseMs()} before resuming.
     * Calling {@code poll()} while paused returns empty records, keeping the
     * broker heartbeat alive so no rebalance is triggered during the pause.
     */
    private void consumeLoop() {
        LOG.info("[DataIngestionService] Consumer loop started.");
        try {
            while (running) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(cfg.kafkaConsumerPollTimeoutMs()));
                if (records.isEmpty()) continue;

                boolean allOk = true;
                long writeStart = System.currentTimeMillis();

                for (ConsumerRecord<String, String> record : records) {
                    if (!processRecord(record)) {
                        allOk = false;
                        totalBatchesRejected++;
                    }
                }

                // ── Backpressure: pause if DB write was slow ──────────────────
                long writeMs = System.currentTimeMillis() - writeStart;
                if (writeMs > cfg.ingestionBackpressureThresholdMs()) {
                    LOG.warning("[DataIngestionService] DB write took " + writeMs
                            + " ms (threshold=" + cfg.ingestionBackpressureThresholdMs()
                            + " ms) - pausing consumer for "
                            + cfg.ingestionBackpressurePauseMs() + " ms.");
                    consumer.pause(consumer.assignment());
                    long pauseEnd = System.currentTimeMillis()
                            + cfg.ingestionBackpressurePauseMs();
                    // Keep polling (empty) during the pause so the broker
                    // receives heartbeats and does not trigger a rebalance.
                    while (System.currentTimeMillis() < pauseEnd && running) {
                        consumer.poll(Duration.ofMillis(
                                cfg.kafkaConsumerPollTimeoutMs()));
                    }
                    consumer.resume(consumer.assignment());
                    LOG.info("[DataIngestionService] Consumer resumed after backpressure pause.");
                }

                // Only commit if every record in this poll was processed OK.
                // Any DB failure leaves the offset uncommitted → safe reprocess.
                if (allOk) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            if (running) LOG.warning("[DataIngestionService] Unexpected wakeup.");
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] Consumer loop error.", e);
        }
        LOG.info("[DataIngestionService] Consumer loop exited.");
    }

    /**
     * Processes one Kafka record: parse → validate → write DB.
     *
     * @param record the Kafka record
     * @return {@code true} if successfully processed
     */
    private boolean processRecord(ConsumerRecord<String, String> record) {
        List<MachineMetrics> batch;
        try {
            batch = MetricsSerializer.fromJson(record.value());
        } catch (Exception e) {
            LOG.warning("[DataIngestionService] JSON parse error - skipping: "
                    + e.getMessage());
            return false;
        }

        if (!validateData(batch)) {
            LOG.warning("[DataIngestionService] Validation failed - skipping batch "
                    + "from machine " + record.key());
            return false;
        }

        try {
            writeToDB(batch);
            totalRecordsIngested += batch.size();
            LOG.info("[DataIngestionService] Stored " + batch.size()
                    + " records for machine " + record.key());
            return true;
        } catch (SQLException | com.fasterxml.jackson.core.JsonProcessingException e) {
            LOG.log(Level.SEVERE,
                    "[DataIngestionService] DB write failed - offset not committed.", e);
            return false;
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Validation
    // ────────────────────────────────────────────────────────────────────────

    private boolean validateData(List<MachineMetrics> batch) {
        if (batch == null || batch.isEmpty()) return false;
        for (MachineMetrics m : batch) {
            if (!validateData(m)) return false;
        }
        return true;
    }

    // package-private so DataValidationTest (same package) can call it directly
    boolean validateData(MachineMetrics m) {
        if (m == null || m.getTimestamp() == null) return false;
        if (m.getMachineId() < 0)                  return false;
        // Reject timestamps >5 min in the future (clock skew guard)
        if (m.getTimestamp().isAfter(Instant.now().plusSeconds(300))) return false;
        // Sensor range checks
        for (Map.Entry<String, Double> e : m.getAllSensorReadings().entrySet()) {
            double[] range = SENSOR_RANGES.get(e.getKey());
            if (range != null && (e.getValue() < range[0] || e.getValue() > range[1])) {
                LOG.warning("[DataIngestionService] Sensor '" + e.getKey()
                        + "'=" + e.getValue() + " out of range for machine "
                        + m.getMachineId());
                return false;
            }
        }
        return true;
    }

    // ────────────────────────────────────────────────────────────────────────
    // PostgreSQL writes (master)
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Batch-inserts all metrics into the {@code machine_metrics} table.
     * {@code ON CONFLICT DO NOTHING} provides idempotency.
     */
    private void writeToDB(List<MachineMetrics> batch) throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        final String SQL =
            "INSERT INTO machine_metrics "
            + "(batch_id, machine_id, captured_at, state, error_code, "
            + " cycle_count, sensor_readings) "
            + "VALUES (?, ?, ?, ?, ?, ?, ?::jsonb) "
            + "ON CONFLICT (batch_id, machine_id) DO NOTHING";

        try (ConnectionPool.PooledConnection pc = ConnectionPool.master().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {

            for (MachineMetrics m : batch) {
                ps.setString   (1, m.getBatchId() != null ? m.getBatchId() : "");
                ps.setInt      (2, m.getMachineId());
                ps.setTimestamp(3, Timestamp.from(m.getTimestamp()));
                ps.setString   (4, m.getState().name());
                ps.setString   (5, m.getErrorCode());
                ps.setInt      (6, m.getCycleCount());
                ps.setString   (7,
                    MetricsSerializer.sensorsToJson(m.getAllSensorReadings()));
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Direct submit API (testing / manual injection)
    // ────────────────────────────────────────────────────────────────────────

    public boolean submitData(List<MachineMetrics> batch, int machineID) {
        if (!validateData(batch)) return false;
        try { writeToDB(batch); totalRecordsIngested += batch.size(); return true; }
        catch (SQLException | com.fasterxml.jackson.core.JsonProcessingException e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] submitData failed.", e);
            return false;
        }
    }

    public boolean submitData(MachineMetrics metric, int machineID) {
        return submitData(List.of(metric), machineID);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Read API (PostgreSQL slave)
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns all stored metrics for a machine, ordered oldest-first.
     * Reads from the slave for scalability.
     */
    public List<MachineMetrics> getMetrics(int machineId) {
        final String SQL =
            "SELECT batch_id, machine_id, captured_at, state, error_code, "
            + "cycle_count, sensor_readings "
            + "FROM machine_metrics WHERE machine_id = ? "
            + "ORDER BY captured_at ASC";
        List<MachineMetrics> result = new ArrayList<>();
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {
            ps.setInt(1, machineId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) result.add(mapRow(rs));
            }
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] getMetrics error.", e);
        }
        return result;
    }

    /** Returns the most recent snapshot for a machine (LIMIT 1). */
    public MachineMetrics getLatestMetric(int machineId) {
        final String SQL =
            "SELECT batch_id, machine_id, captured_at, state, error_code, "
            + "cycle_count, sensor_readings "
            + "FROM machine_metrics WHERE machine_id = ? "
            + "ORDER BY captured_at DESC LIMIT 1";
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {
            ps.setInt(1, machineId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return mapRow(rs);
            }
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] getLatestMetric error.", e);
        }
        return null;
    }

    /**
     * Returns the most recently ingested record timestamp for a machine.
     * Used by the Analytics Engine for data-driven health monitoring.
     */
    public Instant getLastIngestTime(int machineId) {
        final String SQL =
            "SELECT MAX(ingested_at) FROM machine_metrics WHERE machine_id = ?";
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {
            ps.setInt(1, machineId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getTimestamp(1) != null)
                    return rs.getTimestamp(1).toInstant();
            }
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] getLastIngestTime error.", e);
        }
        return null;
    }

    /**
     * Returns the most recent ingestion timestamp across ALL machines.
     * Used by the Analytics Engine to detect a global ingestion failure.
     */
    public Instant getGlobalLastIngestTime() {
        final String SQL = "SELECT MAX(ingested_at) FROM machine_metrics";
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next() && rs.getTimestamp(1) != null)
                return rs.getTimestamp(1).toInstant();
        } catch (SQLException e) {
            LOG.log(Level.SEVERE,
                    "[DataIngestionService] getGlobalLastIngestTime error.", e);
        }
        return null;
    }

    /** Returns the set of distinct machine IDs present in the database. */
    public Set<Integer> getKnownMachineIds() {
        final String SQL = "SELECT DISTINCT machine_id FROM machine_metrics";
        Set<Integer> ids = new LinkedHashSet<>();
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) ids.add(rs.getInt(1));
        } catch (SQLException e) {
            LOG.log(Level.SEVERE,
                    "[DataIngestionService] getKnownMachineIds error.", e);
        }
        return ids;
    }

    // ── Maintenance logs ─────────────────────────────────────────────────────

    public boolean addMaintenanceLog(int machineId, String logEntry) {
        return addMaintenanceLog(machineId, logEntry, null);
    }

    public boolean addMaintenanceLog(int machineId, String logEntry, String createdBy) {
        if (logEntry == null || logEntry.isBlank()) return false;
        final String SQL =
            "INSERT INTO maintenance_logs (machine_id, log_entry, created_by) VALUES (?,?,?)";
        try (ConnectionPool.PooledConnection pc = ConnectionPool.master().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {
            ps.setInt   (1, machineId);
            ps.setString(2, logEntry);
            ps.setString(3, createdBy);
            ps.executeUpdate();
            return true;
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "[DataIngestionService] addMaintenanceLog error.", e);
            return false;
        }
    }

    public List<String> getMaintenanceLogs(int machineId) {
        final String SQL =
            "SELECT created_at, log_entry, created_by "
            + "FROM maintenance_logs WHERE machine_id = ? ORDER BY created_at ASC";
        List<String> logs = new ArrayList<>();
        try (ConnectionPool.PooledConnection pc = ConnectionPool.slave().borrow();
             PreparedStatement ps = pc.get().prepareStatement(SQL)) {
            ps.setInt(1, machineId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String by = rs.getString("created_by");
                    logs.add("[" + rs.getTimestamp("created_at").toInstant()
                            + "]" + (by != null ? " (" + by + ")" : "")
                            + " " + rs.getString("log_entry"));
                }
            }
        } catch (SQLException e) {
            LOG.log(Level.SEVERE,
                    "[DataIngestionService] getMaintenanceLogs error.", e);
        }
        return logs;
    }

    // ── Stats ─────────────────────────────────────────────────────────────────
    public long getTotalRecordsIngested() { return totalRecordsIngested; }
    public long getTotalBatchesRejected() { return totalBatchesRejected; }

    // ────────────────────────────────────────────────────────────────────────
    // Helpers
    // ────────────────────────────────────────────────────────────────────────

    private MachineMetrics mapRow(ResultSet rs) throws SQLException {
        int     machineId  = rs.getInt("machine_id");
        Instant capturedAt = rs.getTimestamp("captured_at").toInstant();
        MachineMetrics.MachineState state =
                MachineMetrics.MachineState.valueOf(rs.getString("state"));

        MachineMetrics m = new MachineMetrics(machineId, capturedAt, state);
        m.setBatchId(rs.getString("batch_id"));
        m.setErrorCode(rs.getString("error_code"));
        m.setCycleCount(rs.getInt("cycle_count"));

        // Restore sensor readings from JSONB
        String sensorsJson = rs.getString("sensor_readings");
        if (sensorsJson != null && !sensorsJson.equals("{}") && !sensorsJson.isEmpty()) {
            try {
                // Wrap in a minimal MachineMetrics JSON to reuse the deserialiser
                String fakeRecord = "[{\"machineId\":0,\"batchId\":\"\","
                    + "\"timestamp\":\"" + capturedAt + "\","
                    + "\"state\":\"RUNNING\",\"cycleCount\":0,"
                    + "\"sensorReadings\":" + sensorsJson + "}]";
                List<MachineMetrics> tmp = MetricsSerializer.fromJson(fakeRecord);
                if (!tmp.isEmpty())
                    tmp.get(0).getAllSensorReadings().forEach(m::addSensorReading);
            } catch (Exception ignored) {}
        }
        return m;
    }

    private KafkaConsumer<String, String> buildConsumer() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
              cfg.kafkaBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG,
              cfg.kafkaConsumerGroupId());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
              StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
              StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,    "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,   "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,     "50");
        p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,   "30000");
        return new KafkaConsumer<>(p);
    }
}
