package com.factoryintel.edgeNode;

import com.factoryintel.AppConfig;
import com.factoryintel.fi.system.MetricsSerializer;
import com.factoryintel.machine.MachineMetrics;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Edge computing node that interfaces with an industrial machine.
 *
 * <p>Each {@code edgeNode} instance represents one physical IoT device installed
 * next to a factory machine.  Responsibilities:
 * <ol>
 *   <li><b>Polling</b> – reads machine telemetry every {@link AppConfig#edgePollIntervalMs()} ms.</li>
 *   <li><b>Batching &amp; transmitting</b> – groups {@link AppConfig#edgeBatchSize()} readings and
 *       publishes them to the Kafka {@code machine-data} topic as a JSON array.</li>
 *   <li><b>Local buffering</b> – when Kafka is unreachable, batches are held in a
 *       bounded in-memory deque (up to {@link AppConfig#edgeBufferMaxRecords()} records ≈ 7 days).</li>
 *   <li><b>Offline/sync recovery</b> – retries the Kafka connection every
 *       {@link AppConfig#edgeRetryIntervalMs()} ms; flushes the buffer on reconnect.</li>
 * </ol>
 *
 * <h2>Connectivity state machine</h2>
 * <pre>
 *   [Power On] ──────────────────────────► ONLINE
 *   ONLINE ──── publish fails / timeout ──► OFFLINE
 *   OFFLINE ─── Kafka reachable again ───► SYNCING (flush buffer) ──► ONLINE
 * </pre>
 *
 * <h2>Kafka producer configuration</h2>
 * <ul>
 *   <li>{@code acks=all}     – wait for all in-sync replicas (RF=3, min-ISR=2).</li>
 *   <li>{@code retries=3}    – automatic retry on transient failures.</li>
 *   <li>{@code enable.idempotence=true} – no duplicate records on retry.</li>
 * </ul>
 *
 * <h2>Thread model</h2>
 * Two daemon threads:
 * <ul>
 *   <li><b>poll-{nodeId}</b>     – fires every 500 ms; appends to pending queue.</li>
 *   <li><b>transmit-{nodeId}</b> – fires every 5 s (ONLINE) or 30 s (OFFLINE retry).</li>
 * </ul>
 */
public class edgeNode {

    private static final Logger LOG = Logger.getLogger(edgeNode.class.getName());

    // ── Config ────────────────────────────────────────────────────────────────
    private final AppConfig cfg = AppConfig.get();

    // ── Identity ──────────────────────────────────────────────────────────────
    private final String      nodeId;
    private final int         machineID;
    private final int         bufferSize;
    private final MachineType machineType;

    // ── Counters ──────────────────────────────────────────────────────────────
    private final AtomicInteger bufferUsed = new AtomicInteger(0);
    private final AtomicLong    batchSeq   = new AtomicLong(0);

    // ── State ──────────────────────────────────────────────────────────────────
    private volatile MachineState     machineState;
    private volatile ConnectionStatus cloudConnectionStatus;

    // ── Queues ────────────────────────────────────────────────────────────────
    /** Metrics collected since the last batch was sent. */
    private final Queue<MachineMetrics>          pendingQueue = new LinkedList<>();

    /**
     * Offline ring-buffer of un-transmitted batches.
     * Oldest batch is evicted first when capacity is exceeded.
     */
    private final Deque<List<MachineMetrics>>    localBuffer  = new ArrayDeque<>();

    // ── Kafka producer ────────────────────────────────────────────────────────
    private KafkaProducer<String, String> producer;

    // ── Threads ───────────────────────────────────────────────────────────────
    private ScheduledExecutorService pollExecutor;
    private ScheduledExecutorService transmitExecutor;

    // ── Machine simulator ─────────────────────────────────────────────────────
    private final MachineSimulator simulator;

    // ────────────────────────────────────────────────────────────────────────
    // Enums
    // ────────────────────────────────────────────────────────────────────────

    /** Operational state of the monitored machine. */
    public enum MachineState {
        RUNNING, IDLE, FAULT, MAINTENANCE, OFFLINE
    }

    /** Supported machine types (determines which sensors are simulated). */
    public enum MachineType {
        CNC_MILL, CNC_LATHE, INJECTION_MOLDER,
        STAMPING_PRESS, INDUSTRIAL_OVEN, LEGACY_ANALOG
    }

    /**
     * Cloud connectivity state of the edge node.
     * <ul>
     *   <li>{@code ONLINE}  – publishing directly to Kafka.</li>
     *   <li>{@code OFFLINE} – buffering locally; retrying connection.</li>
     *   <li>{@code SYNCING} – connection restored; flushing local buffer.</li>
     * </ul>
     */
    public enum ConnectionStatus { ONLINE, OFFLINE, SYNCING }

    // ────────────────────────────────────────────────────────────────────────
    // Constructor
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Creates and configures a new edge node. Call {@link #start()} to begin.
     *
     * @param nodeId      unique node identifier (e.g. {@code "NODE-001"})
     * @param machineID   identifier of the attached machine
     * @param machineType type of the attached machine
     * @param bufferSize  maximum number of {@link MachineMetrics} records to hold offline
     */
    public edgeNode(String nodeId, int machineID,
                    MachineType machineType, int bufferSize) {
        this.nodeId      = nodeId;
        this.machineID   = machineID;
        this.machineType = machineType;
        this.bufferSize  = bufferSize;

        this.machineState          = MachineState.OFFLINE;
        this.cloudConnectionStatus = ConnectionStatus.ONLINE;
        this.simulator             = new MachineSimulator(machineID, machineType);

        LOG.info("[edgeNode " + nodeId + "] Initialised for machine "
                + machineID + " (" + machineType + ").");
    }

    // ────────────────────────────────────────────────────────────────────────
    // Lifecycle
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Starts the edge node: opens the Kafka producer and starts poll / transmit threads.
     */
    public void start() {
        LOG.info("[edgeNode " + nodeId + "] Starting.");
        machineState          = MachineState.RUNNING;
        cloudConnectionStatus = ConnectionStatus.ONLINE;

        producer = buildProducer();

        // ── Poll thread ───────────────────────────────────────────────────
        pollExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "poll-" + nodeId);
            t.setDaemon(true);
            return t;
        });
        pollExecutor.scheduleAtFixedRate(
                this::doPoll, 0, cfg.edgePollIntervalMs(), TimeUnit.MILLISECONDS);

        // ── Transmit thread (normal 5 s interval) ─────────────────────────
        long batchMs = (long) cfg.edgeBatchSize() * cfg.edgePollIntervalMs();
        transmitExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "transmit-" + nodeId);
            t.setDaemon(true);
            return t;
        });
        transmitExecutor.scheduleAtFixedRate(
                this::doTransmit, batchMs, batchMs, TimeUnit.MILLISECONDS);

        LOG.info("[edgeNode " + nodeId + "] Started (poll=" + cfg.edgePollIntervalMs()
                + "ms, batch=" + batchMs + "ms).");
    }

    /**
     * Gracefully stops all threads and closes the Kafka producer.
     * Buffered data is retained in {@link #localBuffer} (would persist to disk
     * in a real device implementation).
     */
    public void stop() {
        LOG.info("[edgeNode " + nodeId + "] Stopping.");
        shutdownExecutor(pollExecutor,     "poll-"     + nodeId);
        shutdownExecutor(transmitExecutor, "transmit-" + nodeId);
        if (producer != null) {
            producer.flush();
            producer.close();
        }
        machineState = MachineState.OFFLINE;
        LOG.info("[edgeNode " + nodeId + "] Stopped. Buffer has "
                + bufferUsed.get() + " records.");
    }

    // ────────────────────────────────────────────────────────────────────────
    // Polling
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Captures one telemetry snapshot from the attached machine and appends it
     * to the pending queue.  Called by the poll thread every 500 ms.
     */
    private void doPoll() {
        try {
            MachineMetrics m = pollMachineData();
            if (m != null) {
                synchronized (pendingQueue) { pendingQueue.add(m); }
                LOG.fine("[edgeNode " + nodeId + "] Polled: " + m.getState()
                        + " cycle=" + m.getCycleCount());
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "[edgeNode " + nodeId + "] Poll error.", e);
        }
    }

    /**
     * Reads one telemetry snapshot from the machine.
     * The {@link MachineSimulator} generates realistic synthetic data.
     *
     * @return a new {@link MachineMetrics}, or {@code null} if machine unreachable
     */
    public MachineMetrics pollMachineData() {
        return simulator.generateReading();
    }

    // ────────────────────────────────────────────────────────────────────────
    // Transmission
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Drains the pending queue into a batch and either transmits it (ONLINE)
     * or appends it to the local buffer (OFFLINE).  Called by the transmit
     * thread.
     */
    private void doTransmit() {
        try {
            List<MachineMetrics> batch;
            synchronized (pendingQueue) {
                if (pendingQueue.isEmpty()) return;
                batch = new ArrayList<>(pendingQueue);
                pendingQueue.clear();
            }

            String batchId = nodeId + "-batch-" + batchSeq.incrementAndGet();
            batch.forEach(m -> m.setBatchId(batchId));

            switch (cloudConnectionStatus) {
                case ONLINE  -> transmitBatch(batch, batchId);
                case OFFLINE -> {
                    bufferBatch(batch);
                    tryReconnect();          // non-blocking attempt; schedules retry
                }
                case SYNCING -> {
                    syncBufferedDataToCloud();
                    bufferBatch(batch);      // will be sent on next sync
                }
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "[edgeNode " + nodeId + "] Transmit error.", e);
        }
    }

    /**
     * Publishes a single batch to Kafka synchronously (with timeout).
     * On failure, buffers the batch and switches to OFFLINE.
     *
     * @param batch   metrics to publish
     * @param batchId unique batch identifier
     */
    private void transmitBatch(List<MachineMetrics> batch, String batchId) {
        try {
            String json = MetricsSerializer.toJson(batch);

            // Kafka key = machineId (ensures ordering per machine partition)
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(
                            cfg.kafkaMachineDataTopic(),
                            String.valueOf(machineID),
                            json);

            // Synchronous send with timeout – requires ACK from ≥2 brokers
            RecordMetadata meta = producer
                    .send(record)
                    .get(cfg.edgeKafkaPublishTimeoutMs(), TimeUnit.MILLISECONDS);

            LOG.info("[edgeNode " + nodeId + "] Transmitted batch " + batchId
                    + " (" + batch.size() + " records) -> partition "
                    + meta.partition() + " offset " + meta.offset());

        } catch (java.util.concurrent.TimeoutException e) {
            LOG.warning("[edgeNode " + nodeId
                    + "] Kafka publish timed out - switching OFFLINE.");
            bufferBatch(batch);
            switchToOfflineMode();

        } catch (Exception e) {
            LOG.warning("[edgeNode " + nodeId
                    + "] Kafka publish failed - switching OFFLINE: "
                    + e.getMessage());
            bufferBatch(batch);
            switchToOfflineMode();
        }
    }

    /**
     * Adds a batch to the offline ring-buffer.
     * Evicts oldest batch if {@link #bufferSize} would be exceeded.
     *
     * @param batch batch to buffer
     */
    private void bufferBatch(List<MachineMetrics> batch) {
        synchronized (localBuffer) {
            while (bufferUsed.get() + batch.size() > bufferSize
                    && !localBuffer.isEmpty()) {
                List<MachineMetrics> evicted = localBuffer.pollFirst();
                int evSize = evicted != null ? evicted.size() : 0;
                bufferUsed.addAndGet(-evSize);
                LOG.warning("[edgeNode " + nodeId + "] Buffer full - evicted "
                        + evSize + " records (oldest-first).");
            }
            localBuffer.addLast(batch);
            bufferUsed.addAndGet(batch.size());
        }
        LOG.fine("[edgeNode " + nodeId + "] Buffered " + batch.size()
                + " records (" + bufferUsed.get() + "/" + bufferSize + ").");
    }

    /**
     * Buffers a single metric (convenience wrapper for external callers).
     *
     * @param metrics metric to buffer
     */
    public void bufferData(MachineMetrics metrics) {
        bufferBatch(List.of(metrics));
    }

    /**
     * Flushes the local buffer to Kafka (oldest batch first).
     * Transitions: SYNCING → ONLINE when complete, stays SYNCING on partial flush.
     */
    public void syncBufferedDataToCloud() {
        cloudConnectionStatus = ConnectionStatus.SYNCING;
        int flushed = 0;
        while (true) {
            List<MachineMetrics> batch;
            synchronized (localBuffer) {
                batch = localBuffer.peekFirst();
            }
            if (batch == null) break;

            String batchId = nodeId + "-sync-" + batchSeq.incrementAndGet();
            batch.forEach(m -> m.setBatchId(batchId));

            try {
                String json = MetricsSerializer.toJson(batch);
                producer.send(new ProducerRecord<>(
                        cfg.kafkaMachineDataTopic(),
                        String.valueOf(machineID), json))
                        .get(cfg.edgeKafkaPublishTimeoutMs(), TimeUnit.MILLISECONDS);

                synchronized (localBuffer) {
                    localBuffer.pollFirst();
                    bufferUsed.addAndGet(-batch.size());
                }
                flushed += batch.size();
            } catch (Exception e) {
                LOG.warning("[edgeNode " + nodeId
                        + "] Sync failed mid-flush - will retry: " + e.getMessage());
                return;  // stay SYNCING; next doTransmit call will continue
            }
        }
        switchToOnlineMode();
        LOG.info("[edgeNode " + nodeId + "] Sync complete - flushed "
                + flushed + " records.");
    }

    /**
     * Directly transmits a supplied list (used for manual injection / tests).
     *
     * @param batch metrics to transmit
     */
    public void transmitDataToCloud(List<MachineMetrics> batch) {
        if (batch == null || batch.isEmpty()) return;
        String batchId = nodeId + "-direct-" + batchSeq.incrementAndGet();
        batch.forEach(m -> m.setBatchId(batchId));
        transmitBatch(batch, batchId);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Connectivity state transitions
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Transitions to OFFLINE mode.
     * Subsequent polls continue but data is buffered locally.
     */
    public void switchToOfflineMode() {
        cloudConnectionStatus = ConnectionStatus.OFFLINE;
        LOG.warning("[edgeNode " + nodeId + "] -> OFFLINE.");
    }

    /**
     * Transitions back to ONLINE mode.
     * Called after a successful buffer flush.
     */
    public void switchToOnlineMode() {
        cloudConnectionStatus = ConnectionStatus.ONLINE;
        LOG.info("[edgeNode " + nodeId + "] -> ONLINE.");
    }

    /**
     * Non-blocking attempt to verify Kafka reachability.
     * If the producer can list topics, switches to SYNCING and flushes.
     */
    private void tryReconnect() {
        try {
            // Lightweight check – flush() will throw if broker is unreachable
            producer.flush();
            LOG.info("[edgeNode " + nodeId
                    + "] Kafka reachable again - starting sync.");
            syncBufferedDataToCloud();
        } catch (Exception e) {
            LOG.fine("[edgeNode " + nodeId + "] Still OFFLINE: " + e.getMessage());
        }
    }

    /** @return {@code true} if currently connected (ONLINE or SYNCING) */
    public boolean isCloudConnected() {
        return cloudConnectionStatus != ConnectionStatus.OFFLINE;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Accessors
    // ────────────────────────────────────────────────────────────────────────

    public String           getNodeId()                 { return nodeId; }
    public int              getMachineID()              { return machineID; }
    public MachineState     getMachineState()           { return machineState; }
    public MachineType      getMachineType()            { return machineType; }
    public int              getBufferUsed()             { return bufferUsed.get(); }
    public int              getBufferSize()             { return bufferSize; }
    public ConnectionStatus getCloudConnectionStatus()  { return cloudConnectionStatus; }
    public int              getBufferUsage()            { return bufferUsed.get(); }
    public void setMachineState(MachineState s)         { this.machineState = s; }

    // ────────────────────────────────────────────────────────────────────────
    // Helpers
    // ────────────────────────────────────────────────────────────────────────

    private KafkaProducer<String, String> buildProducer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
              cfg.kafkaBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
              StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
              StringSerializer.class.getName());
        // Reliability settings
        p.put(ProducerConfig.ACKS_CONFIG,
              cfg.kafkaProducerAcks());                    // "all"
        p.put(ProducerConfig.RETRIES_CONFIG,
              cfg.kafkaProducerRetries());                 // 3
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
              cfg.kafkaProducerRequestTimeoutMs());        // 10 000 ms
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
              "true");                                     // no duplicate records
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,
              cfg.edgeKafkaPublishTimeoutMs());
        // Client ID for monitoring
        p.put(ProducerConfig.CLIENT_ID_CONFIG, nodeId);
        return new KafkaProducer<>(p);
    }

    private static void shutdownExecutor(ScheduledExecutorService exec, String name) {
        if (exec == null) return;
        exec.shutdown();
        try {
            if (!exec.awaitTermination(3, TimeUnit.SECONDS)) {
                exec.shutdownNow();
            }
        } catch (InterruptedException e) {
            exec.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Inner class – Machine Simulator
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Generates realistic synthetic telemetry for a given machine type.
     * In production this is replaced by real protocol drivers (OPC-UA, Modbus).
     */
    static class MachineSimulator {

        private final int         machineId;
        private final MachineType type;
        private final Random      rng = new Random();

        private int    cycleCounter   = 0;
        private MachineMetrics.MachineState currentState =
                MachineMetrics.MachineState.RUNNING;
        private int    faultCountdown = 0;

        MachineSimulator(int machineId, MachineType type) {
            this.machineId = machineId;
            this.type      = type;
        }

        MachineMetrics generateReading() {
            updateState();
            MachineMetrics m = new MachineMetrics(machineId, Instant.now(), currentState);
            if (currentState == MachineMetrics.MachineState.RUNNING) {
                m.setCycleCount(++cycleCounter);
            }
            switch (type) {
                case CNC_MILL, CNC_LATHE -> addCncReadings(m);
                case INJECTION_MOLDER    -> addInjectionReadings(m);
                case STAMPING_PRESS      -> addStampingReadings(m);
                case INDUSTRIAL_OVEN     -> addOvenReadings(m);
                case LEGACY_ANALOG       -> addLegacyReadings(m);
            }
            if (currentState == MachineMetrics.MachineState.FAULT) {
                m.setErrorCode("E0" + (40 + rng.nextInt(20)));
            }
            return m;
        }

        private void updateState() {
            if (faultCountdown > 0) {
                faultCountdown--;
                if (faultCountdown == 0) currentState = MachineMetrics.MachineState.RUNNING;
                return;
            }
            if (rng.nextDouble() < 0.01) {
                currentState = MachineMetrics.MachineState.FAULT;
                faultCountdown = 5;
            } else if (rng.nextDouble() < 0.005) {
                currentState = MachineMetrics.MachineState.IDLE;
            } else {
                currentState = MachineMetrics.MachineState.RUNNING;
            }
        }

        private void addCncReadings(MachineMetrics m) {
            m.addSensorReading("temperature",   380.0 + gauss(10));
            m.addSensorReading("spindle_speed", 3000.0 + gauss(100));
            m.addSensorReading("vibration",     0.8   + gauss(0.1));
            m.addSensorReading("coolant_temp",  25.0  + gauss(2));
            m.addSensorReading("feed_rate",     100.0 + gauss(5));
        }

        private void addInjectionReadings(MachineMetrics m) {
            m.addSensorReading("mold_temperature",   220.0  + gauss(5));
            m.addSensorReading("injection_pressure", 1200.0 + gauss(50));
            m.addSensorReading("clamp_force",        800.0  + gauss(20));
            m.addSensorReading("cycle_time",         18.0   + gauss(1));
        }

        private void addStampingReadings(MachineMetrics m) {
            m.addSensorReading("press_force",    500.0 + gauss(20));
            m.addSensorReading("ram_speed",       80.0 + gauss(5));
            m.addSensorReading("die_temperature", 90.0 + gauss(3));
            m.addSensorReading("vibration",        1.2 + gauss(0.2));
        }

        private void addOvenReadings(MachineMetrics m) {
            m.addSensorReading("chamber_temp",   450.0 + gauss(8));
            m.addSensorReading("door_position",  rng.nextDouble());
            m.addSensorReading("conveyor_speed", 0.5   + gauss(0.05));
        }

        private void addLegacyReadings(MachineMetrics m) {
            m.addSensorReading("signal_voltage", 4.5  + gauss(0.3));
            m.addSensorReading("current",        12.0 + gauss(0.5));
        }

        private double gauss(double stdDev) {
            return rng.nextGaussian() * stdDev;
        }
    }
}
