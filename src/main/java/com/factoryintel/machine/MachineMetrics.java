package com.factoryintel.machine;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Snapshot of telemetry captured from an industrial machine at a specific instant.
 *
 * <p>Instances are created by the {@link com.factoryintel.edgeNode.edgeNode edgeNode}
 * every 500 ms, grouped into batches of 10, serialised to JSON, and published
 * to the Kafka {@code machine-data} topic.  The cloud
 * {@link com.factoryintel.fi.system.DataIngestionService DataIngestionService}
 * deserialises them and persists them to the PostgreSQL {@code machine_metrics} table.
 *
 * <h2>Wire format</h2>
 * See {@link com.factoryintel.fi.system.MetricsSerializer MetricsSerializer}.
 */
public class MachineMetrics {

    private final int machineId;
    private final Instant timestamp;
    private final Map<String, Double> sensorReadings;
    private String errorCode;
    private MachineState state;
    private int cycleCount;
    private String batchId;   // set by edge node; used for idempotent DB inserts

    /** Operational state of a monitored machine. */
    public enum MachineState {
        RUNNING, IDLE, FAULT, MAINTENANCE, OFFLINE
    }

    /**
     * @param machineId unique machine identifier
     * @param timestamp capture instant
     * @param state     operational state at capture time
     */
    public MachineMetrics(int machineId, Instant timestamp, MachineState state) {
        this.machineId      = machineId;
        this.timestamp      = Objects.requireNonNull(timestamp);
        this.state          = Objects.requireNonNull(state);
        this.sensorReadings = new HashMap<>();
    }

    // ── Sensor methods ────────────────────────────────────────────────────────

    /** Records a named sensor value (overwrites existing if present). */
    public void addSensorReading(String sensorName, double value) {
        if (sensorName == null || sensorName.isBlank())
            throw new IllegalArgumentException("sensorName must not be blank");
        sensorReadings.put(sensorName.toLowerCase(), value);
    }

    /** Returns the value of a named sensor, or {@code null} if absent. */
    public Double getSensorReading(String sensorName) {
        return sensorName != null ? sensorReadings.get(sensorName.toLowerCase()) : null;
    }

    /** Returns an unmodifiable view of all sensor readings. */
    public Map<String, Double> getAllSensorReadings() {
        return Collections.unmodifiableMap(sensorReadings);
    }

    // ── Getters ───────────────────────────────────────────────────────────────
    public int          getMachineId()  { return machineId; }
    public Instant      getTimestamp()  { return timestamp; }
    public MachineState getState()      { return state; }
    public String       getErrorCode()  { return errorCode; }
    public int          getCycleCount() { return cycleCount; }
    public String       getBatchId()    { return batchId; }

    // ── Setters / mutators ────────────────────────────────────────────────────
    public void setErrorCode(String errorCode)  { this.errorCode  = errorCode; }
    public void setState(MachineState state)    { this.state      = state; }
    public void setCycleCount(int cycleCount)   { this.cycleCount = cycleCount; }
    public void incrementCycleCount()           { this.cycleCount++; }
    public void setBatchId(String batchId)      { this.batchId    = batchId; }

    @Override
    public String toString() {
        return "MachineMetrics{machineId=" + machineId
                + ", ts=" + timestamp + ", state=" + state
                + ", cycles=" + cycleCount + ", batchId=" + batchId + '}';
    }
}
