package com.factoryintel.unit;

import com.factoryintel.machine.MachineMetrics;
import com.factoryintel.machine.MachineMetrics.MachineState;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link MachineMetrics}.
 *
 * Validates construction, sensor-reading accessors, state/error-code mutation,
 * and edge cases. No external infrastructure required.
 */
@DisplayName("MachineMetrics construction and accessors")
class MachineMetricsTest {

    private static MachineMetrics valid() {
        return new MachineMetrics(42, Instant.now(), MachineState.RUNNING);
    }

    // ── Construction ──────────────────────────────────────────────────────────

    @Test @DisplayName("valid construction stores fields correctly")
    void validConstruction() {
        Instant ts = Instant.parse("2025-01-15T10:00:00Z");
        MachineMetrics m = new MachineMetrics(7, ts, MachineState.IDLE);
        assertEquals(7, m.getMachineId());
        assertEquals(ts, m.getTimestamp());
        assertEquals(MachineState.IDLE, m.getState());
        assertNull(m.getErrorCode());
        assertEquals(0, m.getCycleCount());
        assertNull(m.getBatchId());
    }

    @Test @DisplayName("null timestamp throws NullPointerException")
    void nullTimestamp() {
        assertThrows(NullPointerException.class,
                () -> new MachineMetrics(1, null, MachineState.RUNNING));
    }

    @Test @DisplayName("null state throws NullPointerException")
    void nullState() {
        assertThrows(NullPointerException.class,
                () -> new MachineMetrics(1, Instant.now(), null));
    }

    // ── Sensor readings ───────────────────────────────────────────────────────

    @Test @DisplayName("addSensorReading stores value by lower-case key")
    void addSensorReadingLowerCase() {
        MachineMetrics m = valid();
        m.addSensorReading("Temperature", 380.5);
        assertEquals(380.5, m.getSensorReading("temperature"), 1e-9);
        assertEquals(380.5, m.getSensorReading("Temperature"), 1e-9); // also case-insensitive get
    }

    @Test @DisplayName("addSensorReading: blank name throws IllegalArgumentException")
    void addBlankSensorName() {
        MachineMetrics m = valid();
        assertThrows(IllegalArgumentException.class,
                () -> m.addSensorReading("  ", 0.0));
    }

    @Test @DisplayName("addSensorReading: null name throws IllegalArgumentException")
    void addNullSensorName() {
        MachineMetrics m = valid();
        assertThrows(IllegalArgumentException.class,
                () -> m.addSensorReading(null, 0.0));
    }

    @Test @DisplayName("getSensorReading: null key returns null (no exception)")
    void getSensorReadingNullKey() {
        MachineMetrics m = valid();
        m.addSensorReading("pressure", 100.0);
        assertNull(m.getSensorReading(null));
    }

    @Test @DisplayName("getSensorReading: missing key returns null")
    void getSensorReadingMissingKey() {
        MachineMetrics m = valid();
        assertNull(m.getSensorReading("nonexistent_sensor"));
    }

    @Test @DisplayName("addSensorReading overwrites existing value")
    void sensorReadingOverwrite() {
        MachineMetrics m = valid();
        m.addSensorReading("vibration", 1.0);
        m.addSensorReading("vibration", 2.5);
        assertEquals(2.5, m.getSensorReading("vibration"), 1e-9);
    }

    @Test @DisplayName("getAllSensorReadings returns correct map with all entries")
    void getAllSensorReadings() {
        MachineMetrics m = valid();
        m.addSensorReading("temperature", 400.0);
        m.addSensorReading("spindle_speed", 3000.0);
        Map<String, Double> all = m.getAllSensorReadings();
        assertEquals(2, all.size());
        assertEquals(400.0, all.get("temperature"), 1e-9);
        assertEquals(3000.0, all.get("spindle_speed"), 1e-9);
    }

    @Test @DisplayName("getAllSensorReadings is unmodifiable")
    void getAllSensorReadingsUnmodifiable() {
        MachineMetrics m = valid();
        m.addSensorReading("vibration", 0.5);
        Map<String, Double> all = m.getAllSensorReadings();
        assertThrows(UnsupportedOperationException.class,
                () -> all.put("new_sensor", 1.0));
    }

    // ── State and error code ──────────────────────────────────────────────────

    @Test @DisplayName("setState changes the state")
    void setStateChanges() {
        MachineMetrics m = valid();
        m.setState(MachineState.FAULT);
        assertEquals(MachineState.FAULT, m.getState());
    }

    @Test @DisplayName("setErrorCode stores error code")
    void setErrorCode() {
        MachineMetrics m = valid();
        m.setErrorCode("E042");
        assertEquals("E042", m.getErrorCode());
    }

    // ── Cycle count ───────────────────────────────────────────────────────────

    @Test @DisplayName("setCycleCount and incrementCycleCount work correctly")
    void cycleCount() {
        MachineMetrics m = valid();
        m.setCycleCount(100);
        assertEquals(100, m.getCycleCount());
        m.incrementCycleCount();
        assertEquals(101, m.getCycleCount());
    }

    // ── Batch ID ─────────────────────────────────────────────────────────────

    @Test @DisplayName("setBatchId stores the identifier")
    void batchId() {
        MachineMetrics m = valid();
        m.setBatchId("NODE-001-batch-17");
        assertEquals("NODE-001-batch-17", m.getBatchId());
    }

    // ── toString ─────────────────────────────────────────────────────────────

    @Test @DisplayName("toString includes machineId and state")
    void toStringContainsKeyFields() {
        MachineMetrics m = new MachineMetrics(99, Instant.now(), MachineState.MAINTENANCE);
        m.setBatchId("b1");
        String str = m.toString();
        assertTrue(str.contains("99"));
        assertTrue(str.contains("MAINTENANCE"));
    }

    // ── Machine state enum values ─────────────────────────────────────────────

    @Test @DisplayName("all MachineState enum values are accessible")
    void machineStateEnum() {
        for (MachineState s : MachineState.values()) {
            assertNotNull(s);    // just ensure enum members exist
        }
        assertEquals(5, MachineState.values().length,
                "Expected RUNNING, IDLE, FAULT, MAINTENANCE, OFFLINE");
    }
}
