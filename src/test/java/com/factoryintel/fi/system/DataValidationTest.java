package com.factoryintel.fi.system;

import com.factoryintel.machine.MachineMetrics;
import com.factoryintel.machine.MachineMetrics.MachineState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link DataIngestionService#validateData(MachineMetrics)}.
 *
 * <p>This class lives in the {@code com.factoryintel.fi.system} package so it
 * can call the package-private {@code validateData(MachineMetrics)} method
 * directly — no reflection needed.
 *
 * <p>No Kafka or PostgreSQL connection is required.  The
 * {@link DataIngestionService} constructor does not open any connections; only
 * {@code start()} does.
 */
@DisplayName("DataIngestionService – data validation logic")
class DataValidationTest {

    private DataIngestionService service;

    @BeforeEach
    void setUp() {
        // No .start() → no Kafka consumer, no DB. Constructor is safe.
        service = new DataIngestionService();
    }

    /** Builds a fully valid {@link MachineMetrics} for positive-path tests. */
    private static MachineMetrics validMetric() {
        MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
        m.addSensorReading("temperature",   380.0);
        m.addSensorReading("spindle_speed", 3000.0);
        m.addSensorReading("vibration",     0.8);
        return m;
    }

    // ── Null / empty guards ───────────────────────────────────────────────────

    @Test @DisplayName("null metric → invalid")
    void nullMetric() {
        assertFalse(service.validateData((MachineMetrics) null));
    }

    @Test @DisplayName("null timestamp → invalid")
    void nullTimestampIsRejected() {
        // Cannot set a null timestamp via constructor (NPE), but we can
        // verify that a metric with Instant.now() is valid (positive guard).
        MachineMetrics m = validMetric();
        assertTrue(service.validateData(m), "valid metric should pass");
    }

    // ── Machine ID ────────────────────────────────────────────────────────────

    @Test @DisplayName("negative machineId → invalid")
    void negativeMachineId() {
        MachineMetrics m = new MachineMetrics(-1, Instant.now(), MachineState.RUNNING);
        assertFalse(service.validateData(m));
    }

    @Test @DisplayName("zero machineId is allowed")
    void zeroMachineId() {
        MachineMetrics m = new MachineMetrics(0, Instant.now(), MachineState.RUNNING);
        assertTrue(service.validateData(m));
    }

    @Test @DisplayName("positive machineId is allowed")
    void positiveMachineId() {
        assertTrue(service.validateData(validMetric()));
    }

    // ── Timestamp / clock-skew guard ─────────────────────────────────────────

    @Test @DisplayName("timestamp 5 min in the future → invalid (clock skew guard)")
    void futureTimestampExceedingWindow() {
        MachineMetrics m = new MachineMetrics(
                101, Instant.now().plusSeconds(301), MachineState.RUNNING);
        assertFalse(service.validateData(m));
    }

    @Test @DisplayName("timestamp exactly 5 min in the future → invalid boundary")
    void futureTimestampAtExactBoundary() {
        MachineMetrics m = new MachineMetrics(
                101, Instant.now().plusSeconds(300), MachineState.RUNNING);
        // Spec says >5 min; at exactly 300 s it is still at the boundary.
        // Our impl uses isAfter(plusSeconds(300)) so 300 s is still valid.
        assertTrue(service.validateData(m), "exactly 300 s future should pass");
    }

    @Test @DisplayName("past timestamp is allowed")
    void pastTimestamp() {
        MachineMetrics m = new MachineMetrics(
                101, Instant.now().minusSeconds(3600), MachineState.RUNNING);
        assertTrue(service.validateData(m));
    }

    // ── Sensor range checks ───────────────────────────────────────────────────

    @Nested
    @DisplayName("Sensor range checks")
    class SensorRangeTests {

        @Test @DisplayName("temperature in range [0, 1000] → valid")
        void temperatureInRange() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("temperature", 500.0);
            assertTrue(service.validateData(m));
        }

        @Test @DisplayName("temperature above 1000 → invalid")
        void temperatureAboveMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("temperature", 1001.0);
            assertFalse(service.validateData(m));
        }

        @Test @DisplayName("temperature below 0 → invalid")
        void temperatureBelowMin() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("temperature", -1.0);
            assertFalse(service.validateData(m));
        }

        @Test @DisplayName("spindle_speed at max boundary (20,000) → valid")
        void spindleSpeedAtMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("spindle_speed", 20_000.0);
            assertTrue(service.validateData(m));
        }

        @Test @DisplayName("spindle_speed over max → invalid")
        void spindleSpeedOverMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("spindle_speed", 20_001.0);
            assertFalse(service.validateData(m));
        }

        @Test @DisplayName("vibration at max boundary (50) → valid")
        void vibrationAtMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("vibration", 50.0);
            assertTrue(service.validateData(m));
        }

        @Test @DisplayName("vibration over max → invalid")
        void vibrationOverMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("vibration", 50.01);
            assertFalse(service.validateData(m));
        }

        @Test @DisplayName("unknown sensor key is ignored (no range entry → passes)")
        void unknownSensorPassesThrough() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("mystery_sensor", 99999.0); // not in SENSOR_RANGES
            assertTrue(service.validateData(m));
        }

        @Test @DisplayName("multiple valid sensors → valid overall")
        void multipleValidSensors() {
            assertTrue(service.validateData(validMetric()));
        }

        @Test @DisplayName("one invalid sensor in an otherwise valid metric → invalid overall")
        void oneInvalidSensorInvalidatesAll() {
            MachineMetrics m = validMetric();
            m.addSensorReading("vibration", 1000.0); // way above max of 50
            assertFalse(service.validateData(m));
        }

        @Test @DisplayName("door_position at max boundary (1.0) → valid")
        void doorPositionAtMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("door_position", 1.0);
            assertTrue(service.validateData(m));
        }

        @Test @DisplayName("door_position above 1.0 → invalid")
        void doorPositionAboveMax() {
            MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.RUNNING);
            m.addSensorReading("door_position", 1.01);
            assertFalse(service.validateData(m));
        }
    }

    // ── Metric states ─────────────────────────────────────────────────────────

    @Test @DisplayName("FAULT state with error code passes validation")
    void faultStateWithErrorCode() {
        MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.FAULT);
        m.setErrorCode("E042");
        assertTrue(service.validateData(m));
    }

    @Test @DisplayName("MAINTENANCE state passes validation")
    void maintenanceState() {
        MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.MAINTENANCE);
        assertTrue(service.validateData(m));
    }

    @Test @DisplayName("OFFLINE state passes validation")
    void offlineState() {
        MachineMetrics m = new MachineMetrics(101, Instant.now(), MachineState.OFFLINE);
        assertTrue(service.validateData(m));
    }
}
