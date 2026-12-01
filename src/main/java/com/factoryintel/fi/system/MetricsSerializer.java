package com.factoryintel.fi.system;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.factoryintel.machine.MachineMetrics;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * JSON serialisation / deserialisation helper for {@link MachineMetrics}.
 *
 * <p>Used by the edge node to serialise batches before publishing to Kafka, and
 * by the {@link DataIngestionService} to deserialise consumed messages.
 *
 * <h2>Wire format (one element of the JSON array)</h2>
 * <pre>
 * {
 *   "machineId"      : 101,
 *   "batchId"        : "NODE-001-batch-7",
 *   "timestamp"      : "2026-04-14T12:00:00.123Z",
 *   "state"          : "RUNNING",
 *   "errorCode"      : null,
 *   "cycleCount"     : 4201,
 *   "sensorReadings" : { "temperature": 385.5, "spindle_speed": 3020.1 }
 * }
 * </pre>
 */
public class MetricsSerializer {

    private static final ObjectMapper MAPPER = buildMapper();

    private static ObjectMapper buildMapper() {
        ObjectMapper m = new ObjectMapper();
        m.registerModule(new JavaTimeModule());
        m.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return m;
    }

    // Private constructor – static utility class
    private MetricsSerializer() {}

    // ────────────────────────────────────────────────────────────────────────
    // Serialisation
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Serialises a list of {@link MachineMetrics} to a compact JSON string.
     *
     * @param batch non-null, non-empty list of metrics
     * @return JSON array string
     * @throws JsonProcessingException if serialisation fails
     */
    public static String toJson(List<MachineMetrics> batch)
            throws JsonProcessingException {
        var array = MAPPER.createArrayNode();
        for (MachineMetrics m : batch) {
            array.add(toNode(m));
        }
        return MAPPER.writeValueAsString(array);
    }

    /**
     * Serialises a single {@link MachineMetrics} to a JSON object node.
     *
     * @param m metric to serialise
     * @return JSON object node
     */
    public static ObjectNode toNode(MachineMetrics m) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("machineId",   m.getMachineId());
        node.put("batchId",     m.getBatchId() != null ? m.getBatchId() : "");
        node.put("timestamp",   m.getTimestamp().toString());
        node.put("state",       m.getState().name());
        node.put("errorCode",   m.getErrorCode());
        node.put("cycleCount",  m.getCycleCount());

        // Sensor readings as a nested JSON object
        ObjectNode sensors = MAPPER.createObjectNode();
        m.getAllSensorReadings().forEach(sensors::put);
        node.set("sensorReadings", sensors);

        return node;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Deserialisation
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Deserialises a JSON array string back into a list of {@link MachineMetrics}.
     *
     * @param json JSON array produced by {@link #toJson(List)}
     * @return list of metrics (preserves original order)
     * @throws IOException if the JSON is malformed
     */
    public static List<MachineMetrics> fromJson(String json) throws IOException {
        var root  = MAPPER.readTree(json);
        var list  = new ArrayList<MachineMetrics>(root.size());

        for (var node : root) {
            int    machineId  = node.get("machineId").asInt();
            String batchId    = node.get("batchId").asText("");
            Instant timestamp = Instant.parse(node.get("timestamp").asText());
            MachineMetrics.MachineState state =
                    MachineMetrics.MachineState.valueOf(
                            node.get("state").asText("OFFLINE"));
            String errorCode  = node.has("errorCode") && !node.get("errorCode").isNull()
                    ? node.get("errorCode").asText() : null;
            int cycleCount    = node.get("cycleCount").asInt(0);

            MachineMetrics m = new MachineMetrics(machineId, timestamp, state);
            m.setBatchId(batchId);
            m.setErrorCode(errorCode);
            m.setCycleCount(cycleCount);

            // Restore sensor readings
            var sensorsNode = node.get("sensorReadings");
            if (sensorsNode != null && sensorsNode.isObject()) {
                sensorsNode.fields().forEachRemaining(e ->
                        m.addSensorReading(e.getKey(), e.getValue().asDouble()));
            }
            list.add(m);
        }
        return list;
    }

    /**
     * Converts a {@link Map} of sensor readings to a compact JSON string.
     * Used when writing sensor_readings into the PostgreSQL JSONB column.
     *
     * @param readings sensor readings map
     * @return JSON object string
     * @throws JsonProcessingException if serialisation fails
     */
    public static String sensorsToJson(Map<String, Double> readings)
            throws JsonProcessingException {
        return MAPPER.writeValueAsString(readings);
    }
}
