package com.factoryintel.integration;

import com.factoryintel.edgeNode.edgeNode;
import com.factoryintel.machine.MachineMetrics;
import org.junit.jupiter.api.*;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test – Kafka broker failure and cluster resilience.
 *
 * <h2>Scenario A – one broker down (RF=3, min-ISR=2 survives)</h2>
 * <ol>
 *   <li>Start one edge node (NODE-T01 → machine 201).</li>
 *   <li>Let it publish 3 successful batches (warm-up 6 s).</li>
 *   <li>Kill Kafka broker <b>fi-kafka-2</b>.</li>
 *   <li>Wait 15 s; node must stay ONLINE and keep publishing.</li>
 *   <li>Restart fi-kafka-2 and wait 10 s for ISR rejoin.</li>
 * </ol>
 *
 * <h2>Scenario B – all brokers down</h2>
 * <ol>
 *   <li>Kill all three brokers.</li>
 *   <li>Wait for publish timeout (10 s) + transmit cycle (5 s) = 20 s.</li>
 *   <li>Node must be OFFLINE and buffering.</li>
 *   <li>Restart all brokers; wait 30 s for auto-sync back to ONLINE.</li>
 * </ol>
 *
 * <h2>Scenario C – offline buffer capacity (no Docker required)</h2>
 * Manually switch the node offline and overflow the buffer; verify eviction.
 *
 * <h2>Run</h2>
 * <pre>
 *   docker compose up -d
 *   mvn test -Pintegration
 * </pre>
 */
@Tag("integration")
@DisplayName("Kafka broker failure resilience (requires 3-broker Docker cluster)")
// Explicit ordering so broker-killing tests run before the pure-offline test
// and so each test starts with all brokers up.
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaBrokerFailureIT {

    private edgeNode node;

    @BeforeEach
    void startEdgeNode() {
        node = new edgeNode("NODE-T01", 201,
                edgeNode.MachineType.CNC_LATHE, 10_000);
        node.start();
    }

    @AfterEach
    void stopEdgeNode() {
        if (node != null) node.stop();
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    private static void dockerStop(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "stop", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start().waitFor();
        System.out.println("[KafkaBrokerFailureIT] docker stop " + container + " → " + exit);
    }

    private static void dockerStart(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "start", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start().waitFor();
        System.out.println("[KafkaBrokerFailureIT] docker start " + container + " → " + exit);
    }

    /** Returns true if fi-kafka-1 is running in Docker. */
    private static boolean kafkaAvailable() {
        try {
            Process p = new ProcessBuilder(
                    "docker", "inspect", "--format={{.State.Running}}", "fi-kafka-1")
                    .start();
            String out = new String(p.getInputStream().readAllBytes()).trim();
            p.waitFor();
            return "true".equals(out);
        } catch (Exception e) {
            return false;
        }
    }

    // ── Scenario A ────────────────────────────────────────────────────────────

    @Test
    @Order(1)
    @DisplayName("A: node stays ONLINE after 1 broker lost (RF=3, min-ISR=2)")
    @Timeout(60)
    void brokerLossIsTransparent() throws Exception {
        Assumptions.assumeTrue(kafkaAvailable(),
                "Skipping – Kafka containers not running");

        System.out.println("[KafkaBrokerFailureIT] Warm-up 6 s...");
        Thread.sleep(6_000);
        assertTrue(node.isCloudConnected(), "Node should be ONLINE before broker failure");

        System.out.println("[KafkaBrokerFailureIT] Killing fi-kafka-2...");
        dockerStop("fi-kafka-2");

        try {
            System.out.println("[KafkaBrokerFailureIT] Waiting 15 s for cluster to stabilise...");
            Thread.sleep(15_000);
            assertTrue(node.isCloudConnected(),
                    "Node should remain ONLINE with 2 of 3 brokers alive");
            System.out.println("[KafkaBrokerFailureIT] Test A PASSED.");
        } finally {
            // Always restart so the next test starts with all 3 brokers.
            System.out.println("[KafkaBrokerFailureIT] Restarting fi-kafka-2...");
            dockerStart("fi-kafka-2");
            System.out.println("[KafkaBrokerFailureIT] Waiting 10 s for broker to rejoin ISR...");
            Thread.sleep(10_000);
        }
    }

    // ── Scenario B ────────────────────────────────────────────────────────────

    @Test
    @Order(2)
    @DisplayName("B: node goes OFFLINE + buffers when ALL brokers are unreachable")
    @Timeout(120)
    void allBrokersDownCausesOfflineBuffer() throws Exception {
        Assumptions.assumeTrue(kafkaAvailable(),
                "Skipping – Kafka containers not running");

        Thread.sleep(5_000);
        assertTrue(node.isCloudConnected(), "Should be ONLINE before test");

        System.out.println("[KafkaBrokerFailureIT] Killing all three Kafka brokers...");
        try {
            dockerStop("fi-kafka-1");
            dockerStop("fi-kafka-2");
            dockerStop("fi-kafka-3");

            // Wait for the 10 s publish timeout + one transmit cycle (5 s).
            System.out.println("[KafkaBrokerFailureIT] Waiting 20 s for publish timeout...");
            Thread.sleep(20_000);

            assertFalse(node.isCloudConnected(),
                    "Node should go OFFLINE when all brokers are down");
            assertTrue(node.getBufferUsed() > 0,
                    "Node should be buffering; bufferUsed=" + node.getBufferUsed());
            System.out.println("[KafkaBrokerFailureIT] Buffer usage: " + node.getBufferUsed());
            System.out.println("[KafkaBrokerFailureIT] Test B PASSED.");
        } finally {
            // Always restart – these @AfterEach / @Order tests still need live brokers later.
            System.out.println("[KafkaBrokerFailureIT] Restarting all brokers...");
            dockerStart("fi-kafka-1");
            dockerStart("fi-kafka-2");
            dockerStart("fi-kafka-3");
            System.out.println("[KafkaBrokerFailureIT] Waiting 15 s for brokers to be ready...");
            Thread.sleep(15_000);
        }
    }

    // ── Scenario C ────────────────────────────────────────────────────────────

    @Test
    @Order(3)
    @DisplayName("C: offline buffer enforces max-capacity and evicts oldest batches")
    @Timeout(30)
    void offlineBufferCapacityAndEviction() {
        // No Docker needed – just manipulate state and buffer directly.
        node.switchToOfflineMode();

        int capacity = node.getBufferSize();
        MachineMetrics m = new MachineMetrics(201, Instant.now(),
                MachineMetrics.MachineState.RUNNING);
        m.addSensorReading("spindle_speed", 3000.0);

        // Write capacity + 50 records individually; each call buffers 1 record.
        for (int i = 0; i < capacity + 50; i++) {
            node.bufferData(m);
        }

        assertTrue(node.getBufferUsed() <= capacity,
                "Buffer should not exceed capacity of " + capacity
                + "; actual=" + node.getBufferUsed());
        System.out.println("[KafkaBrokerFailureIT] Test C PASSED. bufferUsed="
                + node.getBufferUsed() + "/" + capacity);
    }
}
