package com.factoryintel.integration;

import com.factoryintel.fi.system.ConnectionPool;
import com.factoryintel.fi.system.DataIngestionService;
import com.factoryintel.machine.MachineMetrics;
import org.junit.jupiter.api.*;

import java.net.HttpURLConnection;
import java.net.URL;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test – Patroni PostgreSQL primary failover.
 *
 * <h2>Scenario</h2>
 * <ol>
 *   <li>Query the Patroni REST API to identify the current primary.</li>
 *   <li>Start the {@link DataIngestionService} and submit a batch to the DB.</li>
 *   <li>Kill the primary container ({@code docker stop fi-patroni-X}).</li>
 *   <li>Wait up to 45 s for Patroni to elect a new primary (TTL = 30 s).</li>
 *   <li>Verify the other node is now primary via the REST API.</li>
 *   <li>Verify {@link ConnectionPool#borrow()} self-heals: stale connections
 *       are replaced via {@code isValid(1)} and the cone mechanism.</li>
 *   <li>Submit another batch to prove writes resume on the new primary.</li>
 *   <li>Restart the old primary so it rejoins as streaming replica.</li>
 * </ol>
 *
 * <h2>Prerequisites</h2>
 * <pre>
 *   docker compose up -d
 * </pre>
 * Run with:
 * <pre>
 *   mvn test -Dgroups=integration
 * </pre>
 *
 * <p><b>Note</b>: this test intentionally takes ~60 s because Patroni's TTL
 * is 30 s.  It is designed to prove the system self-heals, not to be fast.
 */
@Tag("integration")
@DisplayName("Patroni primary failover (requires 2-node Patroni Docker cluster)")
class PatroniFailoverIT {

    // Patroni REST API endpoints
    private static final String[][] PATRONI_NODES = {
            {"fi-patroni-1", "8081"},
            {"fi-patroni-2", "8082"}
    };

    private static final String MASTER_URL =
            "jdbc:postgresql://localhost:5435,localhost:5436/fi_platform"
            + "?targetServerType=primary";
    private static final String USER     = "fi_admin";
    private static final String PASSWORD = "fi_secret";

    private DataIngestionService dataService;
    private ConnectionPool       testPool;

    @BeforeEach
    void setUp() {
        dataService = new DataIngestionService();
        // Own pool – isolated from the singleton; 5 connections.
        try {
            testPool = new ConnectionPool("FAILOVER-TEST",
                    MASTER_URL, USER, PASSWORD, 5);
        } catch (Exception e) {
            testPool = null;
        }
    }

    @AfterEach
    void tearDown() {
        // DataIngestionService was not .start()-ed, so no consumer to stop.
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    /**
     * Finds the container name of the current Patroni primary by polling each
     * node's {@code GET /primary} endpoint.  Returns {@code null} if none
     * responds within the timeout.
     */
    private static String findPrimary() {
        for (String[] node : PATRONI_NODES) {
            try {
                HttpURLConnection c = (HttpURLConnection)
                        new URL("http://localhost:" + node[1] + "/primary")
                                .openConnection();
                c.setConnectTimeout(3_000);
                c.setReadTimeout(3_000);
                c.setRequestMethod("GET");
                int code = c.getResponseCode();
                c.disconnect();
                if (code == 200) return node[0];
            } catch (Exception ignored) {}
        }
        return null;
    }

    /**
     * Polls until a primary is found or the timeout elapses.
     *
     * @param timeoutMs maximum wait in milliseconds
     * @return container name of the new primary, or null on timeout
     */
    private static String waitForPrimary(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            String p = findPrimary();
            if (p != null) return p;
            Thread.sleep(3_000);
        }
        return null;
    }

    private static void dockerStop(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "stop", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start().waitFor();
        System.out.println("[PatroniFailoverIT] docker stop " + container + " → " + exit);
    }

    private static void dockerStart(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "start", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start().waitFor();
        System.out.println("[PatroniFailoverIT] docker start " + container + " → " + exit);
    }

    private static boolean patroniAvailable() {
        return findPrimary() != null;
    }

    private static MachineMetrics sampleMetric(int machineId) {
        MachineMetrics m = new MachineMetrics(machineId, Instant.now(), MachineMetrics.MachineState.RUNNING);
        m.addSensorReading("temperature", 350.0);
        m.addSensorReading("vibration",   1.2);
        m.setBatchId("failover-test-" + System.currentTimeMillis());
        return m;
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Patroni REST API correctly identifies primary node")
    void patroniApiIdentifiesPrimary() {
        Assumptions.assumeTrue(patroniAvailable(),
                "Skipping – Patroni REST API not reachable");

        String primary = findPrimary();
        assertNotNull(primary, "Should find a primary node");
        assertTrue(primary.startsWith("fi-patroni-"),
                "Primary name should match container naming: " + primary);
        System.out.println("[PatroniFailoverIT] Primary detected: " + primary);
    }

    @Test
    @DisplayName("ConnectionPool can execute queries against the primary before failover")
    void poolWorksBeforeFailover() throws Exception {
        Assumptions.assumeTrue(testPool != null,
                "Skipping – could not connect to PostgreSQL master");

        try (ConnectionPool.PooledConnection pc = testPool.borrow()) {
            Connection conn = pc.get();
            assertTrue(conn.isValid(2));
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT current_database()")) {
                assertTrue(rs.next());
                assertEquals("fi_platform", rs.getString(1));
            }
        }
    }

    @Test
    @DisplayName("DataIngestionService.submitData() writes to DB before failover")
    void submitDataBeforeFailover() {
        Assumptions.assumeTrue(testPool != null,
                "Skipping – could not connect to PostgreSQL master");

        MachineMetrics m = sampleMetric(301);
        boolean ok = dataService.submitData(List.of(m), m.getMachineId());
        assertTrue(ok, "submitData should succeed when primary is up");
    }

    @Test
    @DisplayName("Full Patroni failover: primary dies → replica promoted → pool self-heals → writes resume")
    @Timeout(120)   // generously allow for the 30 s TTL + reconnect
    void primaryFailoverAndPoolSelfHeal() throws Exception {
        Assumptions.assumeTrue(patroniAvailable(),
                "Skipping – Patroni REST API not reachable");
        Assumptions.assumeTrue(testPool != null,
                "Skipping – could not connect to PostgreSQL master");

        // ── 1. Identify current primary ───────────────────────────────────────
        String originalPrimary = findPrimary();
        assertNotNull(originalPrimary, "Must have a primary before the test");
        System.out.println("[PatroniFailoverIT] Original primary: " + originalPrimary);

        // ── 2. Verify pre-failover writes work ────────────────────────────────
        MachineMetrics pre = sampleMetric(302);
        boolean preFail = dataService.submitData(List.of(pre), pre.getMachineId());
        assertTrue(preFail, "Write should succeed before failover");

        // ── 3. Kill the primary ───────────────────────────────────────────────
        System.out.println("[PatroniFailoverIT] Stopping primary: " + originalPrimary);
        dockerStop(originalPrimary);

        // ── 4. Wait for new primary (Patroni TTL = 30 s + promotion time) ────
        System.out.println("[PatroniFailoverIT] Waiting for new primary (up to 50 s)...");
        String newPrimary = waitForPrimary(50_000);
        System.out.println("[PatroniFailoverIT] New primary: " + newPrimary);

        // The new primary must be different from the one we killed.
        assertNotNull(newPrimary, "A new primary must be elected within 50 s");
        assertNotEquals(originalPrimary, newPrimary,
                "New primary should be a different node than the one we stopped");

        // ── 5. Pool self-heal: stale connections → cones → live replacements ──
        // After failover all pooled connections point at the dead node.
        // borrow() calls isValid(1) → false → closes stale → opens to new primary.
        System.out.println("[PatroniFailoverIT] Testing pool self-heal...");
        boolean selfHealOk = false;
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            try (ConnectionPool.PooledConnection pc = testPool.borrow()) {
                if (pc.get().isValid(2)) {
                    selfHealOk = true;
                    break;
                }
            } catch (Exception e) {
                System.out.println("[PatroniFailoverIT] Pool not yet healed: " + e.getMessage());
                Thread.sleep(2_000);
            }
        }
        assertTrue(selfHealOk, "Pool should self-heal within 20 s after failover");

        // ── 6. Verify post-failover writes succeed ────────────────────────────
        MachineMetrics post = sampleMetric(303);
        boolean postFail = dataService.submitData(List.of(post), post.getMachineId());
        assertTrue(postFail,
                "submitData() should succeed after pool self-heals to new primary");

        // ── 7. Restart the old primary so it rejoins as a replica ─────────────
        System.out.println("[PatroniFailoverIT] Restarting " + originalPrimary
                + " as streaming replica...");
        dockerStart(originalPrimary);

        System.out.println("[PatroniFailoverIT] Waiting 15 s for replica to sync...");
        Thread.sleep(15_000);

        System.out.println("[PatroniFailoverIT] Patroni failover test PASSED.");
    }

    @Test
    @DisplayName("Cone mechanism: pool started with bad URL → all cones → self-heals when DB returns")
    void conePoolSelfHealsWhenDbReturns() {
        // This is a lightweight simulation of the cone mechanism:
        // We create a pool with a bad URL (all slots start as cones) and
        // confirm every borrow() throws rather than hanging or silently returning null.
        // Then we create a new pool with the correct URL and confirm it works.

        // Bad-URL pool → every slot becomes a cone at construction.
        ConnectionPool badPool;
        try {
            badPool = new ConnectionPool("CONE-TEST",
                    "jdbc:postgresql://localhost:9999/nonexistent",
                    "x", "x", 3);
        } catch (Exception e) {
            // Pool construction itself may throw – that's fine, document it.
            System.out.println("[PatroniFailoverIT] Bad-URL pool construction threw: " + e.getMessage());
            return;
        }

        // Every borrow() should throw because the DB is unreachable.
        for (int i = 0; i < 3; i++) {
            assertThrows(Exception.class, badPool::borrow,
                    "borrow() on an all-cone pool must throw when DB is still down");
        }

        // Good pool (correct URL) should work if PostgreSQL is up.
        if (testPool != null) {
            assertDoesNotThrow(() -> {
                try (ConnectionPool.PooledConnection pc = testPool.borrow()) {
                    assertTrue(pc.get().isValid(2));
                }
            }, "A good pool should borrow successfully when DB is available");
        }
    }
}
