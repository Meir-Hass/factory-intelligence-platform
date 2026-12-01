package com.factoryintel.integration;

import com.factoryintel.fi.system.ConnectionPool;
import org.junit.jupiter.api.*;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for {@link ConnectionPool} resilience.
 *
 * <h2>What is tested</h2>
 * <ol>
 *   <li>Pool initialises with the declared number of slots (all live).</li>
 *   <li>Borrow + release round-trip returns a working connection.</li>
 *   <li>All slots can be borrowed concurrently; timeout fires when pool is exhausted.</li>
 *   <li><b>Stale-connection detection</b> – if a connection is closed externally
 *       and released back, the next {@code borrow()} detects it via
 *       {@code isValid(1)}, reconnects, and returns a new live connection.</li>
 *   <li><b>Cone self-healing</b> – connections released after being externally closed
 *       become cones on the next borrow and are transparently replaced.</li>
 * </ol>
 *
 * <h2>Prerequisites</h2>
 * Requires the Docker Compose stack to be running:
 * <pre>
 *   docker compose up -d
 * </pre>
 * Run with:
 * <pre>
 *   mvn test -Dgroups=integration
 * </pre>
 */
@Tag("integration")
@DisplayName("ConnectionPool resilience (requires PostgreSQL Docker containers)")
class ConnectionPoolResilienceIT {

    /**
     * Tiny pool (3 connections) used only inside this test class.
     * Keeps tests isolated from the singleton master pool.
     */
    private ConnectionPool pool;

    private static final String MASTER_URL =
            "jdbc:postgresql://localhost:5435,localhost:5436/fi_platform"
            + "?targetServerType=primary";
    private static final String USER     = "fi_admin";
    private static final String PASSWORD = "fi_secret";
    private static final int    POOL_SIZE = 3;

    @BeforeEach
    void createPool() {
        // Skip the test gracefully if PostgreSQL is not reachable.
        try {
            pool = new ConnectionPool("TEST", MASTER_URL, USER, PASSWORD, POOL_SIZE);
        } catch (Exception e) {
            pool = null;
        }
    }

    private void assumePoolAvailable() {
        Assumptions.assumeTrue(pool != null,
                "Skipping – PostgreSQL master not reachable at " + MASTER_URL);
    }

    // ── Basic borrow / release ────────────────────────────────────────────────

    @Test @DisplayName("borrow returns a live, usable connection")
    void borrowReturnsBorrowedConnection() throws SQLException {
        assumePoolAvailable();

        try (ConnectionPool.PooledConnection pc = pool.borrow()) {
            Connection conn = pc.get();
            assertNotNull(conn);
            assertTrue(conn.isValid(2), "Borrowed connection should be valid");

            // Run a trivial query to confirm it actually works.
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT 1")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1));
            }
        }
    }

    @Test @DisplayName("borrow + release keeps pool at full capacity")
    void borrowReleaseKeepsPoolFull() throws SQLException {
        assumePoolAvailable();

        // Borrow and immediately release every slot POOL_SIZE times.
        for (int i = 0; i < POOL_SIZE; i++) {
            try (ConnectionPool.PooledConnection pc = pool.borrow()) {
                assertNotNull(pc.get());
            }
        }

        // After releasing all, we should be able to borrow one more time.
        try (ConnectionPool.PooledConnection pc = pool.borrow()) {
            assertTrue(pc.get().isValid(2));
        }
    }

    @Test @DisplayName("pool timeout: borrow with all slots held throws SQLException after 5 s")
    @Timeout(15)   // overall cap so a hang does not block CI
    void borrowTimeoutWhenPoolExhausted() throws Exception {
        assumePoolAvailable();

        // Hold all POOL_SIZE connections open in separate threads.
        ConnectionPool.PooledConnection[] held = new ConnectionPool.PooledConnection[POOL_SIZE];
        for (int i = 0; i < POOL_SIZE; i++) {
            held[i] = pool.borrow();
        }

        try {
            // This must fail with a timeout after ~5 s (pool is full).
            assertThrows(SQLException.class, pool::borrow,
                    "Expected borrow() to throw when pool is exhausted");
        } finally {
            // Always release so the pool is clean for the next test.
            for (ConnectionPool.PooledConnection pc : held) {
                if (pc != null) pc.close();
            }
        }
    }

    // ── Stale connection detection and recovery ───────────────────────────────

    @Test @DisplayName("stale connection detected by isValid() and replaced transparently")
    void staleConnectionDetectedAndReplaced() throws Exception {
        assumePoolAvailable();

        // 1. Borrow a connection and close it externally (simulating a network drop).
        Connection raw;
        try (ConnectionPool.PooledConnection pc = pool.borrow()) {
            raw = pc.get();
            raw.close();  // Force the underlying connection closed BEFORE release.
        }
        // pc.close() now calls pool.release(raw) with an already-closed connection.
        // The release() code puts it back in the pool as Optional.of(closedConn).

        // 2. Borrow again – isValid(1) should detect it is dead and reconnect.
        try (ConnectionPool.PooledConnection pc = pool.borrow()) {
            Connection replacement = pc.get();
            assertNotNull(replacement);
            assertTrue(replacement.isValid(2),
                    "Pool should have replaced the stale connection with a live one");

            // Verify the replacement actually executes queries.
            try (Statement st = replacement.createStatement();
                 ResultSet rs = st.executeQuery("SELECT current_database()")) {
                assertTrue(rs.next());
                assertEquals("fi_platform", rs.getString(1));
            }
        }
    }

    @Test @DisplayName("cone slot self-heals once DB is available")
    void coneSlotSelfHeals() throws Exception {
        assumePoolAvailable();

        // Artificially close a connection, let the pool put it back, then borrow
        // again.  The pool detects it as stale, opens a replacement (self-heal).
        // This replicates the Patroni failover behaviour in miniature.

        Connection[] raws = new Connection[POOL_SIZE];
        ConnectionPool.PooledConnection[] pcs = new ConnectionPool.PooledConnection[POOL_SIZE];

        // Borrow all connections.
        for (int i = 0; i < POOL_SIZE; i++) {
            pcs[i] = pool.borrow();
            raws[i] = pcs[i].get();
        }

        // Close all connections externally.
        for (Connection c : raws) c.close();

        // Release all back to the pool (now all slots are stale).
        for (ConnectionPool.PooledConnection pc : pcs) pc.close();

        // Re-borrow all – each borrow should detect stale and self-heal.
        for (int i = 0; i < POOL_SIZE; i++) {
            try (ConnectionPool.PooledConnection pc = pool.borrow()) {
                assertTrue(pc.get().isValid(2),
                        "Slot " + i + " should self-heal after stale detection");
            }
        }
    }

    // ── Concurrent access ─────────────────────────────────────────────────────

    @Test @DisplayName("concurrent borrows from multiple threads do not deadlock")
    @Timeout(30)
    void concurrentBorrowsDoNotDeadlock() throws Exception {
        assumePoolAvailable();

        int threadCount = POOL_SIZE * 4; // more threads than pool slots
        Thread[] threads = new Thread[threadCount];
        int[] errors = {0};

        for (int i = 0; i < threadCount; i++) {
            threads[i] = new Thread(() -> {
                try (ConnectionPool.PooledConnection pc = pool.borrow()) {
                    // Simulate a brief DB operation.
                    try (Statement st = pc.get().createStatement()) {
                        st.execute("SELECT pg_sleep(0.1)");
                    }
                } catch (Exception e) {
                    // Timeouts are expected for threads that cannot get a slot.
                    // Any non-timeout exception is a real error.
                    if (!e.getMessage().contains("Timed out")) {
                        synchronized (errors) { errors[0]++; }
                    }
                }
            });
        }

        for (Thread t : threads) t.start();
        for (Thread t : threads) t.join();

        assertEquals(0, errors[0],
                "No unexpected exceptions in concurrent borrow/release scenario");
    }
}
