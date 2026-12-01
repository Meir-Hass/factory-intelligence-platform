package com.factoryintel.fi.system;

import com.factoryintel.AppConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Minimal blocking JDBC connection pool.
 *
 * <p>Maintains a fixed-size pool of pre-opened {@link Connection} objects for
 * either the PostgreSQL master or slave.  Callers borrow a connection with
 * {@link #borrow()}, use it, then return it via {@link #release(Connection)}.
 *
 * <p>A try-with-resources helper is provided via {@link PooledConnection} to
 * ensure connections are always returned:
 * <pre>{@code
 *   try (ConnectionPool.PooledConnection pc = pool.borrow()) {
 *       Connection conn = pc.get();
 *       // ... execute queries ...
 *   }
 * }</pre>
 *
 * <h2>Slot model</h2>
 * The internal queue holds {@code Optional<Connection>} rather than bare
 * {@code Connection} objects.  This keeps the pool at exactly {@code maxSize}
 * slots regardless of failures:
 * <ul>
 *   <li>{@code Optional.of(conn)} – a live, usable connection.</li>
 *   <li>{@code Optional.empty()}  – a <em>cone</em>: a reserved slot whose
 *       connection was lost (stale and unreplaceable while the DB was down).
 *       The slot is never discarded; on the next {@link #borrow()} attempt the
 *       code tries {@link #openConnection()} again.  If the DB is back up the
 *       cone becomes a live connection; if still down the cone is put back and
 *       the caller gets a {@link SQLException}.</li>
 * </ul>
 *
 * <h2>Patroni failover behaviour</h2>
 * When the PostgreSQL primary dies all pooled connections go stale.
 * {@link #borrow()} detects each stale connection, closes it, and attempts to
 * open a replacement.  While the primary is unavailable {@code openConnection()}
 * throws – but instead of losing the slot the code puts an
 * {@code Optional.empty()} cone back, preserving pool capacity.  Once Patroni
 * promotes the replica the next {@code openConnection()} succeeds, the cone is
 * replaced by a live connection, and the pool self-heals without any restart.
 *
 * <h2>Design notes</h2>
 * <ul>
 *   <li>Fixed pool size – no dynamic growth.</li>
 *   <li>Not appropriate for high-concurrency workloads in production;
 *       use HikariCP or c3p0 there.</li>
 * </ul>
 */
public class ConnectionPool {

    private static final Logger LOG =
            Logger.getLogger(ConnectionPool.class.getName());

    /** JDBC URL this pool connects to. */
    private final String url;
    private final String user;
    private final String password;
    private final int    maxSize;

    /**
     * Queue of available slots.
     * Each slot is either a live connection ({@code Optional.of(conn)}) or a
     * cone awaiting reconnection ({@code Optional.empty()}).
     * Capacity is always exactly {@code maxSize}.
     */
    private final BlockingQueue<Optional<Connection>> available;

    /** Label used in log messages (e.g. "MASTER" or "SLAVE"). */
    private final String label;

    // Singletons for master and slave pools
    private static volatile ConnectionPool masterPool;
    private static volatile ConnectionPool slavePool;

    // ────────────────────────────────────────────────────────────────────────
    // Factory methods
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns (creating on first call) the master connection pool.
     * Thread-safe via double-checked locking.
     *
     * @return master pool
     */
    public static ConnectionPool master() {
        if (masterPool == null) {
            synchronized (ConnectionPool.class) {
                if (masterPool == null) {
                    AppConfig cfg = AppConfig.get();
                    masterPool = new ConnectionPool(
                            "MASTER",
                            cfg.dbMasterUrl(),
                            cfg.dbUser(),
                            cfg.dbPassword(),
                            cfg.dbPoolMaxConnections());
                }
            }
        }
        return masterPool;
    }

    /**
     * Returns (creating on first call) the slave connection pool.
     * Falls back to master if the slave URL is unavailable.
     *
     * @return slave pool (or master pool if slave unreachable)
     */
    public static ConnectionPool slave() {
        if (slavePool == null) {
            synchronized (ConnectionPool.class) {
                if (slavePool == null) {
                    AppConfig cfg = AppConfig.get();
                    try {
                        slavePool = new ConnectionPool(
                                "SLAVE",
                                cfg.dbSlaveUrl(),
                                cfg.dbUser(),
                                cfg.dbPassword(),
                                cfg.dbPoolMaxConnections());
                    } catch (Exception e) {
                        LOG.warning("[ConnectionPool] Slave unavailable, "
                                + "falling back to master: " + e.getMessage());
                        slavePool = master();
                    }
                }
            }
        }
        return slavePool;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Constructor
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Opens {@code maxSize} connections eagerly.
     * If a connection cannot be opened at startup a cone ({@code Optional.empty()})
     * is placed in the slot so pool capacity is always exactly {@code maxSize}.
     *
     * @param label    human-readable pool label
     * @param url      JDBC URL
     * @param user     database user
     * @param password database password
     * @param maxSize  pool size
     */
    public ConnectionPool(String label, String url,
                          String user, String password, int maxSize) {
        this.label    = label;
        this.url      = url;
        this.user     = user;
        this.password = password;
        this.maxSize  = maxSize;
        this.available = new ArrayBlockingQueue<>(maxSize);

        LOG.info("[ConnectionPool-" + label + "] Initialising " + maxSize
                + " connections to " + url);
        for (int i = 0; i < maxSize; i++) {
            try {
                available.add(Optional.of(openConnection()));
            } catch (SQLException e) {
                LOG.log(Level.SEVERE,
                        "[ConnectionPool-" + label + "] Failed to open connection "
                                + (i + 1) + " - slot reserved as cone.", e);
                available.add(Optional.empty());   // preserve the slot
            }
        }
        long live = available.stream().filter(Optional::isPresent).count();
        LOG.info("[ConnectionPool-" + label + "] Pool ready with "
                + live + "/" + maxSize + " connections.");
    }

    // ────────────────────────────────────────────────────────────────────────
    // Public API
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Borrows a connection from the pool, waiting up to 5 seconds if all slots
     * are currently in use.
     *
     * <h3>Slot handling</h3>
     * <ul>
     *   <li>Live slot – validated with {@link Connection#isValid(int)}.
     *       If stale, closed and replaced.  If replacement fails, a cone is
     *       put back so the slot is not lost.</li>
     *   <li>Cone slot – {@link #openConnection()} attempted immediately.
     *       On success the cone becomes a live connection.  On failure the
     *       cone is returned to the queue and a {@link SQLException} is
     *       thrown; the caller can retry later.</li>
     * </ul>
     *
     * @return a {@link PooledConnection} wrapping the borrowed connection
     * @throws SQLException if no slot becomes available within 5 seconds,
     *                      or the DB is still unreachable
     */
    public PooledConnection borrow() throws SQLException {
        try {
            Optional<Connection> slot = available.poll(5, TimeUnit.SECONDS);
            if (slot == null) {
                throw new SQLException(
                        "[ConnectionPool-" + label + "] Timed out waiting for a "
                                + "connection after 5 seconds.");
            }

            Connection conn;

            if (slot.isEmpty()) {
                // ── Cone: try to restore this slot ────────────────────────
                LOG.info("[ConnectionPool-" + label
                        + "] Cone slot found - attempting reconnect...");
                try {
                    conn = openConnection();
                    LOG.info("[ConnectionPool-" + label
                            + "] Cone slot restored to live connection.");
                } catch (SQLException e) {
                    // DB still down – put the cone back, preserve the slot
                    available.offer(Optional.empty());
                    LOG.warning("[ConnectionPool-" + label
                            + "] Reconnect failed, cone preserved: "
                            + e.getMessage());
                    throw e;
                }

            } else {
                // ── Live connection: validate before handing to caller ────
                conn = slot.get();
                if (!conn.isValid(1)) {
                    LOG.warning("[ConnectionPool-" + label
                            + "] Stale connection detected - replacing.");
                    try { conn.close(); } catch (SQLException ignored) {}
                    try {
                        conn = openConnection();
                    } catch (SQLException e) {
                        // Primary still down – preserve the slot as a cone
                        available.offer(Optional.empty());
                        LOG.warning("[ConnectionPool-" + label
                                + "] Replacement failed, slot preserved as cone: "
                                + e.getMessage());
                        throw e;
                    }
                }
            }

            return new PooledConnection(conn, this);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while waiting for a connection.");
        }
    }

    /**
     * Returns a connection to the pool.
     * If the pool is already full (shouldn't happen in normal use) the
     * connection is closed rather than leaked.
     *
     * @param conn connection to return
     */
    public void release(Connection conn) {
        if (conn == null) return;
        try {
            if (!conn.isClosed()) {
                if (!available.offer(Optional.of(conn))) {
                    // Pool is full – connection came from a temporary burst
                    conn.close();
                }
            } else {
                // Connection was closed externally (e.g. network drop during Patroni
                // failover, or explicit close in a test).  Return the slot as a cone
                // so pool capacity is never reduced – the next borrow() will attempt
                // to reopen it automatically.
                LOG.warning("[ConnectionPool-" + label
                        + "] Released connection was already closed - preserving slot as cone.");
                available.offer(Optional.empty());
            }
        } catch (SQLException e) {
            // isClosed() itself threw – treat as broken, put cone back.
            LOG.warning("[ConnectionPool-" + label
                    + "] Error returning connection (slot preserved as cone): " + e.getMessage());
            available.offer(Optional.empty());
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Helpers
    // ────────────────────────────────────────────────────────────────────────

    private Connection openConnection() throws SQLException {
        Connection conn = DriverManager.getConnection(url, user, password);
        conn.setAutoCommit(true);
        return conn;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Inner class
    // ────────────────────────────────────────────────────────────────────────

    /**
     * AutoCloseable wrapper that returns the connection to its pool on close.
     * Intended for use in try-with-resources blocks.
     */
    public static class PooledConnection implements AutoCloseable {

        private final Connection     conn;
        private final ConnectionPool pool;

        PooledConnection(Connection conn, ConnectionPool pool) {
            this.conn = conn;
            this.pool = pool;
        }

        /** @return the underlying JDBC {@link Connection} */
        public Connection get() { return conn; }

        /** Returns the connection to the pool. */
        @Override
        public void close() {
            pool.release(conn);
        }
    }
}
