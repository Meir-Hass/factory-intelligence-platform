package com.factoryintel.fi.system;

import com.factoryintel.edgeNode.edgeNode;
import com.factoryintel.machine.MachineMetrics;
import com.factoryintel.usermanagement.User;
import com.factoryintel.usermanagement.UserDatabaseManagement;

import java.util.*;
import java.util.logging.Logger;

/**
 * Dashboard API – the interface between the web front-end and the cloud backend.
 *
 * <p>Every public method enforces <em>role-based access control</em>.  The
 * caller must first open a session with {@link #authenticate(String, String)};
 * the returned {@code userId} (session token) is then passed to every
 * subsequent request.  An {@link UnauthorizedException} is thrown if the
 * token is unknown, the account is inactive, or the user lacks the required
 * permission.
 *
 * <h2>Normal interaction flow</h2>
 * <ol>
 *   <li>User logs in: {@code User u = api.authenticate("manager", "pwd")}.</li>
 *   <li>API validates credentials via {@link UserDatabaseManagement}.</li>
 *   <li>Subsequent calls use {@code u.getUserId()} as the session token.</li>
 *   <li>The API queries the PostgreSQL slave through {@link DataIngestionService}
 *       and the {@link AnalyticsEngine} for fresh data and predictions.</li>
 * </ol>
 *
 * <h2>Role–permission matrix</h2>
 * <pre>
 *   ADMIN / PRODUCTION_MANAGER  – all permissions
 *   SUPERVISOR                  – machines:*, capacity:*
 *   MAINTENANCE                 – machines:view, maintenance:log/view
 *   OPERATOR                    – machines:view only
 * </pre>
 *
 * <h2>Offline machine handling</h2>
 * When a machine is offline (no recent data in DB), methods that return data
 * serve the last available snapshot.  The connectivity status can be queried
 * separately via {@link #getMachineConnectivityStatus(String, int)}, which
 * delegates to the {@link AnalyticsEngine}'s data-driven health monitor.
 */
public class DashboardAPI {

    private static final Logger LOG =
            Logger.getLogger(DashboardAPI.class.getName());

    // ── Dependencies ──────────────────────────────────────────────────────────
    private final DataIngestionService   dataService;
    private final AnalyticsEngine        analyticsEngine;
    private final UserDatabaseManagement userDb;

    // ── Active sessions: userId → User ────────────────────────────────────────
    private final Map<String, User> activeSessions =
            Collections.synchronizedMap(new HashMap<>());

    // ────────────────────────────────────────────────────────────────────────
    // Constructors
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Full constructor – used in production.
     *
     * @param dataService     source of time-series machine data (PostgreSQL slave)
     * @param analyticsEngine source of analytics results and health status
     * @param userDb          user authentication and authorisation store
     */
    public DashboardAPI(DataIngestionService   dataService,
                        AnalyticsEngine        analyticsEngine,
                        UserDatabaseManagement userDb) {
        this.dataService     = Objects.requireNonNull(dataService);
        this.analyticsEngine = Objects.requireNonNull(analyticsEngine);
        this.userDb          = Objects.requireNonNull(userDb);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Authentication
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Authenticates a user and opens a session.
     *
     * @param username login username
     * @param password raw password
     * @return the authenticated {@link User} (use {@link User#getUserId()} as
     *         the session token for subsequent calls)
     * @throws UnauthorizedException if credentials are invalid or account inactive
     */
    public User authenticate(String username, String password) {
        User user = userDb.authenticate(username, password);
        if (user == null) {
            throw new UnauthorizedException(
                    "Authentication failed for user '" + username + "'.");
        }
        activeSessions.put(user.getUserId(), user);
        LOG.info("[DashboardAPI] Session opened for '" + username
                + "' (role=" + user.getRole() + ").");
        return user;
    }

    /**
     * Closes the session for the given user.
     *
     * @param userId session token to invalidate
     */
    public void logout(String userId) {
        User removed = activeSessions.remove(userId);
        if (removed != null) {
            LOG.info("[DashboardAPI] Session closed for '"
                    + removed.getUsername() + "'.");
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Machine Data
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns all stored metrics for a machine (oldest first).
     * Reads from the PostgreSQL slave via {@link DataIngestionService}.
     *
     * <p>Requires permission {@code "machines:view"}.
     *
     * @param userId    session token
     * @param machineId machine to query
     * @return time-ordered list of metrics
     */
    public List<MachineMetrics> getDataByMachineId(String userId, int machineId) {
        requirePermission(userId, "machines:view");
        return dataService.getMetrics(machineId);
    }

    /**
     * Returns all stored metrics for all known machines.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public Map<Integer, List<MachineMetrics>> getAllMachinesData(String userId) {
        requirePermission(userId, "machines:view");
        Map<Integer, List<MachineMetrics>> all = new HashMap<>();
        for (int id : dataService.getKnownMachineIds()) {
            all.put(id, dataService.getMetrics(id));
        }
        return Collections.unmodifiableMap(all);
    }

    /**
     * Returns the most recent snapshot for a machine.
     *
     * <p>Requires permission {@code "machines:view"}.
     *
     * @param userId    session token
     * @param machineId machine to query
     * @return latest {@link MachineMetrics}, or {@code null} if no data yet
     */
    public MachineMetrics getLatestData(String userId, int machineId) {
        requirePermission(userId, "machines:view");
        return dataService.getLatestMetric(machineId);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Machine Status
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns the current operational state of a machine.
     * Returns {@code OFFLINE} when no data is available.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public MachineMetrics.MachineState getMachineState(String userId, int machineId) {
        requirePermission(userId, "machines:view");
        MachineMetrics latest = dataService.getLatestMetric(machineId);
        return latest != null ? latest.getState() : MachineMetrics.MachineState.OFFLINE;
    }

    /**
     * Returns the cloud-connectivity status for a machine's edge node.
     *
     * <p>Status is derived from the Analytics Engine's data-driven health
     * monitor (no heartbeats):
     * <ul>
     *   <li>No data received within the stale threshold → {@code OFFLINE}</li>
     *   <li>Recent data received → {@code ONLINE}</li>
     * </ul>
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public edgeNode.ConnectionStatus getMachineConnectivityStatus(
            String userId, int machineId) {
        requirePermission(userId, "machines:view");
        return analyticsEngine.isMachineOffline(machineId)
                ? edgeNode.ConnectionStatus.OFFLINE
                : edgeNode.ConnectionStatus.ONLINE;
    }

    /**
     * Returns a summary map: machineId → most recent snapshot.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public Map<Integer, MachineMetrics> getAllMachineStatuses(String userId) {
        requirePermission(userId, "machines:view");
        Map<Integer, MachineMetrics> result = new HashMap<>();
        for (int id : dataService.getKnownMachineIds()) {
            MachineMetrics latest = dataService.getLatestMetric(id);
            if (latest != null) result.put(id, latest);
        }
        return Collections.unmodifiableMap(result);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Maintenance Logs
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Appends a maintenance note to a machine's log in PostgreSQL.
     *
     * <p>Requires permission {@code "maintenance:log"}.
     *
     * @param userId    session token
     * @param machineId target machine
     * @param logEntry  free-text note (e.g. "Replaced spindle bearing")
     * @return {@code true} if inserted successfully
     */
    public boolean addLogToMachine(String userId, int machineId, String logEntry) {
        requirePermission(userId, "maintenance:log");
        // Record the author alongside the log entry
        boolean ok = dataService.addMaintenanceLog(machineId, logEntry, userId);
        if (ok) LOG.info("[DashboardAPI] Log added to machine " + machineId
                + " by user " + userId);
        return ok;
    }

    /**
     * Returns all maintenance log entries for a machine (oldest first).
     *
     * <p>Requires permission {@code "maintenance:view"}.
     */
    public List<String> getMachineLogs(String userId, int machineId) {
        requirePermission(userId, "maintenance:view");
        return dataService.getMaintenanceLogs(machineId);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Statistics
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns the total number of machines that have ever sent data.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public int getTotalMachineCount(String userId) {
        requirePermission(userId, "machines:view");
        return dataService.getKnownMachineIds().size();
    }

    /**
     * Returns the count of machines currently in the given state.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public int getMachineCountByState(String userId,
                                      MachineMetrics.MachineState state) {
        requirePermission(userId, "machines:view");
        int count = 0;
        for (int id : dataService.getKnownMachineIds()) {
            MachineMetrics m = dataService.getLatestMetric(id);
            if (m != null && m.getState() == state) count++;
        }
        return count;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Analytics
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Returns the Analytics Engine's maintenance prediction for a machine.
     *
     * <p>Requires permission {@code "maintenance:view"}.
     */
    public AnalyticsEngine.MaintenancePrediction getMaintenancePrediction(
            String userId, int machineId) {
        requirePermission(userId, "maintenance:view");
        return analyticsEngine.predictMaintenance(machineId);
    }

    /**
     * Returns cached anomalies from the last analytics pass for a machine.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public List<AnalyticsEngine.Anomaly> getAnomalies(
            String userId, int machineId) {
        requirePermission(userId, "machines:view");
        return analyticsEngine.getCachedAnomalies(machineId);
    }

    /**
     * Returns capacity metrics for a machine.
     *
     * <p>Requires permission {@code "capacity:view"}.
     */
    public AnalyticsEngine.CapacityMetrics getCapacityMetrics(
            String userId, int machineId) {
        requirePermission(userId, "capacity:view");
        return analyticsEngine.calculateCapacity(machineId);
    }

    /**
     * Returns quality-drift information for a specific process parameter.
     *
     * <p>Requires permission {@code "capacity:view"}.
     */
    public AnalyticsEngine.QualityDrift getQualityDrift(
            String userId, int machineId, String parameter) {
        requirePermission(userId, "capacity:view");
        return analyticsEngine.detectQualityDrift(machineId, parameter);
    }

    /**
     * Returns recent system-health alerts raised by the Analytics Engine.
     *
     * <p>Requires permission {@code "config:view"}.
     * Includes both per-machine offline alerts and global ingestion alerts.
     */
    public List<String> getSystemAlerts(String userId) {
        requirePermission(userId, "config:view");
        return analyticsEngine.getAlerts();
    }

    /**
     * Returns the set of machine IDs currently considered offline by the
     * Analytics Engine's data-driven health monitor.
     *
     * <p>Requires permission {@code "machines:view"}.
     */
    public Set<Integer> getOfflineMachines(String userId) {
        requirePermission(userId, "machines:view");
        return analyticsEngine.getOfflineMachines();
    }

    /**
     * Returns {@code true} if the Analytics Engine has flagged the Data
     * Ingestion Service as potentially down (no global data for the configured
     * global stale threshold).
     *
     * <p>Requires permission {@code "config:view"}.
     */
    public boolean isIngestionServiceDown(String userId) {
        requirePermission(userId, "config:view");
        return analyticsEngine.isIngestionServiceDown();
    }

    // ────────────────────────────────────────────────────────────────────────
    // Internal helpers
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Resolves the session token to a {@link User} and checks the required
     * permission, throwing {@link UnauthorizedException} on any failure.
     *
     * @param userId     session token
     * @param permission permission string to check
     */
    private void requirePermission(String userId, String permission) {
        User user = activeSessions.get(userId);
        if (user == null) {
            throw new UnauthorizedException(
                    "No active session for userId '" + userId + "'.");
        }
        if (!user.isActive()) {
            activeSessions.remove(userId);
            throw new UnauthorizedException(
                    "Account '" + user.getUsername() + "' is inactive.");
        }
        if (!user.hasPermission(permission)) {
            throw new UnauthorizedException(
                    "User '" + user.getUsername() + "' (role=" + user.getRole()
                            + ") lacks permission '" + permission + "'.");
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Exception
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Thrown when a Dashboard API call fails authentication or authorisation.
     */
    public static class UnauthorizedException extends RuntimeException {
        public UnauthorizedException(String message) { super(message); }
    }
}
