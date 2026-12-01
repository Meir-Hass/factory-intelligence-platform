package com.factoryintel;

import com.factoryintel.edgeNode.edgeNode;
import com.factoryintel.fi.system.AnalyticsEngine;
import com.factoryintel.fi.system.DataIngestionService;
import com.factoryintel.fi.system.DashboardAPI;
import com.factoryintel.machine.MachineMetrics;
import com.factoryintel.usermanagement.User;
import com.factoryintel.usermanagement.UserDatabaseManagement;

import java.util.List;
import java.util.Map;
import java.util.logging.*;

/**
 * Client/dashboard process entry point.
 *
 * <p>Runs as a standalone JVM, started by the coordinator {@link Main} via
 * {@link ProcessBuilder} after the edge-node and server processes are already
 * running and data is flowing.
 *
 * <h2>What this process does</h2>
 * <ol>
 *   <li>Creates a <em>query-only</em> {@link DataIngestionService} – constructor
 *       only; {@code .start()} is never called, so no Kafka consumer is opened.
 *       All public read methods ({@code getMetrics}, {@code getLatestMetric}, …)
 *       work purely via JDBC and are fully usable without the consumer thread.</li>
 *   <li>Creates its own {@link AnalyticsEngine} backed by the same PostgreSQL
 *       slave; starts it immediately so the first analysis pass runs in the
 *       background while the initial data-collection wait elapses.</li>
 *   <li>Seeds an in-memory {@link UserDatabaseManagement} with demo users.</li>
 *   <li>After a short wait (to let the server ingest data), exercises the full
 *       {@link DashboardAPI}: machine statuses, maintenance logs, RBAC denial,
 *       analytics results, and system-health alerts.</li>
 *   <li>Shuts down its analytics engine and exits automatically – no stdin
 *       command needed.</li>
 * </ol>
 */
public class DashboardMain {

    public static void main(String[] args) throws InterruptedException {
        configureLogging();
        banner("Dashboard / Client Process");

        // ══════════════════════════════════════════════════════════════════════
        // 1. Wire up dependencies
        // ══════════════════════════════════════════════════════════════════════

        // Query-only data service – do NOT call .start(); no Kafka consumer needed.
        DataIngestionService dataService = new DataIngestionService();

        // Own analytics engine – starts immediately so first pass fires now.
        AnalyticsEngine analyticsEngine = new AnalyticsEngine(dataService);
        analyticsEngine.start();

        // In-memory user store (each JVM seeds its own copy for the demo).
        UserDatabaseManagement userDb = new UserDatabaseManagement();
        userDb.addUser("admin",    "admin123",  User.Role.ADMIN,
                       "admin@fi.com", "System Admin", "FAC-001");
        userDb.addUser("manager",  "mgr456",    User.Role.PRODUCTION_MANAGER,
                       "mgr@fi.com",   "Jane Smith",   "FAC-001");
        userDb.addUser("techie",   "maint789",  User.Role.MAINTENANCE,
                       "tech@fi.com",  "Bob Jones",    "FAC-001");
        userDb.addUser("operator", "op000",     User.Role.OPERATOR,
                       "op@fi.com",    "Alice Lee",    "FAC-001");

        DashboardAPI dashboard = new DashboardAPI(dataService, analyticsEngine, userDb);
        System.out.println("[Dashboard] Users seeded: " + userDb.getUserCount());

        // ══════════════════════════════════════════════════════════════════════
        // 2. Wait for the server to ingest initial data
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("[Dashboard] Waiting 15 s for data to flow in from server...");
        sleep(15_000);

        // ══════════════════════════════════════════════════════════════════════
        // 3. Dashboard queries (role-based)
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("Dashboard Queries"));

        // ── Production Manager ─────────────────────────────────────────────
        User mgr = dashboard.authenticate("manager", "mgr456");
        System.out.println("Logged in as: " + mgr);

        int total = dashboard.getTotalMachineCount(mgr.getUserId());
        System.out.println("Total machines seen: " + total);

        int running = dashboard.getMachineCountByState(
                mgr.getUserId(), MachineMetrics.MachineState.RUNNING);
        System.out.println("Machines RUNNING: " + running);

        Map<Integer, MachineMetrics> statuses =
                dashboard.getAllMachineStatuses(mgr.getUserId());
        System.out.println("Machine statuses:");
        statuses.forEach((id, m) ->
                System.out.printf("  Machine %d  state=%-11s  cycles=%d%n",
                        id, m.getState(), m.getCycleCount()));

        // ── Maintenance Technician ─────────────────────────────────────────
        User tech = dashboard.authenticate("techie", "maint789");
        System.out.println("\nLogged in as: " + tech);
        dashboard.addLogToMachine(tech.getUserId(), 101,
                "Checked spindle bearings - all nominal (dashboard process).");
        System.out.println("Logs for machine 101:");
        dashboard.getMachineLogs(tech.getUserId(), 101)
                 .forEach(l -> System.out.println("  " + l));

        // ── Operator ──────────────────────────────────────────────────────
        User op = dashboard.authenticate("operator", "op000");
        System.out.println("\nLogged in as: " + op);
        MachineMetrics opLatest = dashboard.getLatestData(op.getUserId(), 102);
        System.out.println("Machine 102 latest state: "
                + (opLatest != null ? opLatest.getState() : "NO DATA YET"));

        // Operator trying to view logs → should be denied
        try {
            dashboard.getMachineLogs(op.getUserId(), 101);
        } catch (DashboardAPI.UnauthorizedException e) {
            System.out.println("Expected RBAC denial for OPERATOR: " + e.getMessage());
        }

        // ══════════════════════════════════════════════════════════════════════
        // 4. Wait for analytics engine pass then show results
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("Analytics Results"));
        System.out.println("[Dashboard] Waiting 35 s for analytics engine pass...");
        sleep(35_000);

        for (int machineId : List.of(101, 102, 103)) {
            System.out.println("\n-- Machine " + machineId + " --");

            AnalyticsEngine.CapacityMetrics cap =
                    dashboard.getCapacityMetrics(mgr.getUserId(), machineId);
            System.out.println("  Capacity  : " + cap);

            AnalyticsEngine.MaintenancePrediction pred =
                    dashboard.getMaintenancePrediction(tech.getUserId(), machineId);
            System.out.println("  Prediction: " + pred);

            List<AnalyticsEngine.Anomaly> anomalies =
                    dashboard.getAnomalies(mgr.getUserId(), machineId);
            System.out.println("  Anomalies : " + anomalies.size()
                    + (anomalies.isEmpty() ? "" : " -> " + anomalies));

            edgeNode.ConnectionStatus cs =
                    dashboard.getMachineConnectivityStatus(mgr.getUserId(), machineId);
            System.out.println("  Connectivity (analytics-driven): " + cs);
        }

        // ══════════════════════════════════════════════════════════════════════
        // 5. System health alerts
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("System Health Alerts"));
        User admin = dashboard.authenticate("admin", "admin123");
        List<String> alerts = dashboard.getSystemAlerts(admin.getUserId());
        System.out.println("Alerts (" + alerts.size() + " total, showing <=5):");
        alerts.stream().limit(5).forEach(a -> System.out.println("  " + a));
        System.out.println("Ingestion service down? "
                + dashboard.isIngestionServiceDown(admin.getUserId()));

        // ══════════════════════════════════════════════════════════════════════
        // 6. Clean up this process's analytics engine
        // ══════════════════════════════════════════════════════════════════════
        analyticsEngine.stop();
        System.out.println("\n[Dashboard] Process complete.");
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static void sleep(long ms) throws InterruptedException {
        Thread.sleep(ms);
    }

    private static void banner(String text) {
        System.out.println("\n" + "=".repeat(62));
        System.out.println("  " + text);
        System.out.println("=".repeat(62));
    }

    private static String section(String label) {
        return "-- " + label + " " + "-".repeat(Math.max(0, 52 - label.length()));
    }

    private static void configureLogging() {
        Logger root = Logger.getLogger("");
        root.setLevel(Level.INFO);
        for (Handler h : root.getHandlers()) root.removeHandler(h);

        ConsoleHandler ch = new ConsoleHandler();
        ch.setLevel(Level.INFO);
        ch.setFormatter(new SimpleFormatter() {
            @Override public String format(LogRecord r) {
                String name = r.getLoggerName();
                int dot = name.lastIndexOf('.');
                if (dot >= 0) name = name.substring(dot + 1);
                return String.format("[%-26s][%-7s] %s%n",
                        name, r.getLevel().getName(), r.getMessage());
            }
        });
        root.addHandler(ch);
        Logger.getLogger("org.apache.kafka").setLevel(Level.WARNING);
    }

}
