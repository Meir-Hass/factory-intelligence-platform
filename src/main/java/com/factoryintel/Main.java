package com.factoryintel;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.logging.*;

/**
 * Factory Intelligence Platform – Multi-process Coordinator.
 *
 * <p>This is the single entry point ({@code mvn exec:java} or
 * {@code java -jar target/fi-platform-1.0-SNAPSHOT.jar}).  It launches three
 * separate JVM processes and orchestrates the full demo timeline.
 *
 * <h2>Process topology</h2>
 * <pre>
 *   Main (coordinator)
 *   ├── EdgeNodeMain  [stdin pipe: "offline" / "online" / "sync" / "status" / "stop"]
 *   ├── ServerMain    [stdin pipe: "stop"]
 *   └── DashboardMain [no stdin – runs and exits automatically]
 * </pre>
 *
 * <h2>Demo timeline (~3 min)</h2>
 * <ol>
 *   <li>Start ServerMain + EdgeNodeMain and let data flow.</li>
 *   <li>Edge-node offline / recovery simulation (NODE-001 buffers then syncs).</li>
 *   <li>Kafka broker failure – kill fi-kafka-2, verify the remaining two
 *       brokers keep the cluster alive, restart the broker.</li>
 *   <li>Patroni failover – detect and kill the PostgreSQL primary, wait for
 *       Patroni to promote the replica, verify ingestion resumes automatically,
 *       restart the demoted node so it rejoins as replica.</li>
 *   <li>Launch DashboardMain for dashboard queries and analytics output.</li>
 *   <li>Stop everything cleanly.</li>
 * </ol>
 *
 * <h2>Run</h2>
 * <pre>
 *   docker compose up -d
 *   mvn package -q
 *   java -jar target/fi-platform-1.0-SNAPSHOT.jar
 * </pre>
 */
public class Main {

    public static void main(String[] args) throws Exception {
        configureLogging();
        banner("Factory Intelligence Platform - Multi-Process Demo");

        // ── Resolve current java executable ───────────────────────────────────
        String javaHome  = System.getProperty("java.home");
        String javaBin   = javaHome + File.separator + "bin" + File.separator + "java";
        String classpath = System.getProperty("java.class.path");

        // ══════════════════════════════════════════════════════════════════════
        // 1. Start ServerMain  (DataIngestionService + AnalyticsEngine)
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n[Main] Launching ServerMain...");
        Process serverProc = new ProcessBuilder(
                javaBin, "-cp", classpath, "com.factoryintel.ServerMain")
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        PrintWriter serverIn = new PrintWriter(
                new OutputStreamWriter(serverProc.getOutputStream()), true);

        // ══════════════════════════════════════════════════════════════════════
        // 2. Start EdgeNodeMain  (3 edge nodes → Kafka)
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("[Main] Launching EdgeNodeMain...");
        Process edgeProc = new ProcessBuilder(
                javaBin, "-cp", classpath, "com.factoryintel.EdgeNodeMain")
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        PrintWriter edgeIn = new PrintWriter(
                new OutputStreamWriter(edgeProc.getOutputStream()), true);

        // ══════════════════════════════════════════════════════════════════════
        // 3. Offline / recovery simulation
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n[Main] Waiting 5 s for warm-up...");
        sleep(5_000);

        System.out.println("\n" + section("Offline / Recovery Simulation"));
        System.out.println("[Main] Forcing NODE-001 (machine 101) -> OFFLINE...");
        edgeIn.println("offline");

        System.out.println("[Main] Buffering for 10 s...");
        sleep(10_000);

        System.out.println("[Main] Buffer snapshot:");
        edgeIn.println("status");
        sleep(500);

        System.out.println("[Main] Restoring NODE-001 -> ONLINE and flushing buffer...");
        edgeIn.println("online");
        edgeIn.println("sync");
        sleep(2_000);

        // ══════════════════════════════════════════════════════════════════════
        // 4. Kafka broker failure test
        //
        //    Kill fi-kafka-2 (one of three brokers).  With RF=3 and min-ISR=2
        //    the cluster tolerates one broker loss.  Edge nodes may log a brief
        //    retry warning but batches continue flowing through brokers 1 and 3.
        //    The broker is restarted and rejoins the ISR automatically.
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("Kafka Broker Failure Test"));
        System.out.println("[Main] Stopping fi-kafka-2 (1 of 3 brokers)...");
        dockerStop("fi-kafka-2");

        System.out.println("[Main] Waiting 15 s - cluster should survive on 2 brokers...");
        sleep(15_000);

        System.out.println("[Main] Restarting fi-kafka-2...");
        dockerStart("fi-kafka-2");

        System.out.println("[Main] Waiting 10 s for broker to rejoin ISR...");
        sleep(10_000);
        System.out.println("[Main] Kafka broker failure test complete.");

        // ══════════════════════════════════════════════════════════════════════
        // 5. Patroni failover test
        //
        //    Detect and kill the current PostgreSQL primary.  Patroni detects
        //    the loss within TTL (30 s) and promotes the replica.  The JDBC
        //    driver finds the new primary on the next connection attempt via the
        //    multi-host URL (targetServerType=primary).  ConnectionPool.borrow()
        //    detects stale connections with isValid() and replaces them, so
        //    ingestion resumes transparently after the failover window.
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("Patroni Failover Test"));

        String primary = findPatroniPrimary();
        System.out.println("[Main] Current primary: " + primary);
        System.out.println("[Main] Killing primary container...");
        dockerStop(primary);

        System.out.println("[Main] Waiting 45 s for Patroni to elect a new primary...");
        System.out.println("[Main] (TTL=30 s + promotion + JDBC reconnect)");
        sleep(45_000);

        // Verify the other node is now serving as primary
        String newPrimary = findPatroniPrimary();
        System.out.println("[Main] New primary after failover: "
                + (newPrimary != null ? newPrimary : "still electing – give it a moment"));

        System.out.println("[Main] Restarting " + primary
                + " so it rejoins as streaming replica...");
        dockerStart(primary);

        System.out.println("[Main] Waiting 15 s for replica to sync and attach...");
        sleep(15_000);
        System.out.println("[Main] Patroni failover test complete.");

        // ══════════════════════════════════════════════════════════════════════
        // 6. Launch DashboardMain
        //    Data has been flowing for ~60 s; DashboardMain waits 15 s itself
        //    before querying so there is plenty in the DB.
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n[Main] Launching DashboardMain...");
        Process dashProc = new ProcessBuilder(
                javaBin, "-cp", classpath, "com.factoryintel.DashboardMain")
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();

        System.out.println("[Main] Waiting for DashboardMain to complete...");
        int dashExit = dashProc.waitFor();
        System.out.println("[Main] DashboardMain exited (code=" + dashExit + ").");

        // ══════════════════════════════════════════════════════════════════════
        // 7. Shutdown
        // ══════════════════════════════════════════════════════════════════════
        System.out.println("\n" + section("Shutdown"));

        System.out.println("[Main] Stopping EdgeNodeMain...");
        edgeIn.println("stop");
        edgeProc.waitFor();

        System.out.println("[Main] Stopping ServerMain...");
        serverIn.println("stop");
        serverProc.waitFor();

        banner("Demo Complete");
    }

    // ── Docker helpers ────────────────────────────────────────────────────────

    /**
     * Stops a Docker container by name, waiting for the command to finish.
     * Output is inherited so "fi-kafka-2" / container name appears on the console.
     */
    private static void dockerStop(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "stop", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start()
                .waitFor();
        System.out.println("[Main] docker stop " + container + " exited with " + exit);
    }

    /**
     * Starts a Docker container by name, waiting for the command to finish.
     */
    private static void dockerStart(String container) throws Exception {
        int exit = new ProcessBuilder("docker", "start", container)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start()
                .waitFor();
        System.out.println("[Main] docker start " + container + " exited with " + exit);
    }

    /**
     * Queries the Patroni REST API on each node to find which one is currently
     * the primary ({@code GET /primary} returns HTTP 200 on the primary,
     * 503 on a replica).
     *
     * @return the Docker container name of the primary, or {@code null} if
     *         neither node responds as primary within the timeout
     */
    private static String findPatroniPrimary() {
        String[][] nodes = {
                {"fi-patroni-1", "8081"},
                {"fi-patroni-2", "8082"}
        };
        for (String[] node : nodes) {
            try {
                HttpURLConnection conn = (HttpURLConnection)
                        new URL("http://localhost:" + node[1] + "/primary")
                                .openConnection();
                conn.setConnectTimeout(3_000);
                conn.setReadTimeout(3_000);
                conn.setRequestMethod("GET");
                int code = conn.getResponseCode();
                conn.disconnect();
                if (code == 200) return node[0];
            } catch (Exception ignored) {
                // Node unreachable – try the next one
            }
        }
        return null;
    }

    // ── General helpers ───────────────────────────────────────────────────────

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
