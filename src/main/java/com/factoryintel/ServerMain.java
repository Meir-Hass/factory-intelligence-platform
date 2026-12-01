package com.factoryintel;

import com.factoryintel.fi.system.AnalyticsEngine;
import com.factoryintel.fi.system.DataIngestionService;

import java.util.Scanner;
import java.util.logging.*;

/**
 * Server-side process entry point.
 *
 * <p>Runs as a standalone JVM, started by the coordinator {@link Main} via
 * {@link ProcessBuilder}.  Owns the two long-lived cloud services:
 *
 * <ul>
 *   <li>{@link DataIngestionService} – Kafka consumer → PostgreSQL master writer.</li>
 *   <li>{@link AnalyticsEngine}      – periodic analytics pass against the slave.</li>
 * </ul>
 *
 * <p>Accepts a single stdin command:
 * <pre>
 *   stop  – stops both services and exits the process
 * </pre>
 *
 * <p>Final ingestion statistics are printed to stdout on shutdown so the
 * coordinator can observe them in the shared console.
 */
public class ServerMain {

    public static void main(String[] args) {
        configureLogging();
        System.out.println("[Server] Starting server process...");

        // ── Cloud services ────────────────────────────────────────────────────
        DataIngestionService ingestionService = new DataIngestionService();
        ingestionService.start();

        AnalyticsEngine analyticsEngine = new AnalyticsEngine(ingestionService);
        analyticsEngine.start();

        System.out.println("[Server] DataIngestionService + AnalyticsEngine running.");

        // ── Wait for "stop" from coordinator ──────────────────────────────────
        Scanner scanner = new Scanner(System.in);
        while (scanner.hasNextLine()) {
            String cmd = scanner.nextLine().trim().toLowerCase();
            if (cmd.equals("stop")) break;
        }

        // ── Graceful shutdown ─────────────────────────────────────────────────
        System.out.println("[Server] Stopping services...");
        analyticsEngine.stop();
        ingestionService.stop();

        System.out.println("[Server] Shutdown complete.");
        System.out.printf("[Server] Total records ingested : %d%n",
                ingestionService.getTotalRecordsIngested());
        System.out.printf("[Server] Total batches rejected : %d%n",
                ingestionService.getTotalBatchesRejected());
    }

    // ── Logging setup ─────────────────────────────────────────────────────────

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
