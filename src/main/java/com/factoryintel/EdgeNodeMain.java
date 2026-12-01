package com.factoryintel;

import com.factoryintel.edgeNode.edgeNode;

import java.util.Scanner;
import java.util.logging.*;

/**
 * Edge-node process entry point.
 *
 * <p>Runs as a standalone JVM, started by the coordinator {@link Main} via
 * {@link ProcessBuilder}.  Owns three edge nodes (NODE-001..003) and exposes
 * a simple line-oriented stdin command protocol so the coordinator can drive
 * the offline/recovery simulation without shared memory:
 *
 * <pre>
 *   offline  – puts NODE-001 into offline (buffering) mode
 *   online   – restores NODE-001 to online mode
 *   sync     – flushes NODE-001's local buffer to Kafka
 *   status   – prints connectivity status and buffer size for all nodes
 *   stop     – stops all nodes and exits the process
 * </pre>
 *
 * <p>All stdout/stderr output is inherited by the parent process (coordinator)
 * so it appears inline in the shared console.
 */
public class EdgeNodeMain {

    public static void main(String[] args) {
        configureLogging();
        System.out.println("[EdgeNode] Starting edge-node process...");

        edgeNode node1 = new edgeNode(
                "NODE-001", 101, edgeNode.MachineType.CNC_MILL,
                AppConfig.get().edgeBufferMaxRecords());
        edgeNode node2 = new edgeNode(
                "NODE-002", 102, edgeNode.MachineType.INJECTION_MOLDER,
                AppConfig.get().edgeBufferMaxRecords());
        edgeNode node3 = new edgeNode(
                "NODE-003", 103, edgeNode.MachineType.INDUSTRIAL_OVEN,
                AppConfig.get().edgeBufferMaxRecords());

        node1.start();
        node2.start();
        node3.start();
        System.out.println("[EdgeNode] 3 nodes started -> publishing to Kafka.");

        // ── Command loop – driven by coordinator via stdin ─────────────────────
        Scanner scanner = new Scanner(System.in);
        while (scanner.hasNextLine()) {
            String cmd = scanner.nextLine().trim().toLowerCase();
            switch (cmd) {

                case "offline" -> {
                    node1.switchToOfflineMode();
                    System.out.println("[EdgeNode] NODE-001 -> OFFLINE  "
                            + "status=" + node1.getCloudConnectionStatus());
                }

                case "online" -> {
                    node1.switchToOnlineMode();
                    System.out.println("[EdgeNode] NODE-001 -> ONLINE   "
                            + "status=" + node1.getCloudConnectionStatus());
                }

                case "sync" -> {
                    node1.syncBufferedDataToCloud();
                    System.out.println("[EdgeNode] NODE-001 sync complete  "
                            + "buffer=" + node1.getBufferUsage() + " records remaining.");
                }

                case "status" -> {
                    System.out.printf("[EdgeNode] NODE-001  %-8s  buffer=%d records%n",
                            node1.getCloudConnectionStatus(), node1.getBufferUsage());
                    System.out.printf("[EdgeNode] NODE-002  %-8s  buffer=%d records%n",
                            node2.getCloudConnectionStatus(), node2.getBufferUsage());
                    System.out.printf("[EdgeNode] NODE-003  %-8s  buffer=%d records%n",
                            node3.getCloudConnectionStatus(), node3.getBufferUsage());
                }

                case "stop" -> {
                    node1.stop();
                    node2.stop();
                    node3.stop();
                    System.out.println("[EdgeNode] All nodes stopped.");
                    return;
                }

                default -> System.out.println("[EdgeNode] Unknown command: '" + cmd + "'");
            }
        }

        // stdin was closed without a "stop" command – shut down cleanly anyway
        node1.stop();
        node2.stop();
        node3.stop();
        System.out.println("[EdgeNode] stdin closed – nodes stopped.");
    }

    // ── Logging setup (mirrors Main.configureLogging) ─────────────────────────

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
