package com.factoryintel.fi.system;

import com.factoryintel.AppConfig;
import com.factoryintel.machine.MachineMetrics;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Analytics Engine – continuously analyses machine data and monitors system health.
 *
 * <h2>Responsibilities</h2>
 * <ol>
 *   <li><b>Baseline learning</b> – rolling mean and standard deviation per sensor
 *       computed from the most recent {@value #BASELINE_WINDOW_SIZE} readings.</li>
 *   <li><b>Anomaly detection</b> – z-score test against the baseline.</li>
 *   <li><b>Predictive maintenance</b> – failure probability derived from the
 *       ratio of anomalous readings and error-code frequency.</li>
 *   <li><b>Quality drift detection</b> – linear-regression drift rate over the
 *       most recent {@value #DRIFT_WINDOW_SIZE} samples.</li>
 *   <li><b>Capacity metrics</b> – uptime percentage and average cycle time.</li>
 *   <li><b>Data-driven health monitoring</b> (replacing heartbeats):
 *       <ul>
 *         <li><em>Per-machine</em> – queries the DB for the most recent ingested
 *             timestamp per machine; alerts if older than
 *             {@link AppConfig#analyticsMachineStaleThresholdMs()}.</li>
 *         <li><em>Global</em> – if no machine has sent data recently, flags
 *             the Data Ingestion Service as potentially DOWN.</li>
 *       </ul>
 *   </li>
 * </ol>
 *
 * <h2>State machine</h2>
 * <pre>
 *   Idle → Querying → (new data) → Analyzing → Storing → Sleeping → Idle
 *                  → (no data)  → Idle  [possibly raise alert]
 * </pre>
 *
 * <h2>Thread model</h2>
 * A single-thread {@link ScheduledExecutorService} drives the analysis loop.
 * All public query methods delegate to the PostgreSQL slave and are safe to
 * call from any thread.
 */
public class AnalyticsEngine {

    private static final Logger LOG =
            Logger.getLogger(AnalyticsEngine.class.getName());

    // ── Algorithm parameters ──────────────────────────────────────────────────
    /** Samples used for baseline computation. At 2/s ≈ 1 hour. */
    public static final int    BASELINE_WINDOW_SIZE  = 7_200;

    /** Samples used for drift-rate computation. At 2/s ≈ 10 minutes. */
    public static final int    DRIFT_WINDOW_SIZE     = 1_200;

    /** Z-score above which a reading is anomalous (covers ~99.7 % of normal dist). */
    public static final double ANOMALY_Z_THRESHOLD   = 3.0;

    /** Absolute drift rate (units/hour) that triggers a drift alert. */
    public static final double DRIFT_RATE_THRESHOLD  = 0.5;

    // ── Dependencies ──────────────────────────────────────────────────────────
    private final DataIngestionService dataService;
    private final AppConfig            cfg = AppConfig.get();

    // ── Caches (updated each analysis pass) ───────────────────────────────────
    /** Per-machine baselines. */
    private final Map<Integer, Baseline>             baselineCache     = new ConcurrentHashMap<>();
    /** Last anomaly results per machine. */
    private final Map<Integer, List<Anomaly>>        anomalyCache      = new ConcurrentHashMap<>();
    /** Last maintenance predictions. */
    private final Map<Integer, MaintenancePrediction>predictionCache   = new ConcurrentHashMap<>();

    // ── Health monitoring state ────────────────────────────────────────────────
    /**
     * Set of machine IDs that are currently considered offline (no new data
     * for longer than the configured threshold).
     * Cleared when fresh data arrives.
     */
    private final Set<Integer> offlineMachines =
            Collections.newSetFromMap(new ConcurrentHashMap<>());

    /** Recent alerts (newest at tail, bounded to 500 entries). */
    private final Deque<String> alerts = new ArrayDeque<>();
    private static final int MAX_ALERTS = 500;

    /** Whether the Data Ingestion Service appears to be down. */
    private volatile boolean ingestionServiceDown = false;

    /** Timestamp of the last completed analysis pass. */
    private volatile Instant lastAnalysisTime;

    // ── Executor ──────────────────────────────────────────────────────────────
    private final ScheduledExecutorService executor;
    private volatile boolean running;

    // ────────────────────────────────────────────────────────────────────────
    // Constructor
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Creates an analytics engine backed by {@code dataService}.
     * Call {@link #start()} to begin the analysis loop.
     *
     * @param dataService source of machine time-series data (PostgreSQL slave)
     */
    public AnalyticsEngine(DataIngestionService dataService) {
        this.dataService = Objects.requireNonNull(dataService);
        this.executor    = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "analytics-engine");
            t.setDaemon(true);
            return t;
        });
    }

    // ────────────────────────────────────────────────────────────────────────
    // Lifecycle
    // ────────────────────────────────────────────────────────────────────────

    /** Starts the analysis loop. The first pass runs immediately. */
    public synchronized void start() {
        if (running) return;
        running = true;
        executor.scheduleWithFixedDelay(
                this::runAnalysisPass,
                0, cfg.analyticsIntervalMs(), TimeUnit.MILLISECONDS);
        LOG.info("[AnalyticsEngine] Started (interval=" + cfg.analyticsIntervalMs()
                + "ms, machineStale=" + cfg.analyticsMachineStaleThresholdMs()
                + "ms, globalStale=" + cfg.analyticsGlobalStaleThresholdMs() + "ms).");
    }

    /** Stops the analysis loop. */
    public synchronized void stop() {
        if (!running) return;
        running = false;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS))
                executor.shutdownNow();
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        LOG.info("[AnalyticsEngine] Stopped.");
    }

    // ────────────────────────────────────────────────────────────────────────
    // Analysis pass
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Single analysis pass: runs health monitoring then per-machine analytics.
     * Executed by the analytics thread.
     */
    private void runAnalysisPass() {
        try {
            LOG.fine("[AnalyticsEngine] Starting analysis pass.");

            // ── 1. Data-driven health monitoring ─────────────────────────────
            runHealthMonitoring();

            // ── 2. Per-machine analytics ──────────────────────────────────────
            Set<Integer> machines = dataService.getKnownMachineIds();
            for (int machineId : machines) {
                try {
                    establishBaseline(machineId);
                    anomalyCache.put(machineId,    detectAnomalies(machineId));
                    MaintenancePrediction pred = predictMaintenance(machineId);
                    if (pred != null) predictionCache.put(machineId, pred);
                } catch (Exception e) {
                    LOG.log(Level.WARNING,
                            "[AnalyticsEngine] Error analysing machine " + machineId, e);
                }
            }
            lastAnalysisTime = Instant.now();
            LOG.fine("[AnalyticsEngine] Pass complete for " + machines.size()
                    + " machine(s).");
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "[AnalyticsEngine] Pass error.", e);
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Health Monitoring  (data-driven, replacing heartbeats)
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Implements the health-monitoring strategy described in the design
     * "Service Health Monitoring":
     *
     * <h3>Per-machine monitoring</h3>
     * For each known machine, the most recent {@code ingested_at} timestamp is
     * fetched from the DB.  If it is older than
     * {@link AppConfig#analyticsMachineStaleThresholdMs()} the machine is added
     * to {@link #offlineMachines} and an alert is raised.  When fresh data
     * appears the machine is removed from the offline set.
     *
     * <h3>Global monitoring</h3>
     * If the <em>newest</em> ingestion timestamp across all machines is stale
     * (older than {@link AppConfig#analyticsGlobalStaleThresholdMs()}), the
     * Data Ingestion Service itself may be down.
     */
    private void runHealthMonitoring() {
        Instant now              = Instant.now();
        Instant machineThreshold = now.minusMillis(cfg.analyticsMachineStaleThresholdMs());
        Instant globalThreshold  = now.minusMillis(cfg.analyticsGlobalStaleThresholdMs());

        // ── Global check ──────────────────────────────────────────────────────
        Instant globalLast = dataService.getGlobalLastIngestTime();
        if (globalLast == null || globalLast.isBefore(globalThreshold)) {
            if (!ingestionServiceDown) {
                ingestionServiceDown = true;
                String alert = "[ALERT] No data received from any machine in >"
                        + cfg.analyticsGlobalStaleThresholdMs() / 1000
                        + "s - Data Ingestion Service may be DOWN.";
                LOG.warning(alert);
                addAlert(alert);
            }
        } else {
            ingestionServiceDown = false;
        }

        // ── Per-machine check ─────────────────────────────────────────────────
        Set<Integer> known = dataService.getKnownMachineIds();
        for (int machineId : known) {
            Instant lastData = dataService.getLastIngestTime(machineId);

            boolean stale = (lastData == null || lastData.isBefore(machineThreshold));

            if (stale && offlineMachines.add(machineId)) {
                // First time we detect this machine as stale → alert
                String alert = "[ALERT] Machine " + machineId
                        + " is offline. No data received since "
                        + (lastData != null ? lastData : "never")
                        + ". Check edge node power and data connection.";
                LOG.warning(alert);
                addAlert(alert);

            } else if (!stale && offlineMachines.remove(machineId)) {
                // Machine came back online
                String alert = "[INFO] Machine " + machineId
                        + " is back ONLINE. Latest data at " + lastData;
                LOG.info(alert);
                addAlert(alert);
            }
        }
    }

    // ────────────────────────────────────────────────────────────────────────
    // Baseline Learning
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Computes or refreshes the per-machine sensor baseline from the most
     * recent {@link #BASELINE_WINDOW_SIZE} database records.
     *
     * @param machineId machine to baseline
     * @return {@code true} if baseline was established
     */
    public boolean establishBaseline(int machineId) {
        List<MachineMetrics> history = dataService.getMetrics(machineId);
        if (history.size() < 10) return false;

        int start = Math.max(0, history.size() - BASELINE_WINDOW_SIZE);
        List<MachineMetrics> window = history.subList(start, history.size());

        Map<String, List<Double>> sensorValues = new HashMap<>();
        for (MachineMetrics m : window) {
            m.getAllSensorReadings().forEach((sensor, val) ->
                    sensorValues.computeIfAbsent(sensor,
                                                 k -> new ArrayList<>()).add(val));
        }

        Baseline baseline = new Baseline(machineId);
        for (Map.Entry<String, List<Double>> entry : sensorValues.entrySet()) {
            double mean   = mean(entry.getValue());
            double stdDev = stdDev(entry.getValue(), mean);
            baseline.getNormalValues().put(entry.getKey(), mean);
            baseline.getTolerances() .put(entry.getKey(), Math.max(1.0, stdDev));
        }
        baselineCache.put(machineId, baseline);
        LOG.fine("[AnalyticsEngine] Baseline updated for machine " + machineId
                + " (" + window.size() + " samples).");
        return true;
    }

    /**
     * Returns the current baseline for a machine, or {@code null} if not yet
     * established.
     */
    public Baseline getBaseline(int machineId) {
        return baselineCache.get(machineId);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Anomaly Detection
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Detects anomalies in the latest snapshot for a machine by comparing each
     * sensor reading against the baseline using a z-score test.
     *
     * <p>Also flags machines in {@code FAULT} state with a non-null error code.
     *
     * @param machineId machine to analyse
     * @return list of {@link Anomaly} objects (empty if none)
     */
    public List<Anomaly> detectAnomalies(int machineId) {
        Baseline        baseline = baselineCache.get(machineId);
        MachineMetrics  latest   = dataService.getLatestMetric(machineId);

        if (baseline == null || latest == null) return Collections.emptyList();

        List<Anomaly> anomalies = new ArrayList<>();
        for (Map.Entry<String, Double> e : latest.getAllSensorReadings().entrySet()) {
            String sensor = e.getKey();
            double value  = e.getValue();
            if (isAnomaly(machineId, sensor, value)) {
                double expected = baseline.getNormalValues().getOrDefault(sensor, value);
                Anomaly a = new Anomaly(machineId, sensor, expected, value);
                double stdDev = baseline.getTolerances().getOrDefault(sensor, 1.0);
                a.setSeverity(classifySeverity(Math.abs(value - expected) / stdDev));
                anomalies.add(a);
                LOG.warning("[AnalyticsEngine] Anomaly - machine=" + machineId
                        + " sensor=" + sensor
                        + " expected=" + String.format("%.2f", expected)
                        + " actual="   + String.format("%.2f", value)
                        + " severity=" + a.getSeverity());
            }
        }

        // State-level fault anomaly
        if (latest.getState() == MachineMetrics.MachineState.FAULT
                && latest.getErrorCode() != null) {
            Anomaly fault = new Anomaly(machineId, "errorCode", 0, 1);
            fault.setSeverity("HIGH");
            anomalies.add(fault);
        }
        return anomalies;
    }

    /**
     * Returns {@code true} if a single sensor value exceeds the z-score
     * threshold against the machine's baseline.
     */
    public boolean isAnomaly(int machineId, String sensorName, double value) {
        Baseline baseline = baselineCache.get(machineId);
        if (baseline == null) return false;
        Double mean   = baseline.getNormalValues().get(sensorName);
        Double stdDev = baseline.getTolerances()  .get(sensorName);
        if (mean == null || stdDev == null || stdDev == 0) return false;
        return Math.abs(value - mean) / stdDev > ANOMALY_Z_THRESHOLD;
    }

    /** Returns cached anomalies from the last pass (never {@code null}). */
    public List<Anomaly> getCachedAnomalies(int machineId) {
        return anomalyCache.getOrDefault(machineId, Collections.emptyList());
    }

    // ────────────────────────────────────────────────────────────────────────
    // Predictive Maintenance
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Estimates when maintenance is due for a machine.
     *
     * <p>Failure probability is weighted: 70 % anomaly ratio + 30 % error-code
     * ratio over the most recent 200 DB records.
     *
     * @param machineId machine to analyse
     * @return prediction, or {@code null} if insufficient data
     */
    public MaintenancePrediction predictMaintenance(int machineId) {
        List<MachineMetrics> history = dataService.getMetrics(machineId);
        if (history.size() < 20) return null;

        int windowSize = Math.min(200, history.size());
        List<MachineMetrics> recent =
                history.subList(history.size() - windowSize, history.size());

        long anomalyCount = recent.stream()
                .filter(m -> !detectAnomalies(machineId).isEmpty()).count();
        long errorCount   = recent.stream()
                .filter(m -> m.getErrorCode() != null).count();

        double probability = Math.min(1.0,
                0.7 * (double) anomalyCount / windowSize
                + 0.3 * (double) errorCount   / windowSize);

        int days = Math.max(1, (int) Math.round(30.0 * (1.0 - probability)));

        MaintenancePrediction pred =
                new MaintenancePrediction(machineId, probability, days);
        pred.setRecommendedAction(recommendAction(probability));
        return pred;
    }

    /** Returns the pre-computed failure probability (0.0 if unknown). */
    public double getFailureProbability(int machineId) {
        MaintenancePrediction pred = predictionCache.get(machineId);
        return pred != null ? pred.getFailureProbability() : 0.0;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Quality Drift Detection
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Detects quality drift in a specific parameter for a machine by fitting a
     * linear regression over the most recent {@link #DRIFT_WINDOW_SIZE} records.
     *
     * @param machineId machine to monitor
     * @param parameter sensor name (e.g. {@code "mold_temperature"})
     * @return drift info, or {@code null} if insufficient data
     */
    public QualityDrift detectQualityDrift(int machineId, String parameter) {
        List<MachineMetrics> history = dataService.getMetrics(machineId);
        if (history.size() < 10) return null;

        int start = Math.max(0, history.size() - DRIFT_WINDOW_SIZE);
        List<MachineMetrics> window = history.subList(start, history.size());

        List<Double> times = new ArrayList<>(), values = new ArrayList<>();
        Instant firstTime = window.get(0).getTimestamp();

        for (MachineMetrics m : window) {
            Double val = m.getSensorReading(parameter);
            if (val != null) {
                times.add((m.getTimestamp().toEpochMilli()
                           - firstTime.toEpochMilli()) / 3_600_000.0);
                values.add(val);
            }
        }
        if (values.size() < 5) return null;

        double currentValue  = values.get(values.size() - 1);
        Baseline baseline    = baselineCache.get(machineId);
        double baselineMean  = (baseline != null
                && baseline.getNormalValues().containsKey(parameter))
                ? baseline.getNormalValues().get(parameter) : values.get(0);

        QualityDrift drift = new QualityDrift(machineId, parameter,
                                              currentValue, baselineMean);
        double slope = linearRegressionSlope(times, values);
        drift.setDriftRate(slope);
        drift.setExceedsThreshold(Math.abs(slope) > DRIFT_RATE_THRESHOLD);

        if (drift.exceedsThreshold()) {
            LOG.warning("[AnalyticsEngine] Quality drift - machine=" + machineId
                    + " param=" + parameter
                    + " rate=" + String.format("%.3f", slope) + "/hr");
        }
        return drift;
    }

    /** Returns {@code true} if the parameter is drifting beyond the threshold. */
    public boolean isDrifting(int machineId, String parameter) {
        QualityDrift drift = detectQualityDrift(machineId, parameter);
        return drift != null && drift.exceedsThreshold();
    }

    // ────────────────────────────────────────────────────────────────────────
    // Capacity Analysis
    // ────────────────────────────────────────────────────────────────────────

    /**
     * Calculates capacity metrics (total cycles, average cycle time, uptime %)
     * from historical database records.
     *
     * @param machineId machine to analyse
     * @return capacity metrics, or {@code null} if no data
     */
    public CapacityMetrics calculateCapacity(int machineId) {
        List<MachineMetrics> history = dataService.getMetrics(machineId);
        if (history.isEmpty()) return null;

        CapacityMetrics cap = new CapacityMetrics(machineId);

        int maxCycles = history.stream().mapToInt(MachineMetrics::getCycleCount)
                               .max().orElse(0);
        cap.setTotalCycles(maxCycles);

        long runningCount = history.stream()
                .filter(m -> m.getState() == MachineMetrics.MachineState.RUNNING)
                .count();
        cap.setUptimePercentage(100.0 * runningCount / history.size());

        if (maxCycles > 0 && history.size() > 1) {
            Instant first = history.get(0).getTimestamp();
            Instant last  = history.get(history.size() - 1).getTimestamp();
            double totalSec = (last.toEpochMilli() - first.toEpochMilli()) / 1000.0;
            cap.setAvgCycleTime(totalSec / maxCycles);
        }
        return cap;
    }

    // ────────────────────────────────────────────────────────────────────────
    // Public health query API
    // ────────────────────────────────────────────────────────────────────────

    /** @return set of machine IDs currently considered offline */
    public Set<Integer> getOfflineMachines() {
        return Collections.unmodifiableSet(offlineMachines);
    }

    /** @return {@code true} if a specific machine is currently flagged offline */
    public boolean isMachineOffline(int machineId) {
        return offlineMachines.contains(machineId);
    }

    /** @return {@code true} if the Data Ingestion Service appears to be down */
    public boolean isIngestionServiceDown() { return ingestionServiceDown; }

    /** @return instant of last completed analysis pass, or {@code null} */
    public Instant getLastAnalysisTime()    { return lastAnalysisTime; }

    /** @return a snapshot list of recent alerts (newest first, max 500) */
    public synchronized List<String> getAlerts() {
        // Reverse so newest is first
        List<String> copy = new ArrayList<>(alerts);
        Collections.reverse(copy);
        return Collections.unmodifiableList(copy);
    }

    // ────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ────────────────────────────────────────────────────────────────────────

    private synchronized void addAlert(String alert) {
        if (alerts.size() >= MAX_ALERTS) alerts.pollFirst();
        alerts.addLast("[" + Instant.now() + "] " + alert);
    }

    private static double mean(List<Double> vals) {
        return vals.stream().mapToDouble(Double::doubleValue).average().orElse(0);
    }

    private static double stdDev(List<Double> vals, double mean) {
        if (vals.size() < 2) return 0;
        double var = vals.stream()
                .mapToDouble(v -> (v - mean) * (v - mean))
                .sum() / (vals.size() - 1);
        return Math.sqrt(var);
    }

    private static double linearRegressionSlope(List<Double> x, List<Double> y) {
        int n = x.size();
        if (n < 2) return 0;
        double meanX = mean(x), meanY = mean(y), num = 0, den = 0;
        for (int i = 0; i < n; i++) {
            num += (x.get(i) - meanX) * (y.get(i) - meanY);
            den += (x.get(i) - meanX) * (x.get(i) - meanX);
        }
        return den == 0 ? 0 : num / den;
    }

    private static String classifySeverity(double zScore) {
        if (zScore < 4.0)  return "LOW";
        if (zScore < 6.0)  return "MEDIUM";
        if (zScore < 10.0) return "HIGH";
        return "CRITICAL";
    }

    private static String recommendAction(double probability) {
        if (probability < 0.2) return "Monitor normally.";
        if (probability < 0.5) return "Schedule inspection within 2 weeks.";
        if (probability < 0.8) return "Schedule maintenance within 3 days.";
        return "Immediate maintenance required - consider taking machine offline.";
    }

    // ────────────────────────────────────────────────────────────────────────
    // Inner classes
    // ────────────────────────────────────────────────────────────────────────

    /** Per-machine baseline: mean and standard deviation per sensor. */
    public static class Baseline {
        private final int machineId;
        private final Map<String, Double> normalValues = new HashMap<>();
        private final Map<String, Double> tolerances   = new HashMap<>();
        public Baseline(int machineId)                   { this.machineId = machineId; }
        public int getMachineId()                        { return machineId; }
        public Map<String, Double> getNormalValues()     { return normalValues; }
        public Map<String, Double> getTolerances()       { return tolerances; }
        @Override public String toString() {
            return "Baseline{machine=" + machineId
                    + ", sensors=" + normalValues.keySet() + '}';
        }
    }

    /** A single sensor anomaly detected against a machine's baseline. */
    public static class Anomaly {
        private final int    machineId;
        private final String parameter;
        private final double expectedValue;
        private final double actualValue;
        private final double deviationScore;
        private String severity;

        public Anomaly(int machineId, String parameter,
                       double expected, double actual) {
            this.machineId      = machineId;
            this.parameter      = parameter;
            this.expectedValue  = expected;
            this.actualValue    = actual;
            this.deviationScore = expected != 0
                    ? Math.abs(actual - expected) / Math.abs(expected) : 0;
        }
        public int    getMachineId()      { return machineId; }
        public String getParameter()      { return parameter; }
        public double getExpectedValue()  { return expectedValue; }
        public double getActualValue()    { return actualValue; }
        public double getDeviationScore() { return deviationScore; }
        public String getSeverity()       { return severity; }
        public void   setSeverity(String s) { this.severity = s; }
        @Override public String toString() {
            return "Anomaly{machine=" + machineId + ", param=" + parameter
                    + ", expected=" + String.format("%.2f", expectedValue)
                    + ", actual=" + String.format("%.2f", actualValue)
                    + ", severity=" + severity + '}';
        }
    }

    /** Maintenance prediction for a machine. */
    public static class MaintenancePrediction {
        private final int    machineId;
        private final double failureProbability;
        private final int    daysUntilMaintenance;
        private String       recommendedAction;

        public MaintenancePrediction(int id, double prob, int days) {
            this.machineId = id; this.failureProbability = prob;
            this.daysUntilMaintenance = days;
        }
        public int    getMachineId()             { return machineId; }
        public double getFailureProbability()    { return failureProbability; }
        public int    getDaysUntilMaintenance()  { return daysUntilMaintenance; }
        public String getRecommendedAction()     { return recommendedAction; }
        public void   setRecommendedAction(String a) { this.recommendedAction = a; }
        @Override public String toString() {
            return "MaintenancePrediction{machine=" + machineId
                    + ", p=" + String.format("%.2f", failureProbability)
                    + ", days=" + daysUntilMaintenance
                    + ", action='" + recommendedAction + "'}";
        }
    }

    /** Quality drift information for a process parameter. */
    public static class QualityDrift {
        private final int    machineId;
        private final String parameter;
        private final double currentValue;
        private final double baselineValue;
        private double  driftRate;
        private boolean exceedsThreshold;

        public QualityDrift(int id, String param, double cur, double base) {
            this.machineId = id; this.parameter = param;
            this.currentValue = cur; this.baselineValue = base;
        }
        public int     getMachineId()    { return machineId; }
        public String  getParameter()    { return parameter; }
        public double  getCurrentValue() { return currentValue; }
        public double  getBaselineValue(){ return baselineValue; }
        public double  getDriftRate()    { return driftRate; }
        public boolean exceedsThreshold(){ return exceedsThreshold; }
        public void setDriftRate(double r)         { this.driftRate = r; }
        public void setExceedsThreshold(boolean b) { this.exceedsThreshold = b; }
        @Override public String toString() {
            return "QualityDrift{machine=" + machineId + ", param=" + parameter
                    + ", rate=" + String.format("%.3f", driftRate)
                    + "/hr, exceeds=" + exceedsThreshold + '}';
        }
    }

    /** Capacity metrics derived from historical records. */
    public static class CapacityMetrics {
        private final int machineId;
        private int    totalCycles;
        private double avgCycleTime;
        private double uptimePercentage;

        public CapacityMetrics(int id)            { this.machineId = id; }
        public int    getMachineId()              { return machineId; }
        public int    getTotalCycles()            { return totalCycles; }
        public double getAvgCycleTime()           { return avgCycleTime; }
        public double getUptimePercentage()        { return uptimePercentage; }
        public void setTotalCycles(int c)         { this.totalCycles = c; }
        public void setAvgCycleTime(double t)     { this.avgCycleTime = t; }
        public void setUptimePercentage(double p) { this.uptimePercentage = p; }
        @Override public String toString() {
            return "CapacityMetrics{machine=" + machineId
                    + ", cycles=" + totalCycles
                    + ", avgCycleTime=" + String.format("%.1f", avgCycleTime) + "s"
                    + ", uptime=" + String.format("%.1f", uptimePercentage) + "%}";
        }
    }
}
