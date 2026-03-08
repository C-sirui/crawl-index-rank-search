package cis5550.tools;

import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class WorkerMetricsRegistry {

    private static final class EndpointMetrics {
        private final AtomicLong requestCount = new AtomicLong();
        private final AtomicLong errorCount = new AtomicLong();
        private final AtomicLong activeRequests = new AtomicLong();
        private final AtomicLong requestBytes = new AtomicLong();
        private final AtomicLong responseBytes = new AtomicLong();
        private final AtomicLong totalLatencyNanos = new AtomicLong();
        private final AtomicLong rowsRead = new AtomicLong();
        private final AtomicLong rowsWritten = new AtomicLong();
        private volatile long lastSeenMillis;
        private volatile long lastLatencyMillis;
        private volatile String lastError = "";
    }

    public static final class RequestContext {
        private final String endpoint;
        private final EndpointMetrics endpointMetrics;
        private final long startedAtNanos;

        private RequestContext(String endpoint, EndpointMetrics endpointMetrics, long startedAtNanos) {
            this.endpoint = endpoint;
            this.endpointMetrics = endpointMetrics;
            this.startedAtNanos = startedAtNanos;
        }
    }

    public static final class GlobalSnapshot {
        public final long startedAtMillis;
        public final long uptimeMillis;
        public final long totalRequests;
        public final long totalErrors;
        public final long activeRequests;
        public final long totalRequestBytes;
        public final long totalResponseBytes;
        public final long totalRowsRead;
        public final long totalRowsWritten;
        public final double averageLatencyMillis;

        private GlobalSnapshot(long startedAtMillis, long uptimeMillis, long totalRequests, long totalErrors,
                               long activeRequests, long totalRequestBytes, long totalResponseBytes,
                               long totalRowsRead, long totalRowsWritten, double averageLatencyMillis) {
            this.startedAtMillis = startedAtMillis;
            this.uptimeMillis = uptimeMillis;
            this.totalRequests = totalRequests;
            this.totalErrors = totalErrors;
            this.activeRequests = activeRequests;
            this.totalRequestBytes = totalRequestBytes;
            this.totalResponseBytes = totalResponseBytes;
            this.totalRowsRead = totalRowsRead;
            this.totalRowsWritten = totalRowsWritten;
            this.averageLatencyMillis = averageLatencyMillis;
        }
    }

    public static final class EndpointSnapshot {
        public final String endpoint;
        public final long requestCount;
        public final long errorCount;
        public final long activeRequests;
        public final long requestBytes;
        public final long responseBytes;
        public final long rowsRead;
        public final long rowsWritten;
        public final double averageLatencyMillis;
        public final long lastLatencyMillis;
        public final long lastSeenMillis;
        public final String lastError;

        private EndpointSnapshot(String endpoint, long requestCount, long errorCount, long activeRequests,
                                 long requestBytes, long responseBytes, long rowsRead, long rowsWritten,
                                 double averageLatencyMillis, long lastLatencyMillis, long lastSeenMillis,
                                 String lastError) {
            this.endpoint = endpoint;
            this.requestCount = requestCount;
            this.errorCount = errorCount;
            this.activeRequests = activeRequests;
            this.requestBytes = requestBytes;
            this.responseBytes = responseBytes;
            this.rowsRead = rowsRead;
            this.rowsWritten = rowsWritten;
            this.averageLatencyMillis = averageLatencyMillis;
            this.lastLatencyMillis = lastLatencyMillis;
            this.lastSeenMillis = lastSeenMillis;
            this.lastError = lastError;
        }
    }

    public static final class ProcessSnapshot {
        public final long usedHeapBytes;
        public final long totalHeapBytes;
        public final long maxHeapBytes;
        public final int availableProcessors;
        public final double systemLoadAverage;

        private ProcessSnapshot(long usedHeapBytes, long totalHeapBytes, long maxHeapBytes,
                                int availableProcessors, double systemLoadAverage) {
            this.usedHeapBytes = usedHeapBytes;
            this.totalHeapBytes = totalHeapBytes;
            this.maxHeapBytes = maxHeapBytes;
            this.availableProcessors = availableProcessors;
            this.systemLoadAverage = systemLoadAverage;
        }
    }

    private final long startedAtMillis = System.currentTimeMillis();
    private final ConcurrentHashMap<String, EndpointMetrics> endpointMetrics = new ConcurrentHashMap<>();
    private final AtomicLong totalRequests = new AtomicLong();
    private final AtomicLong totalErrors = new AtomicLong();
    private final AtomicLong activeRequests = new AtomicLong();
    private final AtomicLong totalRequestBytes = new AtomicLong();
    private final AtomicLong totalResponseBytes = new AtomicLong();
    private final AtomicLong totalLatencyNanos = new AtomicLong();
    private final AtomicLong totalRowsRead = new AtomicLong();
    private final AtomicLong totalRowsWritten = new AtomicLong();

    public RequestContext beginRequest(String endpoint, long requestBytes) {
        EndpointMetrics metrics = endpointMetrics.computeIfAbsent(endpoint, key -> new EndpointMetrics());
        metrics.requestCount.incrementAndGet();
        metrics.activeRequests.incrementAndGet();
        metrics.requestBytes.addAndGet(requestBytes);
        metrics.lastSeenMillis = System.currentTimeMillis();

        totalRequests.incrementAndGet();
        activeRequests.incrementAndGet();
        totalRequestBytes.addAndGet(requestBytes);
        return new RequestContext(endpoint, metrics, System.nanoTime());
    }

    public void finishRequest(RequestContext context, boolean error, long responseBytes,
                              long rowsRead, long rowsWritten, String errorMessage) {
        long latencyNanos = System.nanoTime() - context.startedAtNanos;
        long latencyMillis = latencyNanos / 1_000_000L;
        EndpointMetrics endpoint = context.endpointMetrics;

        endpoint.activeRequests.decrementAndGet();
        endpoint.responseBytes.addAndGet(responseBytes);
        endpoint.totalLatencyNanos.addAndGet(latencyNanos);
        endpoint.rowsRead.addAndGet(rowsRead);
        endpoint.rowsWritten.addAndGet(rowsWritten);
        endpoint.lastSeenMillis = System.currentTimeMillis();
        endpoint.lastLatencyMillis = latencyMillis;
        if (error) {
            endpoint.errorCount.incrementAndGet();
            endpoint.lastError = errorMessage == null ? "Request failed" : errorMessage;
        }

        activeRequests.decrementAndGet();
        totalResponseBytes.addAndGet(responseBytes);
        totalLatencyNanos.addAndGet(latencyNanos);
        totalRowsRead.addAndGet(rowsRead);
        totalRowsWritten.addAndGet(rowsWritten);
        if (error) {
            totalErrors.incrementAndGet();
        }
    }

    public long getStartedAtMillis() {
        return startedAtMillis;
    }

    public GlobalSnapshot snapshotGlobal() {
        long requests = totalRequests.get();
        double averageLatencyMillis = requests == 0
                ? 0.0
                : (totalLatencyNanos.get() / 1_000_000.0) / requests;
        return new GlobalSnapshot(
                startedAtMillis,
                ManagementFactory.getRuntimeMXBean().getUptime(),
                requests,
                totalErrors.get(),
                activeRequests.get(),
                totalRequestBytes.get(),
                totalResponseBytes.get(),
                totalRowsRead.get(),
                totalRowsWritten.get(),
                averageLatencyMillis
        );
    }

    public ProcessSnapshot snapshotProcess() {
        Runtime runtime = Runtime.getRuntime();
        long totalHeapBytes = runtime.totalMemory();
        long usedHeapBytes = totalHeapBytes - runtime.freeMemory();
        long maxHeapBytes = runtime.maxMemory();
        OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
        return new ProcessSnapshot(
                usedHeapBytes,
                totalHeapBytes,
                maxHeapBytes,
                runtime.availableProcessors(),
                osBean.getSystemLoadAverage()
        );
    }

    public Map<String, EndpointSnapshot> snapshotEndpoints() {
        TreeMap<String, EndpointSnapshot> snapshots = new TreeMap<>();
        for (Map.Entry<String, EndpointMetrics> entry : endpointMetrics.entrySet()) {
            EndpointMetrics endpoint = entry.getValue();
            long requests = endpoint.requestCount.get();
            double averageLatencyMillis = requests == 0
                    ? 0.0
                    : (endpoint.totalLatencyNanos.get() / 1_000_000.0) / requests;
            snapshots.put(entry.getKey(), new EndpointSnapshot(
                    entry.getKey(),
                    requests,
                    endpoint.errorCount.get(),
                    endpoint.activeRequests.get(),
                    endpoint.requestBytes.get(),
                    endpoint.responseBytes.get(),
                    endpoint.rowsRead.get(),
                    endpoint.rowsWritten.get(),
                    averageLatencyMillis,
                    endpoint.lastLatencyMillis,
                    endpoint.lastSeenMillis,
                    endpoint.lastError
            ));
        }
        return snapshots;
    }
}
