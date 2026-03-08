package cis5550.flame;

import java.util.*;
import java.io.*;
import java.nio.charset.StandardCharsets;

import static cis5550.webserver.Server.*;
import cis5550.tools.Logger;
import cis5550.tools.Serializer;
import cis5550.tools.WorkerMetricsRegistry;
import cis5550.kvs.*;

class Worker extends cis5550.generic.Worker {

    private static final Logger logger = Logger.getLogger(Worker.class);
    private static final UUIDGenerator uuidGenerator = new UUIDGenerator();
    private static final String DEFAULT_RUNTIME_ROOT = "runtime";
    private static final Object jarLock = new Object();
    private static final WorkerMetricsRegistry requestMetrics = new WorkerMetricsRegistry();
    private static File myJar;
    private static File runtimeDirectory;
    private static int workerPort = -1;

	public static void main(String[] args) {
        if (args.length != 2 && args.length != 3) {
            System.err.println("Syntax: Worker <port> <coordinatorIP:port> [runtimeDirectory]");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        workerPort = port;
        String[] serverParts = args[1].split(":");
        String coordinatorIP = serverParts[0];
        int coordinatorPort = Integer.parseInt(serverParts[1]);
        runtimeDirectory = initializeRuntimeDirectory(args.length == 3
                ? args[2]
                : DEFAULT_RUNTIME_ROOT + File.separator + "flame-worker-" + port);
        startPingThread(coordinatorIP, coordinatorPort, ""+port, port);

        port(port);
        setupMonitoringEndpoints();

        post("/useJAR", (request,response) -> {
          WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /useJAR", request);
          String jarFileName = sanitizeJarName(request.queryParams("name"));
          boolean error = false;
          String errorMessage = "";
          long responseBytes = 0L;
          if (jarFileName == null) {
              jarFileName = "job-current.jar";
          }
          try {
              File uploadedJar = new File(runtimeDirectory, jarFileName);
              synchronized (jarLock) {
                  cleanupMatchingJars(runtimeDirectory, jarFileName);
                  try (FileOutputStream fos = new FileOutputStream(uploadedJar)) {
                      fos.write(request.bodyAsBytes());
                  }
                  myJar = uploadedJar;
              }
              response.status(200, "OK");
              responseBytes = 2L;
              return "OK";
          } catch (Exception e) {
              error = true;
              errorMessage = e.getMessage();
              response.status(500, "Internal Server Error");
              responseBytes = 5L;
              return "ERROR";
          } finally {
              finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
          }
        });

        post("/cleanupJAR", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /cleanupJAR", request);
            String jarFileName = sanitizeJarName(request.queryParams("name"));
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            try {
                synchronized (jarLock) {
                    if (jarFileName == null) {
                        cleanupMatchingJars(runtimeDirectory, null);
                        myJar = null;
                    } else {
                        File jarToDelete = new File(runtimeDirectory, jarFileName);
                        deleteQuietly(jarToDelete);
                        if (myJar != null && myJar.equals(jarToDelete)) {
                            myJar = null;
                        }
                    }
                }
                response.status(200, "OK");
                responseBytes = 2L;
                return "OK";
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
            }
        });

        postForRDDFlatMap();
        postForRDDMapToPair();
        postForPairRDDFoldByKey();
        postForFromTable();
        postForRDDFlatMapToPair();
        postForPairRDDFlatMap();
        postForPairRDDFlatMapToPair();
        postForRDDDistinct();
        postForPairRDDJoin();
        postForRDDFold();
        postForRDDFilter();
    }

    private static long requestBodyBytes(cis5550.webserver.Request request) {
        byte[] body = request.bodyAsBytes();
        return body == null ? 0L : body.length;
    }

    private static long stringBytes(String value) {
        return value == null ? 0L : value.getBytes(StandardCharsets.UTF_8).length;
    }

    private static WorkerMetricsRegistry.RequestContext beginRequest(String endpoint, cis5550.webserver.Request request) {
        return requestMetrics.beginRequest(endpoint, requestBodyBytes(request));
    }

    private static void finishRequest(WorkerMetricsRegistry.RequestContext context, boolean error,
                                      long responseBytes, long rowsRead, long rowsWritten, String errorMessage) {
        requestMetrics.finishRequest(context, error, responseBytes, rowsRead, rowsWritten, errorMessage);
    }

    private static String activeJarName() {
        synchronized (jarLock) {
            return myJar == null ? "" : myJar.getName();
        }
    }

    private static long activeJarBytes() {
        synchronized (jarLock) {
            return myJar == null || !myJar.exists() ? 0L : myJar.length();
        }
    }

    private static int runtimeJarCount() {
        File[] files = runtimeDirectory.listFiles((dir, name) -> name.endsWith(".jar"));
        return files == null ? 0 : files.length;
    }

    private static String formatBytes(long bytes) {
        if (bytes < 1024L) {
            return bytes + " B";
        }
        double value = bytes;
        String[] units = {"KB", "MB", "GB", "TB"};
        int unitIndex = -1;
        while (value >= 1024.0 && unitIndex < units.length - 1) {
            value /= 1024.0;
            unitIndex++;
        }
        return String.format(Locale.US, "%.1f %s", value, units[unitIndex]);
    }

    private static String formatDuration(long millis) {
        long totalSeconds = millis / 1000L;
        long hours = totalSeconds / 3600L;
        long minutes = (totalSeconds % 3600L) / 60L;
        long seconds = totalSeconds % 60L;
        return String.format(Locale.US, "%02dh %02dm %02ds", hours, minutes, seconds);
    }

    private static String formatTimestamp(long millis) {
        if (millis <= 0L) {
            return "-";
        }
        return new Date(millis).toString();
    }

    private static String escapeHtml(String value) {
        if (value == null) {
            return "";
        }
        return value
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;");
    }

    private static String escapeJson(String value) {
        if (value == null) {
            return "";
        }
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
    }

    private static String buildMetricsPage() {
        WorkerMetricsRegistry.GlobalSnapshot global = requestMetrics.snapshotGlobal();
        WorkerMetricsRegistry.ProcessSnapshot process = requestMetrics.snapshotProcess();
        String activeJar = activeJarName();

        StringBuilder html = new StringBuilder();
        html.append("<html><head><title>Flame Worker Metrics</title>");
        html.append("<meta http-equiv='refresh' content='5'>");
        html.append("<style>");
        html.append("body{font-family:Consolas,monospace;margin:20px;background:#f7f7f7;color:#222;}");
        html.append("h1,h2{margin-bottom:8px;}table{border-collapse:collapse;width:100%;background:#fff;margin-bottom:20px;}");
        html.append("th,td{border:1px solid #ccc;padding:6px 8px;text-align:left;vertical-align:top;}");
        html.append("th{background:#ececec;}code{background:#eee;padding:1px 4px;} .grid{display:grid;grid-template-columns:repeat(2,minmax(240px,1fr));gap:8px 16px;margin-bottom:16px;}");
        html.append("</style></head><body>");
        html.append("<h1>Flame Worker Metrics</h1>");
        html.append("<p><a href='/'>Overview</a> | <a href='/status'>JSON Status</a></p>");
        html.append("<div class='grid'>");
        html.append("<div><strong>Worker Port:</strong> ").append(workerPort).append("</div>");
        html.append("<div><strong>Runtime Directory:</strong> <code>").append(escapeHtml(runtimeDirectory.getAbsolutePath())).append("</code></div>");
        html.append("<div><strong>Uptime:</strong> ").append(formatDuration(global.uptimeMillis)).append("</div>");
        html.append("<div><strong>Active JAR:</strong> <code>").append(escapeHtml(activeJar.isEmpty() ? "(none)" : activeJar)).append("</code></div>");
        html.append("<div><strong>Active JAR Size:</strong> ").append(formatBytes(activeJarBytes())).append("</div>");
        html.append("<div><strong>Runtime JAR Count:</strong> ").append(runtimeJarCount()).append("</div>");
        html.append("<div><strong>Total Requests:</strong> ").append(global.totalRequests).append("</div>");
        html.append("<div><strong>Active Requests:</strong> ").append(global.activeRequests).append("</div>");
        html.append("<div><strong>Total Errors:</strong> ").append(global.totalErrors).append("</div>");
        html.append("<div><strong>Average Latency:</strong> ").append(String.format(Locale.US, "%.2f ms", global.averageLatencyMillis)).append("</div>");
        html.append("<div><strong>Request Bytes:</strong> ").append(formatBytes(global.totalRequestBytes)).append("</div>");
        html.append("<div><strong>Response Bytes:</strong> ").append(formatBytes(global.totalResponseBytes)).append("</div>");
        html.append("<div><strong>Rows Read:</strong> ").append(global.totalRowsRead).append("</div>");
        html.append("<div><strong>Rows Written:</strong> ").append(global.totalRowsWritten).append("</div>");
        html.append("<div><strong>Heap Used:</strong> ").append(formatBytes(process.usedHeapBytes)).append("</div>");
        html.append("<div><strong>Heap Max:</strong> ").append(formatBytes(process.maxHeapBytes)).append("</div>");
        html.append("<div><strong>Processors:</strong> ").append(process.availableProcessors).append("</div>");
        html.append("<div><strong>System Load:</strong> ").append(String.format(Locale.US, "%.2f", process.systemLoadAverage)).append("</div>");
        html.append("</div>");

        html.append("<h2>Endpoint Metrics</h2><table><tr>");
        html.append("<th>Endpoint</th><th>Requests</th><th>Errors</th><th>Active</th><th>Avg ms</th>");
        html.append("<th>Request Bytes</th><th>Response Bytes</th><th>Rows Read</th><th>Rows Written</th><th>Last Seen</th><th>Last Error</th></tr>");
        Map<String, WorkerMetricsRegistry.EndpointSnapshot> endpoints = requestMetrics.snapshotEndpoints();
        if (endpoints.isEmpty()) {
            html.append("<tr><td colspan='11'>No worker activity yet.</td></tr>");
        } else {
            for (WorkerMetricsRegistry.EndpointSnapshot endpoint : endpoints.values()) {
                html.append("<tr><td><code>").append(escapeHtml(endpoint.endpoint)).append("</code></td>");
                html.append("<td>").append(endpoint.requestCount).append("</td>");
                html.append("<td>").append(endpoint.errorCount).append("</td>");
                html.append("<td>").append(endpoint.activeRequests).append("</td>");
                html.append("<td>").append(String.format(Locale.US, "%.2f", endpoint.averageLatencyMillis)).append("</td>");
                html.append("<td>").append(formatBytes(endpoint.requestBytes)).append("</td>");
                html.append("<td>").append(formatBytes(endpoint.responseBytes)).append("</td>");
                html.append("<td>").append(endpoint.rowsRead).append("</td>");
                html.append("<td>").append(endpoint.rowsWritten).append("</td>");
                html.append("<td>").append(escapeHtml(formatTimestamp(endpoint.lastSeenMillis))).append("</td>");
                html.append("<td>").append(escapeHtml(endpoint.lastError == null ? "" : endpoint.lastError)).append("</td></tr>");
            }
        }
        html.append("</table></body></html>");
        return html.toString();
    }

    private static String buildOverviewPage() {
        WorkerMetricsRegistry.GlobalSnapshot global = requestMetrics.snapshotGlobal();
        String activeJar = activeJarName();
        StringBuilder html = new StringBuilder();
        html.append("<html><head><title>Flame Worker</title></head><body>");
        html.append("<h1>Flame Worker</h1>");
        html.append("<p><a href='/metrics'>Metrics</a> | <a href='/status'>JSON Status</a></p>");
        html.append("<ul>");
        html.append("<li>Port: ").append(workerPort).append("</li>");
        html.append("<li>Runtime directory: <code>").append(escapeHtml(runtimeDirectory.getAbsolutePath())).append("</code></li>");
        html.append("<li>Uptime: ").append(formatDuration(global.uptimeMillis)).append("</li>");
        html.append("<li>Active JAR: <code>").append(escapeHtml(activeJar.isEmpty() ? "(none)" : activeJar)).append("</code></li>");
        html.append("<li>Total requests: ").append(global.totalRequests).append("</li>");
        html.append("</ul>");
        html.append("</body></html>");
        return html.toString();
    }

    private static String buildStatusJson() {
        WorkerMetricsRegistry.GlobalSnapshot global = requestMetrics.snapshotGlobal();
        WorkerMetricsRegistry.ProcessSnapshot process = requestMetrics.snapshotProcess();
        return String.format(Locale.US,
                "{\"status\":\"healthy\",\"workerPort\":%d,\"runtimeDirectory\":\"%s\",\"uptimeMillis\":%d," +
                        "\"activeJar\":\"%s\",\"activeJarBytes\":%d,\"runtimeJarCount\":%d," +
                        "\"totalRequests\":%d,\"activeRequests\":%d,\"totalErrors\":%d,\"averageLatencyMillis\":%.2f," +
                        "\"requestBytes\":%d,\"responseBytes\":%d,\"rowsRead\":%d,\"rowsWritten\":%d," +
                        "\"heapUsedBytes\":%d,\"heapMaxBytes\":%d,\"systemLoadAverage\":%.2f}",
                workerPort,
                escapeJson(runtimeDirectory.getAbsolutePath()),
                global.uptimeMillis,
                escapeJson(activeJarName()),
                activeJarBytes(),
                runtimeJarCount(),
                global.totalRequests,
                global.activeRequests,
                global.totalErrors,
                global.averageLatencyMillis,
                global.totalRequestBytes,
                global.totalResponseBytes,
                global.totalRowsRead,
                global.totalRowsWritten,
                process.usedHeapBytes,
                process.maxHeapBytes,
                process.systemLoadAverage
        );
    }

    private static void setupMonitoringEndpoints() {
        get("/", (request, response) -> {
            response.type("text/html");
            return buildOverviewPage();
        });

        get("/metrics", (request, response) -> {
            response.type("text/html");
            return buildMetricsPage();
        });

        get("/status", (request, response) -> {
            response.type("application/json");
            return buildStatusJson();
        });
    }

    private static File initializeRuntimeDirectory(String configuredPath) {
        File directory = new File(configuredPath);
        if (!directory.exists() && !directory.mkdirs()) {
            throw new RuntimeException("Unable to create flame runtime directory: " + directory.getAbsolutePath());
        }
        cleanupMatchingJars(directory, null);
        return directory;
    }

    private static File getActiveJar() throws FileNotFoundException {
        synchronized (jarLock) {
            if (myJar == null || !myJar.exists()) {
                throw new FileNotFoundException("No active job jar is loaded on this worker");
            }
            return myJar;
        }
    }

    private static String sanitizeJarName(String requestedName) {
        if (requestedName == null || requestedName.isBlank()) {
            return null;
        }
        String jarFileName = new File(requestedName).getName();
        if (!jarFileName.endsWith(".jar")) {
            jarFileName = jarFileName + ".jar";
        }
        return jarFileName;
    }

    private static void cleanupMatchingJars(File directory, String fileNameToKeep) {
        File files[] = directory.listFiles((dir, name) ->
                name.endsWith(".jar") && (fileNameToKeep == null || !name.equals(fileNameToKeep)));
        if (files == null) {
            return;
        }
        for (File file : files) {
            deleteQuietly(file);
        }
    }

    private static void deleteQuietly(File file) {
        if (file != null && file.exists() && !file.delete()) {
            logger.error("Unable to delete runtime jar: " + file.getAbsolutePath());
        }
    }

    private static String partitionFunction(String key) {
        if (key == null) {
            return "0";
        }
        return String.valueOf(key.hashCode() % 10);
    }

    private static KVSClient createBufferedKVSClient(String coordinator) {
        return new KVSClient(coordinator, 1000, 30);
    }

    private static class RowEntry {
        final String table;
        final String row;
        final String column;
        final byte[] value;

        private RowEntry(String tableName, String rowName, String columnName, byte[] value) {
            if (tableName == null || rowName == null || columnName == null || value == null) {
                throw new IllegalArgumentException("RowEntry fields cannot be null");
            }
            this.table = tableName;
            this.row = rowName;
            this.column = columnName;
            this.value = value;
        }
    }

    private static void postForRDDFlatMap() {
        post("/rdd/flatMap", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/flatMap", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);

                Map<String, List<RowEntry>> buffer = new HashMap<>();

                FlameRDD.StringToIterable lambda = (FlameRDD.StringToIterable)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    String value = row.get("value");
                    Iterable<String> results = lambda.op(value);
                    if (results != null) {
                        for (String result : results) {
                            String rowKey = uuidGenerator.generateUniqueID();
                            if (rowKey != null) {
                                String partitionKey = partitionFunction(rowKey);
                                buffer.computeIfAbsent(partitionKey, k -> new ArrayList<>())
                                        .add(new RowEntry(outputTable, rowKey, "value", result.getBytes()));
                                rowsWritten++;
                            }
                        }
                    }
                }

                // Batch write for each partition
                for (Map.Entry<String, List<RowEntry>> entry : buffer.entrySet()) {
                    List<RowEntry> partitionData = entry.getValue();
                    for (RowEntry rowEntry : partitionData) {
                        kvs.bufferedPut(rowEntry.table, rowEntry.row, rowEntry.column, rowEntry.value);
                    }
                }
                kvs.flushPutBuffer();
                responseBytes = 2L;
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(400, "Bad Request");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForRDDMapToPair() {
        post("/rdd/mapToPair", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/mapToPair", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");
                kvs = createBufferedKVSClient(kvsCoordinator);

                Map<String, List<RowEntry>> buffer = new HashMap<>();

                FlameRDD.StringToPair lambda = (FlameRDD.StringToPair)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    String value = row.get("value");
                    FlamePair pair = lambda.op(value);
                    if (pair != null) {
                        if (pair._1() != null) {
                            String partitionKey = partitionFunction(pair._1());
                            buffer.computeIfAbsent(partitionKey, k -> new ArrayList<>())
                                    .add(new RowEntry(outputTable, pair._1(), row.key(), pair._2().getBytes()));
                            rowsWritten++;
                        }
                    }
                }

                // Batch write for each partition
                for (Map.Entry<String, List<RowEntry>> entry : buffer.entrySet()) {
                    List<RowEntry> partitionData = entry.getValue();
                    for (RowEntry rowEntry : partitionData) {
                        kvs.bufferedPut(rowEntry.table, rowEntry.row, rowEntry.column, rowEntry.value);
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(400, "Bad Request");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForPairRDDFoldByKey() {
        post("/pairrdd/foldByKey", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /pairrdd/foldByKey", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");
                String zeroElement = request.queryParams("zeroElement");

                kvs = createBufferedKVSClient(kvsCoordinator);

                FlamePairRDD.TwoStringsToString lambda = (FlamePairRDD.TwoStringsToString)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    String accumulator = zeroElement;
                    for (String col : row.columns()) {
                        accumulator = lambda.op(accumulator, row.get(col));
                    }
                    kvs.bufferedPut(outputTable, row.key(), "value", accumulator);
                    rowsWritten++;
                }
                kvs.flushPutBuffer(); // Moved outside of finally
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(400, "Bad Request");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForFromTable() {
        post("/context/fromTable", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /context/fromTable", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);
                FlameContext.RowToString lambda = (FlameContext.RowToString)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    String result = lambda.op(row);
                    if (result != null) {
                        kvs.bufferedPut(outputTable, row.key(), "value", result);
                        rowsWritten++;
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {

                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForRDDFlatMapToPair() {
        post("/rdd/flatMapToPair", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/flatMapToPair", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);

                Map<String, List<RowEntry>> buffer = new HashMap<>();

                FlameRDD.StringToPairIterable lambda = (FlameRDD.StringToPairIterable)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);

                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    for (String col : row.columns()) {
                        String value = row.get(col);
                        Iterable<FlamePair> fpIter = lambda.op(value);
                        for (FlamePair fp : fpIter) {
                            String newCol = uuidGenerator.generateUniqueID();
                            if (newCol != null) {
                                String partitionKey = partitionFunction(fp._1());
                                buffer.computeIfAbsent(partitionKey, k -> new ArrayList<>())
                                        .add(new RowEntry(outputTable, fp._1(), newCol, fp._2().getBytes()));
                                rowsWritten++;
                            }
                        }
                    }
                }
                for (Map.Entry<String, List<RowEntry>> entry : buffer.entrySet()) {
                    List<RowEntry> partitionData = entry.getValue();
                    for (RowEntry rowEntry : partitionData) {
                        kvs.bufferedPut(rowEntry.table, rowEntry.row, rowEntry.column, rowEntry.value);
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(400, "Bad Request");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {

                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForPairRDDFlatMap() {
        post("/pairrdd/flatMap", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /pairrdd/flatMap", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);
                Map<String, List<RowEntry>> buffer = new HashMap<>();

                FlamePairRDD.PairToStringIterable lambda = (FlamePairRDD.PairToStringIterable)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());
                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);

                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    for (String col : row.columns()) {
                        FlamePair pair = new FlamePair(row.key(), row.get(col));
                        Iterable<String> strings = lambda.op(pair);
                        if (strings != null) {
                            for (String str : strings) {
                                if (str != null) {
                                    String newKey = uuidGenerator.generateUniqueID();
                                    if (newKey != null) {
                                        String partitionKey = partitionFunction(newKey);
                                        buffer.computeIfAbsent(partitionKey, k -> new ArrayList<>())
                                                .add(new RowEntry(outputTable, newKey, "value", str.getBytes()));
                                        rowsWritten++;
                                    }
                                }
                            }
                        }
                    }
                }

                // Batch write for each partition
                for (Map.Entry<String, List<RowEntry>> entry : buffer.entrySet()) {
                    List<RowEntry> partitionData = entry.getValue();
                    for (RowEntry rowEntry : partitionData) {
                        kvs.bufferedPut(rowEntry.table, rowEntry.row, rowEntry.column, rowEntry.value);
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = stringBytes("ERROR: " + e.getMessage());
                return "ERROR: " + e.getMessage();
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForPairRDDFlatMapToPair() {
        post("/pairrdd/flatMapToPair", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /pairrdd/flatMapToPair", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);
                Map<String, List<RowEntry>> buffer = new HashMap<>();

                FlamePairRDD.PairToPairIterable lambda = (FlamePairRDD.PairToPairIterable)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());
                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);

                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    for (String col : row.columns()) {
                        FlamePair pair = new FlamePair(row.key(), row.get(col));
                        Iterable<FlamePair> pairs = lambda.op(pair);
                        for (FlamePair p : pairs) {
                            String newKey = uuidGenerator.generateUniqueID();
                            if (newKey != null) {
                                String partitionKey = partitionFunction(p._1());
                                buffer.computeIfAbsent(partitionKey, k -> new ArrayList<>())
                                        .add(new RowEntry(outputTable, p._1(), newKey, p._2().getBytes()));
                                rowsWritten++;
                            }
                        }
                    }
                }

                // Batch write for each partition
                for (Map.Entry<String, List<RowEntry>> entry : buffer.entrySet()) {
                    List<RowEntry> partitionData = entry.getValue();
                    for (RowEntry rowEntry : partitionData) {
                        kvs.bufferedPut(rowEntry.table, rowEntry.row, rowEntry.column, rowEntry.value);
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = stringBytes("ERROR: " + e.getMessage());
                return "ERROR: " + e.getMessage();
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForRDDDistinct() {
        post("/rdd/distinct", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/distinct", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);
                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    for (String col : row.columns()) {
                        String value = row.get(col);
                        kvs.bufferedPut(outputTable, value, "value", value);
                        rowsWritten++;
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                logger.error("Error in distinct operation", e);
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = stringBytes("ERROR: " + e.getMessage());
                return "ERROR: " + e.getMessage();
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForPairRDDJoin() {
        post("/pairrdd/join", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /pairrdd/join", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String otherTable = request.queryParams("otherTable");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                Iterator<Row> otherIter = kvs.scan(otherTable, fromKey, toKey);

                Map<String, Row> otherTableRowMap = new HashMap<>();
                while (otherIter.hasNext()) {
                    Row row = otherIter.next();
                    rowsRead++;
                    otherTableRowMap.put(row.key(), row);
                }

                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    Row otherRow = otherTableRowMap.get(row.key());
                    if (otherRow != null) {
                        for (String col : row.columns()) {
                            for (String otherCol : otherRow.columns()) {
                                kvs.bufferedPut(outputTable, row.key(), uuidGenerator.generateUniqueID(), row.get(col)
                                + "," + otherRow.get(otherCol));
                                rowsWritten++;
                            }
                        }
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                logger.error("Error in join operation", e);
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = stringBytes("ERROR: " + e.getMessage());
                return "ERROR: " + e.getMessage();
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForRDDFold() {
        post("/rdd/fold", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/fold", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");
                String zeroElement = request.queryParams("zeroElement");

                kvs = createBufferedKVSClient(kvsCoordinator);

                FlamePairRDD.TwoStringsToString lambda = (FlamePairRDD.TwoStringsToString)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());

                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                String accumulator = zeroElement;
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    for (String col : row.columns()) {
                        accumulator = lambda.op(accumulator, row.get(col));
                    }
                    kvs.bufferedPut(outputTable, row.key(), "value", accumulator);
                    rowsWritten++;
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return null;
        });
    }

    private static void postForRDDFilter() {
        post("/rdd/filter", (request, response) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("POST /rdd/filter", request);
            KVSClient kvs = null;
            boolean error = false;
            String errorMessage = "";
            long rowsRead = 0L;
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                String inputTable = request.queryParams("input");
                String outputTable = request.queryParams("output");
                String kvsCoordinator = request.queryParams("kvs");
                String fromKey = "".equals(request.queryParams("fromKey")) ? null : request.queryParams("fromKey");
                String toKey = "".equals(request.queryParams("toKey")) ? null : request.queryParams("toKey");

                kvs = createBufferedKVSClient(kvsCoordinator);

                FlameRDD.StringToBoolean lambda = (FlameRDD.StringToBoolean)
                        Serializer.byteArrayToObject(request.bodyAsBytes(), getActiveJar());
                Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
                while (iter.hasNext()) {
                    Row row = iter.next();
                    rowsRead++;
                    String value = row.get("value");
                    if (value != null) {
                        boolean keep = lambda.op(value);
                        if (keep) {
                            kvs.bufferedPut(outputTable, row.key(), "value", value);
                            rowsWritten++;
                        }
                    }
                }
                kvs.flushPutBuffer();
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                response.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                if (kvs != null) {
                    try {
                        kvs.closeBuffer();
                    } catch (Exception e) {
                        logger.error("Error closing KVS client", e);
                    }
                }
                finishRequest(metricsContext, error, responseBytes, rowsRead, error ? 0L : rowsWritten, errorMessage);
            }
            response.status(200, "OK");
            return "OK";
        });
    }
}
