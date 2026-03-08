package cis5550.kvs;

import cis5550.test.KvsBenchmark;
import cis5550.tools.KeyEncoder;
import cis5550.tools.Logger;
import cis5550.tools.WorkerMetricsRegistry;
import cis5550.webserver.Server;

import static cis5550.webserver.Server.*;
import java.io.*;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.stream.Stream;

public class Worker extends cis5550.generic.Worker {

    private static final Logger logger = Logger.getLogger(Worker.class);

    private static TableHandler tableHandler;

    private static String storageDirectory = "";
    private static String workerID = "";
    private static int workerPort = -1;

    private static final WorkerMetricsRegistry requestMetrics = new WorkerMetricsRegistry();
    private static final ConcurrentHashMap<String, TableMetrics> tableMetrics = new ConcurrentHashMap<>();

    private static final class TableMetrics {
        private final AtomicLong readRequests = new AtomicLong();
        private final AtomicLong writeRequests = new AtomicLong();
        private final AtomicLong rowsRead = new AtomicLong();
        private final AtomicLong rowsWritten = new AtomicLong();
        private final AtomicLong bytesRead = new AtomicLong();
        private final AtomicLong bytesWritten = new AtomicLong();
        private volatile long lastUpdatedMillis;
    }

    private static final class TableMetricsSnapshot {
        private final String name;
        private final String type;
        private final long rowCount;
        private final long diskBytes;
        private final long readRequests;
        private final long writeRequests;
        private final long rowsRead;
        private final long rowsWritten;
        private final long bytesRead;
        private final long bytesWritten;
        private final long lastUpdatedMillis;

        private TableMetricsSnapshot(String name, String type, long rowCount, long diskBytes,
                                     long readRequests, long writeRequests, long rowsRead,
                                     long rowsWritten, long bytesRead, long bytesWritten,
                                     long lastUpdatedMillis) {
            this.name = name;
            this.type = type;
            this.rowCount = rowCount;
            this.diskBytes = diskBytes;
            this.readRequests = readRequests;
            this.writeRequests = writeRequests;
            this.rowsRead = rowsRead;
            this.rowsWritten = rowsWritten;
            this.bytesRead = bytesRead;
            this.bytesWritten = bytesWritten;
            this.lastUpdatedMillis = lastUpdatedMillis;
        }
    }

    public static void main(String[] args) {
        String[] coordinatorInfo = {};
        int portNumber = 0;
        String coordinatorIP = "";
        int coordinatorPort = 0;
        try {
            portNumber = Integer.parseInt(args[0]);
            workerPort = portNumber;
            storageDirectory = args[1];
            coordinatorInfo = args[2].split(":");
            coordinatorIP = coordinatorInfo[0];
            coordinatorPort = Integer.parseInt(coordinatorInfo[1]);
        } catch (NumberFormatException e) {
            logger.info("Error with kvs Worker: " + e.getMessage());
            System.exit(-1);
        }

        port(portNumber);

        File workerDir = new File(storageDirectory);
        if (!workerDir.exists()) {
            workerDir.mkdirs();
        }

        try {
            tableHandler = new TableHandler(storageDirectory);
        } catch (Exception e) {
            System.exit(-1);
        }

        File idFile = new File(storageDirectory + "/id");
        String id = "";

        // If the ID file exists, read the worker ID from it
        if (idFile.exists() && idFile.isFile()) {
            try (BufferedReader reader = new BufferedReader(new FileReader(idFile))) {
                id = reader.readLine();
            } catch (IOException e) {
                System.exit(-1);
            }
        }

        if (id == null || id.isBlank()) {
            id = generateRandomId();
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(idFile))) {
                writer.write(id);
            } catch (IOException e) {
                logger.info(" Error writing to file: " + e.getMessage());
                System.exit(-1);
            }
        }

        workerID = id;

        startPingThread(coordinatorIP, coordinatorPort, id, portNumber);

        setupMonitoringEndpoints();

        putDataToTable();
        getDataFromTable();
        getTableInfo();
        getListOfRowsFromTable();
        getRowFromTable();
        getTable();
        putTable();
        putPersistentTable();
        putRowsInTable();
        getRowCountOfTable();
        renameTable();
        deleteTable();
    }

    public static String generateRandomId() {
        return WorkerIdUtil.randomId();
    }

    private static String getId() {return workerID;}

    private static long requestBodyBytes(cis5550.webserver.Request request) {
        byte[] body = request.bodyAsBytes();
        return body == null ? 0L : body.length;
    }

    private static long stringBytes(String value) {
        return value == null ? 0L : value.getBytes(StandardCharsets.UTF_8).length;
    }

    private static void recordTableRead(String tableName, long bytes, long rows) {
        TableMetrics metrics = tableMetrics.computeIfAbsent(tableName, key -> new TableMetrics());
        metrics.readRequests.incrementAndGet();
        metrics.bytesRead.addAndGet(Math.max(0L, bytes));
        metrics.rowsRead.addAndGet(Math.max(0L, rows));
        metrics.lastUpdatedMillis = System.currentTimeMillis();
    }

    private static void recordTableWrite(String tableName, long bytes, long rows) {
        TableMetrics metrics = tableMetrics.computeIfAbsent(tableName, key -> new TableMetrics());
        metrics.writeRequests.incrementAndGet();
        metrics.bytesWritten.addAndGet(Math.max(0L, bytes));
        metrics.rowsWritten.addAndGet(Math.max(0L, rows));
        metrics.lastUpdatedMillis = System.currentTimeMillis();
    }

    private static void renameTableMetrics(String oldName, String newName) {
        TableMetrics metrics = tableMetrics.remove(oldName);
        if (metrics != null) {
            tableMetrics.put(newName, metrics);
        }
    }

    private static void removeTableMetrics(String tableName) {
        tableMetrics.remove(tableName);
    }

    private static SortedMap<String, TableMetricsSnapshot> snapshotTableMetrics() {
        SortedMap<String, TableMetricsSnapshot> snapshots = new TreeMap<>();

        for (Map.Entry<String, ConcurrentHashMap<String, Row>> entry : tableHandler.getInMemoryTableMap().entrySet()) {
            TableMetrics metrics = tableMetrics.get(entry.getKey());
            snapshots.put(entry.getKey(), new TableMetricsSnapshot(
                    entry.getKey(),
                    "memory",
                    entry.getValue().size(),
                    0L,
                    metrics == null ? 0L : metrics.readRequests.get(),
                    metrics == null ? 0L : metrics.writeRequests.get(),
                    metrics == null ? 0L : metrics.rowsRead.get(),
                    metrics == null ? 0L : metrics.rowsWritten.get(),
                    metrics == null ? 0L : metrics.bytesRead.get(),
                    metrics == null ? 0L : metrics.bytesWritten.get(),
                    metrics == null ? 0L : metrics.lastUpdatedMillis
            ));
        }

        File[] files = new File(storageDirectory).listFiles();
        if (files != null) {
            for (File file : files) {
                if (!file.isFile() || "id".equals(file.getName())) {
                    continue;
                }
                try {
                    PersistentTable table = tableHandler.getPersistentTable(file.getName());
                    TableMetrics metrics = tableMetrics.get(file.getName());
                    snapshots.put(file.getName(), new TableMetricsSnapshot(
                            file.getName(),
                            "persistent",
                            table == null ? 0L : table.size(),
                            file.length(),
                            metrics == null ? 0L : metrics.readRequests.get(),
                            metrics == null ? 0L : metrics.writeRequests.get(),
                            metrics == null ? 0L : metrics.rowsRead.get(),
                            metrics == null ? 0L : metrics.rowsWritten.get(),
                            metrics == null ? 0L : metrics.bytesRead.get(),
                            metrics == null ? 0L : metrics.bytesWritten.get(),
                            metrics == null ? 0L : metrics.lastUpdatedMillis
                    ));
                } catch (Exception e) {
                    logger.error("Unable to read table metrics for " + file.getName(), e);
                }
            }
        }

        return snapshots;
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
        SortedMap<String, TableMetricsSnapshot> tables = snapshotTableMetrics();

        long persistentTableCount = 0L;
        long inMemoryTableCount = 0L;
        long totalRows = 0L;
        long totalDiskBytes = 0L;
        for (TableMetricsSnapshot table : tables.values()) {
            if ("persistent".equals(table.type)) {
                persistentTableCount++;
            } else {
                inMemoryTableCount++;
            }
            totalRows += table.rowCount;
            totalDiskBytes += table.diskBytes;
        }

        StringBuilder html = new StringBuilder();
        html.append("<html><head><title>KVS Worker Metrics</title>");
        html.append("<meta http-equiv='refresh' content='5'>");
        html.append("<style>");
        html.append("body{font-family:Consolas,monospace;margin:20px;background:#f7f7f7;color:#222;}");
        html.append("h1,h2{margin-bottom:8px;}table{border-collapse:collapse;width:100%;background:#fff;margin-bottom:20px;}");
        html.append("th,td{border:1px solid #ccc;padding:6px 8px;text-align:left;vertical-align:top;}");
        html.append("th{background:#ececec;}code{background:#eee;padding:1px 4px;} .grid{display:grid;grid-template-columns:repeat(2,minmax(240px,1fr));gap:8px 16px;margin-bottom:16px;}");
        html.append("</style></head><body>");
        html.append("<h1>KVS Worker Metrics</h1>");
        html.append("<p><a href='/'>Table View</a> | <a href='/status'>JSON Status</a></p>");
        html.append("<div class='grid'>");
        html.append("<div><strong>Worker ID:</strong> <code>").append(escapeHtml(getId())).append("</code></div>");
        html.append("<div><strong>Port:</strong> ").append(workerPort).append("</div>");
        html.append("<div><strong>Storage Directory:</strong> <code>").append(escapeHtml(storageDirectory)).append("</code></div>");
        html.append("<div><strong>Uptime:</strong> ").append(formatDuration(global.uptimeMillis)).append("</div>");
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
        html.append("<div><strong>Persistent Tables:</strong> ").append(persistentTableCount).append("</div>");
        html.append("<div><strong>In-Memory Tables:</strong> ").append(inMemoryTableCount).append("</div>");
        html.append("<div><strong>Total Rows On Worker:</strong> ").append(totalRows).append("</div>");
        html.append("<div><strong>Persistent Disk Usage:</strong> ").append(formatBytes(totalDiskBytes)).append("</div>");
        html.append("</div>");

        html.append("<h2>Endpoint Metrics</h2><table><tr>");
        html.append("<th>Endpoint</th><th>Requests</th><th>Errors</th><th>Active</th><th>Avg ms</th>");
        html.append("<th>Request Bytes</th><th>Response Bytes</th><th>Rows Read</th><th>Rows Written</th><th>Last Seen</th><th>Last Error</th></tr>");
        Map<String, WorkerMetricsRegistry.EndpointSnapshot> endpoints = requestMetrics.snapshotEndpoints();
        if (endpoints.isEmpty()) {
            html.append("<tr><td colspan='11'>No request traffic yet.</td></tr>");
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
        html.append("</table>");

        html.append("<h2>Table Metrics</h2><table><tr>");
        html.append("<th>Table</th><th>Type</th><th>Rows</th><th>Disk</th><th>Read Ops</th><th>Write Ops</th>");
        html.append("<th>Rows Read</th><th>Rows Written</th><th>Bytes Read</th><th>Bytes Written</th><th>Last Updated</th></tr>");
        if (tables.isEmpty()) {
            html.append("<tr><td colspan='11'>No tables loaded on this worker.</td></tr>");
        } else {
            for (TableMetricsSnapshot table : tables.values()) {
                html.append("<tr><td><code>").append(escapeHtml(table.name)).append("</code></td>");
                html.append("<td>").append(table.type).append("</td>");
                html.append("<td>").append(table.rowCount).append("</td>");
                html.append("<td>").append(formatBytes(table.diskBytes)).append("</td>");
                html.append("<td>").append(table.readRequests).append("</td>");
                html.append("<td>").append(table.writeRequests).append("</td>");
                html.append("<td>").append(table.rowsRead).append("</td>");
                html.append("<td>").append(table.rowsWritten).append("</td>");
                html.append("<td>").append(formatBytes(table.bytesRead)).append("</td>");
                html.append("<td>").append(formatBytes(table.bytesWritten)).append("</td>");
                html.append("<td>").append(escapeHtml(formatTimestamp(table.lastUpdatedMillis))).append("</td></tr>");
            }
        }
        html.append("</table></body></html>");
        return html.toString();
    }

    private static String buildStatusJson() {
        WorkerMetricsRegistry.GlobalSnapshot global = requestMetrics.snapshotGlobal();
        WorkerMetricsRegistry.ProcessSnapshot process = requestMetrics.snapshotProcess();
        SortedMap<String, TableMetricsSnapshot> tables = snapshotTableMetrics();

        long persistentTableCount = 0L;
        long inMemoryTableCount = 0L;
        long totalRows = 0L;
        long totalDiskBytes = 0L;
        for (TableMetricsSnapshot table : tables.values()) {
            if ("persistent".equals(table.type)) {
                persistentTableCount++;
            } else {
                inMemoryTableCount++;
            }
            totalRows += table.rowCount;
            totalDiskBytes += table.diskBytes;
        }

        return String.format(Locale.US,
                "{\"status\":\"healthy\",\"workerId\":\"%s\",\"port\":%d,\"storageDirectory\":\"%s\",\"uptimeMillis\":%d," +
                        "\"totalRequests\":%d,\"activeRequests\":%d,\"totalErrors\":%d,\"averageLatencyMillis\":%.2f," +
                        "\"requestBytes\":%d,\"responseBytes\":%d,\"rowsRead\":%d,\"rowsWritten\":%d," +
                        "\"heapUsedBytes\":%d,\"heapMaxBytes\":%d,\"systemLoadAverage\":%.2f," +
                        "\"persistentTableCount\":%d,\"inMemoryTableCount\":%d,\"totalRows\":%d,\"persistentDiskBytes\":%d}",
                escapeJson(getId()),
                workerPort,
                escapeJson(storageDirectory),
                global.uptimeMillis,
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
                process.systemLoadAverage,
                persistentTableCount,
                inMemoryTableCount,
                totalRows,
                totalDiskBytes
        );
    }

    private static WorkerMetricsRegistry.RequestContext beginRequest(String endpoint, cis5550.webserver.Request request) {
        return requestMetrics.beginRequest(endpoint, requestBodyBytes(request));
    }

    private static void finishRequest(WorkerMetricsRegistry.RequestContext context, boolean error,
                                      long responseBytes, long rowsRead, long rowsWritten, String errorMessage) {
        requestMetrics.finishRequest(context, error, responseBytes, rowsRead, rowsWritten, errorMessage);
    }

    private static void setupMonitoringEndpoints() {
        get("/metrics", (request, response) -> {
            response.type("text/html");
            return buildMetricsPage();
        });

        get("/status", (request, response) -> {
            response.type("application/json");
            return buildStatusJson();
        });
    }

//    private static void setupBenchMark() {
//        KvsBenchmark benchmark = new KvsBenchmark();
//
//        get("/benchmark", ((request, response) -> {
//            response.type("text/html");
//            return
//        }));
//    }

    public static void putDataToTable() {
        put("/data/:T/:R/:C", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /data/:T/:R/:C", req);
            String tableName = req.params("T");
            String rowKey = req.params("R");
            String columnKey = req.params("C");
            byte[] data = req.bodyAsBytes();
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;

            try {
                Row row = new Row(rowKey);
                row.put(columnKey, data);
                tableHandler.putRow(tableName, row);
                recordTableWrite(tableName, data == null ? 0L : data.length, 1L);
                res.status(200, "OK");
                responseBytes = 2L;
                return "OK";
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, error ? 0L : 1L, errorMessage);
            }
        });
    }

    public static void getDataFromTable() {
        get("/data/:T/:R/:C", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("GET /data/:T/:R/:C", req);
            String tableName = req.params("T");
            String rowKey = req.params("R");
            String columnKey = req.params("C");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            long rowsRead = 0L;

            try {
                if (tableName == null) {
                    res.status(404, "Not Found");
                    responseBytes = 9L;
                    return "NOT FOUND";
                }
                Row row = tableHandler.getRow(tableName, rowKey);
                byte[] data = null;
                if (row == null) {
                    res.status(404, "Not Found");
                    responseBytes = 9L;
                    return "NOT FOUND";
                } else {
                    data = row.getBytes(columnKey);
                }
                if (data == null) {
                    res.status(404, "Not Found");
                    responseBytes = 9L;
                    return "NOT FOUND";
                }
                res.bodyAsBytes(data);
                responseBytes = data.length;
                rowsRead = 1L;
                recordTableRead(tableName, data.length, 1L);
                return null;
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, rowsRead, 0L, errorMessage);
            }
        });
    }

    public static void getTableInfo() {
        get("/", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("GET /", req);
            StringBuilder html = new StringBuilder();
            html.append("<html><body><h1>Table List</h1>");
            html.append("<p><a href='/metrics'>Worker metrics</a> | <a href='/status'>JSON status</a></p>");
            html.append("<table border='1'>");
            html.append("<tr><th>Name</th><th>Keys</th></tr>");
            boolean error = false;
            String errorMessage = "";
            try {
                for (Map.Entry<String, ConcurrentHashMap<String, Row>> entry : tableHandler.getInMemoryTableMap().entrySet()) {
                    String tableName = entry.getKey();
                    int rowCount = entry.getValue().size();
                    html.append("<tr>")
                            .append("<td><a href='/view/").append(tableName).append("'>")
                            .append(tableName).append("</a></td>")
                            .append("<td>").append(rowCount).append("</td>")
                            .append("</tr>");
                }
                try {
                    if (tableHandler != null) {
                        File[] files = new File(storageDirectory).listFiles();
                        if (files != null) {
                            for (File file : files) {
                                if (file.isFile() && !file.getName().equals("id")) {
                                    String tableName = file.getName();
                                    PersistentTable table = tableHandler.getPersistentTable(tableName);
                                    int rowCount = table.size();
                                    html.append("<tr>")
                                            .append("<td><a href='/view/").append(tableName).append("'>")
                                            .append(tableName).append("</a></td>")
                                            .append("<td>").append(rowCount).append("</td>")
                                            .append("</tr>");
                                }
                            }
                        }
                    }
                } catch (Exception e) {
                    logger.error("Error reading persistent table", e);
                    error = true;
                    errorMessage = e.getMessage();
                }

                html.append("</table></body></html>");
                res.type("text/html");
                res.status(200, "OK");
                return html.toString();
            } finally {
                finishRequest(metricsContext, error, stringBytes(html.toString()), 0L, 0L, errorMessage);
            }
        });
    }

    public static void getListOfRowsFromTable() {
        get("/view/:tableName", (req, res) -> {
            String tableName = req.params("tableName");
            String fromRow = req.queryParams("fromRow");
            int pageSize = 10;

            StringBuilder html = new StringBuilder();
            html.append("<head><title>Table view</title></head>");
            html.append("<body><h3>Table: ").append(tableName).append("</h3>");
            html.append("<table border='1'>\n");

            TreeSet<String> rowKeys = new TreeSet<>();
            TreeSet<String> columnNames = new TreeSet<>();

            try {
                if (tableName.startsWith("pt-")) {
                    PersistentTable table = tableHandler.getPersistentTable(tableName);
                    for (Enumeration<String> e = table.getKeys(); e.hasMoreElements();) {
                        String key = e.nextElement();
                        if (fromRow == null || key.compareTo(fromRow) > 0) {
                            rowKeys.add(key);
                        }
                    }
                } else {
                    ConcurrentHashMap<String, Row> table = tableHandler.getInMemoryTable(tableName);
                    if (table != null) {
                        for (String key : table.keySet()) {
                            if (fromRow == null || key.compareTo(fromRow) > 0) {
                                rowKeys.add(key);
                            }
                        }
                    }
                }

                Iterator<String> keyIter = rowKeys.iterator();
                int count = 0;
                while (keyIter.hasNext() && count < pageSize) {
                    String key = keyIter.next();
                    Row row = tableHandler.getRow(tableName, key);
                    if (row != null) {
                        columnNames.addAll(row.columns());
                    }
                    count++;
                }

                html.append("<tr><th>Key</th>");
                for (String column : columnNames) {
                    html.append("<th>").append(column).append("</th>");
                }
                html.append("</tr>\n");

                keyIter = rowKeys.iterator();
                count = 0;
                String nextKey = null;
                while (keyIter.hasNext() && count < pageSize) {
                    String key = keyIter.next();
                    Row row = tableHandler.getRow(tableName, key);
                    if (row != null) {
                        html.append("<tr><td>").append(key).append("</td>");
                        for (String column : columnNames) {
                            String value = row.get(column);
                            html.append("<td>").append(value != null ? value : "").append("</td>");
                        }
                        html.append("</tr>\n");
                    }
                    count++;
                    if (keyIter.hasNext() && count == pageSize) {
                        nextKey = keyIter.next();
                    }
                }

                html.append("</table>");

                if (nextKey != null) {
                    html.append("<p><a href='/view/").append(tableName)
                            .append("?fromRow=").append(URLEncoder.encode(nextKey, "UTF-8"))
                            .append("'>next</a></p>");
                }

            } catch (Exception e) {
                logger.error("Error showing content of table", e);
                return "Error：" + e.getMessage();
            }

            html.append("</body></html>");
            res.type("text/html");
            return html.toString();
        });
    }

    public static void putPersistentTable() {
        put("/persist/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /persist/:T", req);
            String tableName = req.params("T");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            try {
                if (tableHandler.containsKey(tableName)) {
                    res.status(403, "FORBIDDEN");
                    responseBytes = 9L;
                    return "FORBIDDEN";
                } else {
                    tableHandler.createTableIfNecessary(tableName);
                    res.status(200, "OK");
                    responseBytes = 2L;
                    return "OK";
                }
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
            }
        });
    }

    public static void getRowFromTable() {
        get("/data/:T/:R", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("GET /data/:T/:R", req);
            String tableName = req.params("T");
            String rowKey = req.params("R");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            long rowsRead = 0L;
            try {
                if (tableHandler.containsKey(tableName)) {
                    if (tableName.startsWith("pt-")) {
                        PersistentTable table = tableHandler.getPersistentTable(tableName);
                        if (table.containsKey(rowKey)) {
                            Row row = table.getRow(rowKey);
                            byte[] rowBytes = row.toByteArray();
                            res.bodyAsBytes(rowBytes);
                            res.status(200, "OK");
                            responseBytes = rowBytes.length;
                            rowsRead = 1L;
                            recordTableRead(tableName, rowBytes.length, 1L);
                            return null;
                        } else {
                            res.status(404, "NOT FOUND");
                            responseBytes = 9L;
                            return "NOT FOUND";
                        }
                    } else {
                        ConcurrentHashMap<String, Row> table = tableHandler.getInMemoryTable(tableName);
                        if (table.containsKey(rowKey)) {
                            Row row = table.get(rowKey);
                            byte[] rowBytes = row.toByteArray();
                            res.bodyAsBytes(rowBytes);
                            res.status(200, "OK");
                            responseBytes = rowBytes.length;
                            rowsRead = 1L;
                            recordTableRead(tableName, rowBytes.length, 1L);
                            return null;
                        } else {
                            res.status(404, "NOT FOUND");
                            responseBytes = 9L;
                            return "NOT FOUND";
                        }
                    }
                } else {
                    res.status(404, "NOT FOUND");
                    responseBytes = 9L;
                    return "NOT FOUND";
                }
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, rowsRead, 0L, errorMessage);
            }
        });
    }

    public static void getTable() {
        get("/data/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("GET /data/:T", req);
            String tableName = req.params("T");
            String startRow = req.queryParams("startRow");
            String endRowExclusive = req.queryParams("endRowExclusive");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            long rowsRead = 0L;

            try {
                if (!tableHandler.containsKey(tableName)) {
                    res.status(404, "NOT FOUND");
                    responseBytes = 9L;
                    return "NOT FOUND";
                }

                if (tableName.startsWith("pt-")) {
                    PersistentTable table = tableHandler.getPersistentTable(tableName);
                    for (Enumeration<String> e = table.getKeys(); e.hasMoreElements(); ) {
                        String rowKey = e.nextElement();
                        if ((startRow == null || startRow.isEmpty() || startRow.compareTo(rowKey) < 0) &&
                        (endRowExclusive == null || endRowExclusive.isEmpty() || endRowExclusive.compareTo(rowKey) > 0)) {
                            Row row = table.getRow(rowKey);
                            byte[] rowBytes = row.toByteArray();
                            res.write(rowBytes);
                            res.write("\n".getBytes(StandardCharsets.UTF_8));
                            responseBytes += rowBytes.length + 1L;
                            rowsRead++;
                        }
                    }
                    res.write("\n".getBytes(StandardCharsets.UTF_8));
                    responseBytes += 1L;
                } else {
                    ConcurrentHashMap<String, Row> table = tableHandler.getInMemoryTable(tableName);
                    if (table != null) {
                        for (String rowKey : table.keySet()) {
                            if ((startRow != null && rowKey.compareTo(startRow) < 0) ||
                                    (endRowExclusive != null && rowKey.compareTo(endRowExclusive) >= 0)) {
                                continue;
                            }
                            Row row = table.get(rowKey);
                            byte[] rowBytes = row.toByteArray();
                            res.write(rowBytes);
                            res.write("\n".getBytes(StandardCharsets.UTF_8));
                            responseBytes += rowBytes.length + 1L;
                            rowsRead++;
                        }
                        res.write("\n".getBytes(StandardCharsets.UTF_8));
                        responseBytes += 1L;
                    }
                }
                if (rowsRead > 0L) {
                    recordTableRead(tableName, responseBytes, rowsRead);
                }
                res.status(200, "OK");
                return null;
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, rowsRead, 0L, errorMessage);
            }
        });
    }

    public static void putTable() {
        put("/data/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /data/:T", req);
            String tableName = req.params("T");
            byte[] body = req.bodyAsBytes();
            boolean error = false;
            String errorMessage = "";
            long rowsWritten = 0L;
            long responseBytes = 0L;
            try {
                tableHandler.createTableIfNecessary(tableName);
                InputStream is = new ByteArrayInputStream(body);
                while (is.available() > 0) {
                    Row row = Row.readFrom(is);
                    if (row != null) {
                        tableHandler.putRow(tableName, row);
                        rowsWritten++;
                    }
                }
                recordTableWrite(tableName, body == null ? 0L : body.length, rowsWritten);
                res.status(200, "OK");
                responseBytes = 2L;
                return "OK";
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, error ? 0L : rowsWritten, errorMessage);
            }
        });
    }

    private static void putRowsInTable() {
        put("/data/put-rows/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /data/put-rows/:T", req);
            String tableName = req.params("T");
            byte[] body = req.bodyAsBytes();
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            long rowsWritten = 0L;

            try {
                InputStream is = new ByteArrayInputStream(body);
                List<Row> rows = new ArrayList<>();
                while (is.available() > 0) {
                    Row row = Row.readFrom(is);
                    if (row != null) {
                        rows.add(row);
                    }
                }
                tableHandler.createTableIfNecessary(tableName);
                tableHandler.putRows(tableName, rows);
                rowsWritten = rows.size();
                recordTableWrite(tableName, body == null ? 0L : body.length, rowsWritten);
                res.status(200, "OK");
                responseBytes = 2L;
                return "OK";
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, error ? 0L : rowsWritten, errorMessage);
            }
        });
    }

    public static void getRowCountOfTable() {
        get("/count/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("GET /count/:T", req);
            String tableName = req.params("T");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            try {
                if (tableHandler.containsKey(tableName)) {
                    int count;
                    if (tableName.startsWith("pt-")) {
                        PersistentTable table = tableHandler.getPersistentTable(tableName);
                        count = table.size();
                    } else {
                        ConcurrentHashMap<String, Row> table = tableHandler.getInMemoryTable(tableName);
                        count = table.size();
                    }
                    byte[] countBytes = String.valueOf(count).getBytes(StandardCharsets.UTF_8);
                    res.bodyAsBytes(countBytes);
                    res.status(200, "OK");
                    responseBytes = countBytes.length;
                    return null;
                } else {
                    res.status(404, "NOT FOUND");
                    responseBytes = 9L;
                    return "NOT FOUND";
                }
            } catch (Exception e) {
                error = true;
                errorMessage = e.getMessage();
                res.status(500, "Internal Server Error");
                responseBytes = 5L;
                return "ERROR";
            } finally {
                finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
            }
        });
    }

    public static void renameTable() {
        put("/rename/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /rename/:T", req);
            String oldName = req.params("T");
            String newName = req.body().trim();
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            synchronized (tableHandler) {
                try {
                    if (tableHandler.containsKey(oldName)) {
                        try {
                            tableHandler.rename(oldName, newName);
                            renameTableMetrics(oldName, newName);
                            res.status(200, "OK");
                            responseBytes = 2L;
                            return "OK";
                        } catch (FileAlreadyExistsException e) {
                            error = true;
                            errorMessage = e.getMessage();
                            res.status(409, "Conflict");
                            responseBytes = 8L;
                            return "Conflict";
                        } catch (IOException e) {
                            error = true;
                            errorMessage = e.getMessage();
                            res.status(500, "Internal Server Error");
                            responseBytes = stringBytes("Internal Server Error");
                            return "Internal Server Error";
                        }
                    } else {
                        res.status(404, "NOT FOUND");
                        responseBytes = 9L;
                        return "NOT FOUND";
                    }
                } finally {
                    finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
                }
            }
        });
    }

    public static void deleteTable() {
        put("/delete/:T", (req, res) -> {
            WorkerMetricsRegistry.RequestContext metricsContext = beginRequest("PUT /delete/:T", req);
            String tableName = req.params("T");
            boolean error = false;
            String errorMessage = "";
            long responseBytes = 0L;
            synchronized (tableHandler) {
                try {
                    if (tableHandler.containsKey(tableName)) {
                        tableHandler.delete(tableName);
                        removeTableMetrics(tableName);
                        res.status(200, "OK");
                        return null;
                    } else {
                        res.status(404, "NOT FOUND");
                        responseBytes = 9L;
                        return "NOT FOUND";
                    }
                } catch (Exception e) {
                    error = true;
                    errorMessage = e.getMessage();
                    res.status(500, "Internal Server Error");
                    responseBytes = 5L;
                    return "ERROR";
                } finally {
                    finishRequest(metricsContext, error, responseBytes, 0L, 0L, errorMessage);
                }
            }
        });
    }
}
