package cis5550.kvs;

import cis5550.tools.HTTP;
import cis5550.tools.Logger;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class RebalanceTool {

    private static final Logger logger = Logger.getLogger(RebalanceTool.class);
    private static final int BATCH_SIZE = 100;
    private static final long WORKER_READY_TIMEOUT_MS = 30_000L;
    private static final long WORKER_READY_POLL_MS = 500L;
    private static final String CURRENT_LAYOUT_FILE_NAME = "current.env";
    private static final String CURRENT_LAYOUT_BACKUP_FILE_NAME = "current.previous.env";
    private static final String REBALANCE_STAGE_PREFIX = ".rebalance-";
    private static final DateTimeFormatter GENERATION_FORMATTER =
            DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        if (args.length > 0) {
            if ("prepare".equalsIgnoreCase(args[0])) {
                if (args.length != 3) {
                    System.err.println("Syntax: RebalanceTool prepare <dataRoot> <ports>");
                    System.exit(1);
                }
                prepareLayout(args[1], args[2]);
                return;
            }
            if ("rollback".equalsIgnoreCase(args[0])) {
                if (args.length != 4) {
                    System.err.println("Syntax: RebalanceTool rollback <currentLayoutFile> <backupLayoutFile> <stageRoot>");
                    System.exit(1);
                }
                rollbackLayout(optionalPath(args[1]), optionalPath(args[2]), optionalPath(args[3]));
                return;
            }
            if ("finalize".equalsIgnoreCase(args[0])) {
                if (args.length != 3) {
                    System.err.println("Syntax: RebalanceTool finalize <backupLayoutFile> <stageRoot>");
                    System.exit(1);
                }
                finalizeLayout(optionalPath(args[1]), optionalPath(args[2]));
                return;
            }
        }

        if (args.length != 3) {
            System.err.println("Syntax: RebalanceTool <coordinator> <expectedWorkers> <sourceDirs>");
            System.exit(1);
        }

        String coordinator = args[0];
        int expectedWorkers = Integer.parseInt(args[1]);
        if (expectedWorkers < 1) {
            throw new IllegalArgumentException("expectedWorkers must be at least 1");
        }

        List<File> sourceDirectories = parseSourceDirectories(args[2]);
        if (sourceDirectories.isEmpty()) {
            System.out.println("No source directories were provided; nothing to rebalance.");
            return;
        }

        rebalance(coordinator, expectedWorkers, sourceDirectories);
    }

    private static void prepareLayout(String dataRootArgument, String portList) throws IOException {
        List<String> requestedPorts = normalizePorts(portList);
        if (requestedPorts.isEmpty()) {
            throw new IllegalArgumentException("No valid worker ports were provided.");
        }

        Path workspaceRoot = new File(".").getAbsoluteFile().toPath().normalize();
        Path dataRoot = resolvePath(workspaceRoot, dataRootArgument);
        Path currentLayoutFile = dataRoot.resolve(CURRENT_LAYOUT_FILE_NAME);
        Path backupLayoutFile = dataRoot.resolve(CURRENT_LAYOUT_BACKUP_FILE_NAME);
        String generation = GENERATION_FORMATTER.format(Instant.now());
        Path stageRoot = dataRoot.resolve(REBALANCE_STAGE_PREFIX + generation);
        Map<String, Path> flatDirectoryMap = discoverFlatPortDirectories(dataRoot);
        List<String> expectedWorkerIds = plannedWorkerIds(requestedPorts.size());

        Files.createDirectories(dataRoot);

        Map<String, String> currentMetadata = readLayoutMetadata(currentLayoutFile);
        if (flatLayoutMatches(flatDirectoryMap, requestedPorts)
                && directoriesUseExpectedIds(flatDirectoryMap, requestedPorts, expectedWorkerIds)) {
            writeLayoutMetadata(currentLayoutFile, generation, requestedPorts, flatDirectoryMap);
            Files.deleteIfExists(backupLayoutFile);
            emitPreparedLayout(requestedPorts, currentLayoutFile, backupLayoutFile,
                    flatDirectoryMap, Collections.emptyList(), null, false);
            return;
        }

        boolean reuseCurrentLayout = layoutMatches(currentMetadata, requestedPorts);
        if (reuseCurrentLayout
                && isFlatMetadataLayout(currentMetadata, dataRoot, requestedPorts)
                && metadataUsesExpectedIds(currentMetadata, requestedPorts, expectedWorkerIds)) {
            Files.deleteIfExists(backupLayoutFile);
            emitPreparedLayout(requestedPorts, currentLayoutFile, backupLayoutFile,
                    metadataToDirectoryMap(currentMetadata, requestedPorts), Collections.emptyList(), null, false);
            return;
        }

        List<Path> sourceDirectories;
        boolean stageSources;
        if (!currentMetadata.isEmpty()) {
            sourceDirectories = existingLayoutSources(currentMetadata);
            stageSources = !sourceDirectories.isEmpty();
        } else if (!flatDirectoryMap.isEmpty()) {
            sourceDirectories = new ArrayList<>(flatDirectoryMap.values());
            stageSources = !sourceDirectories.isEmpty();
        } else {
            sourceDirectories = legacySourceDirectories(dataRoot, workspaceRoot);
            stageSources = false;
        }

        List<Path> rebalanceSources = sourceDirectories;
        if (stageSources) {
            rebalanceSources = stageSourceDirectories(sourceDirectories, stageRoot);
        }

        Map<String, Path> directoryMap = new LinkedHashMap<>();
        for (int index = 0; index < requestedPorts.size(); index++) {
            String port = requestedPorts.get(index);
            Path workerDirectory = dataRoot.resolve(port);
            Files.createDirectories(workerDirectory);
            Files.writeString(workerDirectory.resolve("id"), expectedWorkerIds.get(index), StandardCharsets.US_ASCII);
            directoryMap.put(port, workerDirectory.toAbsolutePath().normalize());
        }

        if (Files.exists(currentLayoutFile)) {
            Files.copy(currentLayoutFile, backupLayoutFile, StandardCopyOption.REPLACE_EXISTING);
        } else {
            Files.deleteIfExists(backupLayoutFile);
        }
        writeLayoutMetadata(currentLayoutFile, generation, requestedPorts, directoryMap);

        boolean rebalanceRequired = !rebalanceSources.isEmpty();
        emitPreparedLayout(requestedPorts, currentLayoutFile, backupLayoutFile,
                directoryMap, rebalanceSources, stageSources ? stageRoot : null, rebalanceRequired);
    }

    private static void rollbackLayout(Path currentLayoutFile, Path backupLayoutFile, Path stageRoot) throws IOException {
        Map<String, String> failedMetadata = readLayoutMetadata(currentLayoutFile);
        deleteManagedDirectories(failedMetadata);
        if (backupLayoutFile != null && Files.exists(backupLayoutFile)) {
            Files.copy(backupLayoutFile, currentLayoutFile, StandardCopyOption.REPLACE_EXISTING);
            restoreStagedDirectories(stageRoot, readLayoutMetadata(currentLayoutFile));
        } else {
            if (currentLayoutFile != null) {
                Files.deleteIfExists(currentLayoutFile);
            }
            restoreStagedDirectoriesToDataRoot(stageRoot);
        }
    }

    private static void finalizeLayout(Path backupLayoutFile, Path stageRoot) throws IOException {
        if (backupLayoutFile != null) {
            Files.deleteIfExists(backupLayoutFile);
        }
        deleteRecursively(stageRoot);
    }

    private static void rebalance(String coordinator, int expectedWorkers, List<File> sourceDirectories) throws Exception {
        KVSClient client = new KVSClient(coordinator);
        waitForWorkers(client, expectedWorkers);

        Map<String, List<File>> sourceTableFiles = discoverPersistentTables(sourceDirectories);
        if (sourceTableFiles.isEmpty()) {
            System.out.println("No persistent tables were found in the source directories.");
            return;
        }

        for (Map.Entry<String, List<File>> entry : sourceTableFiles.entrySet()) {
            String tableName = entry.getKey();
            List<File> tableFiles = entry.getValue();
            int destinationCount = client.count(tableName);
            if (destinationCount != 0) {
                throw new IOException("Destination table is not empty: " + tableName);
            }
            client.persist(tableName);
            long importedRows = importTable(client, tableName, tableFiles);
            int finalCount = client.count(tableName);
            if (finalCount != importedRows) {
                throw new IOException("Row count mismatch for " + tableName + ": imported " + importedRows + ", destination has " + finalCount);
            }
            System.out.println(tableName + " " + importedRows);
        }
    }

    private static void waitForWorkers(KVSClient client, int expectedWorkers) throws Exception {
        long deadline = System.currentTimeMillis() + WORKER_READY_TIMEOUT_MS;
        IOException lastException = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                client.haveWorkers = false;
                int actualWorkers = client.numWorkers();
                if (actualWorkers == expectedWorkers) {
                    return;
                }
            } catch (IOException ioe) {
                lastException = ioe;
            }
            Thread.sleep(WORKER_READY_POLL_MS);
        }
        if (lastException != null) {
            throw new IOException("Timed out waiting for KVS workers", lastException);
        }
        throw new IOException("Timed out waiting for " + expectedWorkers + " KVS workers to register");
    }

    private static List<File> parseSourceDirectories(String rawSourceDirectories) {
        LinkedHashSet<String> uniqueDirectories = new LinkedHashSet<>();
        if (rawSourceDirectories != null) {
            String[] pieces = rawSourceDirectories.split(";");
            for (String piece : pieces) {
                String trimmed = piece.trim();
                if (!trimmed.isEmpty()) {
                    uniqueDirectories.add(trimmed);
                }
            }
        }

        List<File> directories = new ArrayList<>();
        for (String path : uniqueDirectories) {
            File directory = new File(path);
            if (directory.isDirectory()) {
                directories.add(directory.getAbsoluteFile());
            } else {
                logger.error("Skipping non-directory rebalance source: " + path);
            }
        }
        return directories;
    }

    private static Map<String, List<File>> discoverPersistentTables(List<File> sourceDirectories) {
        Map<String, List<File>> tableFiles = new TreeMap<>();
        for (File sourceDirectory : sourceDirectories) {
            File[] files = sourceDirectory.listFiles();
            if (files == null) {
                continue;
            }
            for (File file : files) {
                if (!file.isFile()) {
                    continue;
                }
                String tableName = file.getName();
                if (!tableName.startsWith("pt-")) {
                    continue;
                }
                tableFiles.computeIfAbsent(tableName, key -> new ArrayList<>()).add(file);
            }
        }
        return tableFiles;
    }

    private static long importTable(KVSClient client, String tableName, List<File> tableFiles) throws Exception {
        client.haveWorkers = false;
        client.numWorkers();

        Map<String, List<Row>> pendingRows = new LinkedHashMap<>();
        long importedRows = 0L;

        for (File tableFile : tableFiles) {
            PersistentTable sourceTable = new PersistentTable(tableFile.getAbsolutePath());
            try {
                sourceTable.recoverTable();
                Enumeration<String> rowKeys = sourceTable.getKeys();
                while (rowKeys.hasMoreElements()) {
                    String rowKey = rowKeys.nextElement();
                    Row row = sourceTable.getRow(rowKey);
                    if (row == null) {
                        continue;
                    }
                    enqueueRow(client, tableName, row, pendingRows);
                    importedRows++;
                }
            } finally {
                sourceTable.close();
            }
        }

        flushPendingRows(tableName, pendingRows);
        return importedRows;
    }

    private static void enqueueRow(KVSClient client, String tableName, Row row, Map<String, List<Row>> pendingRows) throws Exception {
        String workerAddress = client.workers.elementAt(client.workerIndexForKey(row.key())).address;
        List<Row> rowsForWorker = pendingRows.computeIfAbsent(workerAddress, key -> new ArrayList<>(BATCH_SIZE));
        rowsForWorker.add(row);
        if (rowsForWorker.size() >= BATCH_SIZE) {
            sendRows(workerAddress, tableName, rowsForWorker);
            rowsForWorker.clear();
        }
    }

    private static void flushPendingRows(String tableName, Map<String, List<Row>> pendingRows) throws Exception {
        for (Map.Entry<String, List<Row>> entry : pendingRows.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                sendRows(entry.getKey(), tableName, entry.getValue());
                entry.getValue().clear();
            }
        }
    }

    private static void sendRows(String workerAddress, String tableName, List<Row> rows) throws Exception {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        for (Row row : rows) {
            outputStream.write(row.toByteArray());
            outputStream.write('\n');
        }

        String target = "http://" + workerAddress + "/data/put-rows/" + URLEncoder.encode(tableName, "UTF-8");
        HTTP.Response response = HTTP.doRequest("PUT", target, outputStream.toByteArray());
        if (response == null || response.statusCode() != 200) {
            throw new IOException("Failed to rebalance rows to " + target);
        }
    }

    private static List<String> normalizePorts(String rawPortList) {
        LinkedHashSet<String> uniquePorts = new LinkedHashSet<>();
        if (rawPortList != null) {
            for (String piece : rawPortList.split(",")) {
                String trimmed = piece.trim();
                if (!trimmed.matches("\\d+")) {
                    continue;
                }
                uniquePorts.add(trimmed);
            }
        }

        List<String> ports = new ArrayList<>(uniquePorts);
        ports.sort((left, right) -> Integer.compare(Integer.parseInt(left), Integer.parseInt(right)));
        return ports;
    }

    private static Map<String, String> readLayoutMetadata(Path path) throws IOException {
        Map<String, String> metadata = new LinkedHashMap<>();
        if (path == null || !Files.exists(path)) {
            return metadata;
        }

        for (String line : Files.readAllLines(path, StandardCharsets.US_ASCII)) {
            if (line == null || line.isBlank()) {
                continue;
            }
            int separator = line.indexOf('=');
            if (separator < 1) {
                continue;
            }
            metadata.put(line.substring(0, separator), line.substring(separator + 1));
        }
        return metadata;
    }

    private static boolean layoutMatches(Map<String, String> metadata, List<String> requestedPorts) {
        String rawPorts = metadata.get("PORTS");
        if (rawPorts == null) {
            return false;
        }

        List<String> currentPorts = normalizePorts(rawPorts);
        if (currentPorts.size() != requestedPorts.size()) {
            return false;
        }

        for (int index = 0; index < requestedPorts.size(); index++) {
            String requestedPort = requestedPorts.get(index);
            if (!requestedPort.equals(currentPorts.get(index))) {
                return false;
            }
            String directory = metadata.get("DIR_" + requestedPort);
            if (directory == null || directory.isBlank()) {
                return false;
            }
            if (!Files.isDirectory(Paths.get(directory))) {
                return false;
            }
        }
        return true;
    }

    private static boolean flatLayoutMatches(Map<String, Path> flatDirectoryMap, List<String> requestedPorts) {
        if (flatDirectoryMap.size() != requestedPorts.size()) {
            return false;
        }
        for (String port : requestedPorts) {
            if (!flatDirectoryMap.containsKey(port)) {
                return false;
            }
            if (!Files.isDirectory(flatDirectoryMap.get(port))) {
                return false;
            }
        }
        return true;
    }

    private static boolean directoriesUseExpectedIds(Map<String, Path> directoryMap,
                                                     List<String> requestedPorts,
                                                     List<String> expectedWorkerIds) throws IOException {
        for (int index = 0; index < requestedPorts.size(); index++) {
            Path directory = directoryMap.get(requestedPorts.get(index));
            if (directory == null || !expectedWorkerIds.get(index).equals(readWorkerId(directory))) {
                return false;
            }
        }
        return true;
    }

    private static boolean metadataUsesExpectedIds(Map<String, String> metadata,
                                                   List<String> requestedPorts,
                                                   List<String> expectedWorkerIds) throws IOException {
        return directoriesUseExpectedIds(metadataToDirectoryMap(metadata, requestedPorts), requestedPorts, expectedWorkerIds);
    }

    private static boolean isFlatMetadataLayout(Map<String, String> metadata, Path dataRoot, List<String> requestedPorts) {
        for (String port : requestedPorts) {
            String value = metadata.get("DIR_" + port);
            if (value == null || value.isBlank()) {
                return false;
            }
            Path expected = dataRoot.resolve(port).toAbsolutePath().normalize();
            Path actual = Paths.get(value).toAbsolutePath().normalize();
            if (!expected.equals(actual)) {
                return false;
            }
        }
        return true;
    }

    private static String readWorkerId(Path directory) throws IOException {
        if (directory == null) {
            return null;
        }
        Path idFile = directory.resolve("id");
        if (!Files.exists(idFile)) {
            return null;
        }
        String id = Files.readString(idFile, StandardCharsets.US_ASCII);
        return id == null ? null : id.trim();
    }

    private static void writeLayoutMetadata(Path path, String generation, List<String> requestedPorts, Map<String, Path> directoryMap) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("GENERATION=" + generation);
        lines.add("PORTS=" + String.join(",", requestedPorts));
        for (String port : requestedPorts) {
            lines.add("DIR_" + port + "=" + directoryMap.get(port));
        }
        Files.write(path, lines, StandardCharsets.US_ASCII);
    }

    private static List<Path> existingLayoutSources(Map<String, String> metadata) {
        LinkedHashSet<Path> directories = new LinkedHashSet<>();
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            if (!entry.getKey().startsWith("DIR_")) {
                continue;
            }
            String value = entry.getValue();
            if (value == null || value.isBlank()) {
                continue;
            }
            Path path = Paths.get(value).toAbsolutePath().normalize();
            if (Files.isDirectory(path)) {
                directories.add(path);
            }
        }
        return new ArrayList<>(directories);
    }

    private static void emitPreparedLayout(List<String> requestedPorts,
                                           Path currentLayoutFile,
                                           Path backupLayoutFile,
                                           Map<String, Path> directoryMap,
                                           List<Path> rebalanceSources,
                                           Path stageRoot,
                                           boolean rebalanceRequired) {
        emitSetLine("KVS_WORKER_PORTS_NORMALIZED", String.join(",", requestedPorts));
        emitSetLine("KVS_WORKER_COUNT", Integer.toString(requestedPorts.size()));
        emitSetLine("KVS_CURRENT_LAYOUT_FILE", pathString(currentLayoutFile));
        emitSetLine("KVS_CURRENT_LAYOUT_BACKUP_FILE", pathString(backupLayoutFile));
        emitSetLine("KVS_STAGE_ROOT", pathString(stageRoot));
        emitSetLine("KVS_REBALANCE_REQUIRED", rebalanceRequired ? "1" : "0");
        emitSetLine("KVS_REBALANCE_SOURCES", joinPaths(rebalanceSources));
        for (String port : requestedPorts) {
            Path directory = directoryMap.get(port);
            emitSetLine("KVS_DATA_DIR_" + port, pathString(directory));
        }
    }

    private static Map<String, Path> metadataToDirectoryMap(Map<String, String> metadata, List<String> requestedPorts) {
        Map<String, Path> directoryMap = new LinkedHashMap<>();
        for (String port : requestedPorts) {
            String value = metadata.get("DIR_" + port);
            if (value != null && !value.isBlank()) {
                directoryMap.put(port, Paths.get(value).toAbsolutePath().normalize());
            }
        }
        return directoryMap;
    }

    private static Map<String, Path> discoverFlatPortDirectories(Path dataRoot) throws IOException {
        Map<String, Path> directoryMap = new LinkedHashMap<>();
        if (!Files.isDirectory(dataRoot)) {
            return directoryMap;
        }

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dataRoot)) {
            for (Path candidate : stream) {
                if (!Files.isDirectory(candidate)) {
                    continue;
                }
                String name = candidate.getFileName().toString();
                if (!name.matches("\\d+")) {
                    continue;
                }
                if (!Files.exists(candidate.resolve("id"))) {
                    continue;
                }
                directoryMap.put(name, candidate.toAbsolutePath().normalize());
            }
        }
        return directoryMap;
    }

    private static List<Path> legacySourceDirectories(Path dataRoot, Path workspaceRoot) throws IOException {
        LinkedHashSet<Path> directories = new LinkedHashSet<>();

        if (Files.isDirectory(dataRoot)) {
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(dataRoot, "kvs-worker-*")) {
                for (Path candidate : stream) {
                    if (Files.isDirectory(candidate)) {
                        directories.add(candidate.toAbsolutePath().normalize());
                    }
                }
            }
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(dataRoot, "worker-*")) {
                for (Path candidate : stream) {
                    if (Files.isDirectory(candidate) && Files.exists(candidate.resolve("id"))) {
                        directories.add(candidate.toAbsolutePath().normalize());
                    }
                }
            }
        }

        if (Files.isDirectory(workspaceRoot)) {
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(workspaceRoot, "worker*")) {
                for (Path candidate : stream) {
                    if (Files.isDirectory(candidate) && Files.exists(candidate.resolve("id"))) {
                        directories.add(candidate.toAbsolutePath().normalize());
                    }
                }
            }
        }

        return new ArrayList<>(directories);
    }

    private static List<Path> stageSourceDirectories(List<Path> sourceDirectories, Path stageRoot) throws IOException {
        if (sourceDirectories.isEmpty()) {
            return Collections.emptyList();
        }

        Files.createDirectories(stageRoot);
        List<Path> stagedDirectories = new ArrayList<>();
        for (Path sourceDirectory : sourceDirectories) {
            if (!Files.isDirectory(sourceDirectory)) {
                continue;
            }
            Path targetDirectory = uniqueStageTarget(stageRoot, sourceDirectory.getFileName().toString());
            Files.move(sourceDirectory, targetDirectory);
            stagedDirectories.add(targetDirectory.toAbsolutePath().normalize());
        }
        return stagedDirectories;
    }

    private static Path uniqueStageTarget(Path stageRoot, String baseName) throws IOException {
        Path candidate = stageRoot.resolve(baseName);
        if (!Files.exists(candidate)) {
            return candidate;
        }

        int suffix = 1;
        while (true) {
            Path alternate = stageRoot.resolve(baseName + "-" + suffix);
            if (!Files.exists(alternate)) {
                return alternate;
            }
            suffix++;
        }
    }

    private static void deleteManagedDirectories(Map<String, String> metadata) throws IOException {
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            if (!entry.getKey().startsWith("DIR_")) {
                continue;
            }
            String value = entry.getValue();
            if (value == null || value.isBlank()) {
                continue;
            }
            deleteRecursively(Paths.get(value));
        }
    }

    private static void restoreStagedDirectories(Path stageRoot, Map<String, String> restoredMetadata) throws IOException {
        if (stageRoot == null || stageRoot.toString().isBlank() || !Files.isDirectory(stageRoot)) {
            return;
        }
        for (Map.Entry<String, String> entry : restoredMetadata.entrySet()) {
            if (!entry.getKey().startsWith("DIR_")) {
                continue;
            }
            Path source = stageRoot.resolve(entry.getKey().substring(4));
            Path target = Paths.get(entry.getValue());
            if (Files.exists(source) && !Files.exists(target)) {
                Files.move(source, target);
            }
        }
        deleteRecursively(stageRoot);
    }

    private static void restoreStagedDirectoriesToDataRoot(Path stageRoot) throws IOException {
        if (stageRoot == null || stageRoot.toString().isBlank() || !Files.isDirectory(stageRoot)) {
            return;
        }
        Path dataRoot = stageRoot.getParent();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(stageRoot)) {
            for (Path source : stream) {
                Path target = dataRoot.resolve(source.getFileName().toString());
                if (!Files.exists(target)) {
                    Files.move(source, target);
                }
            }
        }
        deleteRecursively(stageRoot);
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (path == null || path.toString().isBlank() || !Files.exists(path)) {
            return;
        }
        if (Files.isDirectory(path)) {
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(path)) {
                for (Path child : stream) {
                    deleteRecursively(child);
                }
            }
        }
        Files.deleteIfExists(path);
    }

    private static List<String> plannedWorkerIds(int count) {
        return WorkerIdUtil.plannedIds(count);
    }

    private static Path resolvePath(Path workspaceRoot, String rawPath) {
        Path path = Paths.get(rawPath);
        if (!path.isAbsolute()) {
            path = workspaceRoot.resolve(path);
        }
        return path.toAbsolutePath().normalize();
    }

    private static Path optionalPath(String rawPath) {
        if (rawPath == null) {
            return null;
        }
        String trimmed = rawPath.trim();
        if (trimmed.isEmpty() || "-".equals(trimmed)) {
            return null;
        }
        return Paths.get(trimmed);
    }

    private static String pathString(Path path) {
        if (path == null) {
            return "";
        }
        return path.toAbsolutePath().normalize().toString();
    }

    private static String joinPaths(List<Path> paths) {
        StringBuilder builder = new StringBuilder();
        for (Path path : paths) {
            if (builder.length() > 0) {
                builder.append(';');
            }
            builder.append(path);
        }
        return builder.toString();
    }

    private static void emitSetLine(String name, String value) {
        System.out.println("set \"" + name + "=" + (value == null ? "" : value) + "\"");
    }
}
