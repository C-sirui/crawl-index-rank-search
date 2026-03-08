package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;
import cis5550.tools.UrlNormalizer;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

public class Crawler {

    private static final Logger logger = Logger.getLogger(Crawler.class);
    private static final int MAX_RETRIES = 3;
    private static final long RETRY_DELAY = 1000;
    private static final long DEFAULT_MAX_PAGES = 50;
    private static final Set<Integer> REDIRECT_CODES = Set.of(301, 302, 303, 307, 308);

    private static final AtomicLong crawledCount = new AtomicLong(0);
    private static final AtomicLong errorCount = new AtomicLong(0);
    private static final AtomicLong lastSuccessfulCrawl = new AtomicLong(System.currentTimeMillis());

    private static final Map<String, Object> hostLocks = new ConcurrentHashMap<>();

    private static Object getHostLock(String hostKey) {
        return hostLocks.computeIfAbsent(hostKey, ignored -> new Object());
    }

    public static void run(FlameContext context, String[] args) throws Exception {
        if (args == null || args.length < 1) {
            context.output("Error: no seed URL input");
            return;
        }

        crawledCount.set(0);
        errorCount.set(0);
        lastSuccessfulCrawl.set(System.currentTimeMillis());

        KVSClient kvs = context.getKVS();
        String coordinator = kvs.getCoordinator();

        String seedUrl = normalizeURL(args[0], args[0]);
        if (seedUrl == null) {
            context.output("Error: invalid seed URL");
            return;
        }

        long maxPages = args.length >= 2 ? Long.parseLong(args[1]) : DEFAULT_MAX_PAGES;
        if (maxPages <= 0) {
            context.output("Error: maxPages must be positive");
            return;
        }

        String resolvedSeedUrl = resolveSeedUrl(seedUrl);
        URL resolvedSeedUrlObj = new URI(resolvedSeedUrl).toURL();
        final String allowedHost = args.length >= 3 && args[2] != null && !args[2].isBlank()
                ? args[2].toLowerCase(Locale.ROOT)
                : resolvedSeedUrlObj.getHost().toLowerCase(Locale.ROOT);

        try {
            kvs.delete("pt-crawl");
        } catch (Exception ignored) {
        }
        try {
            kvs.delete("hosts");
        } catch (Exception ignored) {
        }
        kvs.persist("pt-crawl");

        FlameRDD urlQueue = context.parallelize(Collections.singletonList(resolvedSeedUrl));
        long previousCrawlCount = kvs.count("pt-crawl");
        crawledCount.set(previousCrawlCount);

        int iterationCount = 0;
        while (urlQueue.count() > 0 && crawledCount.get() < maxPages) {
            iterationCount++;
            long remainingBudget = maxPages - crawledCount.get();
            if (remainingBudget <= 0) {
                break;
            }

            if (iterationCount % 100 == 0) {
                long success = crawledCount.get();
                long failures = errorCount.get();
                long total = success + failures;
                double successRate = total == 0 ? 0.0 : (success * 100.0) / total;
                logger.info(String.format(
                        "Crawling statistics - Iteration: %d, Crawled: %d, Errors: %d, Success rate: %.2f%%",
                        iterationCount,
                        success,
                        failures,
                        successRate
                ));
            }

            if (System.currentTimeMillis() - lastSuccessfulCrawl.get() > 60000) {
                logger.error("Crawler may be stalled; last success was at " + new Date(lastSuccessfulCrawl.get()));
            }

            Vector<String> batchUrls = urlQueue.take((int) Math.min(Integer.MAX_VALUE, remainingBudget));
            urlQueue.destroy();
            if (batchUrls.isEmpty()) {
                break;
            }

            urlQueue = context.parallelize(new ArrayList<>(batchUrls));
            FlameRDD nextQueue = urlQueue.flatMap(url -> crawlOne(url, coordinator, allowedHost));
            List<String> allUrls = nextQueue.collect();
            nextQueue.destroy();

            long currentCrawlCount = kvs.count("pt-crawl");
            crawledCount.set(currentCrawlCount);
            if (currentCrawlCount > previousCrawlCount) {
                lastSuccessfulCrawl.set(System.currentTimeMillis());
                previousCrawlCount = currentCrawlCount;
            }
            if (allUrls.isEmpty()) {
                break;
            }

            List<List<String>> partitions = partitionList(allUrls, context.getWorkerCount());
            LinkedHashSet<String> deduped = new LinkedHashSet<>();
            for (List<String> partition : partitions) {
                deduped.addAll(partition);
            }
            if (deduped.isEmpty()) {
                break;
            }
            urlQueue = context.parallelize(new ArrayList<>(deduped));
        }

        context.output("OK");
    }

    private static Iterable<String> crawlOne(String url, String coordinator, String allowedHost) {
        List<String> discoveredUrls = new ArrayList<>();
        if (url == null) {
            return discoveredUrls;
        }

        try {
            if (!url.startsWith("http://") && !url.startsWith("https://")) {
                logger.info("Skipping invalid URL: " + url);
                return discoveredUrls;
            }

            URL urlObj = new URI(url).toURL();
            if (!matchesAllowedHost(urlObj.getHost(), allowedHost)) {
                return discoveredUrls;
            }

            KVSClient kvs = new KVSClient(coordinator);
            String urlHash = Hasher.hash(url);
            if (kvs.existsRow("pt-crawl", urlHash)) {
                logger.info("Skipping already crawled URL: " + url);
                return discoveredUrls;
            }

            String hostKey = getHostKey(urlObj);
            Row hostRow = kvs.getRow("hosts", hostKey);
            if (hostRow == null) {
                hostRow = new Row(hostKey);
                hostRow.put("lastAccessTime", "0");
            }

            RobotsRule robotsRule = handleRobots(kvs, urlObj, hostRow);
            if (!isAllowed(robotsRule, urlObj.getPath())) {
                return discoveredUrls;
            }

            hostRow = kvs.getRow("hosts", hostKey);
            if (hostRow == null) {
                hostRow = new Row(hostKey);
                hostRow.put("lastAccessTime", "0");
            }

            long crawlDelayMillis = robotsRule.crawlDelay == null ? 0L : Math.round(robotsRule.crawlDelay * 1000);
            String lastAccessTime = hostRow.get("lastAccessTime");
            if (lastAccessTime == null || !isValidTimeStamp(lastAccessTime)) {
                lastAccessTime = "0";
            }
            if (System.currentTimeMillis() - Long.parseLong(lastAccessTime) < crawlDelayMillis) {
                discoveredUrls.add(url);
                return discoveredUrls;
            }

            hostRow.put("lastAccessTime", String.valueOf(System.currentTimeMillis()));
            kvs.putRow("hosts", hostRow);

            Row row = new Row(urlHash);
            row.put("url", url);

            HeadMetadata headMetadata = fetchHeadMetadata(urlObj);
            if (headMetadata.contentType != null) {
                row.put("contentType", headMetadata.contentType);
            }
            row.put("length", headMetadata.contentLength == null ? "0" : headMetadata.contentLength);
            if (headMetadata.statusCode != null) {
                row.put("responseCode", String.valueOf(headMetadata.statusCode));
            }

            if (headMetadata.statusCode != null && REDIRECT_CODES.contains(headMetadata.statusCode)) {
                addRedirectTarget(discoveredUrls, url, headMetadata.redirectLocation, allowedHost);
                persistCrawlRow(kvs, row);
                return discoveredUrls;
            }
            if (headMetadata.statusCode != null
                    && headMetadata.statusCode != HttpURLConnection.HTTP_OK
                    && !shouldFallbackToGet(headMetadata.statusCode)) {
                persistCrawlRow(kvs, row);
                return discoveredUrls;
            }

            HttpURLConnection getConn = sendRequest("GET", urlObj);
            try {
                int getStatusCode = getConn.getResponseCode();
                row.put("responseCode", String.valueOf(getStatusCode));

                String getContentType = extractContentType(getConn);
                if (getContentType != null) {
                    row.put("contentType", getContentType);
                    headMetadata.contentType = getContentType;
                }

                String getContentLength = sanitizeContentLength(getConn.getHeaderField("Content-Length"));
                if (getContentLength != null) {
                    row.put("length", getContentLength);
                }

                if (REDIRECT_CODES.contains(getStatusCode)) {
                    addRedirectTarget(discoveredUrls, url, getConn.getHeaderField("Location"), allowedHost);
                } else if (getStatusCode == HttpURLConnection.HTTP_OK && isHtmlContentType(headMetadata.contentType)) {
                    String page = readResponseBody(getConn);
                    row.put("page", filterPage(page));
                    row.put("rawHTML", page);

                    for (String extractedUrl : URLExtractor.extractURLs(page)) {
                        String normalizedUrl = normalizeURL(extractedUrl, url);
                        if (normalizedUrl == null || normalizedUrl.equals(url)) {
                            continue;
                        }
                        if (!matchesAllowedHostForUrl(normalizedUrl, allowedHost)) {
                            continue;
                        }
                        if (!shouldAddToQueue(normalizedUrl)) {
                            continue;
                        }
                        if (!discoveredUrls.contains(normalizedUrl)) {
                            discoveredUrls.add(normalizedUrl);
                        }
                    }
                }
            } finally {
                getConn.disconnect();
            }

            persistCrawlRow(kvs, row);
        } catch (Exception e) {
            errorCount.incrementAndGet();
            logger.info("Error processing URL " + url + ": " + e.getMessage());
        }

        return discoveredUrls;
    }

    private static void persistCrawlRow(KVSClient kvs, Row row) throws IOException {
        kvs.putRow("pt-crawl", row);
    }

    public static <T> List<List<T>> partitionList(List<T> list, int numPartitions) {
        List<List<T>> partitions = new ArrayList<>();
        if (list == null || list.isEmpty()) {
            return partitions;
        }
        if (numPartitions <= 0) {
            partitions.add(new ArrayList<>(list));
            return partitions;
        }

        int partitionSize = (int) Math.ceil((double) list.size() / numPartitions);
        if (partitionSize <= 0) {
            partitionSize = list.size();
        }

        for (int i = 0; i < list.size(); i += partitionSize) {
            partitions.add(list.subList(i, Math.min(i + partitionSize, list.size())));
        }
        return partitions;
    }

    public static HttpURLConnection sendRequest(String method, URL url) throws IOException {
        IOException lastException = null;
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            HttpURLConnection conn = null;
            try {
                conn = (HttpURLConnection) url.openConnection();
                conn.setRequestMethod(method);
                conn.setRequestProperty("User-Agent", "cis5550-crawler");
                conn.setRequestProperty("Accept", "*/*");
                conn.setRequestProperty("Accept-Encoding", "gzip");
                conn.setInstanceFollowRedirects(false);
                conn.setConnectTimeout(10000);
                conn.setReadTimeout(10000);
                return conn;
            } catch (IOException e) {
                if (conn != null) {
                    conn.disconnect();
                }
                lastException = e;
                if (attempt == MAX_RETRIES - 1) {
                    break;
                }
                try {
                    Thread.sleep(RETRY_DELAY);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Retry interrupted", interruptedException);
                }
            }
        }

        throw new IOException("Request failed after " + MAX_RETRIES + " attempts", lastException);
    }

    public static RobotsRule handleRobots(KVSClient kvs, URL url, Row hostRow) {
        String hostKey = getHostKey(url);
        Object hostLock = getHostLock(hostKey);

        synchronized (hostLock) {
            try {
                String robotsContent = hostRow.get("robotsContent");
                if (robotsContent == null) {
                    URL robotsUrl = new URL(url.getProtocol(), url.getHost(), getPort(url), "/robots.txt");
                    HttpURLConnection robotsConn = null;
                    try {
                        robotsConn = sendRequest("GET", robotsUrl);
                        int responseCode = robotsConn.getResponseCode();
                        if (responseCode == HttpURLConnection.HTTP_OK) {
                            robotsContent = readResponseBody(robotsConn);
                        } else {
                            robotsContent = "";
                            logger.info("Robots.txt unavailable for " + robotsUrl + " (" + responseCode + ")");
                        }
                    } catch (Exception e) {
                        logger.error("Failed to fetch robots.txt: " + e.getMessage());
                        return new RobotsRule();
                    } finally {
                        if (robotsConn != null) {
                            robotsConn.disconnect();
                        }
                    }

                    Row newHostRow = new Row(hostKey);
                    for (String col : hostRow.columns()) {
                        newHostRow.put(col, hostRow.get(col));
                    }
                    newHostRow.put("robotsContent", Base64.getEncoder().encodeToString(robotsContent.getBytes(StandardCharsets.UTF_8)));
                    newHostRow.put("lastAccessTime", hostRow.get("lastAccessTime"));
                    kvs.putRow("hosts", newHostRow);
                } else {
                    try {
                        robotsContent = new String(Base64.getDecoder().decode(robotsContent), StandardCharsets.UTF_8);
                    } catch (IllegalArgumentException ignored) {
                    }
                }

                return parseRobots(robotsContent, "cis5550-crawler");
            } catch (Exception e) {
                errorCount.incrementAndGet();
                logger.error("Error while processing robots.txt for " + url, e);
                return new RobotsRule();
            }
        }
    }

    public static String filterPage(String pageContent) {
        String cleaned = pageContent.replaceAll(
                "(?i)<(svg|audio|img|video|source|track|embed|iframe|script|style|object|noscript)[^>]*>[\\s\\S]*?</\\1>",
                "");
        cleaned = cleaned.replaceAll("(?i)<[^>]+>", " ");
        return cleaned.trim().replaceAll("\\s{2,}", " ");
    }

    private static String getTimeStamp() {
        return String.valueOf(System.currentTimeMillis());
    }

    private static boolean isValidTimeStamp(String timestamp) {
        try {
            Long.parseLong(timestamp);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    public static class URLExtractor {
        private static final Pattern LINK_PATTERN = Pattern.compile(
                "<a\\s+[^>]*href=['\"]?([^'\">\\s]+)['\"]?",
                Pattern.CASE_INSENSITIVE
        );

        public static List<String> extractURLs(String html) {
            List<String> urls = new ArrayList<>();
            if (html == null || html.isBlank()) {
                return urls;
            }

            Matcher matcher = LINK_PATTERN.matcher(html);
            while (matcher.find()) {
                String extracted = matcher.group(1);
                if (extracted != null && !extracted.isBlank()) {
                    urls.add(extracted.trim());
                }
            }
            return urls;
        }
    }

    public static String normalizeURL(String url, String baseUrl) {
        return UrlNormalizer.normalize(url, baseUrl);
    }

    public static boolean shouldFilterUrl(String url) {
        return UrlNormalizer.shouldFilterNormalizedUrl(url);
    }

    public static class RobotsRule {
        List<String> allows = new ArrayList<>();
        List<String> disallows = new ArrayList<>();
        Float crawlDelay = null;
    }

    public static RobotsRule parseRobots(String content, String userAgent) {
        RobotsRule rule = new RobotsRule();
        if (content == null || content.trim().isEmpty()) {
            return rule;
        }

        boolean inRelevantSection = false;
        for (String rawLine : content.split("\n")) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }

            String[] parts = line.split(":", 2);
            if (parts.length != 2) {
                continue;
            }

            String key = parts[0].trim().toLowerCase(Locale.ROOT);
            String value = parts[1].trim();
            switch (key) {
                case "user-agent":
                    inRelevantSection = userAgent.equalsIgnoreCase(value) || "*".equals(value);
                    break;
                case "allow":
                    if (inRelevantSection && !value.isEmpty()) {
                        rule.allows.add(value.startsWith("/") ? value : "/" + value);
                    }
                    break;
                case "disallow":
                    if (inRelevantSection && !value.isEmpty()) {
                        rule.disallows.add(value.startsWith("/") ? value : "/" + value);
                    }
                    break;
                case "crawl-delay":
                    if (inRelevantSection) {
                        try {
                            rule.crawlDelay = Float.parseFloat(value);
                        } catch (NumberFormatException ignored) {
                        }
                    }
                    break;
                default:
                    break;
            }
        }

        return rule;
    }

    public static boolean isAllowed(RobotsRule rule, String path) {
        if (!path.startsWith("/")) {
            path = "/" + path;
        }

        String bestAllow = longestMatch(rule.allows, path);
        String bestDisallow = longestMatch(rule.disallows, path);
        if (bestAllow == null && bestDisallow == null) {
            return true;
        }
        if (bestAllow == null) {
            return false;
        }
        if (bestDisallow == null) {
            return true;
        }
        return bestAllow.length() >= bestDisallow.length();
    }

    public static boolean isMatchBlacklist(String url, List<String> blacklist) {
        for (String pattern : blacklist) {
            String regex = pattern.replace(".", "\\.").replace("*", ".*");
            if (url.matches(regex)) {
                return true;
            }
        }
        return false;
    }

    private static boolean shouldAddToQueue(String url) {
        return !url.toLowerCase(Locale.ROOT).matches(".*\\.(jpg|jpeg|png|gif|pdf|doc|zip|mp3|mp4|avi|ps)$");
    }

    private static String longestMatch(List<String> rules, String path) {
        String bestMatch = null;
        for (String rule : rules) {
            if (path.startsWith(rule) && (bestMatch == null || rule.length() > bestMatch.length())) {
                bestMatch = rule;
            }
        }
        return bestMatch;
    }

    private static HeadMetadata fetchHeadMetadata(URL url) {
        HeadMetadata metadata = new HeadMetadata();
        HttpURLConnection conn = null;
        try {
            conn = sendRequest("HEAD", url);
            metadata.statusCode = conn.getResponseCode();
            metadata.contentType = extractContentType(conn);
            metadata.contentLength = sanitizeContentLength(conn.getHeaderField("Content-Length"));
            metadata.redirectLocation = conn.getHeaderField("Location");
        } catch (IOException e) {
            logger.info("HEAD failed for " + url + ", falling back to GET: " + e.getMessage());
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
        return metadata;
    }

    private static String resolveSeedUrl(String seedUrl) {
        String currentUrl = seedUrl;
        for (int redirectDepth = 0; redirectDepth < 5; redirectDepth++) {
            try {
                HeadMetadata metadata = fetchHeadMetadata(new URI(currentUrl).toURL());
                if (metadata.statusCode == null || !REDIRECT_CODES.contains(metadata.statusCode)) {
                    return currentUrl;
                }

                String redirectUrl = normalizeURL(metadata.redirectLocation, currentUrl);
                if (redirectUrl == null || redirectUrl.equals(currentUrl)) {
                    return currentUrl;
                }
                currentUrl = redirectUrl;
            } catch (Exception e) {
                logger.info("Failed to resolve canonical seed URL for " + currentUrl + ": " + e.getMessage());
                return currentUrl;
            }
        }
        return currentUrl;
    }

    private static boolean shouldFallbackToGet(int responseCode) {
        return responseCode == 403 || responseCode == 405 || responseCode == 406 || responseCode == 500 || responseCode == 501;
    }

    private static void addRedirectTarget(List<String> results, String sourceUrl, String redirectLocation, String allowedHost) {
        if (redirectLocation == null || redirectLocation.isBlank()) {
            return;
        }

        String redirectUrl = normalizeURL(redirectLocation, sourceUrl);
        if (redirectUrl == null || redirectUrl.equals(sourceUrl)) {
            return;
        }
        if (!matchesAllowedHostForUrl(redirectUrl, allowedHost)) {
            return;
        }
        if (!results.contains(redirectUrl)) {
            results.add(redirectUrl);
        }
    }

    private static String extractContentType(HttpURLConnection conn) {
        String contentType = conn.getHeaderField("Content-Type");
        if (contentType == null || contentType.isBlank()) {
            return null;
        }
        return contentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
    }

    private static String sanitizeContentLength(String value) {
        return value != null && value.matches("\\d+") ? value : null;
    }

    private static boolean isHtmlContentType(String contentType) {
        return contentType != null
                && ("text/html".equals(contentType) || "application/xhtml+xml".equals(contentType));
    }

    private static String readResponseBody(HttpURLConnection conn) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (InputStream inputStream = wrapResponseStream(conn)) {
            byte[] buffer = new byte[4096];
            int read;
            while ((read = inputStream.read(buffer)) != -1) {
                output.write(buffer, 0, read);
            }
        }
        return output.toString(StandardCharsets.UTF_8);
    }

    private static InputStream wrapResponseStream(HttpURLConnection conn) throws IOException {
        InputStream inputStream = conn.getInputStream();
        String contentEncoding = conn.getHeaderField("Content-Encoding");
        if (contentEncoding != null && contentEncoding.toLowerCase(Locale.ROOT).contains("gzip")) {
            return new GZIPInputStream(inputStream);
        }
        return inputStream;
    }

    private static int getPort(URL url) {
        return url.getPort() > 0 ? url.getPort() : url.getDefaultPort();
    }

    private static String getHostKey(URL url) {
        return url.getProtocol().toLowerCase(Locale.ROOT) + "://" + url.getHost().toLowerCase(Locale.ROOT) + ":" + getPort(url);
    }

    private static boolean matchesAllowedHostForUrl(String normalizedUrl, String allowedHost) {
        try {
            return matchesAllowedHost(new URI(normalizedUrl).toURL().getHost(), allowedHost);
        } catch (Exception e) {
            return false;
        }
    }

    private static boolean matchesAllowedHost(String host, String allowedHost) {
        if (host == null || allowedHost == null) {
            return false;
        }
        String normalizedHost = host.toLowerCase(Locale.ROOT);
        String normalizedAllowedHost = allowedHost.toLowerCase(Locale.ROOT);
        return normalizedHost.equals(normalizedAllowedHost) || normalizedHost.endsWith("." + normalizedAllowedHost);
    }

    private static class HeadMetadata {
        Integer statusCode;
        String contentType;
        String contentLength;
        String redirectLocation;
    }
}
