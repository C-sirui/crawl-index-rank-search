package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;
import cis5550.tools.UrlNormalizer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class PageRank {

    private static final Logger logger = Logger.getLogger(PageRank.class);

    private static final double DECAY_FACTOR = 0.85;
    private static final double DEFAULT_THRESHOLD = 0.01;
    private static final double DEFAULT_PERCENTAGE = 100.0;
    private static final double NORMALIZED_MIN = 0.1;
    private static final double NORMALIZED_SPAN = 0.9;
    private static final double RANGE_EPSILON = 1e-10;
    private static final String STATS_KEY = "__stats__";
    private static final String RANGE_KEY = "__range__";
    private static final String CONVERGENCE_ZERO = "0.0|0|0";
    private static final String RANGE_ZERO = "Infinity|-Infinity";
    private static final String[] EMPTY_LINKS = new String[0];

    private static double convergenceThreshold;
    private static double convergencePercentage;

    public static void run(FlameContext context, String[] args) {
        String coordinator;
        try {
            coordinator = context.getKVS().getCoordinator();
            context.getKVS().delete("pt-pageranks");
            context.getKVS().persist("pt-pageranks");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        convergenceThreshold = args.length >= 1 ? Double.parseDouble(args[0]) : DEFAULT_THRESHOLD;
        convergencePercentage = (args.length >= 2 ? Double.parseDouble(args[1]) : DEFAULT_PERCENTAGE) / 100.0;

        try {
            Set<String> validPageHashes = loadValidPageHashes(context.getKVS());
            if (validPageHashes.isEmpty()) {
                context.output("OK");
                return;
            }

            FlamePairRDD stateTable = buildStateTable(context, coordinator, validPageHashes);
            if (stateTable == null) {
                context.output("OK");
                return;
            }

            while (true) {
                FlamePairRDD transferTable = getTransferTable(stateTable);
                FlamePairRDD aggregatedTransferTable = aggregate(transferTable);
                FlamePairRDD updatedStateTable = updateStateTable(stateTable, aggregatedTransferTable);
                ConvergenceStats stats = computeConvergenceStats(updatedStateTable);

                transferTable.destroy();
                aggregatedTransferTable.destroy();
                stateTable.destroy();
                stateTable = updatedStateTable;

                if (stats.totalPages == 0) {
                    break;
                }

                if (stats.maxDiff < convergenceThreshold) {
                    break;
                }

                if ((stats.withinThreshold / (double) stats.totalPages) >= convergencePercentage) {
                    break;
                }
            }

            FlamePairRDD normalizedStateTable = normalizePageRankScores(stateTable);
            if (normalizedStateTable != stateTable) {
                stateTable.destroy();
                stateTable = normalizedStateTable;
            }

            stateTable.flatMapToPair(pair -> {
                PageState state = parseState(pair._2());
                KVSClient kvs = new KVSClient(coordinator);
                kvs.put("pt-pageranks", pair._1(), "pagerank", String.valueOf(state.currentRank));
                return Collections.emptyList();
            });

            stateTable.destroy();
            context.output("OK");
        } catch (Exception e) {
            throw new RuntimeException("PageRank failed", e);
        }
    }

    private static FlamePairRDD buildStateTable(FlameContext context,
                                                String coordinator,
                                                Set<String> validPageHashes) throws Exception {
        FlameRDD crawlKeys = context.fromTable("pt-crawl", row -> {
            String url = row.get("url");
            String page = row.get("rawHTML");
            String responseCode = row.get("responseCode");
            String contentType = row.get("contentType");
            if (!isCrawlValid(url, page, responseCode, contentType)) {
                return null;
            }
            return row.key();
        });

        final Set<String> capturedValidPageHashes = new HashSet<>(validPageHashes);
        FlamePairRDD stateTable = crawlKeys.flatMapToPair(crawlKey -> {
            KVSClient kvs = new KVSClient(coordinator);
            Row crawlRow = kvs.getRow("pt-crawl", crawlKey);
            if (crawlRow == null) {
                return Collections.emptyList();
            }

            String url = crawlRow.get("url");
            String page = crawlRow.get("rawHTML");
            String responseCode = crawlRow.get("responseCode");
            String contentType = crawlRow.get("contentType");
            if (!isCrawlValid(url, page, responseCode, contentType)) {
                return Collections.emptyList();
            }

            String urlHash = crawlRow.key();

            LinkedHashSet<String> outLinkHashes = new LinkedHashSet<>();
            for (String normalizedUrl : URLExtractor.extractNormalize(page, url)) {
                String targetHash = Hasher.hash(normalizedUrl);
                if (capturedValidPageHashes.contains(targetHash)) {
                    outLinkHashes.add(targetHash);
                }
            }

            return Collections.singleton(new FlamePair(urlHash, encodeState(1.0, 1.0, outLinkHashes)));
        });

        crawlKeys.destroy();
        return stateTable;
    }

    public static FlamePairRDD getTransferTable(FlamePairRDD stateTable) throws Exception {
        return stateTable.flatMapToPair(pair -> {
            PageState state = parseState(pair._2());
            String sourceHash = pair._1();
            String[] outLinks = state.outLinks();
            int outLinkCount = outLinks.length;

            List<FlamePair> transfers = new ArrayList<>();
            if (outLinkCount <= 0) {
                transfers.add(new FlamePair(sourceHash, "0.0"));
                return transfers;
            }

            double rankForLinks = state.currentRank * DECAY_FACTOR / outLinkCount;
            boolean hasSelfLink = false;
            for (String outLinkHash : outLinks) {
                transfers.add(new FlamePair(outLinkHash, String.valueOf(rankForLinks)));
                if (sourceHash.equals(outLinkHash)) {
                    hasSelfLink = true;
                }
            }
            if (!hasSelfLink) {
                transfers.add(new FlamePair(sourceHash, "0.0"));
            }
            return transfers;
        });
    }

    public static FlamePairRDD aggregate(FlamePairRDD transferTable) throws Exception {
        return transferTable.foldByKey("0", (sum, value) ->
                String.valueOf(Double.parseDouble(sum) + Double.parseDouble(value)));
    }

    public static FlamePairRDD updateStateTable(FlamePairRDD stateTable, FlamePairRDD aggregatedTransferTable) throws Exception {
        FlamePairRDD joinedStateTable = stateTable.join(aggregatedTransferTable);
        FlamePairRDD updatedStateTable = joinedStateTable.flatMapToPair(pair -> {
            String joinedValue = pair._2();
            int lastComma = joinedValue.lastIndexOf(',');
            if (lastComma == -1) {
                return Collections.emptyList();
            }

            PageState previousState = parseState(joinedValue.substring(0, lastComma));
            double incomingRank = Double.parseDouble(joinedValue.substring(lastComma + 1));
            double updatedRank = incomingRank + (1.0 - DECAY_FACTOR);

            return Collections.singleton(new FlamePair(
                    pair._1(),
                    encodeState(updatedRank, previousState.currentRank, previousState.linkPayload)
            ));
        });
        joinedStateTable.destroy();
        return updatedStateTable;
    }

    private static ConvergenceStats computeConvergenceStats(FlamePairRDD stateTable) throws Exception {
        FlamePairRDD statsRows = stateTable.flatMapToPair(pair -> {
            PageState state = parseState(pair._2());
            double diff = Math.abs(state.previousRank - state.currentRank);
            long withinThreshold = diff <= convergenceThreshold ? 1L : 0L;
            return Collections.singleton(new FlamePair(
                    STATS_KEY,
                    encodeConvergenceStats(diff, withinThreshold, 1L)
            ));
        });

        FlamePairRDD aggregatedStats = statsRows.foldByKey(CONVERGENCE_ZERO, PageRank::mergeConvergenceStats);
        List<FlamePair> statsPairs = aggregatedStats.collect();
        statsRows.destroy();
        aggregatedStats.destroy();

        if (statsPairs.isEmpty()) {
            return new ConvergenceStats(0.0, 0L, 0L);
        }
        return decodeConvergenceStats(statsPairs.get(0)._2());
    }

    private static FlamePairRDD normalizePageRankScores(FlamePairRDD stateTable) throws Exception {
        ScoreRange scoreRange = computeScoreRange(stateTable);
        if (!scoreRange.isValid()) {
            return stateTable;
        }
        if (Math.abs(scoreRange.maxScore - scoreRange.minScore) < RANGE_EPSILON) {
            return distributeScoresEvenly(stateTable);
        }

        final double range = scoreRange.maxScore - scoreRange.minScore;
        final double minScore = scoreRange.minScore;
        return stateTable.flatMapToPair(pair -> {
            PageState state = parseState(pair._2());
            double normalizedRank = NORMALIZED_MIN + NORMALIZED_SPAN * (state.currentRank - minScore) / range;
            return Collections.singleton(new FlamePair(
                    pair._1(),
                    encodeState(normalizedRank, state.previousRank, state.linkPayload)
            ));
        });
    }

    private static ScoreRange computeScoreRange(FlamePairRDD stateTable) throws Exception {
        FlamePairRDD rangeRows = stateTable.flatMapToPair(pair -> {
            PageState state = parseState(pair._2());
            return Collections.singleton(new FlamePair(RANGE_KEY, encodeRangeStats(state.currentRank, state.currentRank)));
        });

        FlamePairRDD aggregatedRange = rangeRows.foldByKey(RANGE_ZERO, PageRank::mergeRangeStats);
        List<FlamePair> rangePairs = aggregatedRange.collect();
        rangeRows.destroy();
        aggregatedRange.destroy();

        if (rangePairs.isEmpty()) {
            return new ScoreRange(Double.NaN, Double.NaN);
        }
        return decodeRangeStats(rangePairs.get(0)._2());
    }

    private static FlamePairRDD distributeScoresEvenly(FlamePairRDD stateTable) throws Exception {
        List<FlamePair> pairs = stateTable.collect();
        pairs.sort((a, b) -> a._1().compareTo(b._1()));

        int totalUrls = pairs.size();
        if (totalUrls <= 1) {
            return stateTable;
        }

        final double step = NORMALIZED_SPAN / (double) (totalUrls - 1);
        final List<String> orderedKeys = new ArrayList<>(totalUrls);
        for (FlamePair pair : pairs) {
            orderedKeys.add(pair._1());
        }

        return stateTable.flatMapToPair(pair -> {
            PageState state = parseState(pair._2());
            int index = Collections.binarySearch(orderedKeys, pair._1());
            if (index < 0) {
                return Collections.emptyList();
            }

            double normalizedRank = NORMALIZED_MIN + (index * step);
            return Collections.singleton(new FlamePair(
                    pair._1(),
                    encodeState(normalizedRank, state.previousRank, state.linkPayload)
            ));
        });
    }

    private static Set<String> loadValidPageHashes(KVSClient kvs) throws Exception {
        Set<String> validPageHashes = new HashSet<>();
        Iterator<Row> iterator = kvs.scan("pt-crawl");
        while (iterator.hasNext()) {
            Row row = iterator.next();
            String url = row.get("url");
            String rawHtml = row.get("rawHTML");
            String responseCode = row.get("responseCode");
            String contentType = row.get("contentType");
            if (isCrawlValid(url, rawHtml, responseCode, contentType)) {
                validPageHashes.add(row.key());
            }
        }
        return validPageHashes;
    }

    public static boolean isCrawlValid(String url, String page, String responseCode) {
        return isCrawlValid(url, page, responseCode, null);
    }

    public static boolean isCrawlValid(String url, String page, String responseCode, String contentType) {
        return url != null
                && !url.isEmpty()
                && page != null
                && !page.isEmpty()
                && !url.contains("..")
                && !url.contains("...")
                && !url.contains(" ")
                && !url.contains(",")
                && responseCode != null
                && ("200").equals(responseCode)
                && (contentType == null || contentType.toLowerCase(Locale.ROOT).contains("html"));
    }

    private static PageState parseState(String stateValue) {
        String[] stateParts = stateValue.split(",", 3);
        if (stateParts.length < 2) {
            throw new IllegalArgumentException("Invalid state value: " + stateValue);
        }

        String linkPayload = stateParts.length == 3 ? stateParts[2] : "";
        return new PageState(
                Double.parseDouble(stateParts[0]),
                Double.parseDouble(stateParts[1]),
                linkPayload
        );
    }

    private static String encodeState(double currentRank, double previousRank, Collection<String> outLinks) {
        if (outLinks == null || outLinks.isEmpty()) {
            return currentRank + "," + previousRank;
        }
        return encodeState(currentRank, previousRank, String.join(",", outLinks));
    }

    private static String encodeState(double currentRank, double previousRank, String linkPayload) {
        if (linkPayload == null || linkPayload.isEmpty()) {
            return currentRank + "," + previousRank;
        }
        return currentRank + "," + previousRank + "," + linkPayload;
    }

    private static String encodeConvergenceStats(double maxDiff, long withinThreshold, long totalPages) {
        return maxDiff + "|" + withinThreshold + "|" + totalPages;
    }

    private static String mergeConvergenceStats(String left, String right) {
        ConvergenceStats leftStats = decodeConvergenceStats(left);
        ConvergenceStats rightStats = decodeConvergenceStats(right);
        return encodeConvergenceStats(
                Math.max(leftStats.maxDiff, rightStats.maxDiff),
                leftStats.withinThreshold + rightStats.withinThreshold,
                leftStats.totalPages + rightStats.totalPages
        );
    }

    private static ConvergenceStats decodeConvergenceStats(String encoded) {
        String[] parts = encoded.split("\\|");
        if (parts.length != 3) {
            throw new IllegalArgumentException("Invalid convergence stats: " + encoded);
        }
        return new ConvergenceStats(
                Double.parseDouble(parts[0]),
                Long.parseLong(parts[1]),
                Long.parseLong(parts[2])
        );
    }

    private static String encodeRangeStats(double minScore, double maxScore) {
        return minScore + "|" + maxScore;
    }

    private static String mergeRangeStats(String left, String right) {
        ScoreRange leftRange = decodeRangeStats(left);
        ScoreRange rightRange = decodeRangeStats(right);
        return encodeRangeStats(
                Math.min(leftRange.minScore, rightRange.minScore),
                Math.max(leftRange.maxScore, rightRange.maxScore)
        );
    }

    private static ScoreRange decodeRangeStats(String encoded) {
        String[] parts = encoded.split("\\|");
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid range stats: " + encoded);
        }
        return new ScoreRange(
                Double.parseDouble(parts[0]),
                Double.parseDouble(parts[1])
        );
    }

    private static final class PageState {
        private final double currentRank;
        private final double previousRank;
        private final String linkPayload;
        private String[] outLinks;

        private PageState(double currentRank, double previousRank, String linkPayload) {
            this.currentRank = currentRank;
            this.previousRank = previousRank;
            this.linkPayload = linkPayload == null ? "" : linkPayload;
        }

        private String[] outLinks() {
            if (linkPayload.isEmpty()) {
                return EMPTY_LINKS;
            }
            if (outLinks == null) {
                outLinks = linkPayload.split(",");
            }
            return outLinks;
        }
    }

    private static final class ConvergenceStats {
        private final double maxDiff;
        private final long withinThreshold;
        private final long totalPages;

        private ConvergenceStats(double maxDiff, long withinThreshold, long totalPages) {
            this.maxDiff = maxDiff;
            this.withinThreshold = withinThreshold;
            this.totalPages = totalPages;
        }
    }

    private static final class ScoreRange {
        private final double minScore;
        private final double maxScore;

        private ScoreRange(double minScore, double maxScore) {
            this.minScore = minScore;
            this.maxScore = maxScore;
        }

        private boolean isValid() {
            return Double.isFinite(minScore) && Double.isFinite(maxScore);
        }
    }

    public static class URLExtractor {
        private static final Pattern LINK_PATTERN = Pattern.compile(
                "<a\\s+[^>]*href=['\"]?([^'\">\\s]+)['\"]?", Pattern.CASE_INSENSITIVE);

        public static List<String> extractNormalize(String page, String baseUrl) {
            if (page == null || baseUrl == null) {
                return new ArrayList<>();
            }

            List<String> extractedUrls = extractURLs(page);
            List<String> normalizedUrls = new ArrayList<>();
            for (String url : extractedUrls) {
                String normalizedUrl = normalizeURL(url, baseUrl);
                if (normalizedUrl != null) {
                    normalizedUrls.add(normalizedUrl);
                }
            }
            return normalizedUrls;
        }

        public static List<String> extractURLs(String html) {
            List<String> urls = new ArrayList<>();
            if (html == null || html.trim().isEmpty()) {
                return urls;
            }

            try {
                Matcher matcher = LINK_PATTERN.matcher(html);
                while (matcher.find()) {
                    String url = matcher.group(1);
                    if (url != null && !url.trim().isEmpty()) {
                        urls.add(url.trim());
                    }
                }
            } catch (Exception e) {
                logger.error("Error extracting URLs: " + e.getMessage(), e);
            }
            return urls;
        }

        public static String normalizeURL(String url, String baseUrl) {
            return UrlNormalizer.normalize(url, baseUrl);
        }
    }
}
