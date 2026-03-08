package cis5550.jobs;

import cis5550.kvs.*;
import cis5550.tools.Hasher;
import cis5550.webserver.Request;
import cis5550.webserver.Response;
import cis5550.webserver.Route;
import static cis5550.webserver.Server.*;
import java.io.IOException;
import java.net.URLDecoder;
import java.util.*;
import java.util.stream.Collectors;

public class Query{
	static String example = "http://simple.crawltest.401.cis5550.net:80/:306,http://simple.crawltest.401.cis5550.net:80/ItU5tEu.html:118,http://simple.crawltest.401.cis5550.net:80/CN9CmwX.html:9 ";

    private static final HashSet<String> STOP_WORDS =
            new HashSet<>(Arrays.asList(new String[]{"a", "about", "above", "across",
                    "after", "afterwards", "again", "against", "all", "almost", "alone",
                    "along", "already", "also", "although", "always", "am", "among",
                    "amongst", "amoungst", "amount", "an", "and", "another", "any",
                    "anyhow", "anyone", "anything", "anyway", "anywhere", "are", "around",
                    "as", "at", "back", "be", "became", "because", "become", "becomes",
                    "becoming", "been", "before", "beforehand", "behind", "being", "below",
                    "beside", "besides", "between", "beyond", "bill", "both", "bottom",
                    "but", "by", "call", "can", "cannot", "cant", "co", "computer", "con",
                    "could", "couldnt", "cry", "de", "describe", "detail", "do", "done",
                    "down", "due", "during", "each", "eg", "eight", "either", "eleven",
                    "else", "elsewhere", "empty", "enough", "etc", "even", "ever", "every",
                    "everyone", "everything", "everywhere", "except", "few", "fifteen",
                    "fify", "fill", "find", "fire", "first", "five", "for", "former",
                    "formerly", "forty", "found", "four", "from", "front", "full",
                    "further", "get", "give", "go", "had", "has", "hasnt", "have", "he",
                    "hence", "her", "here", "hereafter", "hereby", "herein", "hereupon",
                    "hers", "herse", "him", "himse", "his", "how", "however", "hundred",
                    "i", "ie", "if", "in", "inc", "indeed", "interest", "into", "is", "it",
                    "its", "itse", "keep", "last", "latter", "latterly", "least", "less",
                    "ltd", "made", "many", "may", "me", "meanwhile", "might", "mill",
                    "mine", "more", "moreover", "most", "mostly", "move", "much", "must",
                    "my", "myse", "name", "namely", "neither", "never", "nevertheless",
                    "next", "nine", "no", "nobody", "none", "noone", "nor", "not",
                    "nothing", "now", "nowhere", "of", "off", "often", "on", "once", "one",
                    "only", "onto", "or", "other", "others", "otherwise", "our", "ours",
                    "ourselves", "out", "over", "own", "part", "per", "perhaps", "please",
                    "put", "rather", "re", "same", "see", "seem", "seemed", "seeming",
                    "seems", "serious", "several", "she", "should", "show", "side", "since",
                    "sincere", "six", "sixty", "so", "some", "somehow", "someone",
                    "something", "sometime", "sometimes", "somewhere", "still", "such",
                    "system", "take", "ten", "than", "that", "the", "their", "them",
                    "themselves", "then", "thence", "there", "thereafter", "thereby",
                    "therefore", "therein", "thereupon", "these", "they", "thick", "thin",
                    "third", "this", "those", "though", "three", "through", "throughout",
                    "thru", "thus", "to", "together", "too", "top", "toward", "towards",
                    "twelve", "twenty", "two", "un", "under", "until", "up", "upon", "us",
                    "very", "via", "was", "we", "well", "were", "what", "whatever", "when",
                    "whence", "whenever", "where", "whereafter", "whereas", "whereby",
                    "wherein", "whereupon", "wherever", "whether", "which", "while",
                    "whither", "who", "whoever", "whole", "whom", "whose", "why", "will",
                    "with", "within", "without", "would", "yet", "you", "your", "yours",
                    "yourself", "yourselves"}));

    private static final double PR_WEIGHT = 0.3;
    private static final double TF_IDF_WEIGHT = 0.7;

    static class QueryStruct
	{
		double freqOverall;
        double ratioOverall;
        double ratioOverTitle;
		
		public QueryStruct(int freqOverall, double ratioOverall, double ratioOverTitle) {
            this.freqOverall = freqOverall;
            this.ratioOverall = ratioOverall;
            this.ratioOverTitle = ratioOverTitle;
		}
	}

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: Query <port> <kvsCoordinator>");
        }
        String port = args[0];
        String coordinator = args[1];

        KVSClient kvs = new KVSClient(coordinator);
        port(Integer.parseInt(port));
        final double alpha = 0.5;
        get("/",(req, res)->{
            return "nothing here";
        });
        kvs.persist("pt-searchhistory");
        get("/query", new Route() {
            @Override
            public Object handle(Request req, Response res) throws Exception {
                res.header("Access-Control-Allow-Origin","*");
                res.header("Access-Control-Allow-Headers", "Origin, X-Requested-With, Content-Type, Accept");
                String queryParam = req.queryParams("query");
                if (queryParam == null || queryParam.trim().isEmpty()) {
                    return "";
                }

                String query = URLDecoder.decode(queryParam, "UTF-8").toLowerCase(Locale.ROOT).trim();
                String historyKey = Hasher.hash(query);
                int loadingPos = parseLimit(req.queryParams("pos"), 10);
                if (kvs.existsRow("pt-searchhistory", historyKey)) {
                    Row history = kvs.getRow("pt-searchhistory", historyKey);
                    if (history != null && history.get("history") != null) {
                        return history.get("history");
                    }
                }

                Set<String> words = Arrays.stream(query.split("\\s+"))
                        .map(Indexer::normalizeIndexToken)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toCollection(LinkedHashSet::new));
                if (words.isEmpty()) {
                    return "";
                }

                Map<String, Map<String, QueryStruct>> tfMap = new HashMap<>();
                Map<String, Double> idfMap = new HashMap<>();
                Map<String, String> link2Title = new HashMap<>();

                for (String word : words) {
                    if (!kvs.existsRow("pt-index", word)) {
                        continue;
                    }

                    Row indexRow = kvs.getRow("pt-index", word);
                    if (indexRow == null) {
                        continue;
                    }
                    String value = indexRow.get("url-position");
                    if (value == null || value.isEmpty()) {
                        value = indexRow.get("value");
                    }
                    if (value == null || value.isEmpty()) {
                        continue;
                    }

                    String[] linkRecs = value.split(",");
                    for (String linkRec : linkRecs) {
                        int lastInd = linkRec.lastIndexOf(":");
                        if (lastInd <= 0 || lastInd >= linkRec.length() - 1) {
                            continue;
                        }

                        String hashLink = linkRec.substring(0, lastInd);
                        Row pageRow = kvs.getRow("pt-pages", hashLink);
                        if (pageRow == null) {
                            continue;
                        }

                        String link = pageRow.get("url");
                        if (link == null || link.isEmpty()) {
                            continue;
                        }
                        String title = pageRow.get("title");
                        link2Title.put(link, title == null || title.isEmpty() ? link : title);

                        String locations = linkRec.substring(lastInd + 1);
                        String[] freqs = locations.split("\\|");
                        int freqOverall = freqs.length;

                        double textSize = Math.max(1.0, parseDoubleOrDefault(pageRow.get("body-word-count"), 1.0));
                        double ratioOverall = (double) freqOverall / textSize;

                        int titleWordCount = Math.max(0, parseIntOrDefault(pageRow.get("title-word-count"), 0));
                        double ratioOverTitle = 0.0;
                        if (titleWordCount > 0 && !Objects.equals(pageRow.get("url"), pageRow.get("title"))) {
                            int countTitle = 0;
                            for (String freq : freqs) {
                                if (parseIntOrDefault(freq, Integer.MAX_VALUE) < titleWordCount) {
                                    countTitle++;
                                }
                            }
                            ratioOverTitle = (double) countTitle / titleWordCount;
                        }

                        if (!tfMap.containsKey(link)) {
                            tfMap.put(link, new HashMap<>());
                            tfMap.get(link).put("--maxFreq--", new QueryStruct(freqOverall, ratioOverall, ratioOverTitle));
                        }
                        tfMap.get(link).put(word, new QueryStruct(freqOverall, ratioOverall, ratioOverTitle));
                        if (ratioOverall > tfMap.get(link).get("--maxFreq--").ratioOverall) {
                            tfMap.get(link).get("--maxFreq--").ratioOverall = ratioOverall;
                        }
                    }
                }

                if (tfMap.isEmpty()) {
                    return "";
                }

                for (Map.Entry<String, Map<String, QueryStruct>> entry : tfMap.entrySet()) {
                    Map<String, QueryStruct> wordsInDoc = entry.getValue();
                    double maxFreq = Math.max(1e-12, wordsInDoc.get("--maxFreq--").ratioOverall);
                    for (Map.Entry<String, QueryStruct> termEntry : wordsInDoc.entrySet()) {
                        String word = termEntry.getKey();
                        if (!"--maxFreq--".equals(word)) {
                            double termFreq = termEntry.getValue().ratioOverall;
                            double tf = alpha + (1 - alpha) * termFreq / maxFreq;
                            wordsInDoc.get(word).ratioOverall = tf;
                        }
                    }
                }

                double totalDocuments = tfMap.size();
                for (String word : words) {
                    int containingDocs = 0;
                    for (Map<String, QueryStruct> map : tfMap.values()) {
                        if (map.containsKey(word)) {
                            containingDocs++;
                        }
                    }
                    double idf = 0.1 + Math.log((totalDocuments + 1) / (double) (containingDocs + 1));
                    idfMap.put(word, idf);
                }

                Map<String, Double> weightMap = new HashMap<>();
                for (Map.Entry<String, Map<String, QueryStruct>> entry : tfMap.entrySet()) {
                    String link = entry.getKey();
                    Map<String, QueryStruct> wordsInDoc = entry.getValue();

                    Row prRow = kvs.getRow("pt-pageranks", Hasher.hash(link));
                    double pr = prRow == null ? 0.0 : parseDoubleOrDefault(prRow.get("pagerank"), 0.0);

                    double tfIdfWeight = 0.0;
                    for (Map.Entry<String, QueryStruct> termEntry : wordsInDoc.entrySet()) {
                        String term = termEntry.getKey();
                        if (!"--maxFreq--".equals(term)) {
                            double titleBoost = 1.0 + (termEntry.getValue().ratioOverTitle * 2.0);
                            tfIdfWeight += termEntry.getValue().ratioOverall * idfMap.get(term) * titleBoost;
                        }
                    }
                    double combinedWeight = tfIdfWeight * TF_IDF_WEIGHT + pr * PR_WEIGHT;
                    weightMap.put(link, combinedWeight);
                }

                List<Map.Entry<String, Double>> topK = weightMap.entrySet()
                        .stream()
                        .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                        .collect(Collectors.toList());

                int limit = Math.max(0, Math.min(loadingPos, topK.size()));
                topK = topK.subList(0, limit);

                StringBuilder resString = new StringBuilder();
                for (Map.Entry<String, Double> entry : topK) {
                    String link = entry.getKey();
                    resString.append(link)
                            .append("|")
                            .append(link2Title.getOrDefault(link, link))
                            .append("\n");
                }

                String result = resString.toString();
                Row historyCache = new Row(historyKey);
                historyCache.put("query", query);
                historyCache.put("history", result);
                kvs.putRow("pt-searchhistory", historyCache);
                return result;
            }
        });
    }

    private static int parseLimit(String posParam, int defaultValue) {
        if (posParam == null || posParam.isBlank()) {
            return defaultValue;
        }
        try {
            return Math.max(0, Integer.parseInt(URLDecoder.decode(posParam, "UTF-8")));
        } catch (Exception e) {
            return defaultValue;
        }
    }

    private static double parseDoubleOrDefault(String value, double defaultValue) {
        if (value == null || value.isEmpty()) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(value);
        } catch (Exception e) {
            return defaultValue;
        }
    }

    private static int parseIntOrDefault(String value, int defaultValue) {
        if (value == null || value.isEmpty()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value);
        } catch (Exception e) {
            return defaultValue;
        }
    }
}
