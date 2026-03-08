package cis5550.jobs;

import cis5550.external.PorterStemmer;
import cis5550.flame.*;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;
import cis5550.kvs.*;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;

import java.io.StringReader;
import java.util.*;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

public class Indexer {
    private static final Logger logger = Logger.getLogger(Indexer.class);

    private static final String BODY_OPEN_TAG = "<body";
    private static final String BODY_CLOSE_TAG = "</body>";
    private static final String TITLE_OPEN_TAG = "<title";
    private static final String TITLE_CLOSE_TAG = "</title>";

    private static final Pattern PATTERN = Pattern.compile(
            "<meta\\s+name\\s*=\\s*\"description\"[^>]*content\\s*=\\s*\"([^\"]+)\"",
            Pattern.DOTALL | Pattern.CASE_INSENSITIVE
    );

    private static final CharArraySet STOP_WORDS =
            new CharArraySet(Arrays.asList("a", "about", "above", "across",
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
                    "yourself", "yourselves"
            ), true);

    public static void run(FlameContext context, String[] args) {
        try {
            String coordinator = context.getKVS().getCoordinator();
            context.getKVS().delete("pt-index");
            context.getKVS().delete("pt-pages");
            context.getKVS().persist("pt-index");
            context.getKVS().persist("pt-pages");

            FlameRDD crawlKeys = context.fromTable("pt-crawl", row -> {
                String url = row.get("url");
                String pageText = row.get("page");
                String responseCode = row.get("responseCode");
                if (!isCrawlValid(url, pageText, responseCode)) {
                    return null;
                }
                return row.key();
            });

            FlamePairRDD postings = crawlKeys.flatMapToPair(crawlKey -> {
                KVSClient kvs = new KVSClient(coordinator);
                Row crawlRow = kvs.getRow("pt-crawl", crawlKey);
                if (crawlRow == null) {
                    return Collections.emptyList();
                }

                String url = crawlRow.get("url");
                String pageText = crawlRow.get("page");
                String rawHtml = Optional.ofNullable(crawlRow.get("rawHTML")).orElse(pageText);
                String responseCode = crawlRow.get("responseCode");
                if (!isCrawlValid(url, pageText, responseCode)) {
                    return Collections.emptyList();
                }

                String urlHash = Hasher.hash(url);

                String title = extractHTMLTitle(rawHtml, url);
                String meta = extractHTMLMeta(rawHtml);
                int bodyWordCount = countIndexableWords(pageText);
                int titleWordCount = countIndexableWords(title);

                Row pageRow = new Row(urlHash);
                pageRow.put("url", url);
                pageRow.put("body-word-count", String.valueOf(bodyWordCount));
                pageRow.put("title", title);
                pageRow.put("title-word-count", String.valueOf(titleWordCount));
                pageRow.put("meta", meta);
                kvs.putRow("pt-pages", pageRow);

                Map<String, List<String>> wordPositions = processWithLucene(pageText);
                if (wordPositions.isEmpty()) {
                    return Collections.emptyList();
                }

                List<FlamePair> updates = new ArrayList<>(wordPositions.size());
                for (Map.Entry<String, List<String>> entry : wordPositions.entrySet()) {
                    String word = entry.getKey();
                    List<String> positions = entry.getValue();
                    String urlPosition = urlHash + ":" + String.join("|", positions);
                    updates.add(new FlamePair(word, urlPosition));
                }
                return updates;
            });

            FlamePairRDD aggregatedPostings = postings.foldByKey("", (existing, incoming) -> {
                if (existing == null || existing.isEmpty()) {
                    return incoming == null ? "" : incoming;
                }
                if (incoming == null || incoming.isEmpty()) {
                    return existing;
                }
                return existing + "," + incoming;
            });
            postings.destroy();
            aggregatedPostings.saveAsTable("pt-index");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static boolean isCrawlValid(String url, String page, String responseCode) {
        return url != null &&
                !url.isEmpty() &&
                page != null &&
                !page.isEmpty() &&
                !url.contains("..") &&
                !url.contains("...") &&
                !url.contains(" ") &&
                !url.contains(",") &&
                responseCode != null &&
                ("200").equals(responseCode);
    }

    public static String extractHTMLBody(String page) {
        if (page == null || page.isEmpty()) {
            return "";
        }
        String pageLower = page.toLowerCase(Locale.ROOT);
        int bodyStartIndex = pageLower.indexOf(BODY_OPEN_TAG);
        if (bodyStartIndex == -1) {
            return page;
        }

        bodyStartIndex = page.indexOf(">", bodyStartIndex) + 1;
        if (bodyStartIndex <= 0 || bodyStartIndex >= page.length()) {
            return "";
        }

        int bodyEndIndex = pageLower.indexOf(BODY_CLOSE_TAG, bodyStartIndex);
        // If </body> is missing, use the rest of the content
        if (bodyEndIndex == -1) {
            bodyEndIndex = page.length();
        }

        // Extract and return the content between <body> and </body>
        if (bodyStartIndex >= bodyEndIndex) {
            return "";
        }
        return page.substring(bodyStartIndex, bodyEndIndex).trim();
    }

    public static String extractHTMLTitle(String page, String url) {
        int titleStartIndex = page.indexOf(TITLE_OPEN_TAG);
        int titleEndIndex = page.contains(TITLE_CLOSE_TAG) ? page.indexOf(TITLE_CLOSE_TAG) : -1;

        // Default title to URL if not found
        if (titleStartIndex == -1) {
            return url;
        }
        // Extract the content between <title> and </title>
        String title = "";
        if (titleEndIndex == -1 || titleEndIndex < titleStartIndex) {
            String intro = page.substring(0, titleStartIndex);
            int lastClosingAngleBracket = intro.lastIndexOf(">");
            if (lastClosingAngleBracket != -1) {
                title = page.substring(lastClosingAngleBracket + 1).trim();
            } else {
                title = url; // Fallback to URL if content is ambiguous
            }
        } else {
            // Extract the content and skip over attributes
            String titleContent = page.substring(titleStartIndex + TITLE_OPEN_TAG.length(), Math.min(titleEndIndex, page.length()));
            int closeBracketIndex = titleContent.indexOf(">");
            if (closeBracketIndex != -1) {
                titleContent = titleContent.substring(closeBracketIndex + 1);
            }
            title = titleContent.trim();
        }

        return title.isEmpty() ? url : title;
    }

    public static String extractHTMLMeta(String page) {
        if (page == null || page.isEmpty()) {
            return "";
        }
        Matcher matcher = PATTERN.matcher(page);
        if (matcher.find()) {
            return Optional.ofNullable(matcher.group(1)).orElse("").trim();
        }
        return "";
    }

    public static Map<String, List<String>> processWithLucene(String pageContent) {
        Map<String, List<String>> wordPositions = new HashMap<>();
        if (pageContent == null || pageContent.isEmpty()) {
            return wordPositions;
        }

        try (Analyzer analyzer = new StandardAnalyzer(STOP_WORDS)) {
            try (var tokenStream = analyzer.tokenStream("field", new StringReader(pageContent))) {
                tokenStream.reset();

                CharTermAttribute charTermAttr = tokenStream.addAttribute(CharTermAttribute.class);
                int position = 0;

                while (tokenStream.incrementToken()) {
                    String word = normalizeIndexToken(charTermAttr.toString());
                    if (word == null) {
                        continue;
                    }
                    wordPositions.computeIfAbsent(word, k -> new ArrayList<>()).add(String.valueOf(position));
                    position++;
                }
                tokenStream.end();
            }
        } catch (Exception e) {
            logger.error("Error processing text with Lucene: " + e.getMessage(), e);
        }
        return wordPositions;
    }

    private static int countIndexableWords(String text) {
        int count = 0;
        if (text == null || text.isBlank()) {
            return count;
        }
        try (Analyzer analyzer = new StandardAnalyzer(STOP_WORDS)) {
            try (TokenStream tokenStream = analyzer.tokenStream("field", new StringReader(text))) {
                tokenStream.reset();
                CharTermAttribute charTermAttr = tokenStream.addAttribute(CharTermAttribute.class);
                while (tokenStream.incrementToken()) {
                    if (normalizeIndexToken(charTermAttr.toString()) != null) {
                        count++;
                    }
                }
                tokenStream.end();
            }
        } catch (Exception e) {
            logger.error("Error counting indexable words: " + e.getMessage(), e);
        }
        return count;
    }

    public static String normalizeIndexToken(String token) {
        if (token == null) {
            return null;
        }

        String normalized = token.trim().toLowerCase(Locale.ROOT);
        if (normalized.length() < 2 || normalized.length() > 32) {
            return null;
        }
        if (STOP_WORDS.contains(normalized)) {
            return null;
        }

        int letters = 0;
        int digits = 0;
        for (int index = 0; index < normalized.length(); index++) {
            char current = normalized.charAt(index);
            if (Character.isLetter(current)) {
                letters++;
            } else if (Character.isDigit(current)) {
                digits++;
            } else {
                return null;
            }
        }
        if (letters == 0) {
            return null;
        }
        if (normalized.matches(".*\\d{3,}.*")) {
            return null;
        }
        if (digits >= letters) {
            return null;
        }

        String stemmed = stem(normalized);
        if (stemmed == null || stemmed.isBlank() || stemmed.length() < 2) {
            return null;
        }
        return stemmed;
    }

    public static String stem(String word) {
        PorterStemmer stemmer = new PorterStemmer();
        for (char c : word.toCharArray()) {
            stemmer.add(c);
        }
        stemmer.stem();
        return stemmer.toString();
    }
}
