package cis5550.tools;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Locale;

public final class UrlNormalizer {

    private static final int DEFAULT_MAX_URL_LENGTH = 2048;
    private static final String[] FILTERED_SUFFIXES = {
            ".jpg", ".jpeg", ".gif", ".png", ".txt", ".pdf", ".ps", ".zip"
    };

    private UrlNormalizer() {
    }

    public static String normalize(String url, String baseUrl) {
        return normalize(url, baseUrl, DEFAULT_MAX_URL_LENGTH);
    }

    public static String normalize(String url, String baseUrl, int maxUrlLength) {
        if (url == null) {
            return null;
        }

        try {
            String candidate = url.trim();
            if (candidate.isEmpty()) {
                return null;
            }

            String lowered = candidate.toLowerCase(Locale.ROOT);
            if (lowered.startsWith("javascript:")
                    || lowered.startsWith("mailto:")
                    || lowered.startsWith("tel:")
                    || lowered.startsWith("data:")) {
                return null;
            }

            int fragmentIndex = candidate.indexOf('#');
            if (fragmentIndex != -1) {
                candidate = candidate.substring(0, fragmentIndex);
            }
            if (candidate.isEmpty()) {
                return null;
            }

            String[] urlParts = URLParser.parseURL(candidate);
            String[] baseParts = baseUrl == null ? null : URLParser.parseURL(baseUrl);

            String protocol = urlParts[0];
            if (protocol == null) {
                protocol = baseParts == null || baseParts[0] == null ? "http" : baseParts[0];
            }
            protocol = protocol.toLowerCase(Locale.ROOT);

            String host = urlParts[1];
            if (host == null) {
                host = baseParts == null ? null : baseParts[1];
            }
            if (host == null || host.isBlank()) {
                return null;
            }
            host = host.toLowerCase(Locale.ROOT);

            String port = urlParts[2];
            if (port == null) {
                if (baseParts != null && baseParts[2] != null) {
                    port = baseParts[2];
                } else {
                    port = protocol.equals("https") ? "443" : "80";
                }
            }

            String path = urlParts[3];
            if (path == null || path.isEmpty()) {
                path = "/";
            }
            if (!path.startsWith("/")) {
                String basePath = baseParts != null && baseParts[3] != null ? baseParts[3] : "/";
                int lastSlash = basePath.lastIndexOf('/');
                basePath = lastSlash >= 0 ? basePath.substring(0, lastSlash + 1) : "/";
                path = basePath + path;
            }

            while (path.contains("//")) {
                path = path.replace("//", "/");
            }

            Deque<String> normalizedParts = new ArrayDeque<>();
            for (String part : path.split("/")) {
                if (part.isEmpty() || ".".equals(part)) {
                    continue;
                }
                if ("..".equals(part)) {
                    if (!normalizedParts.isEmpty()) {
                        normalizedParts.removeLast();
                    }
                } else {
                    normalizedParts.addLast(part);
                }
            }

            StringBuilder normalizedPath = new StringBuilder();
            for (String part : normalizedParts) {
                normalizedPath.append("/").append(part);
            }
            if (normalizedPath.length() == 0) {
                normalizedPath.append("/");
            }

            String normalizedUrl = protocol + "://" + host + ":" + port + normalizedPath;
            return shouldFilterNormalizedUrl(normalizedUrl, maxUrlLength) ? null : normalizedUrl;
        } catch (Exception e) {
            return null;
        }
    }

    public static boolean shouldFilterNormalizedUrl(String normalizedUrl) {
        return shouldFilterNormalizedUrl(normalizedUrl, DEFAULT_MAX_URL_LENGTH);
    }

    public static boolean shouldFilterNormalizedUrl(String normalizedUrl, int maxUrlLength) {
        if (normalizedUrl == null || normalizedUrl.isBlank()) {
            return true;
        }

        String lowered = normalizedUrl.toLowerCase(Locale.ROOT);
        if (!(lowered.startsWith("http://") || lowered.startsWith("https://"))) {
            return true;
        }
        if (lowered.length() > maxUrlLength || lowered.contains(" ") || lowered.contains(",")) {
            return true;
        }

        for (String suffix : FILTERED_SUFFIXES) {
            if (lowered.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }
}
