package ai.pipestream.okf;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * OKF v0.2 conformance (§11): parseable frontmatter with non-empty {@code type}
 * on every non-reserved markdown file; reserved {@code index.md}/{@code log.md}
 * follow §8/§9 when present.
 */
public final class OkfConformance {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    private OkfConformance() {
    }

    /**
     * Checks one file of a bundle.
     *
     * @param path bundle-relative path
     * @param text the file's text
     * @return violations; empty means conformant, as is every file that is not markdown
     */
    public static List<String> check(String path, String text) {
        List<String> violations = new ArrayList<>();
        if (!path.endsWith(".md")) {
            return violations;
        }
        String filename = path.substring(path.lastIndexOf('/') + 1);
        if ("index.md".equals(filename)) {
            checkIndex(path, text, violations);
        } else if (OkfPaths.reserved(filename)) {
            checkLog(path, text, violations);
        } else {
            checkConcept(path, text, violations);
        }
        return violations;
    }

    private static void checkConcept(String path, String text, List<String> violations) {
        Frontmatter fm = split(text);
        if (fm == null) {
            violations.add(path + ": missing YAML frontmatter delimited by ---");
            return;
        }
        try {
            JsonNode type = YAML.readTree(fm.yaml()).path("type");
            if (!type.isTextual() || type.asText().isBlank()) {
                violations.add(path + ": type is required and must be a non-empty string");
            }
        } catch (JsonProcessingException e) {
            violations.add(path + ": unparseable YAML frontmatter: " + e.getMessage());
        }
    }

    private static void checkIndex(String path, String text, List<String> violations) {
        if (!text.contains("#")) {
            violations.add(path + ": index.md should contain at least one markdown heading (§8)");
        }
        if (!path.equals("index.md")) {
            if (text.startsWith("---")) {
                violations.add(path + ": nested index.md must not carry frontmatter (§8)");
            }
            return;
        }
        Frontmatter fm = split(text);
        if (fm == null || fm.yaml().isBlank()) {
            return;
        }
        try {
            JsonNode node = YAML.readTree(fm.yaml());
            if (node.has("okf_version") && !OkfVersion.VALUE.equals(node.path("okf_version").asText())) {
                violations.add("index.md: okf_version should be \"" + OkfVersion.VALUE + "\"");
            }
        } catch (JsonProcessingException e) {
            violations.add(path + ": root index.md frontmatter is not parseable YAML");
        }
    }

    private static void checkLog(String path, String text, List<String> violations) {
        if (!text.contains("## ")) {
            violations.add(path + ": log.md should contain ISO date headings (§9)");
        }
    }

    private record Frontmatter(String yaml, String body) {
    }

    static Frontmatter split(String text) {
        if (!text.startsWith("---")) {
            return null;
        }
        int start = 0;
        if (text.startsWith("---\n")) {
            start = 4;
        } else if (text.startsWith("---\r\n")) {
            start = 5;
        } else {
            return null;
        }
        int endNl = text.indexOf("\n---", start);
        if (endNl < 0) {
            return null;
        }
        String yaml = text.substring(start, endNl).replace("\r", "");
        int bodyStart = endNl + 4;
        if (bodyStart < text.length() && text.charAt(bodyStart) == '\n') {
            bodyStart++;
        }
        String body = bodyStart <= text.length() ? text.substring(bodyStart) : "";
        return new Frontmatter(yaml, body);
    }
}
