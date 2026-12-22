package ai.pipestream.okf;

import java.io.IOException;
import java.io.Writer;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

/** The pieces of {@code index.md} (§8) and {@code log.md} (§9) files. */
final class OkfNav {

    private static final DateTimeFormatter DAY = DateTimeFormatter.ISO_LOCAL_DATE;

    private OkfNav() {
    }

    /**
     * Starts the bundle-root index: the {@code okf_version} frontmatter, the title and the description.
     *
     * @param out the index
     * @param title bundle title
     * @param description one-line description, possibly empty
     * @throws IOException when the index cannot be written
     */
    static void rootHeading(Writer out, String title, String description) throws IOException {
        out.write("---\nokf_version: \"" + OkfVersion.VALUE + "\"\n---\n\n");
        section(out, title);
        if (!description.isBlank()) {
            out.write(description.trim());
            out.write("\n\n");
        }
    }

    /**
     * Starts a section.
     *
     * @param out the index
     * @param heading the section's heading
     * @throws IOException when the index cannot be written
     */
    static void section(Writer out, String heading) throws IOException {
        out.write("# ");
        out.write(heading);
        out.write("\n\n");
    }

    /**
     * Writes one item of a section.
     *
     * @param out the index
     * @param title link text
     * @param href path relative to the index's directory
     * @param description short description, possibly empty
     * @throws IOException when the index cannot be written
     */
    static void item(Writer out, String title, String href, String description) throws IOException {
        out.write("* [");
        out.write(title);
        out.write("](");
        out.write(href);
        out.write(')');
        if (!description.isBlank()) {
            out.write(" - ");
            out.write(description);
        }
        out.write('\n');
    }

    /**
     * A log with one date heading.
     *
     * @param scopeTitle heading
     * @param at when the run happened
     * @param lines log bullets, with their leading {@code * **Creation**: }
     * @return markdown
     */
    static String log(String scopeTitle, Instant at, List<String> lines) {
        StringBuilder out = new StringBuilder();
        out.append("# ").append(scopeTitle).append(" Update Log\n\n");
        out.append("## ").append(DAY.format(at.atOffset(ZoneOffset.UTC))).append('\n');
        lines.forEach(line -> out.append(line).append('\n'));
        return out.toString();
    }
}
