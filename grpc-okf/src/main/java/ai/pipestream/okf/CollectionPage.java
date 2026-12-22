package ai.pipestream.okf;

import java.io.IOException;
import java.io.Writer;

/**
 * HTML collection page that hyperlinks every archived entity at the same
 * URI used as {@code WARC-Target-URI}. This is a real web page for the
 * WARC {@code resource} record, not a ZIP stuffed into WARC.
 */
final class CollectionPage {

    private CollectionPage() {
    }

    /**
     * Writes the page up to its first link.
     *
     * @param out the page
     * @param title page title
     * @param description intro paragraph, possibly empty
     * @throws IOException when the page cannot be written
     */
    static void open(Writer out, String title, String description) throws IOException {
        out.write("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n<title>");
        out.write(escape(title));
        out.write("</title>\n</head>\n<body>\n<h1>");
        out.write(escape(title));
        out.write("</h1>\n");
        if (!description.isBlank()) {
            out.write("<p>");
            out.write(escape(description));
            out.write("</p>\n");
        }
        out.write("<p>Each heading links the live resource URI captured as "
                + "<code>WARC-Target-URI</code>. The Open Knowledge Format "
                + "markdown for the same entity lives in the companion ZIP, not inside WARC.</p>\n<ul>\n");
    }

    /**
     * Writes the link of one entry.
     *
     * @param out the page
     * @param entry the entry
     * @throws IOException when the page cannot be written
     */
    static void link(Writer out, BundleEntries.Listing entry) throws IOException {
        out.write("<li><a href=\"");
        out.write(escape(entry.targetUri()));
        out.write("\">");
        out.write(escape(entry.title()));
        out.write("</a> — ");
        out.write(escape(entry.kind()));
        out.write(" (<code>");
        out.write(escape(entry.path()));
        out.write("</code>)</li>\n");
    }

    /**
     * Writes the end of the page.
     *
     * @param out the page
     * @throws IOException when the page cannot be written
     */
    static void close(Writer out) throws IOException {
        out.write("</ul>\n</body>\n</html>\n");
    }

    private static String escape(String value) {
        return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;");
    }
}
