package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.StringWriter;
import org.junit.jupiter.api.Test;

class CollectionPageTest {

    @Test
    void linksLiveUrisAndShowsOkfPathAsCode() throws Exception {
        String html = page("Crawl", "intro",
                new BundleEntries.Listing("pages/200.md", "Doc", "", "https://wiki.example/pages/200", "page"));
        assertThat(html).contains("href=\"https://wiki.example/pages/200\"");
        assertThat(html).contains("<code>pages/200.md</code>");
        assertThat(html).doesNotContain("href=\"pages/200.md\"");
        assertThat(html).contains("<!DOCTYPE html>");
        assertThat(html).contains("WARC-Target-URI");
    }

    @Test
    void escapesHtmlInTitlesAndHrefs() throws Exception {
        String html = page("<script>", "a & b",
                new BundleEntries.Listing("a\"b.md", "<img>", "", "https://ex.test/?q=\"x\"", "page"));
        assertThat(html).contains("&lt;script&gt;");
        assertThat(html).contains("a &amp; b");
        assertThat(html).contains("href=\"https://ex.test/?q=&quot;x&quot;\"");
        assertThat(html).contains("&lt;img&gt;");
        assertThat(html).contains("<code>a&quot;b.md</code>");
        assertThat(html).doesNotContain("<script>");
        assertThat(html).doesNotContain("<img>");
    }

    @Test
    void emptyListStillDocumentsTheContract() throws Exception {
        String html = page("Empty", "");
        assertThat(html).contains("<ul>");
        assertThat(html).contains("</ul>");
        assertThat(html).contains("companion ZIP, not inside WARC");
        assertThat(html).doesNotContain("<a href");
    }

    private static String page(String title, String description, BundleEntries.Listing... links) throws IOException {
        StringWriter out = new StringWriter();
        CollectionPage.open(out, title, description);
        for (BundleEntries.Listing link : links) {
            CollectionPage.link(out, link);
        }
        CollectionPage.close(out);
        return out.toString();
    }
}
