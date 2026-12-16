package ai.pipestream.okf;

import ai.pipestream.output.OutputObject;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.assertj.core.api.Assertions.assertThat;

class KnowledgeBundleTest {

    @Test
    void writesTreeZipAndWarcThroughTheStore() throws Exception {
        CatalogEntry entry = CatalogEntry.text(
                "pages/200.md",
                OkfConcept.of("Page").title("Doc")
                        .resource("https://wiki.example/wiki/pages/200")
                        .generated(new OkfConcept.Generated("process:test", Instant.parse("2026-01-01T00:00:00Z")))
                        .body("hello")
                        .build(),
                "https://wiki.example/wiki/pages/200",
                "text/html",
                "<p>hello</p>",
                "page");
        KnowledgeBundle bundle = KnowledgeBundle.assemble(
                "Confluence crawl",
                "test bundle",
                "process:test",
                Instant.parse("2026-01-01T00:00:00Z"),
                "grpc-okf-test",
                List.of(entry));
        Map<String, OutputObject> written = new LinkedHashMap<>();
        bundle.write(object -> written.put(object.key(), object), "conf/run");

        assertThat(OkfConformance.check(bundle.okf())).isEmpty();
        assertThat(written).containsKeys("conf/run/okf/index.md", "conf/run/okf/pages/200.md",
                "conf/run/okf/collection.html", "conf/run/bundle.zip", "conf/run/bundle.warc.gz");
        assertThat(text(written.get("conf/run/okf/index.md"))).contains("okf_version: \"0.2\"");
        assertThat(text(written.get("conf/run/okf/collection.html")))
                .contains("href=\"https://wiki.example/wiki/pages/200\"")
                .doesNotContain("href=\"pages/200.md\"");
        assertThat(zipEntries(written.get("conf/run/bundle.zip").content()))
                .contains("pages/200.md", "collection.html");
        assertThat(written.get("conf/run/bundle.warc.gz").content()).isNotEmpty();
        assertThat(bundle.warcRecords()).extracting(r -> r.type())
                .contains("warcinfo", "resource", "conversion");
        assertThat(bundle.okf().files().values().stream()
                .noneMatch(bytes -> new String(bytes, StandardCharsets.UTF_8).contains("WARC/1.1")))
                .isTrue();
    }

    private static String text(OutputObject object) {
        return new String(object.content(), StandardCharsets.UTF_8);
    }

    private static List<String> zipEntries(byte[] zip) throws Exception {
        List<String> names = new ArrayList<>();
        try (ZipInputStream in = new ZipInputStream(new ByteArrayInputStream(zip))) {
            for (ZipEntry entry = in.getNextEntry(); entry != null; entry = in.getNextEntry()) {
                names.add(entry.getName());
            }
        }
        return names;
    }
}
