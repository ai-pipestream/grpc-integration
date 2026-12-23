package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.okf.v1.OkfBundleInfo;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputContent;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class KnowledgeBundleTest {

    private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");
    private static final OkfBundleInfo INFO = OkfBundleInfo.newBuilder().setTitle("Confluence crawl")
            .setDescription("test bundle").setSoftware("grpc-okf-test").build();

    @Test
    void writesTreeZipAndWarcThroughTheStore() throws Exception {
        WrittenBundle written = new WrittenBundle();
        KnowledgeBundle bundle = bundle(new ListedEntries(List.of(page("pages/200.md", "Doc"))));
        bundle.writeTree(written, "conf/run");
        bundle.writeArchive(KnowledgeBundle.Archive.ZIP, written, "conf/run");
        assertThat(written.files()).containsKey("conf/run/bundle.zip").doesNotContainKey("conf/run/bundle.warc.gz");
        bundle.writeArchive(KnowledgeBundle.Archive.WARC, written, "conf/run");

        assertThat(written.files()).containsKeys("conf/run/okf/index.md", "conf/run/okf/pages/200.md",
                "conf/run/okf/collection.html", "conf/run/bundle.zip", "conf/run/bundle.warc.gz");
        assertThat(written.text("conf/run/okf/index.md")).contains("okf_version: \"0.2\"");
        assertThat(written.text("conf/run/okf/collection.html"))
                .contains("href=\"https://wiki.example/pages/200.md\"").doesNotContain("href=\"pages/200.md\"");
    }

    @Test
    void theZipHoldsTheTreeAndTheWarcTheResources() throws Exception {
        WrittenBundle written = WrittenBundle.of(INFO, "process:test", AT,
                List.of(page("pages/200.md", "Doc"), page("top.md", "Top")));

        assertThat(written.violations()).isEmpty();
        Map<String, String> tree = new TreeMap<>();
        written.files().keySet().stream().filter(key -> key.startsWith("okf/"))
                .forEach(key -> tree.put(key.substring("okf/".length()), written.text(key)));
        Map<String, String> zipped = new TreeMap<>();
        written.zip().forEach((path, bytes) -> zipped.put(path, new String(bytes, StandardCharsets.UTF_8)));
        assertThat(zipped).isEqualTo(tree);
        assertThat(tree.values()).noneMatch(text -> text.contains("WARC/1.1"));
        assertThat(written.warc()).extracting(WarcParse.Record::type)
                .containsExactly("warcinfo", "resource", "conversion", "resource", "conversion", "resource");
    }

    @Test
    void indexesLinkEveryEntryRelativeToThemselves() throws Exception {
        WrittenBundle written = WrittenBundle.of(INFO, "process:test", AT, List.of(page("pages/201.md", "Other"),
                page("pages/deep/200.md", "Doc"), page("top.md", "Top"), page("items/1.md", "Item")));

        assertThat(written.text("okf/index.md")).isEqualTo("""
                ---
                okf_version: "0.2"
                ---

                # Confluence crawl

                test bundle

                # Concepts

                * [Top](top.md) - about Top

                # items

                * [Item](items/1.md) - about Item

                # pages

                * [Other](pages/201.md) - about Other
                * [Doc](pages/deep/200.md) - about Doc

                # attested-computations

                * [Run the OKF sink](attested-computations/run-okf-sink.md) - Attested Computation contract
                """);
        assertThat(written.text("okf/pages/index.md")).isEqualTo("""
                # pages

                * [Other](201.md) - about Other
                * [Doc](deep/200.md) - about Doc
                """);
        assertThat(written.text("okf/log.md")).startsWith("# Confluence crawl Update Log\n\n## 2026-01-01\n")
                .contains("Generated 4 concepts");
    }

    /** A reader of the tree never finds an index that names a file that is not there. */
    @Test
    void writesChangedFilesFirstTheRootIndexAfterThemAndRemovesLast() throws Exception {
        WrittenBundle written = new WrittenBundle();
        CatalogEntry changed = page("pages/2.md", "Two");
        bundle(new ListedEntries(List.of(page("pages/1.md", "One"), changed, page("pages/3.md", "Three"))) {
            @Override
            public void changed(Visitor<CatalogEntry> visitor) throws IOException {
                visitor.accept(changed);
            }

            @Override
            public void removed(Visitor<String> visitor) throws IOException {
                visitor.accept("pages/0.md");
            }
        }).writeTree(written, "");

        assertThat(written.log()).startsWith("put okf/pages/2.md", "put okf/pages/index.md")
                .endsWith("put okf/index.md", "delete okf/pages/0.md")
                .doesNotContain("put okf/pages/1.md", "put okf/pages/3.md");
        assertThat(written.text("okf/pages/index.md")).contains("1.md", "2.md", "3.md");
    }

    @Test
    void aFailedWriteLeavesTheIndexesAndTheRemovedFiles() {
        WrittenBundle written = new WrittenBundle() {
            @Override
            public void put(OutputObject object) throws IOException {
                if (object.key().endsWith("2.md")) {
                    throw new IOException("disk full");
                }
                super.put(object);
            }
        };
        KnowledgeBundle bundle = bundle(new ListedEntries(List.of(page("pages/1.md", "One"),
                page("pages/2.md", "Two"))));

        assertThatThrownBy(() -> bundle.writeTree(written, "")).isInstanceOf(IOException.class)
                .hasMessage("disk full");
        assertThat(written.log()).containsExactly("put okf/pages/1.md");
    }

    /**
     * Entries that are made when they are visited and expire when the visitor returns, so a writer that keeps
     * one for later fails.
     */
    private static final class ExpiringEntries implements BundleEntries {

        private final int count;
        private final MeasuredContent resource;
        private long visited = -1;

        ExpiringEntries(int count, int resourceBytes) throws IOException {
            this.count = count;
            this.resource = MeasuredContent.measure(generated(resourceBytes));
        }

        private static OutputContent generated(int bytes) {
            byte[] chunk = "0123456789abcdef".repeat(64).getBytes(StandardCharsets.UTF_8);
            return out -> {
                for (int left = bytes; left > 0; left -= Math.min(left, chunk.length)) {
                    out.write(chunk, 0, Math.min(left, chunk.length));
                }
            };
        }

        @Override
        public long count() {
            return count;
        }

        @Override
        public void directories(Visitor<String> visitor) throws IOException {
            visitor.accept("pages");
        }

        @Override
        public void listings(String directory, Visitor<Listing> visitor) throws IOException {
            for (int i = 0; i < count; i++) {
                visitor.accept(new Listing(path(i), "Page " + i, "", "https://wiki.example/" + i, "page"));
            }
        }

        @Override
        public void entries(Visitor<CatalogEntry> visitor) throws IOException {
            for (int i = 0; i < count; i++) {
                long visit = i;
                visited = visit;
                visitor.accept(new CatalogEntry(path(i), OkfConcept.of("Page").title("Page " + i).build(),
                        "https://wiki.example/" + i, "text/plain", new MeasuredContent(resource.size(),
                                resource.sha1(), out -> {
                                    assertThat(visited).as("the entry being visited").isEqualTo(visit);
                                    resource.bytes().writeTo(out);
                                }), "page"));
                visited = -1;
            }
        }

        @Override
        public void changed(Visitor<CatalogEntry> visitor) throws IOException {
            entries(visitor);
        }

        @Override
        public void removed(Visitor<String> visitor) {
        }

        private static String path(int i) {
            return String.format("pages/%07d.md", i);
        }
    }

    /** A store that keeps nothing and fails on a write no fixed buffer would make. */
    private static final class ChunkCheckingStore implements OutputStore {

        private static final int LARGEST_WRITE = 64 * 1024;
        private final Map<String, Long> sizes = new TreeMap<>();

        @Override
        public void requireKey(String key) {
            ObjectKeys.require(key);
        }

        @Override
        public void put(OutputObject object) throws IOException {
            CountingOutputStream counted = new CountingOutputStream(new OutputStream() {
                @Override
                public void write(int b) {
                }

                @Override
                public void write(byte[] bytes, int offset, int length) {
                    assertThat(length).as("bytes of %s written at once", object.key())
                            .isLessThanOrEqualTo(LARGEST_WRITE);
                }
            });
            object.content().writeTo(counted);
            sizes.put(object.key(), counted.count());
        }

        @Override
        public void delete(String key) {
        }
    }

    @Test
    void holdsOneEntryAndAFixedBufferHoweverManyEntriesThereAre() throws Exception {
        int count = 20_000;
        ChunkCheckingStore store = new ChunkCheckingStore();
        KnowledgeBundle bundle = bundle(new ExpiringEntries(count, 10_000));

        bundle.writeTree(store, "");
        bundle.writeArchive(KnowledgeBundle.Archive.ZIP, store, "");
        bundle.writeArchive(KnowledgeBundle.Archive.WARC, store, "");

        assertThat(store.sizes).hasSize(count + 9);
        assertThat(store.sizes.get("okf/index.md")).isGreaterThan(5L * ChunkCheckingStore.LARGEST_WRITE);
        assertThat(store.sizes.get("okf/collection.html")).isGreaterThan(5L * ChunkCheckingStore.LARGEST_WRITE);
        assertThat(store.sizes.get("bundle.zip")).isGreaterThan(5L * ChunkCheckingStore.LARGEST_WRITE);
        assertThat(store.sizes.get("bundle.warc.gz")).isGreaterThan(5L * ChunkCheckingStore.LARGEST_WRITE);
    }

    private static KnowledgeBundle bundle(BundleEntries entries) {
        return new KnowledgeBundle(INFO, "process:test", AT, entries);
    }

    private static CatalogEntry page(String path, String title) {
        return new CatalogEntry(path, OkfConcept.of("Page").title(title).description("about " + title)
                .generated(new OkfConcept.Generated("process:test", AT)).body("hello").build(),
                "https://wiki.example/" + path, "text/html",
                MeasuredContent.of("<p>hello</p>".getBytes(StandardCharsets.UTF_8)), "page");
    }
}
