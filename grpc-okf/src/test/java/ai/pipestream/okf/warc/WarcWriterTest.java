package ai.pipestream.okf.warc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.ListedEntries;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.OkfConcept;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class WarcWriterTest {

    private static final Instant AT = Instant.parse("2026-08-23T12:00:00Z");
    private static final String COLLECTION = "<a href=\"https://wiki.example/pages/200\">Doc</a>";

    @Test
    void parsedRecordsMatchLengthsDigestsAndRefersTo() throws Exception {
        String html = "<p>hello</p>";
        byte[] warc = archive(page(html));
        List<WarcParse.Record> records = WarcParse.parse(warc);

        assertThat(records).hasSize(4);
        assertThat(records.get(0).type()).isEqualTo("warcinfo");
        assertThat(records.get(0).headers()).doesNotContainKey("WARC-Target-URI");
        assertThat(records.get(0).version()).isEqualTo("WARC/1.1");
        assertThat(text(records.get(0))).contains("software: grpc-okf-test", "format: WARC File Format 1.1");
        assertThat(records.get(0).blockDigest()).isEqualTo(digest(records.get(0)));

        WarcParse.Record resource = records.get(1);
        assertThat(resource.type()).isEqualTo("resource");
        assertThat(resource.targetUri()).isEqualTo("https://wiki.example/pages/200");
        assertThat(text(resource)).isEqualTo(html);
        assertThat(resource.contentLength()).isEqualTo(html.length());
        assertThat(resource.blockDigest()).isEqualTo(digest(resource));
        assertThat(resource.headers()).containsEntry("WARC-Payload-Digest", digest(resource))
                .containsEntry("WARC-Date", "2026-08-23T12:00:00Z").containsEntry("Content-Type", "text/html");

        WarcParse.Record conversion = records.get(2);
        assertThat(conversion.type()).isEqualTo("conversion");
        assertThat(conversion.targetUri()).isEqualTo("urn:okf:0.2:pages/200.md");
        assertThat(conversion.refersTo()).isEqualTo(resource.recordId());
        assertThat(text(conversion)).contains("type: Page");
        assertThat(conversion.blockDigest()).isEqualTo(digest(conversion));
        assertThat(conversion.headers()).containsEntry("WARC-Identified-Payload-Type", "text/markdown");

        WarcParse.Record collection = records.get(3);
        assertThat(collection.type()).isEqualTo("resource");
        assertThat(collection.targetUri()).isEqualTo("urn:okf:0.2:collection");
        assertThat(text(collection)).isEqualTo(COLLECTION);

        String text = new String(warc, StandardCharsets.ISO_8859_1);
        assertThat(text).doesNotContain("PK\u0003\u0004");
        assertThat(text).startsWith("WARC/1.1\r\n");
    }

    @Test
    void anEntryWhoseResourceWasNotFetchedHasNoResourceRecord() throws Exception {
        CatalogEntry attachment = CatalogEntry.notFetched(
                "attachments/9.md",
                OkfConcept.of("Attachment").title("report.pdf")
                        .resource("https://wiki.example/download/report.pdf")
                        .body("File size: 1048576 bytes")
                        .build(),
                "https://wiki.example/download/report.pdf",
                "application/pdf",
                "attachment");
        List<WarcParse.Record> records = WarcParse.parse(archive(attachment, page("<p>hello</p>")));

        // warcinfo, the attachment's markdown, the page and its markdown, the collection.
        assertThat(records).extracting(WarcParse.Record::type)
                .containsExactly("warcinfo", "conversion", "resource", "conversion", "resource");
        // Nothing in the archive claims to be the attachment's bytes.
        assertThat(records).extracting(WarcParse.Record::targetUri)
                .doesNotContain("https://wiki.example/download/report.pdf");
        WarcParse.Record markdown = records.get(1);
        assertThat(markdown.targetUri()).isEqualTo("urn:okf:0.2:attachments/9.md");
        assertThat(markdown.refersTo()).isNull();
        assertThat(text(markdown)).contains("type: Attachment");
        // The captured page next to it still refers to its resource.
        assertThat(records.get(3).refersTo()).isEqualTo(records.get(2).recordId());
    }

    @Test
    void anEmptyBlockAndANonAsciiUriAreKept() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WarcWriter.write(out, new WarcRecord(WarcRecord.TYPE_RESOURCE, WarcRecord.newRecordId(), AT,
                "https://wiki.example/\u00e9t\u00e9", null, "text/plain", MeasuredContent.EMPTY, Map.of()));

        assertThat(WarcParse.parse(out.toByteArray())).singleElement().satisfies(record -> {
            assertThat(record.contentLength()).isZero();
            assertThat(record.targetUri()).isEqualTo("https://wiki.example/\u00e9t\u00e9");
        });
    }

    /** The block is past 32 bits, and is written in the pieces it is read in. */
    @Test
    void streamsABlockPastFourGibibytes() throws Exception {
        long size = (1L << 32) + 7;
        byte[] chunk = new byte[1 << 20];
        long[] written = new long[1];
        StringBuilder start = new StringBuilder();
        OutputStream out = new OutputStream() {
            @Override
            public void write(int b) {
                written[0]++;
            }

            @Override
            public void write(byte[] bytes, int offset, int length) {
                assertThat(length).isLessThanOrEqualTo(chunk.length);
                if (length < 100) {
                    start.append(new String(bytes, offset, length, StandardCharsets.UTF_8));
                }
                written[0] += length;
            }
        };

        WarcWriter.write(out, new WarcRecord(WarcRecord.TYPE_RESOURCE, WarcRecord.newRecordId(), AT,
                "https://wiki.example/large", null, "video/mp4", new MeasuredContent(size, "sha1:X", to -> {
                    for (long left = size; left > 0; left -= Math.min(left, chunk.length)) {
                        to.write(chunk, 0, (int) Math.min(left, chunk.length));
                    }
                }), Map.of()));

        assertThat(written[0]).isGreaterThan(size);
        assertThat(start).contains("Content-Length: 4294967303");
    }

    @Test
    void aBlockOfAnotherLengthThanItsHeaderFails() {
        assertThatThrownBy(() -> WarcWriter.write(OutputStream.nullOutputStream(), new WarcRecord(
                WarcRecord.TYPE_RESOURCE, WarcRecord.newRecordId(), AT, "https://wiki.example/short", null,
                "text/plain", new MeasuredContent(3, "sha1:X", out -> out.write(new byte[2])), Map.of())))
                .isInstanceOf(IOException.class).hasMessageContaining("3 bytes was written as 2");
    }

    private static CatalogEntry page(String html) {
        return new CatalogEntry("pages/200.md", OkfConcept.of("Page").title("Doc").body("hello").build(),
                "https://wiki.example/pages/200", "text/html",
                MeasuredContent.of(html.getBytes(StandardCharsets.UTF_8)), "page");
    }

    private static byte[] archive(CatalogEntry... entries) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WarcArchive.write(out, AT, "grpc-okf-test", new ListedEntries(List.of(entries)),
                MeasuredContent.of(COLLECTION.getBytes(StandardCharsets.UTF_8)));
        return out.toByteArray();
    }

    private static String text(WarcParse.Record record) {
        return new String(record.block(), StandardCharsets.UTF_8);
    }

    private static String digest(WarcParse.Record record) {
        return MeasuredContent.of(record.block()).sha1();
    }
}
