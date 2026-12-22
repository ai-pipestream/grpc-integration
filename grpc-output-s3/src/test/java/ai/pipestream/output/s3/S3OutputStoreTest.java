package ai.pipestream.output.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.output.OutputContent;
import ai.pipestream.output.OutputObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.S3Exception;

class S3OutputStoreTest {

    private static final int PART = S3OutputStore.MIN_PART_BYTES;

    private final FakeS3 s3 = new FakeS3();
    private final S3OutputStore store = new S3OutputStore(s3, "knowledge", "okf-runs", PART);

    /** {@code size} bytes written {@code step} at a time. */
    private static OutputContent zeros(long size, int step) {
        return out -> {
            byte[] bytes = new byte[step];
            for (long left = size; left > 0; left -= Math.min(left, step)) {
                out.write(bytes, 0, (int) Math.min(left, step));
            }
        };
    }

    private void put(String key, OutputContent content) throws IOException {
        store.put(new OutputObject(key, content, "application/zip"));
    }

    @Test
    void anObjectOfOnePartIsOnePutUnderThePrefix() throws Exception {
        store.put(OutputObject.of("ENG/pages/200.md", "# Doc".getBytes(StandardCharsets.UTF_8),
                "text/markdown; charset=utf-8"));

        assertThat(s3.calls).containsExactly("put");
        assertThat(s3.objects).containsOnlyKeys("knowledge/okf-runs/ENG/pages/200.md");
        FakeS3.Stored stored = s3.objects.get("knowledge/okf-runs/ENG/pages/200.md");
        assertThat(new String(stored.head(), StandardCharsets.UTF_8)).isEqualTo("# Doc");
        assertThat(stored.contentType()).isEqualTo("text/markdown; charset=utf-8");
        assertThat(store.bucket()).isEqualTo("knowledge");
    }

    @Test
    void aContentThatFillsPartsExactlyHasNoEmptyLastPart() throws Exception {
        put("one", zeros(PART, 1000));
        put("two", zeros(2L * PART, 8192));

        assertThat(s3.objects.get("knowledge/okf-runs/one").parts()).isZero();
        assertThat(s3.objects.get("knowledge/okf-runs/two"))
                .satisfies(stored -> assertThat(stored.parts()).isEqualTo(2))
                .satisfies(stored -> assertThat(stored.size()).isEqualTo(2L * PART))
                .satisfies(stored -> assertThat(stored.contentType()).isEqualTo("application/zip"));
        assertThat(s3.openUploads()).isZero();
    }

    @Test
    void anObjectLargerThanAnyArrayIsUploadedOnePartAtATime() throws Exception {
        long size = Integer.MAX_VALUE + 5_000_000L;

        put("bundle.zip", zeros(size, 1 << 20));

        assertThat(s3.objects.get("knowledge/okf-runs/bundle.zip").size()).isEqualTo(size);
        assertThat(s3.largestBody).isEqualTo(PART);
    }

    @Test
    void aContentThatFailsAbortsTheUploadAndShowsNothing() {
        assertThatThrownBy(() -> put("bundle.zip", out -> {
            zeros(PART + 1L, 8192).writeTo(out);
            throw new IOException("the source broke");
        })).isInstanceOf(IOException.class).hasMessage("the source broke");

        assertThat(s3.calls).containsExactly("create", "part", "abort");
        assertThat(s3.openUploads()).isZero();
        assertThat(s3.objects).isEmpty();
    }

    @Test
    void aPartS3RefusesAbortsTheUpload() {
        s3.failPart = 2;

        assertThatThrownBy(() -> put("bundle.zip", zeros(3L * PART, 8192))).isInstanceOf(S3Exception.class)
                .hasMessageContaining("slow down");

        assertThat(s3.calls).containsExactly("create", "part", "part", "abort");
        assertThat(s3.objects).isEmpty();
    }

    @Test
    void anInterruptedUploadIsAbortedAndTheThreadStaysInterrupted() {
        assertThatThrownBy(() -> put("bundle.zip", out -> {
            zeros(PART + 1L, 8192).writeTo(out);
            Thread.currentThread().interrupt();
            throw new IOException("stopping");
        })).isInstanceOf(IOException.class);

        assertThat(Thread.interrupted()).isTrue();
        assertThat(s3.openUploads()).isZero();
    }

    @Test
    void deletesUnderThePrefixAndClosesItsClient() throws Exception {
        put("a.md", zeros(1, 1));

        store.delete("a.md");
        store.close();

        assertThat(s3.objects).isEmpty();
        assertThat(s3.closed).isTrue();
    }

    @Test
    void refusesKeysAndPartSizesS3Refuses() {
        assertThatThrownBy(() -> store.requireKey("a".repeat(1016))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1024 bytes");
        store.requireKey("a".repeat(1015));
        assertThatThrownBy(() -> new S3OutputStore(s3, "b", "", PART - 1))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 5242880");
    }
}
