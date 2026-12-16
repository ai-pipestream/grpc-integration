package ai.pipestream.output.s3;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.output.OutputObject;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class S3OutputStoreTest {

    record Put(String bucket, String key, byte[] body, String contentType) {
    }

    @Test
    void putsUnderPrefix() throws Exception {
        List<Put> puts = new ArrayList<>();
        S3OutputStore store = new S3OutputStore(
                (bucket, key, body, contentType) -> puts.add(new Put(bucket, key, body, contentType)),
                "knowledge", "okf-runs");
        store.put(OutputObject.of("ENG/pages/200.md", "# Doc".getBytes(), "text/markdown; charset=utf-8"));

        assertThat(puts).singleElement().satisfies(put -> {
            assertThat(put.bucket()).isEqualTo("knowledge");
            assertThat(put.key()).isEqualTo("okf-runs/ENG/pages/200.md");
            assertThat(new String(put.body())).isEqualTo("# Doc");
            assertThat(put.contentType()).isEqualTo("text/markdown; charset=utf-8");
        });
        assertThat(store.bucket()).isEqualTo("knowledge");
    }
}
