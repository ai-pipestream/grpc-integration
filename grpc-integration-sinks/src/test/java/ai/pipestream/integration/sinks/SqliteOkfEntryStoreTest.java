package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.okf.v1.OkfEntry;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink's entries in SQLite. */
class SqliteOkfEntryStoreTest {

    @TempDir
    Path root;

    @Test
    void theLatestEntryOfEachEntityOutlivesTheProcess() throws Exception {
        String url = "jdbc:sqlite:" + root.resolve("okf.db");
        try (SqliteOkfEntryStore entries = SqliteOkfEntryStore.open(url)) {
            entries.put("b1", ref("page", "P1"), entry("pages/P1.md", "first"));
            entries.put("b1", ref("page", "P1"), entry("pages/P1.md", "second"));
            entries.put("b1", ref("page", "P2"), entry("pages/P2.md", "other"));
            entries.put("b2", ref("page", "P3"), entry("pages/P3.md", "elsewhere"));
        }

        try (SqliteOkfEntryStore entries = SqliteOkfEntryStore.open(url)) {
            assertThat(entries.connection("b1", "fake", "conn-1")).extracting(OkfEntry::getKind)
                    .containsExactly("second", "other");
            assertThat(entries.get("b1", ref("page", "P1"))).map(OkfEntry::getKind).hasValue("second");
            assertThat(entries.get("b2", ref("page", "P1"))).isEmpty();
            assertThat(entries.connection("b1", "fake", "other")).isEmpty();
        }
    }

    private static OkfEntry entry(String path, String kind) {
        return OkfEntry.newBuilder().setPath(path).setKind(kind).build();
    }
}
