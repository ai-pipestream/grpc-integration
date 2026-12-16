package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Both payload stores keep one envelope per row; SQLite keeps them across a reopen. */
class PayloadStoreTest {

    @TempDir
    Path dir;

    private static Entity envelope(String revision) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setKind("page").setNativeId("P1"))
                .setRevisionId(revision).build();
    }

    private static void fillAndCheck(PayloadStore store) {
        store.put("a1", envelope("v1"));
        store.put("a1", envelope("v2"));
        store.put("a2", envelope("v1"));
        store.remove("a2");
        assertThat(store.get("a1")).contains(envelope("v2"));
        assertThat(store.get("a2")).isEmpty();
    }

    @Test
    void theMemoryStoreKeepsTheLastEnvelopeOfARow() throws Exception {
        try (PayloadStore store = PayloadStore.open("")) {
            fillAndCheck(store);
        }
    }

    @Test
    void theSqliteStoreKeepsTheLastEnvelopeOfARowAcrossAReopen() throws Exception {
        String url = "jdbc:sqlite:" + dir.resolve("payloads.db");
        try (PayloadStore store = PayloadStore.open(url)) {
            fillAndCheck(store);
        }
        try (PayloadStore reopened = PayloadStore.open(url)) {
            assertThat(reopened.get("a1")).contains(envelope("v2"));
            assertThat(reopened.get("a2")).isEmpty();
        }
    }
}
