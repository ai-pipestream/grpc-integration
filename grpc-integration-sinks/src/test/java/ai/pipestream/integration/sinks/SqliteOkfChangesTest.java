package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Entity;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink's changes in SQLite. */
class SqliteOkfChangesTest {

    @TempDir
    Path root;

    @Test
    void theLatestChangeOfEachEntityOutlivesTheProcessAndADeleteKeepsItsEntity() throws Exception {
        String url = "jdbc:sqlite:" + root.resolve("okf.db");
        Change upsert = change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1);
        try (SqliteOkfChanges changes = SqliteOkfChanges.open(url)) {
            changes.put("b1", upsert);
            changes.put("b1", Change.newBuilder().setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setRowVersion(2).setEntity(Entity.newBuilder().setRef(ref("page", "P1"))).build());
            changes.put("b1", change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P2"), 3));
            changes.put("b2", change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P3"), 4));
        }

        try (SqliteOkfChanges changes = SqliteOkfChanges.open(url)) {
            assertThat(changes.connection("b1", "fake", "conn-1")).satisfiesExactly(
                    deleted -> {
                        assertThat(deleted.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
                        assertThat(deleted.getRowVersion()).isEqualTo(2);
                        assertThat(deleted.getEntity()).isEqualTo(upsert.getEntity());
                    },
                    live -> assertThat(live.getEntity().getRef().getNativeId()).isEqualTo("P2"));
            assertThat(changes.connection("b1", "fake", "other")).isEmpty();
        }
    }
}
