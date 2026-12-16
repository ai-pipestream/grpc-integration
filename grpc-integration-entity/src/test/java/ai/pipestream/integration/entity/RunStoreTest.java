package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Timestamp;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Both run stores keep runs newest first and number each log from 1; SQLite keeps them across a reopen. */
class RunStoreTest {

    @TempDir
    Path dir;

    private static Run run(String id, long startedSeconds) {
        return Run.newBuilder().setRunId(id).setConnectionId("conn-1").setState(RunState.RUN_STATE_RUNNING)
                .setStartedAt(Timestamp.newBuilder().setSeconds(startedSeconds)).setLastSequence(99).build();
    }

    private static WatchRunResponse completed(String id) {
        return WatchRunResponse.newBuilder().setSequence(42)
                .setCompleted(ExtractCompleted.newBuilder().setRunId(id)).build();
    }

    private static void fill(RunStore store) {
        store.put(run("run-a", 10));
        store.put(run("run-b", 20));
        store.append("run-a", completed("run-a"));
        store.append("run-a", completed("run-a"));
    }

    private static void check(RunStore store) {
        assertThat(store.all()).extracting(Run::getRunId).containsExactly("run-b", "run-a");
        assertThat(store.get("run-a").orElseThrow().getLastSequence()).isEqualTo(2);
        assertThat(store.get("run-b").orElseThrow().getLastSequence()).isZero();
        assertThat(store.get("run-c")).isEmpty();
        assertThat(store.after("run-a", 0, 10)).extracting(WatchRunResponse::getSequence).containsExactly(1L, 2L);
        assertThat(store.after("run-a", 1, 10)).extracting(WatchRunResponse::getSequence).containsExactly(2L);
        assertThat(store.after("run-a", 0, 1)).hasSize(1);
        assertThat(store.after("run-b", 0, 10)).isEmpty();
    }

    @Test
    void theMemoryStoreKeepsRunsAndLogs() throws Exception {
        try (RunStore store = RunStore.open("")) {
            fill(store);
            check(store);
        }
    }

    @Test
    void theSqliteStoreKeepsRunsAndLogsAcrossAReopen() throws Exception {
        String url = "jdbc:sqlite:" + dir.resolve("runs.db");
        try (RunStore store = RunStore.open(url)) {
            fill(store);
            check(store);
        }
        try (RunStore reopened = RunStore.open(url)) {
            check(reopened);
            reopened.put(run("run-a", 10).toBuilder().setState(RunState.RUN_STATE_COMPLETED).build());
            assertThat(reopened.get("run-a").orElseThrow().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        }
    }
}
