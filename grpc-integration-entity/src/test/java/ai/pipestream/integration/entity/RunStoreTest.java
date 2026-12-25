package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Timestamp;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Both run stores keep runs newest first, number each log from 1 and keep the
 * markers of a pass since it last began and the scopes a run merged; SQLite keeps them across a reopen.
 */
class RunStoreTest {

    private static final EntityRef SPACE = EntityRef.newBuilder().setConnectorId("confluence")
            .setConnectionId("conn-1").setKind("space").setNativeId("S1").build();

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
        store.beginPass("run-a", "conn-1", 5);
        store.addMarker("run-a", marker("dropped", 5));
        store.beginPass("run-a", "conn-1", 7);
        store.addMarker("run-a", marker("first", 7));
        store.addMarker("run-a", marker("second", 5));
        store.beginPass("run-b-pass-1", "conn-2", 9);
        store.addMergedScopes("run-a", List.of(EntityRef.getDefaultInstance(), SPACE));
        store.addMergedScopes("run-a", List.of(SPACE));
        store.addSweepingScope("run-a", SPACE);
        store.addSweepingScope("run-a", SPACE);
        store.addSweepingScope("run-b", EntityRef.getDefaultInstance());
    }

    private static RunStore.Marker marker(String snapshotId, long beginPosition) {
        return new RunStore.Marker(ScopeCompleted.newBuilder().setSnapshotId(snapshotId).addEnumeratedKinds("page")
                .build(), beginPosition);
    }

    private static void check(RunStore store) {
        assertThat(store.all()).extracting(Run::getRunId).containsExactly("run-b", "run-a");
        assertThat(store.get("run-a").orElseThrow().getLastSequence()).isEqualTo(2);
        assertThat(store.get("run-a").orElseThrow().getFirstSequence()).isEqualTo(1);
        assertThat(store.get("run-b").orElseThrow().getLastSequence()).isZero();
        assertThat(store.get("run-b").orElseThrow().getFirstSequence()).isEqualTo(1);
        assertThat(store.get("run-c")).isEmpty();
        assertThat(store.after("run-a", 0, 10)).extracting(WatchRunResponse::getSequence).containsExactly(1L, 2L);
        assertThat(store.after("run-a", 1, 10)).extracting(WatchRunResponse::getSequence).containsExactly(2L);
        assertThat(store.after("run-a", 0, 1)).hasSize(1);
        assertThat(store.after("run-b", 0, 10)).isEmpty();
        assertThat(store.pass("run-a")).contains(new RunStore.Pass("run-a", "conn-1", 7,
                List.of(marker("first", 7), marker("second", 5))));
        assertThat(store.pass("run-b-pass-1")).contains(new RunStore.Pass("run-b-pass-1", "conn-2", 9, List.of()));
        assertThat(store.pass("run-b")).isEmpty();
        assertThat(store.mergedScopes("run-a")).containsExactlyInAnyOrder(EntityRef.getDefaultInstance(), SPACE);
        assertThat(store.mergedScopes("run-b")).isEmpty();
        assertThat(store.sweepingScopes("run-a")).containsExactly(SPACE);
        assertThat(store.sweepingScopes("run-b")).containsExactly(EntityRef.getDefaultInstance());
        assertThat(store.sweepingScopes("run-c")).isEmpty();
    }

    /** Prunes a log, which keeps its newest frame and its numbering. */
    private static void prune(RunStore store) {
        store.append("run-a", completed("run-a"));
        store.prune("run-a", 1);
        store.prune("run-b", 9);

        assertThat(store.after("run-a", 0, 10)).extracting(WatchRunResponse::getSequence).containsExactly(2L, 3L);
        assertThat(store.get("run-a").orElseThrow().getFirstSequence()).isEqualTo(2);
        assertThat(store.all()).extracting(Run::getFirstSequence).containsExactly(1L, 2L);

        store.prune("run-a", 9);

        assertThat(store.after("run-a", 0, 10)).extracting(WatchRunResponse::getSequence).containsExactly(3L);
        assertThat(store.append("run-a", completed("run-a")).getSequence()).isEqualTo(4);
    }

    /** Ends run-b, whose state and terminal frame are then both there. */
    private static void end(RunStore store) {
        assertThat(store.end(ended("run-b"), completed("run-b")).getSequence()).isEqualTo(1);

        assertThat(store.get("run-b").orElseThrow()).isEqualTo(ended("run-b").toBuilder().setFirstSequence(1)
                .setLastSequence(1).build());
        assertThat(store.after("run-b", 0, 10)).containsExactly(completed("run-b").toBuilder().setSequence(1)
                .build());
    }

    private static Run ended(String id) {
        return run(id, 20).toBuilder().setState(RunState.RUN_STATE_COMPLETED).build();
    }

    @Test
    void theMemoryStoreKeepsRunsAndLogs() throws Exception {
        try (RunStore store = RunStore.open("")) {
            fill(store);
            check(store);
            prune(store);
            end(store);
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
            prune(reopened);
            end(reopened);
        }
    }

    @Test
    void theSqliteStoreEndsARunWithItsTerminalFrameOrNotAtAll() throws Exception {
        String url = "jdbc:sqlite:" + dir.resolve("runs.db");
        try (RunStore store = RunStore.open(url); Connection db = DriverManager.getConnection(url);
                Statement statement = db.createStatement()) {
            store.put(run("run-b", 20));
            for (String write : List.of("INSERT ON run_frames", "UPDATE ON runs")) {
                statement.execute("CREATE TRIGGER refuse BEFORE " + write
                        + " BEGIN SELECT RAISE(ABORT, 'refused'); END");

                assertThatThrownBy(() -> store.end(ended("run-b"), completed("run-b")))
                        .hasStackTraceContaining("refused");

                assertThat(store.get("run-b").orElseThrow().getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
                assertThat(store.after("run-b", 0, 10)).isEmpty();
                statement.execute("DROP TRIGGER refuse");
            }
            end(store);
        }
        try (RunStore reopened = RunStore.open(url)) {
            assertThat(reopened.get("run-b").orElseThrow().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
            assertThat(reopened.after("run-b", 0, 10)).hasSize(1);
        }
    }
}
