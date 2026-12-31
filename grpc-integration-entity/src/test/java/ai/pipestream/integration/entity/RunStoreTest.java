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
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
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
        store.beginPass("run-a", "run-a", "conn-1", 5);
        store.addMarker("run-a", marker("dropped", 5));
        store.beginPass("run-a", "run-a", "conn-1", 7);
        store.addMarker("run-a", marker("first", 7));
        store.addMarker("run-a", marker("second", 5));
        store.beginPass("run-b-pass-1", "run-b", "conn-2", 9);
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

    /**
     * Removes what is older than day 10 of a run that ended on day 2, one
     * that ended on day 11 and one that goes on since day 1.
     */
    private static void removeOld(RunStore store, AtomicReference<Instant> now) {
        for (int day = 1; day <= 12; day++) {
            now.set(day(day));
            store.put(run("watch", 1));
            store.append("watch", completed("watch"));
            store.beginPass("watch-pass-" + day, "watch", "conn-1", day);
            store.addMarker("watch-pass-" + day, marker("day " + day, day));
        }
        store.addMergedScopes("watch", List.of(SPACE));
        now.set(day(1));
        for (String id : List.of("old", "recent")) {
            for (int frame = 0; frame < 5; frame++) {
                store.append(id, completed(id));
            }
            store.beginPass(id, id, "conn-1", 1);
            store.addMarker(id, marker("kept", 1));
            store.addMergedScopes(id, List.of(SPACE));
            store.addSweepingScope(id, SPACE);
        }
        store.put(ended("old", day(2)));
        store.put(ended("recent", day(11)));
        store.put(run("quiet", 1));
        store.append("quiet", completed("quiet"));
        store.append("quiet", completed("quiet"));

        int calls = 1;
        while (store.removeBefore(day(10), 3)) {
            assertThat(calls++).as("calls").isLessThan(100);
        }

        assertThat(store.all()).extracting(Run::getRunId).containsExactlyInAnyOrder("watch", "recent", "quiet");
        assertThat(store.get("old")).isEmpty();
        assertThat(store.after("old", 0, 10)).isEmpty();
        assertThat(store.pass("old")).isEmpty();
        assertThat(store.mergedScopes("old")).isEmpty();
        assertThat(store.sweepingScopes("old")).isEmpty();
        assertThat(store.after("recent", 0, 10)).hasSize(5);
        assertThat(store.pass("recent").orElseThrow().markers()).containsExactly(marker("kept", 1));
        assertThat(store.after("quiet", 0, 10)).extracting(WatchRunResponse::getSequence).containsExactly(2L);
        assertThat(store.after("watch", 0, 20)).extracting(WatchRunResponse::getSequence)
                .containsExactly(10L, 11L, 12L);
        assertThat(store.get("watch").orElseThrow().getFirstSequence()).isEqualTo(10);
        assertThat(store.mergedScopes("watch")).containsExactly(SPACE);
        // pass 9 was going on until pass 10 began on day 10, so it did not end before that day
        assertThat(store.pass("watch-pass-8")).isEmpty();
        for (int day = 9; day <= 12; day++) {
            assertThat(store.pass("watch-pass-" + day).orElseThrow().markers())
                    .containsExactly(marker("day " + day, day));
        }

        while (store.removeBefore(day(100), 3)) {
            assertThat(calls++).as("calls").isLessThan(100);
        }

        assertThat(store.all()).extracting(Run::getRunId).containsExactlyInAnyOrder("watch", "quiet");
        assertThat(store.after("watch", 0, 20)).extracting(WatchRunResponse::getSequence).containsExactly(12L);
        assertThat(store.append("watch", completed("watch")).getSequence()).isEqualTo(13);
        assertThat(store.pass("watch-pass-11")).isEmpty();
        assertThat(store.pass("watch-pass-12")).isPresent();
    }

    private static Instant day(int day) {
        return Instant.EPOCH.plus(Duration.ofDays(day));
    }

    private static Run ended(String id, Instant at) {
        return ended(id).toBuilder().setFinishedAt(Timestamp.newBuilder().setSeconds(at.getEpochSecond())).build();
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
    void bothStoresRemoveWhatIsOlderThanATime() throws Exception {
        AtomicReference<Instant> now = new AtomicReference<>();
        InstantSource clock = now::get;
        String url = "jdbc:sqlite:" + dir.resolve("runs.db");
        try (RunStore memory = new MemoryRunStore(clock); RunStore sqlite = SqliteRunStore.open(url, clock)) {
            removeOld(memory, now);
            removeOld(sqlite, now);
        }
        try (Connection db = DriverManager.getConnection(url); Statement statement = db.createStatement()) {
            for (String table : List.of("runs", "run_frames", "run_passes", "run_pass_markers", "run_merged_scopes",
                    "run_sweeping_scopes")) {
                String id = table.equals("run_pass_markers") ? "pass_run_id" : "run_id";
                assertThat(statement.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE " + id
                        + " IN ('old', 'recent')").getInt(1)).as(table).isZero();
            }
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
