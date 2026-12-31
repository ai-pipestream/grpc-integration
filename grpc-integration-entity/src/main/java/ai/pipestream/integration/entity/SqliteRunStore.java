package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.InvalidProtocolBufferException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** A {@link RunStore} in a SQLite database: a table each for the runs, their logs, their passes, the markers and the scopes merged. */
final class SqliteRunStore implements RunStore {

    /** Deletes, of the oldest frames of a run, those a condition added to it names. */
    private static final String OLDEST_FRAMES = """
            DELETE FROM run_frames WHERE run_id = ? AND seq IN
              (SELECT seq FROM run_frames WHERE run_id = ? ORDER BY seq LIMIT ?)""";

    private final Connection db;
    private final InstantSource clock;

    private SqliteRunStore(Connection db, InstantSource clock) {
        this.db = db;
        this.clock = clock;
    }

    /**
     * Opens the database and creates the tables it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @param clock dates the frames and the passes
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqliteRunStore open(String jdbcUrl, InstantSource clock) throws SQLException {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Connection db = DriverManager.getConnection(jdbcUrl);
        try {
            try (Statement statement = db.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                statement.execute("PRAGMA busy_timeout=5000");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS runs (
                          run_id TEXT PRIMARY KEY,
                          finished_at INTEGER,
                          payload BLOB NOT NULL
                        )
                        """);
                statement.execute("CREATE INDEX IF NOT EXISTS runs_finished ON runs (finished_at)");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS run_frames (
                          run_id TEXT NOT NULL,
                          seq INTEGER NOT NULL,
                          logged_at INTEGER NOT NULL,
                          payload BLOB NOT NULL,
                          PRIMARY KEY (run_id, seq)
                        )
                        """);
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS run_passes (
                          pass_run_id TEXT PRIMARY KEY,
                          run_id TEXT NOT NULL,
                          connection_id TEXT NOT NULL,
                          begin_position INTEGER NOT NULL,
                          began_at INTEGER NOT NULL
                        )
                        """);
                statement.execute("CREATE INDEX IF NOT EXISTS run_passes_began ON run_passes (run_id, began_at)");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS run_pass_markers (
                          pass_run_id TEXT NOT NULL,
                          seq INTEGER NOT NULL,
                          begin_position INTEGER NOT NULL,
                          payload BLOB NOT NULL,
                          PRIMARY KEY (pass_run_id, seq)
                        )
                        """);
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS run_merged_scopes (
                          run_id TEXT NOT NULL,
                          scope BLOB NOT NULL,
                          PRIMARY KEY (run_id, scope)
                        )
                        """);
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS run_sweeping_scopes (
                          run_id TEXT NOT NULL,
                          scope BLOB NOT NULL,
                          PRIMARY KEY (run_id, scope)
                        )
                        """);
            }
            return new SqliteRunStore(db, clock);
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    @Override
    public synchronized void put(Run run) {
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO runs (run_id, finished_at, payload) VALUES (?, ?, ?)
                ON CONFLICT (run_id) DO UPDATE SET finished_at = excluded.finished_at, payload = excluded.payload
                """)) {
            statement.setString(1, run.getRunId());
            if (run.hasFinishedAt()) {
                statement.setLong(2, Instant.ofEpochSecond(run.getFinishedAt().getSeconds(),
                        run.getFinishedAt().getNanos()).toEpochMilli());
            } else {
                statement.setNull(2, Types.INTEGER);
            }
            statement.setBytes(3, run.toBuilder().clearFirstSequence().clearLastSequence().build().toByteArray());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write a run", e);
        }
    }

    @Override
    public synchronized Optional<Run> get(String runId) {
        try (PreparedStatement statement = db.prepareStatement("SELECT payload FROM runs WHERE run_id = ?")) {
            statement.setString(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(withSequence(Run.parseFrom(result.getBytes(1))))
                        : Optional.empty();
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a run", e);
        }
    }

    @Override
    public synchronized List<Run> all() {
        List<Run> all = new ArrayList<>();
        try (Statement statement = db.createStatement();
                ResultSet result = statement.executeQuery("SELECT payload FROM runs")) {
            while (result.next()) {
                all.add(Run.parseFrom(result.getBytes(1)));
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read the runs", e);
        }
        List<Run> sequenced = new ArrayList<>();
        for (Run run : all) {
            sequenced.add(withSequence(run));
        }
        sequenced.sort(MemoryRunStore.NEWEST_FIRST);
        return sequenced;
    }

    private Run withSequence(Run run) {
        return run.toBuilder().setFirstSequence(Math.max(1, end("MIN", run.getRunId())))
                .setLastSequence(last(run.getRunId())).build();
    }

    private long last(String runId) {
        return end("MAX", runId);
    }

    /** The first (MIN) or last (MAX) sequence of a run's log; 0 when it holds no frame. */
    private long end(String of, String runId) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT COALESCE(" + of + "(seq), 0) FROM run_frames WHERE run_id = ?")) {
            statement.setString(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        } catch (SQLException e) {
            throw failed("read a run's log", e);
        }
    }

    @Override
    public synchronized WatchRunResponse append(String runId, WatchRunResponse frame) {
        WatchRunResponse logged = frame.toBuilder().setSequence(last(runId) + 1).build();
        try (PreparedStatement statement = db.prepareStatement(
                "INSERT INTO run_frames (run_id, seq, logged_at, payload) VALUES (?, ?, ?, ?)")) {
            statement.setString(1, runId);
            statement.setLong(2, logged.getSequence());
            statement.setLong(3, clock.millis());
            statement.setBytes(4, logged.toByteArray());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("append to a run's log", e);
        }
        return logged;
    }

    @Override
    public synchronized WatchRunResponse end(Run run, WatchRunResponse frame) {
        return transaction("end a run", () -> {
            put(run);
            return append(run.getRunId(), frame);
        });
    }

    /** Runs writes that are stored together or not at all. */
    private <T> T transaction(String what, Supplier<T> writes) {
        try (Statement transaction = db.createStatement()) {
            transaction.execute("BEGIN IMMEDIATE");
            try {
                T answer = writes.get();
                transaction.execute("COMMIT");
                return answer;
            } catch (SQLException | RuntimeException e) {
                try {
                    transaction.execute("ROLLBACK");
                } catch (SQLException ended) {
                    e.addSuppressed(ended);
                }
                throw e;
            }
        } catch (SQLException e) {
            throw failed(what, e);
        }
    }

    @Override
    public synchronized List<WatchRunResponse> after(String runId, long afterSequence, int limit) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT payload FROM run_frames WHERE run_id = ? AND seq > ? ORDER BY seq LIMIT ?")) {
            statement.setString(1, runId);
            statement.setLong(2, afterSequence);
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<WatchRunResponse> frames = new ArrayList<>();
                while (result.next()) {
                    frames.add(WatchRunResponse.parseFrom(result.getBytes(1)));
                }
                return frames;
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a run's log", e);
        }
    }

    @Override
    public synchronized void prune(String runId, long throughSequence) {
        try (PreparedStatement statement = db.prepareStatement(
                "DELETE FROM run_frames WHERE run_id = ? AND seq <= ?")) {
            statement.setString(1, runId);
            statement.setLong(2, Math.min(throughSequence, last(runId) - 1));
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("prune a run's log", e);
        }
    }

    @Override
    public synchronized boolean removeBefore(Instant before, int most) {
        long cutoff = before.toEpochMilli();
        return transaction("remove what is past its time", () -> {
            List<String> ended = ids("SELECT run_id FROM runs WHERE finished_at < ? LIMIT 1", cutoff);
            if (!ended.isEmpty()) {
                removeEnded(ended.getFirst(), most);
                return true;
            }
            for (String runId : ids("SELECT run_id FROM runs WHERE finished_at IS NULL")) {
                if (delete(OLDEST_FRAMES + " AND logged_at < ? AND seq < ?", runId, runId, most, cutoff,
                        last(runId)) == most || removePasses("""
                        SELECT pass_run_id FROM run_passes WHERE run_id = ? AND began_at <
                          (SELECT MAX(began_at) FROM run_passes WHERE run_id = ? AND began_at < ?) LIMIT ?
                        """, runId, runId, cutoff, most) == most) {
                    return true;
                }
            }
            return false;
        });
    }

    /** Removes the oldest frames or some passes of an ended run, or the run with the rest when few are left. */
    private void removeEnded(String runId, int most) {
        if (delete(OLDEST_FRAMES, runId, runId, most) == most
                || removePasses("SELECT pass_run_id FROM run_passes WHERE run_id = ? LIMIT ?", runId, most) == most) {
            return;
        }
        delete("DELETE FROM run_merged_scopes WHERE run_id = ?", runId);
        delete("DELETE FROM run_sweeping_scopes WHERE run_id = ?", runId);
        delete("DELETE FROM runs WHERE run_id = ?", runId);
    }

    /** Removes the passes a query names, with their markers. */
    private int removePasses(String passes, Object... values) {
        List<String> removed = ids(passes, values);
        for (String passRunId : removed) {
            delete("DELETE FROM run_pass_markers WHERE pass_run_id = ?", passRunId);
            delete("DELETE FROM run_passes WHERE pass_run_id = ?", passRunId);
        }
        return removed.size();
    }

    private int delete(String sql, Object... values) {
        try (PreparedStatement statement = db.prepareStatement(sql)) {
            bind(statement, values);
            return statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("remove what is past its time", e);
        }
    }

    private List<String> ids(String sql, Object... values) {
        try (PreparedStatement statement = db.prepareStatement(sql)) {
            bind(statement, values);
            List<String> ids = new ArrayList<>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    ids.add(result.getString(1));
                }
            }
            return ids;
        } catch (SQLException e) {
            throw failed("read what is past its time", e);
        }
    }

    private static void bind(PreparedStatement statement, Object... values) throws SQLException {
        for (int i = 0; i < values.length; i++) {
            statement.setObject(i + 1, values[i]);
        }
    }

    /** Drops the markers kept under the id before the new position is stored, so no marker is ever read with it. */
    @Override
    public synchronized void beginPass(String passRunId, String runId, String connectionId, long beginPosition) {
        try (PreparedStatement markers = db.prepareStatement("DELETE FROM run_pass_markers WHERE pass_run_id = ?");
                PreparedStatement pass = db.prepareStatement("""
                        INSERT INTO run_passes (pass_run_id, run_id, connection_id, begin_position, began_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT (pass_run_id) DO UPDATE SET run_id = excluded.run_id,
                          connection_id = excluded.connection_id, begin_position = excluded.begin_position,
                          began_at = excluded.began_at
                        """)) {
            markers.setString(1, passRunId);
            markers.executeUpdate();
            pass.setString(1, passRunId);
            pass.setString(2, runId);
            pass.setString(3, connectionId);
            pass.setLong(4, beginPosition);
            pass.setLong(5, clock.millis());
            pass.executeUpdate();
        } catch (SQLException e) {
            throw failed("begin a pass", e);
        }
    }

    @Override
    public synchronized void addMarker(String passRunId, Marker marker) {
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO run_pass_markers (pass_run_id, seq, begin_position, payload)
                SELECT ?, COALESCE(MAX(seq), 0) + 1, ?, ? FROM run_pass_markers WHERE pass_run_id = ?
                """)) {
            statement.setString(1, passRunId);
            statement.setLong(2, marker.beginPosition());
            statement.setBytes(3, marker.completed().toByteArray());
            statement.setString(4, passRunId);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("keep a marker of a pass", e);
        }
    }

    @Override
    public synchronized void addMergedScopes(String runId, Collection<EntityRef> scopes) {
        addScopes("run_merged_scopes", runId, scopes);
    }

    @Override
    public synchronized Set<EntityRef> mergedScopes(String runId) {
        return scopes("run_merged_scopes", runId);
    }

    @Override
    public synchronized void addSweepingScope(String runId, EntityRef scope) {
        addScopes("run_sweeping_scopes", runId, List.of(scope));
    }

    @Override
    public synchronized Set<EntityRef> sweepingScopes(String runId) {
        return scopes("run_sweeping_scopes", runId);
    }

    private void addScopes(String table, String runId, Collection<EntityRef> scopes) {
        try (PreparedStatement statement = db.prepareStatement(
                "INSERT OR IGNORE INTO " + table + " (run_id, scope) VALUES (?, ?)")) {
            for (EntityRef scope : scopes) {
                statement.setString(1, runId);
                statement.setBytes(2, scope.toByteArray());
                statement.executeUpdate();
            }
        } catch (SQLException e) {
            throw failed("keep the scopes of a run", e);
        }
    }

    private Set<EntityRef> scopes(String table, String runId) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT scope FROM " + table + " WHERE run_id = ?")) {
            statement.setString(1, runId);
            Set<EntityRef> scopes = new HashSet<>();
            try (ResultSet kept = statement.executeQuery()) {
                while (kept.next()) {
                    scopes.add(EntityRef.parseFrom(kept.getBytes(1)));
                }
            }
            return scopes;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read the scopes of a run", e);
        }
    }

    @Override
    public synchronized Optional<Pass> pass(String passRunId) {
        try (PreparedStatement pass = db.prepareStatement(
                "SELECT connection_id, begin_position FROM run_passes WHERE pass_run_id = ?");
                PreparedStatement markers = db.prepareStatement(
                        "SELECT begin_position, payload FROM run_pass_markers WHERE pass_run_id = ? ORDER BY seq")) {
            pass.setString(1, passRunId);
            markers.setString(1, passRunId);
            try (ResultSet begun = pass.executeQuery(); ResultSet sent = markers.executeQuery()) {
                if (!begun.next()) {
                    return Optional.empty();
                }
                List<Marker> kept = new ArrayList<>();
                while (sent.next()) {
                    kept.add(new Marker(ScopeCompleted.parseFrom(sent.getBytes(2)), sent.getLong(1)));
                }
                return Optional.of(new Pass(passRunId, begun.getString(1), begun.getLong(2), kept));
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a pass", e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close", e);
        }
    }

    private static IllegalStateException failed(String what, Exception cause) {
        return new IllegalStateException("the run store could not " + what, cause);
    }
}
