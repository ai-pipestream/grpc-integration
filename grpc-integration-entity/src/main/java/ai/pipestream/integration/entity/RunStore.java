package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/**
 * Where runs and their event logs are kept: in memory, or in SQLite so that a
 * run and its log outlive the process.
 */
public interface RunStore extends AutoCloseable {

    /**
     * Opens a store.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}, or empty for a store in memory
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static RunStore open(String jdbcUrl) throws SQLException {
        return jdbcUrl.isEmpty() ? new MemoryRunStore() : SqliteRunStore.open(jdbcUrl);
    }

    /**
     * Stores a run, replacing the one of the same id.
     *
     * @param run the run; its last_sequence is not stored
     */
    void put(Run run);

    /**
     * Reads a run.
     *
     * @param runId the run
     * @return the run with last_sequence set from its log, or empty
     */
    Optional<Run> get(String runId);

    /**
     * Reads every run.
     *
     * @return the runs, newest first, last_sequence set from their logs
     */
    List<Run> all();

    /**
     * Appends a frame to a run's log.
     *
     * @param runId the run
     * @param frame the frame; its sequence is ignored
     * @return the frame with the sequence it was given, one more than the last
     */
    WatchRunResponse append(String runId, WatchRunResponse frame);

    /**
     * Reads a run's log.
     *
     * @param runId the run
     * @param afterSequence the frames with a larger sequence are read
     * @param limit the most frames to read
     * @return the frames in sequence order
     */
    List<WatchRunResponse> after(String runId, long afterSequence, int limit);

    @Override
    void close();
}
