package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.sql.SQLException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Where runs, their event logs and what each pass listed in full are kept: in
 * memory, or in SQLite so that they outlive the process. Frames and passes are
 * dated when they are stored, a run by its finished_at.
 */
public interface RunStore extends AutoCloseable {

    /**
     * What is kept of one pass, so its scopes can be reconciled later.
     *
     * @param passRunId the id the pass's rows are recorded under: the run id
     *     of an Extract run, PassRecorded.pass_run_id of a watch run's pass
     * @param connectionId the connection the pass read
     * @param beginPosition BeginPassResponse.position of the pass
     * @param markers the scope markers the pass sent so far, in order
     */
    record Pass(String passRunId, String connectionId, long beginPosition, List<Marker> markers) {
    }

    /**
     * A scope marker of a pass.
     *
     * @param completed the marker as the connector sent it
     * @param beginPosition BeginPassResponse.position of the pass the
     *     scope's sweep began in
     */
    record Marker(ScopeCompleted completed, long beginPosition) {
    }

    /**
     * Opens a store.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}, or empty for a store in memory
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static RunStore open(String jdbcUrl) throws SQLException {
        return jdbcUrl.isEmpty() ? new MemoryRunStore(InstantSource.system())
                : SqliteRunStore.open(jdbcUrl, InstantSource.system());
    }

    /**
     * Stores a run, replacing the one of the same id.
     *
     * @param run the run; its first_sequence and last_sequence are not stored.
     *     It has ended when it has a finished_at
     */
    void put(Run run);

    /**
     * Reads a run.
     *
     * @param runId the run
     * @return the run with first_sequence and last_sequence set from its log, or empty
     */
    Optional<Run> get(String runId);

    /**
     * Reads every run.
     *
     * @return the runs, newest first, first_sequence and last_sequence set from their logs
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
     * Ends a run: stores it as {@link #put} does and appends its terminal
     * frame as {@link #append} does, both or neither.
     *
     * @param run the run in its terminal state
     * @param frame the terminal frame; its sequence is ignored
     * @return the frame with the sequence it was given
     */
    WatchRunResponse end(Run run, WatchRunResponse frame);

    /**
     * Reads a run's log.
     *
     * @param runId the run
     * @param afterSequence the frames with a larger sequence are read
     * @param limit the most frames to read
     * @return the frames in sequence order
     */
    List<WatchRunResponse> after(String runId, long afterSequence, int limit);

    /**
     * Removes the oldest frames of a run's log. The newest frame stays, whatever is asked.
     *
     * @param runId the run
     * @param throughSequence the frames with this sequence or a smaller one are removed
     */
    void prune(String runId, long throughSequence);

    /**
     * Removes some of what is older than a time: the runs that ended before
     * it, with all that is kept of them, and of the runs that have not ended
     * the frames logged before it, but never a log's newest frame, and the
     * passes that were followed by another pass before it.
     *
     * @param before what is older than this is removed
     * @param most about how many frames, or passes, one call removes, from 1;
     *     other calls to the store wait no longer than that takes
     * @return true when the call removed something and more may be left
     */
    boolean removeBefore(Instant before, int most);

    /**
     * Keeps where a pass began, with no markers, in place of what was kept
     * under its id.
     *
     * @param passRunId the pass
     * @param runId the run it is a pass of
     * @param connectionId the connection it reads
     * @param beginPosition BeginPassResponse.position
     */
    void beginPass(String passRunId, String runId, String connectionId, long beginPosition);

    /**
     * Adds a scope marker to a pass.
     *
     * @param passRunId the pass, begun before
     * @param marker the marker, with the position its sweep began at
     */
    void addMarker(String passRunId, Marker marker);

    /**
     * Reads what is kept of a pass.
     *
     * @param passRunId the pass
     * @return the pass, or empty when none began under that id or it was removed
     */
    Optional<Pass> pass(String passRunId);

    /**
     * Adds scopes whose checkpoint entries a run changed to those kept for it.
     *
     * @param runId the run
     * @param scopes the scopes; the default instance stands for the connection-wide entry
     */
    void addMergedScopes(String runId, Collection<EntityRef> scopes);

    /**
     * Reads the scopes whose checkpoint entries a run changed.
     *
     * @param runId the run
     * @return the scopes kept for it
     */
    Set<EntityRef> mergedScopes(String runId);

    /**
     * Adds a scope whose sweep progress a run stored to those kept for it.
     *
     * @param runId the run
     * @param scope the scope; the default instance stands for the connection-level sweep
     */
    void addSweepingScope(String runId, EntityRef scope);

    /**
     * Reads the scopes whose sweep progress a run stored.
     *
     * @param runId the run
     * @return the scopes kept for it
     */
    Set<EntityRef> sweepingScopes(String runId);

    @Override
    void close();
}
