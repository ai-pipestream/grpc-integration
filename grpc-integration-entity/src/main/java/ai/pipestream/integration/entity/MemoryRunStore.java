package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** A {@link RunStore} in memory; nothing outlives the process. */
final class MemoryRunStore implements RunStore {

    /** Newest first: by started_at, then by run id. */
    static final Comparator<Run> NEWEST_FIRST = Comparator
            .comparingLong((Run run) -> run.getStartedAt().getSeconds())
            .thenComparingInt(run -> run.getStartedAt().getNanos())
            .thenComparing(Run::getRunId).reversed();

    private final Map<String, Run> runs = new HashMap<>();
    private final Map<String, TreeMap<Long, WatchRunResponse>> logs = new HashMap<>();
    private final Map<String, Pass> passes = new HashMap<>();
    private final Map<String, Set<EntityRef>> merged = new HashMap<>();
    private final Map<String, Set<EntityRef>> sweeping = new HashMap<>();

    @Override
    public synchronized void put(Run run) {
        runs.put(run.getRunId(), run.toBuilder().clearFirstSequence().clearLastSequence().build());
    }

    @Override
    public synchronized Optional<Run> get(String runId) {
        return Optional.ofNullable(runs.get(runId)).map(this::withSequence);
    }

    @Override
    public synchronized List<Run> all() {
        List<Run> all = new ArrayList<>();
        for (Run run : runs.values()) {
            all.add(withSequence(run));
        }
        all.sort(NEWEST_FIRST);
        return all;
    }

    private Run withSequence(Run run) {
        TreeMap<Long, WatchRunResponse> log = logs.get(run.getRunId());
        return run.toBuilder().setFirstSequence(log == null ? 1 : log.firstKey())
                .setLastSequence(log == null ? 0 : log.lastKey()).build();
    }

    @Override
    public synchronized WatchRunResponse append(String runId, WatchRunResponse frame) {
        TreeMap<Long, WatchRunResponse> log = logs.computeIfAbsent(runId, id -> new TreeMap<>());
        WatchRunResponse logged = frame.toBuilder().setSequence(log.isEmpty() ? 1 : log.lastKey() + 1).build();
        log.put(logged.getSequence(), logged);
        return logged;
    }

    @Override
    public synchronized WatchRunResponse end(Run run, WatchRunResponse frame) {
        put(run);
        return append(run.getRunId(), frame);
    }

    @Override
    public synchronized List<WatchRunResponse> after(String runId, long afterSequence, int limit) {
        TreeMap<Long, WatchRunResponse> log = logs.get(runId);
        return log == null ? List.of() : log.tailMap(afterSequence, false).values().stream().limit(limit).toList();
    }

    @Override
    public synchronized void prune(String runId, long throughSequence) {
        TreeMap<Long, WatchRunResponse> log = logs.get(runId);
        if (log != null) {
            log.headMap(Math.min(throughSequence, log.lastKey() - 1), true).clear();
        }
    }

    @Override
    public synchronized void beginPass(String passRunId, String connectionId, long beginPosition) {
        passes.put(passRunId, new Pass(passRunId, connectionId, beginPosition, new ArrayList<>()));
    }

    @Override
    public synchronized void addMarker(String passRunId, Marker marker) {
        passes.get(passRunId).markers().add(marker);
    }

    @Override
    public synchronized Optional<Pass> pass(String passRunId) {
        return Optional.ofNullable(passes.get(passRunId)).map(kept -> new Pass(kept.passRunId(),
                kept.connectionId(), kept.beginPosition(), List.copyOf(kept.markers())));
    }

    @Override
    public synchronized void addMergedScopes(String runId, Collection<EntityRef> scopes) {
        merged.computeIfAbsent(runId, id -> new HashSet<>()).addAll(scopes);
    }

    @Override
    public synchronized Set<EntityRef> mergedScopes(String runId) {
        return Set.copyOf(merged.getOrDefault(runId, Set.of()));
    }

    @Override
    public synchronized void addSweepingScope(String runId, EntityRef scope) {
        sweeping.computeIfAbsent(runId, id -> new HashSet<>()).add(scope);
    }

    @Override
    public synchronized Set<EntityRef> sweepingScopes(String runId) {
        return Set.copyOf(sweeping.getOrDefault(runId, Set.of()));
    }

    @Override
    public void close() {
    }
}
