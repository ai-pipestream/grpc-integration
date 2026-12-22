package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A {@link RunStore} in memory; nothing outlives the process. */
final class MemoryRunStore implements RunStore {

    /** Newest first: by started_at, then by run id. */
    static final Comparator<Run> NEWEST_FIRST = Comparator
            .comparingLong((Run run) -> run.getStartedAt().getSeconds())
            .thenComparingInt(run -> run.getStartedAt().getNanos())
            .thenComparing(Run::getRunId).reversed();

    private final Map<String, Run> runs = new HashMap<>();
    private final Map<String, List<WatchRunResponse>> logs = new HashMap<>();
    private final Map<String, Pass> passes = new HashMap<>();

    @Override
    public synchronized void put(Run run) {
        runs.put(run.getRunId(), run.toBuilder().clearLastSequence().build());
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
        return run.toBuilder().setLastSequence(logs.getOrDefault(run.getRunId(), List.of()).size()).build();
    }

    @Override
    public synchronized WatchRunResponse append(String runId, WatchRunResponse frame) {
        List<WatchRunResponse> log = logs.computeIfAbsent(runId, id -> new ArrayList<>());
        WatchRunResponse logged = frame.toBuilder().setSequence(log.size() + 1L).build();
        log.add(logged);
        return logged;
    }

    @Override
    public synchronized List<WatchRunResponse> after(String runId, long afterSequence, int limit) {
        List<WatchRunResponse> log = logs.getOrDefault(runId, List.of());
        int from = (int) Math.min(Math.max(afterSequence, 0), log.size());
        return List.copyOf(log.subList(from, Math.min(log.size(), from + limit)));
    }

    @Override
    public synchronized void beginPass(String passRunId, String connectionId, long beginPosition) {
        passes.put(passRunId, new Pass(passRunId, connectionId, beginPosition, new ArrayList<>()));
    }

    @Override
    public synchronized void addMarker(String passRunId, ScopeCompleted marker) {
        passes.get(passRunId).markers().add(marker);
    }

    @Override
    public synchronized Optional<Pass> pass(String passRunId) {
        return Optional.ofNullable(passes.get(passRunId)).map(kept -> new Pass(kept.passRunId(),
                kept.connectionId(), kept.beginPosition(), List.copyOf(kept.markers())));
    }

    @Override
    public void close() {
    }
}
