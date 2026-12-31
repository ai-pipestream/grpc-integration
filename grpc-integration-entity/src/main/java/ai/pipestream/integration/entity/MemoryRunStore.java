package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.time.InstantSource;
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

    /** A frame and when it was logged. */
    private record Logged(WatchRunResponse frame, Instant at) {
    }

    /** A pass, the run it is of and when it began. */
    private record Begun(Pass pass, String runId, Instant at) {
    }

    private final InstantSource clock;
    private final Map<String, Run> runs = new HashMap<>();
    private final Map<String, TreeMap<Long, Logged>> logs = new HashMap<>();
    private final Map<String, Begun> passes = new HashMap<>();
    private final Map<String, Set<EntityRef>> merged = new HashMap<>();
    private final Map<String, Set<EntityRef>> sweeping = new HashMap<>();

    /**
     * Creates an empty store.
     *
     * @param clock dates the frames and the passes
     */
    MemoryRunStore(InstantSource clock) {
        this.clock = clock;
    }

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
        TreeMap<Long, Logged> log = logs.get(run.getRunId());
        return run.toBuilder().setFirstSequence(log == null ? 1 : log.firstKey())
                .setLastSequence(log == null ? 0 : log.lastKey()).build();
    }

    @Override
    public synchronized WatchRunResponse append(String runId, WatchRunResponse frame) {
        TreeMap<Long, Logged> log = logs.computeIfAbsent(runId, id -> new TreeMap<>());
        WatchRunResponse logged = frame.toBuilder().setSequence(log.isEmpty() ? 1 : log.lastKey() + 1).build();
        log.put(logged.getSequence(), new Logged(logged, clock.instant()));
        return logged;
    }

    @Override
    public synchronized WatchRunResponse end(Run run, WatchRunResponse frame) {
        put(run);
        return append(run.getRunId(), frame);
    }

    @Override
    public synchronized List<WatchRunResponse> after(String runId, long afterSequence, int limit) {
        TreeMap<Long, Logged> log = logs.get(runId);
        return log == null ? List.of()
                : log.tailMap(afterSequence, false).values().stream().limit(limit).map(Logged::frame).toList();
    }

    @Override
    public synchronized void prune(String runId, long throughSequence) {
        TreeMap<Long, Logged> log = logs.get(runId);
        if (log != null) {
            log.headMap(Math.min(throughSequence, log.lastKey() - 1), true).clear();
        }
    }

    /** Removes everything at once, whatever {@code most} says. */
    @Override
    public synchronized boolean removeBefore(Instant before, int most) {
        for (Run run : List.copyOf(runs.values())) {
            String runId = run.getRunId();
            if (run.hasFinishedAt()) {
                if (instant(run.getFinishedAt()).isBefore(before)) {
                    runs.remove(runId);
                    logs.remove(runId);
                    merged.remove(runId);
                    sweeping.remove(runId);
                    passes.values().removeIf(pass -> pass.runId().equals(runId));
                }
                continue;
            }
            TreeMap<Long, Logged> log = logs.get(runId);
            while (log != null && log.size() > 1 && log.firstEntry().getValue().at().isBefore(before)) {
                log.pollFirstEntry();
            }
            passes.values().stream().filter(pass -> pass.runId().equals(runId) && pass.at().isBefore(before))
                    .map(Begun::at).max(Comparator.naturalOrder())
                    .ifPresent(last -> passes.values()
                            .removeIf(pass -> pass.runId().equals(runId) && pass.at().isBefore(last)));
        }
        return false;
    }

    private static Instant instant(Timestamp time) {
        return Instant.ofEpochSecond(time.getSeconds(), time.getNanos());
    }

    @Override
    public synchronized void beginPass(String passRunId, String runId, String connectionId, long beginPosition) {
        passes.put(passRunId, new Begun(new Pass(passRunId, connectionId, beginPosition, new ArrayList<>()), runId,
                clock.instant()));
    }

    @Override
    public synchronized void addMarker(String passRunId, Marker marker) {
        passes.get(passRunId).pass().markers().add(marker);
    }

    @Override
    public synchronized Optional<Pass> pass(String passRunId) {
        return Optional.ofNullable(passes.get(passRunId)).map(Begun::pass).map(kept -> new Pass(kept.passRunId(),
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
