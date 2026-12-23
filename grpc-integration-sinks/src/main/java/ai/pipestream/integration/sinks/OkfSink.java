package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.okf.KnowledgeBundle;
import ai.pipestream.okf.KnowledgeBundle.Archive;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.okf.v1.OkfContent;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputStore;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Writes one OKF bundle per connection from the latest entry of each
 * delivered entity, mapped by the {@link OkfRules} of its connector. For
 * kinds whose rules read content, the entity's bytes are read before it is
 * mapped.
 *
 * <p>A delivery is acked once its entry is kept in the {@link OkfState}; an
 * entry the bundle could not hold, or whose path another entity has, is
 * refused with INVALID_ARGUMENT and nothing is kept of it. The bundle is
 * written from the state when the {@link BundleSchedule} says so: first its
 * tree, then the archives its binding names, or those once the binding's
 * interval since their last write has ended. An archive the binding does not
 * name is deleted. What the state holds unwritten when the sink starts is
 * written then, its archives still held to their interval. The receipt is
 * where the bundle is written.
 */
final class OkfSink implements DeliverySink {

    /** The sink id. */
    static final String SINK_ID = "okf";

    private static final Duration STOP_WAIT = Duration.ofSeconds(10);
    private static final System.Logger LOG = System.getLogger(OkfSink.class.getName());

    /** What deliveries of a binding need: how it is configured and the store its paths must fit. */
    private record Bound(OkfBinding binding, BundleSchedule.Timing timing, OutputTarget target)
            implements AutoCloseable {

        static Bound open(OkfBinding binding) throws SinkFailure {
            BundleSchedule.Timing timing = binding.timing();
            return new Bound(binding, timing, binding.open());
        }

        @Override
        public void close() {
            target.close();
        }
    }

    private final OkfState state;
    private final Map<String, OkfRules> rules;
    private final EntityContent content;
    private final Clock clock;
    private final Executor writers;
    /** What is stopped before the state is closed, in order. */
    private final List<ExecutorService> owned;
    private final BindingCache<Bound> bindings = new BindingCache<>(
            (settings, secrets) -> Bound.open(OkfBinding.of(settings, secrets)));
    private final BundleSchedule schedule = new BundleSchedule();
    private final ExecutorService deliveries = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * Creates a sink that writes due bundles every second.
     *
     * @param state what the sink has accepted; closed with the sink
     * @param rules the rules, one per connector
     * @param content reads the bytes of entities whose rules read content; closed with the sink
     * @param writers how many bundles are written at once
     * @return the sink
     * @throws IOException when the state cannot be read
     */
    static OkfSink start(OkfState state, List<OkfRules> rules, EntityContent content, int writers)
            throws IOException {
        ExecutorService pool = Executors.newFixedThreadPool(writers,
                Thread.ofPlatform().name("okf-writer-", 0).daemon().factory());
        ScheduledExecutorService ticks = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("okf-schedule").daemon().factory());
        OkfSink sink = new OkfSink(state, rules, content, Clock.systemUTC(), pool, List.of(ticks, pool));
        ticks.scheduleWithFixedDelay(() -> {
            try {
                sink.writeDue();
            } catch (RuntimeException | Error e) {
                LOG.log(System.Logger.Level.ERROR, "handing out the OKF bundles that are due failed", e);
            }
        }, 1, 1, TimeUnit.SECONDS);
        return sink;
    }

    /**
     * Creates a sink that writes bundles only when {@link #writeDue()} is called.
     *
     * @param state what the sink has accepted; closed with the sink
     * @param rules the rules, one per connector
     * @param content reads the bytes of entities whose rules read content; closed with the sink
     * @param clock the time deliveries and bundles are judged by
     * @param writers runs the writes
     * @throws IOException when the state cannot be read
     */
    OkfSink(OkfState state, List<OkfRules> rules, EntityContent content, Clock clock, Executor writers)
            throws IOException {
        this(state, rules, content, clock, writers, List.of());
    }

    private OkfSink(OkfState state, List<OkfRules> rules, EntityContent content, Clock clock, Executor writers,
            List<ExecutorService> owned) throws IOException {
        this.state = state;
        this.content = content;
        this.clock = clock;
        this.writers = writers;
        this.owned = owned;
        Map<String, OkfRules> byConnector = new HashMap<>();
        for (OkfRules connector : rules) {
            if (byConnector.putIfAbsent(connector.connectorId(), connector) != null) {
                throw new IllegalStateException("two OKF mappings for connector " + connector.connectorId());
            }
        }
        this.rules = Map.copyOf(byConnector);
        for (Map.Entry<OkfBundleId, OkfBinding> unwritten : state.unwritten().entrySet()) {
            OkfBinding binding = unwritten.getValue();
            try {
                schedule.found(unwritten.getKey(), binding, binding.timing(), clock.instant());
            } catch (SinkFailure e) {
                throw new IllegalStateException("the settings kept for " + unwritten.getKey() + " cannot be used: "
                        + e.getMessage(), e);
            }
        }
    }

    @Override
    public SinkDescriptor descriptor() {
        return SinkDescriptors.of(SINK_ID, "OKF bundle", OkfSinkSettings.getDescriptor(),
                OkfSinkSecrets.getDescriptor());
    }

    @Override
    public CompletableFuture<DeliveryAck> deliver(DeliverRequest request) {
        CompletableFuture<DeliveryAck> ack = new CompletableFuture<>();
        deliveries.execute(() -> {
            try {
                ack.complete(accept(request));
            } catch (SinkFailure | RuntimeException | Error failure) {
                ack.completeExceptionally(failure);
            }
        });
        return ack;
    }

    private DeliveryAck accept(DeliverRequest request) throws SinkFailure {
        if (!request.hasChange() || !request.getChange().getEntity().hasRef()) {
            throw SinkFailure.invalid("the delivery carries no entity");
        }
        EntityRef ref = request.getChange().getEntity().getRef();
        OkfRules connector = rules.get(ref.getConnectorId());
        if (connector == null) {
            throw new SinkFailure(Status.FAILED_PRECONDITION.withDescription("this OKF sink has no mapping for "
                    + "connector " + ref.getConnectorId() + "; it maps " + rules.keySet()));
        }
        Bound bound = bindings.get(request.getBindingId(), request.getSettings(), request.getSecrets());
        OkfBundleId bundle = OkfBundleId.of(request.getBindingId(), ref);
        try {
            if (keep(connector, bound, bundle, request.getChange())) {
                schedule.changed(bundle, bound.binding(), bound.timing(), clock.instant());
            }
        } catch (IOException e) {
            throw new SinkFailure(Status.UNAVAILABLE.withDescription(e.getMessage()).withCause(e));
        }
        return DeliveryAck.newBuilder().setReceipt(place(bound.target(), bundle)).build();
    }

    /**
     * Keeps the entry of a changed entity. A delete deprecates the entry kept
     * before, or the entry of its payload when none is; without either there
     * is nothing to keep.
     */
    private boolean keep(OkfRules connector, Bound bound, OkfBundleId bundle, Change change)
            throws SinkFailure, IOException {
        Entity entity = change.getEntity();
        boolean deleted = change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE;
        if (deleted && state.delete(bundle, bound.binding(), entity.getRef())) {
            return true;
        }
        if (!entity.hasPayload()) {
            return false;
        }
        try (OkfStateContent bytes = state.content(); OkfStateContent body = state.content()) {
            boolean read = !deleted && connector.readsContent(entity.getRef().getKind())
                    && content.read(entity, bytes);
            Optional<OkfEntry> mapped = map(connector, entity, read ? bytes.measured()
                    : OkfContent.getDefaultInstance());
            if (mapped.isEmpty()) {
                return false;
            }
            OkfEntry entry = deleted ? OkfState.deprecated(mapped.get()) : mapped.get();
            require(entity.getRef(), entry, bound.target().store(), place(bound.target(), bundle));
            OkfStateContent resource = read && entry.hasResourceContent() ? bytes : null;
            if (entry.hasResourceBody()) {
                entry.getResourceBody().writeTo(body);
                entry = entry.toBuilder().setResourceContent(body.measured()).build();
                resource = body;
            }
            boolean kept = state.keep(bundle, bound.binding(), entity.getRef(), entry, deleted, resource);
            if (kept && resource != null) {
                resource.kept();
            }
            return kept;
        }
    }

    private Optional<OkfEntry> map(OkfRules connector, Entity entity, OkfContent bytes) throws SinkFailure {
        Instant now = clock.instant();
        try {
            return connector.entry(entity, bytes, Timestamp.newBuilder().setSeconds(now.getEpochSecond())
                    .setNanos(now.getNano()).build());
        } catch (IllegalArgumentException e) {
            throw refused(entity.getRef(), e);
        }
    }

    /** Refuses an entry the bundle or its store could not hold, so that what is kept can be written. */
    private static void require(EntityRef ref, OkfEntry entry, OutputStore store, String place) throws SinkFailure {
        try {
            OkfEntries.require(entry);
            store.requireKey(ObjectKeys.join(place, KnowledgeBundle.TREE, entry.getPath()));
        } catch (IllegalArgumentException e) {
            throw refused(ref, e);
        }
    }

    private static SinkFailure refused(EntityRef ref, IllegalArgumentException e) {
        return SinkFailure.invalid("the OKF rules of " + ref.getConnectorId() + " cannot map " + ref.getKind() + " "
                + ref.getNativeId() + ": " + e.getMessage());
    }

    /** Hands the bundles that are due to the writers; one that fails to write waits for its next try. */
    void writeDue() {
        for (OkfBundleId bundle : schedule.take(clock.instant())) {
            try {
                writers.execute(() -> write(bundle));
            } catch (RuntimeException | Error e) {
                failed(bundle, e);
            }
        }
    }

    private void write(OkfBundleId bundle) {
        Instant archivesAt;
        try {
            archivesAt = update(bundle);
        } catch (SinkFailure | IOException | RuntimeException | Error e) {
            failed(bundle, e);
            return;
        }
        schedule.written(bundle, archivesAt);
    }

    private void failed(OkfBundleId bundle, Throwable failure) {
        Duration wait = schedule.failed(bundle, clock.instant());
        LOG.log(System.Logger.Level.WARNING, "writing the OKF bundle of " + bundle + " failed; trying again in "
                + wait, failure);
    }

    /**
     * Brings the bundle up to what is kept of it now: first the tree, then the archives.
     *
     * @return when the archives may be written, or {@code null} when they are not left behind
     */
    private Instant update(OkfBundleId bundle) throws SinkFailure, IOException {
        try (OkfSnapshot snapshot = state.snapshot(bundle)) {
            if (!snapshot.behind()) {
                return null;
            }
            OkfRules connector = rules.get(bundle.connectorId());
            if (connector == null) {
                throw new IllegalStateException("this OKF sink has no mapping for connector " + bundle.connectorId()
                        + " any more");
            }
            KnowledgeBundle written = new KnowledgeBundle(connector.mapping().getBundle(),
                    connector.mapping().getActor(), clock.instant(), snapshot);
            try (OutputTarget target = snapshot.binding().open()) {
                String place = place(target, bundle);
                if (snapshot.treeBehind()) {
                    written.writeTree(target.store(), place);
                    state.treeWritten(snapshot);
                }
                return updateArchives(snapshot, written, target.store(), place);
            }
        }
    }

    /**
     * Deletes the archives the binding does not name and writes those it names, unless its interval holds them back.
     *
     * @return when they may be written, or {@code null} when they are not left behind
     */
    private Instant updateArchives(OkfSnapshot snapshot, KnowledgeBundle written, OutputStore store, String place)
            throws SinkFailure, IOException {
        Instant wait = snapshot.archivesWait(clock.instant());
        for (Archive dropped : snapshot.droppedArchives()) {
            store.delete(dropped.key(place));
        }
        state.archivesLeft(snapshot, wait == null ? null : snapshot.archivesAt());
        if (wait != null) {
            return wait;
        }
        for (Archive archive : snapshot.binding().archives()) {
            written.writeArchive(archive, store, place);
        }
        state.written(snapshot, clock.instant());
        return null;
    }

    private static String place(OutputTarget target, OkfBundleId bundle) {
        return SinkRecords.place(target.prefix(), bundle.connectorId(), bundle.connectionId());
    }

    @Override
    public void close() {
        owned.forEach(OkfSink::stop);
        stop(deliveries);
        bindings.close();
        content.close();
        state.close();
    }

    /** Interrupts what runs and waits for it, so that nothing uses what is closed next. */
    private static void stop(ExecutorService executor) {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(STOP_WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                LOG.log(System.Logger.Level.WARNING, "the OKF sink stops while work runs that did not end in {0}",
                        STOP_WAIT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
