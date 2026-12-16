package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.KnowledgeBundle;
import ai.pipestream.okf.OkfConcept;
import ai.pipestream.okf.OkfEntityMapper;
import ai.pipestream.output.ObjectKeys;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Writes one OKF bundle per connection from the latest change of each
 * delivered entity, through the {@link OkfEntityMapper} of its connector
 * (loaded with {@link ServiceLoader}). A delivery is acked once its change
 * is kept; the bundle is written when the connection's deliveries have been
 * quiet, or have kept coming too long (OkfSinkSettings). A deleted entity
 * stays in the bundle as a deprecated concept. The receipt is where the
 * bundle is written.
 */
final class OkfSink implements DeliverySink {

    /** The sink id. */
    static final String SINK_ID = "okf";
    /** The quiet time when the settings name none. */
    static final Duration DEFAULT_QUIET = Duration.ofSeconds(30);
    /** The longest wait when the settings name none. */
    static final Duration DEFAULT_MAX_DELAY = Duration.ofMinutes(10);

    private static final System.Logger LOG = System.getLogger(OkfSink.class.getName());

    /** A bundle: one connection's entities delivered to one binding. */
    private record Bundle(String bindingId, String connectorId, String connectionId) {
    }

    /** When a binding's bundles are written. */
    private record Timing(Duration quiet, Duration maxDelay) {

        static Timing of(Any settings) throws SinkFailure {
            OkfSinkSettings config = okfSettings(settings);
            return new Timing(config.hasQuiet() ? duration(config.getQuiet()) : DEFAULT_QUIET,
                    config.hasMaxDelay() ? duration(config.getMaxDelay()) : DEFAULT_MAX_DELAY);
        }
    }

    /** A bundle with changes it has not written. */
    private record Pending(Instant first, Instant last, Timing timing, Any settings, Any secrets) {

        boolean due(Instant now) {
            return !now.isBefore(last.plus(timing.quiet())) || !now.isBefore(first.plus(timing.maxDelay()));
        }
    }

    private final OkfChanges changes;
    private final Map<String, OkfEntityMapper> mappers;
    private final Clock clock;
    private final BindingCache<OutputTarget> targets = new BindingCache<>(OkfSink::open);
    private final Map<Bundle, Pending> pending = new HashMap<>();
    private final ExecutorService deliveries = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService writes = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("okf-bundles").daemon().factory());

    /**
     * Creates a sink over the mappers {@code loader} finds that writes due bundles every second.
     *
     * @param changes where the latest changes are kept
     * @param loader where the mappers are looked up
     * @return the sink
     */
    static OkfSink start(OkfChanges changes, ClassLoader loader) {
        List<OkfEntityMapper> found = new ArrayList<>();
        ServiceLoader.load(OkfEntityMapper.class, loader).forEach(found::add);
        OkfSink sink = new OkfSink(changes, found, Clock.systemUTC());
        sink.writes.scheduleWithFixedDelay(sink::writeDue, 1, 1, TimeUnit.SECONDS);
        return sink;
    }

    /**
     * Creates a sink that writes bundles only when {@link #writeDue()} is called.
     *
     * @param changes where the latest changes are kept
     * @param mappers the mappers, one per connector
     * @param clock the time deliveries and bundles are judged by
     */
    OkfSink(OkfChanges changes, List<OkfEntityMapper> mappers, Clock clock) {
        this.changes = changes;
        this.clock = clock;
        Map<String, OkfEntityMapper> byConnector = new HashMap<>();
        for (OkfEntityMapper mapper : mappers) {
            if (byConnector.putIfAbsent(mapper.connectorId(), mapper) != null) {
                throw new IllegalStateException("two OKF mappers for connector " + mapper.connectorId());
            }
        }
        this.mappers = Map.copyOf(byConnector);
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
                ack.complete(keep(request));
            } catch (SinkFailure | RuntimeException failure) {
                ack.completeExceptionally(failure);
            }
        });
        return ack;
    }

    private DeliveryAck keep(DeliverRequest request) throws SinkFailure {
        if (!request.hasChange() || !request.getChange().getEntity().hasRef()) {
            throw SinkFailure.invalid("the delivery carries no entity");
        }
        EntityRef ref = request.getChange().getEntity().getRef();
        if (!mappers.containsKey(ref.getConnectorId())) {
            throw new SinkFailure(Status.FAILED_PRECONDITION.withDescription("this OKF sink has no mapper for "
                    + "connector " + ref.getConnectorId() + "; it maps " + mappers.keySet()));
        }
        OutputTarget target = targets.get(request.getBindingId(), request.getSettings(), request.getSecrets());
        Timing timing = Timing.of(request.getSettings());
        changes.put(request.getBindingId(), request.getChange());
        Instant now = clock.instant();
        Bundle bundle = new Bundle(request.getBindingId(), ref.getConnectorId(), ref.getConnectionId());
        synchronized (pending) {
            Pending before = pending.get(bundle);
            pending.put(bundle, new Pending(before == null ? now : before.first(), now, timing,
                    request.getSettings(), request.getSecrets()));
        }
        return DeliveryAck.newBuilder().setReceipt(key(target, bundle)).build();
    }

    /** Writes the bundles that are due; a bundle that fails to write is tried again once quiet. */
    void writeDue() {
        Instant now = clock.instant();
        Map<Bundle, Pending> due = new LinkedHashMap<>();
        synchronized (pending) {
            pending.entrySet().removeIf(entry -> {
                if (entry.getValue().due(now)) {
                    due.put(entry.getKey(), entry.getValue());
                    return true;
                }
                return false;
            });
        }
        due.forEach((bundle, waiting) -> {
            try {
                write(bundle, waiting, now);
            } catch (SinkFailure | IOException | RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "writing the OKF bundle of {0} failed; trying again: {1}",
                        bundle, e.toString());
                synchronized (pending) {
                    pending.putIfAbsent(bundle, new Pending(waiting.first(), now, waiting.timing(),
                            waiting.settings(), waiting.secrets()));
                }
            }
        });
    }

    private void write(Bundle bundle, Pending waiting, Instant now) throws SinkFailure, IOException {
        OkfEntityMapper mapper = mappers.get(bundle.connectorId());
        Map<String, CatalogEntry> entries = new LinkedHashMap<>();
        for (Change change : changes.connection(bundle.bindingId(), bundle.connectorId(), bundle.connectionId())) {
            entry(mapper, change).ifPresent(entry -> entries.put(entry.path(), entry));
        }
        if (entries.isEmpty()) {
            return;
        }
        OutputTarget target = targets.get(bundle.bindingId(), waiting.settings(), waiting.secrets());
        KnowledgeBundle.assemble(mapper.title(), mapper.description(), mapper.actor(), now, mapper.software(),
                List.copyOf(entries.values())).write(target.store(), key(target, bundle));
    }

    private static Optional<CatalogEntry> entry(OkfEntityMapper mapper, Change change) {
        if (!change.getEntity().hasPayload()) {
            return Optional.empty();
        }
        Optional<CatalogEntry> entry = mapper.entry(change.getEntity());
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_DELETE) {
            return entry;
        }
        return entry.map(live -> new CatalogEntry(live.path(),
                live.concept().toBuilder().status(OkfConcept.Status.DEPRECATED).build(), live.targetUri(),
                live.mediaType(), live.resourceBody(), live.kind(), live.capture()));
    }

    private static String key(OutputTarget target, Bundle bundle) {
        return ObjectKeys.under(target.prefix(), ObjectKeys.join(ObjectKeys.segment(bundle.connectorId()),
                ObjectKeys.segment(bundle.connectionId())));
    }

    private static OutputTarget open(Any settings, Any secrets) throws SinkFailure {
        OkfSinkSettings config = okfSettings(settings);
        OkfSinkSecrets keys;
        try {
            keys = secrets.equals(Any.getDefaultInstance()) ? OkfSinkSecrets.getDefaultInstance()
                    : secrets.unpack(OkfSinkSecrets.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("secrets are not an " + OkfSinkSecrets.getDescriptor().getFullName());
        }
        return switch (config.getStoreCase()) {
            case FILESYSTEM -> new FilesystemTargets().open(Any.pack(config.getFilesystem()), Any.getDefaultInstance());
            case S3 -> new S3Targets().open(Any.pack(config.getS3()),
                    keys.hasS3() ? Any.pack(keys.getS3()) : Any.getDefaultInstance());
            case STORE_NOT_SET -> throw SinkFailure.invalid("settings.store is required");
        };
    }

    private static OkfSinkSettings okfSettings(Any settings) throws SinkFailure {
        try {
            return settings.unpack(OkfSinkSettings.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("settings are not an " + OkfSinkSettings.getDescriptor().getFullName());
        }
    }

    private static Duration duration(com.google.protobuf.Duration value) throws SinkFailure {
        Duration duration = Duration.ofSeconds(value.getSeconds(), value.getNanos());
        if (duration.isNegative()) {
            throw SinkFailure.invalid("settings.quiet and settings.max_delay may not be negative");
        }
        return duration;
    }

    @Override
    public void close() {
        writes.shutdownNow();
        deliveries.shutdownNow();
        targets.close();
        changes.close();
    }
}
