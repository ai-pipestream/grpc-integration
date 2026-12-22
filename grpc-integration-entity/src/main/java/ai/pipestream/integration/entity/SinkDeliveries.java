package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.RecordDeliveryRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.UndeliveredFilter;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Delivers the recorded rows to the sinks bound in the catalog
 * (sink.proto). One thread goes over the bindings in turn: for each, it
 * lists the rows of the connections the binding delivers that are due for
 * it (ledger.proto UndeliveredFilter), skips a derived row while a row it
 * derives from is due, and sends the rest one at a time on one Deliver
 * stream to the sink, recording each outcome (RecordDelivery). An
 * UNAVAILABLE or RESOURCE_EXHAUSTED answer pauses the binding for
 * RetryInfo's delay or a backoff; any other status, and a delivery larger
 * than the sink accepts, fails the delivery for good. When the payload
 * store holds no envelope of a row's revision, the entity is fetched again
 * through its connector and recorded (a NOT_FOUND as a delete), and that is
 * delivered; a derived row without its envelope fails. It goes over the
 * bindings again on every ledger mutation, and at least once per poll
 * interval.
 */
final class SinkDeliveries implements AutoCloseable {

    /** Longest time between two rounds over the bindings. */
    static final Duration DEFAULT_POLL = Duration.ofSeconds(30);

    private static final System.Logger LOG = System.getLogger(SinkDeliveries.class.getName());

    /** When a paused binding is tried again, and the wait after that. */
    private record Pause(Instant until, Duration next) {
    }

    private final Catalog catalog;
    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final PostHooks postHooks;
    private final DeliveryRequests requests;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LedgerServiceGrpc.LedgerServiceStub ledgerWatch;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final AccessRefresh accessRefresh;
    private final Duration poll;
    private final Map<String, Pause> paused = new ConcurrentHashMap<>();
    private final Semaphore wake = new Semaphore(0);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Context.CancellableContext context = Context.ROOT.withCancellation();
    private volatile boolean closed;

    /**
     * Creates the deliverer; nothing is delivered until {@link #start}.
     *
     * @param catalog where the sinks and bindings are kept
     * @param connectors fetches an entity whose envelope is missing
     * @param recorder records what was fetched
     * @param postHooks runs the POST hooks on what was fetched
     * @param payloads holds the recorded envelopes
     * @param ledger the ledger's read stub
     * @param ledgerWatch the ledger's async stub, watched for mutations
     * @param ledgerWrite records the outcomes
     * @param accessRefresh refreshes the connections of bindings with resolve_access after a restart
     * @param poll the longest time between two rounds
     */
    SinkDeliveries(Catalog catalog, Connectors connectors, EntityRecorder recorder, PostHooks postHooks,
            PayloadStore payloads, LedgerServiceGrpc.LedgerServiceBlockingStub ledger,
            LedgerServiceGrpc.LedgerServiceStub ledgerWatch,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite, AccessRefresh accessRefresh,
            Duration poll) {
        this.catalog = catalog;
        this.connectors = connectors;
        this.recorder = recorder;
        this.postHooks = postHooks;
        this.requests = new DeliveryRequests(ledger, payloads);
        this.ledger = ledger;
        this.ledgerWatch = ledgerWatch;
        this.ledgerWrite = ledgerWrite;
        this.accessRefresh = accessRefresh;
        this.poll = poll;
    }

    /** Refreshes the access the bindings with resolve_access need, then delivers until closed. */
    void start() {
        executor.execute(() -> {
            try {
                accessRefresh.everyConnection();
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "refreshing access at start failed: {0}", e.toString());
            }
            watchLedger();
            loop();
        });
    }

    /** Stops delivering; a delivery in flight is sent again later. */
    @Override
    public void close() {
        closed = true;
        context.cancel(null);
        wake.release();
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.log(System.Logger.Level.WARNING, "sink deliveries did not stop in 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void loop() {
        while (!closed) {
            wake.drainPermits();
            deliverDue();
            try {
                boolean woken = wake.tryAcquire(untilNextRound().toMillis(), TimeUnit.MILLISECONDS);
                LOG.log(System.Logger.Level.TRACE, "next delivery round, woken: {0}", woken);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** The poll interval, or less when a paused binding is due before it. */
    private Duration untilNextRound() {
        Instant now = Instant.now();
        Duration wait = poll;
        for (Pause pause : paused.values()) {
            Duration left = Duration.between(now, pause.until());
            if (left.compareTo(wait) < 0) {
                wait = left.isNegative() ? Duration.ZERO : left;
            }
        }
        return wait;
    }

    /**
     * Wakes the loop on every ledger mutation, and once a second after the
     * watch opens for the mutations made while the ledger registered it;
     * opens the watch again a second after it fails.
     */
    private void watchLedger() {
        if (closed) {
            return;
        }
        executor.execute(() -> {
            try {
                Thread.sleep(Retries.FIRST_BACKOFF.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            wake.release();
        });
        context.run(() -> ledgerWatch.watch(WatchRequest.getDefaultInstance(), new StreamObserver<WatchResponse>() {
            @Override
            public void onNext(WatchResponse mutation) {
                wake.release();
            }

            @Override
            public void onError(Throwable failure) {
                reopen();
            }

            @Override
            public void onCompleted() {
                reopen();
            }
        }));
    }

    private void reopen() {
        if (closed) {
            return;
        }
        wake.release();
        executor.execute(() -> {
            try {
                Thread.sleep(Retries.FIRST_BACKOFF.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            watchLedger();
        });
    }

    /** One round: delivers what is due to every binding that is not paused. */
    void deliverDue() {
        List<SinkBinding> bindings;
        Map<String, SinkRegistration> sinks;
        List<String> connections;
        try {
            bindings = SinkBindings.all(catalog);
            if (bindings.isEmpty()) {
                return;
            }
            sinks = catalog.listSinks().getSinksList().stream()
                    .collect(Collectors.toMap(sink -> sink.getSink().getSinkId(), Function.identity()));
            connections = SinkBindings.connections(catalog);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "reading the sink bindings failed: {0}", e.toString());
            return;
        }
        for (SinkBinding binding : bindings) {
            Pause pause = paused.get(binding.getBindingId());
            SinkRegistration sink = sinks.get(binding.getSinkId());
            if (closed || sink == null || (pause != null && Instant.now().isBefore(pause.until()))) {
                continue;
            }
            List<String> delivered = connections.stream()
                    .filter(connectionId -> SinkBindings.delivers(binding, connectionId, bindings)).toList();
            try {
                deliver(binding, sink, delivered);
                paused.remove(binding.getBindingId());
            } catch (RuntimeException e) {
                pause(binding, pause, e);
            }
        }
    }

    /** Pauses a binding after a failure of its round. */
    private void pause(SinkBinding binding, Pause last, RuntimeException failure) {
        if (closed) {
            return;
        }
        Duration backoff = last == null ? Retries.FIRST_BACKOFF : last.next();
        Duration wait = failure instanceof StatusRuntimeException status ? Retries.delay(status).orElse(backoff)
                : backoff;
        if (!(failure instanceof StatusRuntimeException status && Retries.retryable(status.getStatus()))) {
            LOG.log(System.Logger.Level.WARNING, "delivering to binding {0} failed: {1}", binding.getBindingId(),
                    failure.toString());
        }
        paused.put(binding.getBindingId(), new Pause(Instant.now().plus(wait), Retries.next(backoff)));
    }

    /** Delivers the due rows of the connections to one binding, on one stream opened at the first. */
    private void deliver(SinkBinding binding, SinkRegistration sink, List<String> connections) {
        Any secrets = null;
        DeliverStream stream = null;
        try {
            for (String connectionId : connections) {
                String token = "";
                do {
                    ListAssetsResponse page = ledger.listAssets(due(binding, connectionId, token));
                    for (Asset row : page.getAssetsList()) {
                        if (closed) {
                            return;
                        }
                        if (requests.held(row, binding)) {
                            continue;
                        }
                        if (secrets == null) {
                            secrets = catalog.bindingSecrets(binding.getBindingId());
                        }
                        if (stream == null || stream.broken) {
                            if (stream != null) {
                                stream.close();
                            }
                            stream = new DeliverStream(sink.getEndpoint());
                        }
                        deliverRow(stream, row, binding, secrets);
                    }
                    token = page.getNextPageToken();
                } while (!token.isEmpty());
            }
        } finally {
            if (stream != null) {
                stream.close();
            }
        }
    }

    private static ListAssetsRequest due(SinkBinding binding, String connectionId, String token) {
        return ListAssetsRequest.newBuilder().setConnectionId(connectionId).addAllKinds(binding.getKindsList())
                .setUndelivered(UndeliveredFilter.newBuilder().setBindingId(binding.getBindingId())
                        .setAfterPosition(binding.getStartPosition()).setResolveAccess(binding.getResolveAccess()))
                .setPageToken(token).build();
    }

    /** Sends one row and records the outcome; a retried status ends the binding's round. */
    private void deliverRow(DeliverStream stream, Asset row, SinkBinding binding, Any secrets) {
        Optional<Delivery> delivery = withPayload(stream.nextId(), row, binding, secrets);
        if (delivery.isEmpty()) {
            return;
        }
        Asset sent = delivery.get().row();
        DeliverResponse answer;
        try {
            answer = send(stream, delivery.get().request());
        } catch (StatusRuntimeException e) {
            if (closed || Retries.retryable(e.getStatus())) {
                throw e;
            }
            fail(sent, binding, (GrpcTransport.messageTooLarge(e.getStatus())
                    ? "the delivery is larger than the sink accepts: "
                    : "the Deliver stream failed: ") + e.getStatus().getCode() + ": " + e.getStatus().getDescription());
            return;
        }
        switch (answer.getOutcomeCase()) {
            case ACK -> record(sent, binding, answer.getAck());
            case ERROR -> {
                StatusRuntimeException error = StatusProto.toStatusRuntimeException(answer.getError());
                if (Retries.retryable(error.getStatus())) {
                    throw error;
                }
                fail(sent, binding, error.getStatus().getCode() + ": " + answer.getError().getMessage());
            }
            default -> fail(sent, binding, "the sink answered delivery " + answer.getDeliveryId()
                    + " with no outcome");
        }
    }

    /**
     * Sends one delivery. A gRPC server that refuses a message on a stream it
     * has already answered on resets the stream without a reason (CANCELLED);
     * such a delivery is sent once more, alone on a new stream, where the
     * refusal carries its status.
     */
    private DeliverResponse send(DeliverStream stream, DeliverRequest request) {
        try {
            return stream.send(request);
        } catch (StatusRuntimeException e) {
            if (closed || !stream.answered || e.getStatus().getCode() != Status.Code.CANCELLED) {
                throw e;
            }
        }
        try (DeliverStream alone = new DeliverStream(stream.endpoint)) {
            return alone.send(request);
        }
    }

    /** A delivery and the row as it was when the delivery was built. */
    private record Delivery(DeliverRequest request, Asset row) {
    }

    /**
     * Builds the delivery of a row; when the payload store holds no envelope
     * of its revision, fetches the entity again first.
     *
     * @return the delivery, or empty when the row failed or is no longer due
     */
    private Optional<Delivery> withPayload(String deliveryId, Asset row, SinkBinding binding, Any secrets) {
        // A recorder may have written this row and not yet kept its envelope;
        // read the store once that write is done, or the row would look like
        // one whose envelope is lost.
        Optional<DeliverRequest> request = recorder.settled(row.getRef(),
                () -> requests.request(deliveryId, row, binding, secrets));
        if (request.isPresent()) {
            return Optional.of(new Delivery(request.get(), row));
        }
        if (row.hasLineage()) {
            fail(row, binding, "the payload store holds no envelope of derived revision " + row.getRevisionId());
            return Optional.empty();
        }
        Optional<Asset> current = refetch(row, binding);
        if (current.isEmpty() || !DeliveryRequests.due(current.get(), binding)) {
            return Optional.empty();
        }
        request = requests.request(deliveryId, current.get(), binding, secrets);
        if (request.isEmpty()) {
            fail(current.get(), binding, "the payload store holds no envelope of revision "
                    + current.get().getRevisionId() + " and Fetch did not return it");
            return Optional.empty();
        }
        return Optional.of(new Delivery(request.get(), current.get()));
    }

    /**
     * Fetches an entity again through its connector and records what was
     * read, under a run id of its own; a NOT_FOUND is recorded as a delete.
     *
     * @return the row after recording, or empty when the row failed for the binding
     */
    private Optional<Asset> refetch(Asset row, SinkBinding binding) {
        Connectors.Resolved connection = connectors.saved(row.getRef().getConnectionId());
        EntityRecorder.Source source = new EntityRecorder.Source(connection.registration(),
                row.getRef().getConnectionId(), "delivery-" + UUID.randomUUID(), Any.getDefaultInstance());
        Instant now = Instant.now();
        Change.Builder change = Change.newBuilder().setChangeId(source.runId())
                .setOccurredAt(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()));
        try {
            Entity entity = fetched(connection, row);
            List<EntityRecorder.Recorded> recorded = recorder.record(source,
                    change.setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity).build());
            runPostHooks(source, row, recorded);
        } catch (EntityRecorder.RefusedEntity e) {
            fail(row, binding, "the entity fetched again was refused: " + e.getMessage());
            return Optional.empty();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                if (Retries.retryable(e.getStatus())) {
                    throw e;
                }
                fail(row, binding, (GrpcTransport.messageTooLarge(e.getStatus())
                        ? "the entity fetched again is larger than the core accepts: "
                        : "fetching the entity again failed: ") + e.getStatus().getCode() + ": "
                        + e.getStatus().getDescription());
                return Optional.empty();
            }
            recorder.record(source, change.setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setEntity(Entity.newBuilder().setRef(row.getRef())).build());
        }
        return Optional.of(ledger.getAsset(GetAssetRequest.newBuilder().setRef(row.getRef()).build()).getAsset());
    }

    /** Reads the entity through the connector's Fetch, with security when the row holds it. */
    private static Entity fetched(Connectors.Resolved connection, Asset row) {
        Iterator<FetchResponse> frames = connection.connector().fetch(FetchRequest.newBuilder()
                .setConnection(connection.context()).setRef(row.getRef()).setIncludeSecurity(row.hasAccess())
                .build());
        Entity entity = null;
        while (frames.hasNext()) {
            FetchFrame frame = frames.next().getFrame();
            if (frame.hasEntity()) {
                entity = frame.getEntity();
            }
        }
        if (entity == null) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " answered Fetch with no entity").asRuntimeException();
        }
        return entity;
    }

    /** Runs the POST hooks on a change fetched again, as on a FetchEntity; a hook failure is logged. */
    private void runPostHooks(EntityRecorder.Source source, Asset row, List<EntityRecorder.Recorded> recorded) {
        PostHooks.Trigger trigger = new PostHooks.Trigger(Action.ACTION_FETCH, FetchEntityRequest.newBuilder()
                .setRef(row.getRef()).setIncludeSecurity(row.hasAccess()).build());
        PostHooks.Results results = new PostHooks.Results(outcome -> { }, derived -> { });
        try {
            for (EntityRecorder.Recorded one : recorded) {
                postHooks.run(trigger, source, one, results);
            }
        } catch (StatusRuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "a POST hook on {0} fetched again failed: {1}",
                    row.getAssetId(), e.getStatus().getDescription());
        }
    }

    private void record(Asset row, SinkBinding binding, DeliveryAck ack) {
        ledgerWrite.recordDelivery(RecordDeliveryRequest.newBuilder().setRef(row.getRef())
                .setBindingId(binding.getBindingId()).setRowVersion(row.getRowVersion()).setAck(ack).build());
    }

    private void fail(Asset row, SinkBinding binding, String message) {
        ledgerWrite.recordDelivery(RecordDeliveryRequest.newBuilder().setRef(row.getRef())
                .setBindingId(binding.getBindingId()).setRowVersion(row.getRowVersion()).setErrorMessage(message)
                .build());
    }

    /** One Deliver stream to a sink, one delivery in flight at a time. */
    private final class DeliverStream implements AutoCloseable {

        private final Context.CancellableContext call = context.withCancellation();
        private final BlockingQueue<Object> answers = new LinkedBlockingQueue<>();
        private final StreamObserver<DeliverRequest> sent;
        private final String endpoint;
        private long deliveries;
        private boolean answered;
        private boolean broken;

        DeliverStream(String endpoint) {
            this.endpoint = endpoint;
            SinkServiceGrpc.SinkServiceStub sink = SinkServiceGrpc.newStub(connectors.channel(endpoint));
            Context previous = call.attach();
            try {
                sent = sink.deliver(new StreamObserver<DeliverResponse>() {
                    @Override
                    public void onNext(DeliverResponse answer) {
                        answers.add(answer);
                    }

                    @Override
                    public void onError(Throwable failure) {
                        answers.add(failure);
                    }

                    @Override
                    public void onCompleted() {
                        answers.add(Status.INTERNAL.withDescription("the sink ended the Deliver stream")
                                .asRuntimeException());
                    }
                });
            } finally {
                call.detach(previous);
            }
        }

        String nextId() {
            return Long.toString(++deliveries);
        }

        /** Sends one delivery and waits for its answer. */
        DeliverResponse send(DeliverRequest request) {
            sent.onNext(request);
            Object answer;
            try {
                do {
                    answer = answers.poll(1, TimeUnit.SECONDS);
                    if (closed) {
                        throw Status.CANCELLED.withDescription("deliveries stopped").asRuntimeException();
                    }
                } while (answer == null);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw Status.CANCELLED.withDescription("interrupted").asRuntimeException();
            }
            if (answer instanceof Throwable failure) {
                broken = true;
                throw Status.fromThrowable(failure).asRuntimeException();
            }
            DeliverResponse response = (DeliverResponse) answer;
            if (!response.getDeliveryId().equals(request.getDeliveryId())) {
                broken = true;
                throw Status.INTERNAL.withDescription("the sink answered delivery " + response.getDeliveryId()
                        + " while " + request.getDeliveryId() + " was in flight").asRuntimeException();
            }
            answered = true;
            return response;
        }

        @Override
        public void close() {
            if (!broken) {
                sent.onCompleted();
            }
            call.cancel(null);
        }
    }
}
