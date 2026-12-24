package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DeliveryPause;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ListUndeliveredResponse;
import ai.pipestream.integration.v1.RecordDeliveryRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.SinkServiceGrpc;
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
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Delivers the recorded rows to the sinks bound in the catalog
 * (sink.proto). Each binding has a worker of its own, so a sink that is
 * slow or does not answer delays only its binding. A worker reads the rows
 * of the connections its binding delivers that are due for it
 * (LedgerService.ListUndelivered), oldest row version first, skips a
 * derived row while a row it derives from is due, and sends the rest one at
 * a time on one Deliver stream to the sink, recording each outcome
 * (RecordDelivery). An UNAVAILABLE or RESOURCE_EXHAUSTED answer pauses the
 * binding for RetryInfo's delay or a backoff, and so does an answer that
 * does not come within the binding's delivery_timeout, or a sink or
 * connector that refuses the core's call token; any other status, and a
 * delivery larger than the sink accepts, fails the delivery for good.
 * When the payload store holds no envelope of a row's revision, the entity
 * is fetched again through its connector and recorded (a NOT_FOUND as a
 * delete), and that is delivered; a Fetch that does not end within the
 * binding's delivery_timeout pauses the binding too, and a derived row
 * without its envelope fails. The bindings are read again and their
 * workers woken on every row the ledger writes, and at least once per poll
 * interval. How each binding stands ({@link #state}) is kept in memory,
 * for as long as its worker lives.
 */
final class SinkDeliveries implements AutoCloseable {

    /** Longest time between two rounds over the bindings. */
    static final Duration DEFAULT_POLL = Duration.ofSeconds(30);

    /** Deadline of a delivery's answer, and of a Fetch for one, for a binding that names no delivery_timeout. */
    static final Duration DEFAULT_DELIVERY_TIMEOUT = Duration.ofMinutes(10);

    private static final System.Logger LOG = System.getLogger(SinkDeliveries.class.getName());

    /**
     * A streak of failed tries: when the first failed, how many have, how the last one ended, when the binding is
     * tried again, and the wait after that.
     */
    private record Pause(Instant since, int tries, com.google.rpc.Status failure, Instant until, Duration next) {
    }

    /** How a binding stands: the pause it is in and when its sink last acknowledged a row, each null for none. */
    private record Standing(Pause pause, Instant deliveredAt) {
    }

    /** What a worker delivers: the binding as stored, its sink and the connections whose rows it receives. */
    private record Assignment(SinkBinding binding, SinkRegistration sink, List<String> connections) {
    }

    /** A sink or connector that did not answer within a binding's delivery timeout. */
    private static final class Overdue extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Overdue(String message, Throwable cause) {
            super(message, cause);
        }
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
    private final Map<String, Worker> workers = new ConcurrentHashMap<>();
    private final Semaphore wake = new Semaphore(0);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Context.CancellableContext context = Context.ROOT.withCancellation();
    private volatile boolean started;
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
     * @param ledgerWatch the ledger's async stub, watched for the rows written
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
        started = true;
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
        workers.values().forEach(worker -> worker.due.release());
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.log(System.Logger.Level.WARNING, "sink deliveries did not stop in 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Reads the bindings and wakes their workers on every row the ledger writes and once per poll interval. */
    private void loop() {
        while (!closed) {
            wake.drainPermits();
            if (assign()) {
                workers.values().forEach(worker -> worker.due.release());
            }
            try {
                boolean woken = wake.tryAcquire(poll.toMillis(), TimeUnit.MILLISECONDS);
                LOG.log(System.Logger.Level.TRACE, "next delivery round, woken: {0}", woken);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Wakes the loop on every row the ledger writes, and once a second after
     * the watch opens for the rows written while the call was on its way;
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
        context.run(() -> ledgerWatch.watch(WatchRequest.newBuilder().setLiveOnly(true).build(),
                new StreamObserver<WatchResponse>() {
            @Override
            public void onNext(WatchResponse written) {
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

    /** One round on the calling thread: delivers what is due to every binding that is not paused. */
    void deliverDue() {
        if (assign()) {
            workers.values().stream().sorted(Comparator.comparing((Worker worker) -> worker.bindingId))
                    .forEach(Worker::attempt);
        }
    }

    /**
     * When a paused binding is tried again and the wait after that failure.
     *
     * @param bindingId the binding
     * @return the next wait, or empty when the binding is not paused
     */
    Optional<Duration> backoff(String bindingId) {
        Worker worker = workers.get(bindingId);
        return worker == null ? Optional.empty() : Optional.ofNullable(worker.standing.pause()).map(Pause::next);
    }

    /**
     * How the deliveries to a binding stand.
     *
     * @param bindingId a binding of the catalog
     * @return its state; a binding without a worker is delivering and has delivered nothing
     */
    SinkBindingState state(String bindingId) {
        SinkBindingState.Builder state = SinkBindingState.newBuilder().setBindingId(bindingId)
                .setState(DeliveryState.DELIVERY_STATE_DELIVERING);
        Worker worker = workers.get(bindingId);
        if (worker == null) {
            return state.build();
        }
        Standing standing = worker.standing;
        if (standing.deliveredAt() != null) {
            state.setLastDeliveredAt(timestamp(standing.deliveredAt()));
        }
        Pause pause = standing.pause();
        if (pause != null) {
            state.setState(DeliveryState.DELIVERY_STATE_PAUSED).setPause(DeliveryPause.newBuilder()
                    .setFirstFailureAt(timestamp(pause.since())).setNextTryAt(timestamp(pause.until()))
                    .setFailedTries(pause.tries()).setLastFailure(pause.failure()));
        }
        return state.build();
    }

    private static Timestamp timestamp(Instant at) {
        return Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build();
    }

    /**
     * Reads the bindings, gives each its worker what it delivers now, and
     * stops the workers of bindings that are gone or whose sink is.
     *
     * @return false when the catalog could not be read
     */
    private synchronized boolean assign() {
        List<SinkBinding> bindings;
        Map<String, SinkRegistration> sinks;
        List<String> connections;
        try {
            bindings = SinkBindings.all(catalog);
            sinks = bindings.isEmpty() ? Map.of() : catalog.listSinks().getSinksList().stream()
                    .collect(Collectors.toMap(sink -> sink.getSink().getSinkId(), Function.identity()));
            connections = bindings.isEmpty() ? List.of() : SinkBindings.connections(catalog);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "reading the sink bindings failed: {0}", e.toString());
            return false;
        }
        Set<String> bound = new HashSet<>();
        for (SinkBinding binding : bindings) {
            SinkRegistration sink = sinks.get(binding.getSinkId());
            if (closed || sink == null) {
                continue;
            }
            bound.add(binding.getBindingId());
            Assignment assignment = new Assignment(binding, sink, connections.stream()
                    .filter(connectionId -> SinkBindings.delivers(binding, connectionId, bindings)).toList());
            Worker worker = workers.computeIfAbsent(binding.getBindingId(), Worker::new);
            if (!assignment.equals(worker.assignment)) {
                worker.assignment = assignment;
            }
            if (started && !worker.running) {
                worker.running = true;
                executor.execute(worker::run);
            }
        }
        workers.values().removeIf(worker -> {
            if (bound.contains(worker.bindingId)) {
                return false;
            }
            worker.stopped = true;
            worker.due.release();
            return true;
        });
        return true;
    }

    /** Delivers to one binding: rounds on its own thread once started, never two at a time. */
    private final class Worker {

        private final String bindingId;
        private final Semaphore due = new Semaphore(0);
        private final ReentrantLock round = new ReentrantLock();
        private volatile Assignment assignment;
        /** Written by the round in progress alone. */
        private volatile Standing standing = new Standing(null, null);
        private volatile boolean stopped;
        private boolean running;

        Worker(String bindingId) {
            this.bindingId = bindingId;
        }

        /** Runs a round whenever the worker is woken, and when a pause ends. */
        void run() {
            while (!halted()) {
                due.drainPermits();
                attempt();
                try {
                    Pause paused = standing.pause();
                    if (paused == null) {
                        due.acquire();
                    } else {
                        long left = Duration.between(Instant.now(), paused.until()).toMillis();
                        if (left > 0) {
                            due.tryAcquire(left, TimeUnit.MILLISECONDS);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }

        /** One round, unless the binding is paused; a failure of the round pauses it. */
        void attempt() {
            round.lock();
            try {
                Pause paused = standing.pause();
                Assignment current = assignment;
                if (halted() || current == null
                        || (paused != null && Instant.now().isBefore(paused.until()))) {
                    return;
                }
                try {
                    deliver(this, current);
                    lift();
                } catch (RuntimeException e) {
                    pause(paused, e);
                }
            } finally {
                round.unlock();
            }
        }

        /** True once the deliverer is closed or the binding is gone. */
        boolean halted() {
            return closed || stopped;
        }

        /** True when a round must end: the worker is halted, or what it delivers changed. */
        boolean superseded(Assignment current) {
            return halted() || assignment != current;
        }

        /** Ends the streak of failed tries, if there is one. */
        void lift() {
            standing = new Standing(null, standing.deliveredAt());
        }

        /** Keeps the time of a row the sink acknowledged, and ends the streak of failed tries. */
        void delivered() {
            standing = new Standing(null, Instant.now());
        }

        /**
         * Pauses the binding after a failure of its round.
         *
         * @param last the pause the round began in, which the wait goes on from; null for none
         * @param failure what ended the round
         */
        private void pause(Pause last, RuntimeException failure) {
            if (halted()) {
                return;
            }
            Duration backoff = last == null ? Retries.FIRST_BACKOFF : last.next();
            Duration wait = failure instanceof StatusRuntimeException status ? Retries.delay(status).orElse(backoff)
                    : backoff;
            LOG.log(System.Logger.Level.WARNING, "binding {0} is paused for {1} after {2}", bindingId, wait,
                    failure instanceof StatusRuntimeException ? failure.getMessage()
                            : failure.getClass().getSimpleName() + ": " + failure.getMessage());
            Instant now = Instant.now();
            // None when the sink settled a row in this round.
            Pause streak = standing.pause();
            standing = new Standing(new Pause(streak == null ? now : streak.since(),
                    streak == null ? 1 : streak.tries() + 1, status(failure), now.plus(wait), Retries.next(backoff)),
                    standing.deliveredAt());
        }
    }

    /** The code and message of what ended a round, without its details and its cause. */
    private static com.google.rpc.Status status(RuntimeException failure) {
        Status status = switch (failure) {
            case StatusRuntimeException answered -> answered.getStatus();
            case Overdue overdue -> Status.DEADLINE_EXCEEDED.withDescription(overdue.getMessage());
            default -> Status.INTERNAL.withDescription(failure.getMessage() == null
                    ? failure.getClass().getSimpleName() : failure.getMessage());
        };
        String message = status.getDescription();
        return com.google.rpc.Status.newBuilder().setCode(status.getCode().value())
                .setMessage(message == null ? "" : message).build();
    }

    /**
     * Delivers the due rows of the connections to one binding, on one stream
     * opened at the first. A round that settled a row after it held one back
     * wakes the worker again, since no write of the ledger tells of it.
     */
    private void deliver(Worker worker, Assignment assignment) {
        SinkBinding binding = assignment.binding();
        Any secrets = null;
        DeliverStream stream = null;
        boolean held = false;
        boolean settled = false;
        try {
            for (String connectionId : assignment.connections()) {
                String token = "";
                do {
                    ListUndeliveredResponse page = ledger.listUndelivered(due(binding, connectionId, token));
                    for (Asset row : page.getAssetsList()) {
                        if (worker.superseded(assignment)) {
                            return;
                        }
                        if (requests.held(row, binding, assignment.connections())) {
                            held = true;
                            continue;
                        }
                        if (secrets == null) {
                            secrets = catalog.bindingSecrets(binding.getBindingId());
                        }
                        if (stream == null || stream.broken) {
                            if (stream != null) {
                                stream.close();
                            }
                            stream = new DeliverStream(assignment.sink().getEndpoint(), timeout(binding));
                        }
                        deliverRow(worker, stream, row, assignment, secrets);
                        settled |= held;
                    }
                    token = page.getNextPageToken();
                } while (!token.isEmpty() && !worker.superseded(assignment));
            }
        } finally {
            if (stream != null) {
                stream.close();
            }
            if (settled) {
                worker.due.release();
            }
        }
    }

    private static ListUndeliveredRequest due(SinkBinding binding, String connectionId, String token) {
        return ListUndeliveredRequest.newBuilder().setConnectionId(connectionId)
                .setBindingId(binding.getBindingId()).addAllKinds(binding.getKindsList())
                .setAfterPosition(binding.getStartPosition()).setResolveAccess(binding.getResolveAccess())
                .setPageToken(token).build();
    }

    /** The deadline of a delivery's answer and of a Fetch for one: the binding's delivery_timeout, or the default. */
    private static Duration timeout(SinkBinding binding) {
        return binding.hasDeliveryTimeout() ? Duration.ofSeconds(binding.getDeliveryTimeout().getSeconds(),
                binding.getDeliveryTimeout().getNanos()) : DEFAULT_DELIVERY_TIMEOUT;
    }

    /** True when a failed call says nothing about the row: it stays due and the binding is paused. */
    private static boolean waits(StatusRuntimeException failure) {
        return Retries.retryable(failure.getStatus()) || GrpcTransport.callerRefused(failure);
    }

    /** Sends one row and records the outcome; a failure that is not the row's ends the binding's round. */
    private void deliverRow(Worker worker, DeliverStream stream, Asset row, Assignment assignment, Any secrets) {
        SinkBinding binding = assignment.binding();
        Optional<Delivery> delivery = built(stream.nextId(), row, assignment, secrets);
        if (delivery.isEmpty()) {
            return;
        }
        Asset sent = delivery.get().row();
        DeliverResponse answer;
        try {
            answer = send(stream, delivery.get().request());
        } catch (StatusRuntimeException e) {
            if (closed || waits(e)) {
                throw e;
            }
            fail(sent, binding, (GrpcTransport.messageTooLarge(e.getStatus())
                    ? "the delivery is larger than the sink accepts: "
                    : "the Deliver stream failed: ") + e.getStatus().getCode() + ": " + e.getStatus().getDescription());
            worker.lift();
            return;
        }
        switch (answer.getOutcomeCase()) {
            case ACK -> {
                record(sent, binding, answer.getAck());
                worker.delivered();
            }
            case ERROR -> {
                StatusRuntimeException error = StatusProto.toStatusRuntimeException(answer.getError());
                if (Retries.retryable(error.getStatus())) {
                    throw error;
                }
                fail(sent, binding, error.getStatus().getCode() + ": " + answer.getError().getMessage());
                worker.lift();
            }
            default -> {
                fail(sent, binding, "the sink answered delivery " + answer.getDeliveryId() + " with no outcome");
                worker.lift();
            }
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
        try (DeliverStream alone = new DeliverStream(stream.endpoint, stream.timeout)) {
            return alone.send(request);
        }
    }

    /** A delivery and the row as it was when the delivery was built. */
    private record Delivery(DeliverRequest request, Asset row) {
    }

    /**
     * Builds the delivery of a row; when it needs the envelope of the row's
     * revision and the payload store holds none, fetches the entity again
     * first.
     *
     * @return the delivery, or empty when the row failed or is no longer due
     */
    private Optional<Delivery> built(String deliveryId, Asset row, Assignment assignment, Any secrets) {
        SinkBinding binding = assignment.binding();
        boolean refreshesAccess = assignment.sink().getSink().getRefreshesAccess();
        // A recorder may have written this row and not yet kept its envelope;
        // read the store once that write is done, or the row would look like
        // one whose envelope is lost.
        Optional<DeliverRequest> request = recorder.settled(row.getRef(),
                () -> requests.request(deliveryId, row, binding, secrets, refreshesAccess));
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
        request = requests.request(deliveryId, current.get(), binding, secrets, refreshesAccess);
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
     * @throws Overdue when the Fetch does not end within the binding's timeout
     */
    private Optional<Asset> refetch(Asset row, SinkBinding binding) {
        Connectors.Resolved connection = connectors.saved(row.getRef().getConnectionId());
        EntityRecorder.Source source = new EntityRecorder.Source(connection.registration(),
                row.getRef().getConnectionId(), "delivery-" + UUID.randomUUID(), Any.getDefaultInstance());
        Change.Builder change = Change.newBuilder().setChangeId(source.runId())
                .setOccurredAt(timestamp(Instant.now()));
        try {
            Entity entity = fetched(connection, row, binding);
            List<EntityRecorder.Recorded> recorded = recorder.record(source,
                    change.setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity).build());
            runPostHooks(source, row, recorded);
        } catch (EntityRecorder.RefusedEntity e) {
            fail(row, binding, "the entity fetched again was refused: " + e.getMessage());
            return Optional.empty();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                if (closed || waits(e)) {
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

    /**
     * Reads the entity through the connector's Fetch, with security when the row holds it.
     *
     * @throws Overdue when the Fetch does not end within the binding's timeout
     */
    private static Entity fetched(Connectors.Resolved connection, Asset row, SinkBinding binding) {
        Duration timeout = timeout(binding);
        Entity entity = null;
        try {
            Iterator<FetchResponse> frames = connection.connector()
                    .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS)
                    .fetch(FetchRequest.newBuilder().setConnection(connection.context()).setRef(row.getRef())
                            .setIncludeSecurity(row.hasAccess()).build());
            while (frames.hasNext()) {
                FetchFrame frame = frames.next().getFrame();
                if (frame.hasEntity()) {
                    entity = frame.getEntity();
                }
            }
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                throw new Overdue("connector " + connection.connectorId() + " did not answer the Fetch of "
                        + row.getAssetId() + " for binding " + binding.getBindingId() + " within " + timeout, e);
            }
            throw e;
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
        private final Duration timeout;
        private long deliveries;
        private boolean answered;
        private boolean broken;

        DeliverStream(String endpoint, Duration timeout) {
            this.endpoint = endpoint;
            this.timeout = timeout;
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

        /**
         * Sends one delivery and waits for its answer.
         *
         * @throws Overdue when the sink does not answer within the timeout; the stream is cancelled
         */
        DeliverResponse send(DeliverRequest request) {
            sent.onNext(request);
            long deadline = System.nanoTime() + timeout.toNanos();
            Object answer;
            try {
                do {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        broken = true;
                        call.cancel(null);
                        throw new Overdue("the sink did not answer delivery " + request.getDeliveryId()
                                + " of binding " + request.getBindingId() + " within " + timeout, null);
                    }
                    answer = answers.poll(Math.min(left, TimeUnit.SECONDS.toNanos(1)), TimeUnit.NANOSECONDS);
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
                throw Status.fromThrowable(failure).asRuntimeException(Status.trailersFromThrowable(failure));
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
