package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DeliveryPause;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ListUndeliveredResponse;
import ai.pipestream.integration.v1.RecordDeliveryRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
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
final class SinkDeliveries extends LedgerWorkers<SinkDeliveries.Assignment> {

    /** Deadline of a delivery's answer, and of a Fetch for one, for a binding that names no delivery_timeout. */
    static final Duration DEFAULT_DELIVERY_TIMEOUT = Duration.ofMinutes(10);

    private static final System.Logger LOG = System.getLogger(SinkDeliveries.class.getName());

    /** What a worker delivers: the binding as stored, its sink and the connections whose rows it receives. */
    record Assignment(SinkBinding binding, SinkRegistration sink, List<String> connections) {
    }

    private final Catalog catalog;
    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final Refetches refetches;
    private final DeliveryRequests requests;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final AccessRefresh accessRefresh;

    /**
     * Creates the deliverer; nothing is delivered until {@link #start}.
     *
     * @param catalog where the sinks and bindings are kept
     * @param connectors gives the channels to the sinks
     * @param recorder tells when the envelope of a row is kept
     * @param refetches fetches an entity again whose envelope is missing
     * @param payloads holds the recorded envelopes
     * @param ledger the ledger's read stub
     * @param ledgerWatch the ledger's async stub, watched for the rows written
     * @param ledgerWrite records the outcomes
     * @param accessRefresh refreshes the connections of bindings with resolve_access after a restart
     * @param poll the longest time between two rounds
     */
    SinkDeliveries(Catalog catalog, Connectors connectors, EntityRecorder recorder, Refetches refetches,
            PayloadStore payloads, LedgerServiceGrpc.LedgerServiceBlockingStub ledger,
            LedgerServiceGrpc.LedgerServiceStub ledgerWatch,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite, AccessRefresh accessRefresh,
            Duration poll) {
        super("binding", ledgerWatch, poll);
        this.catalog = catalog;
        this.connectors = connectors;
        this.recorder = recorder;
        this.refetches = refetches;
        this.requests = new DeliveryRequests(ledger, payloads);
        this.ledger = ledger;
        this.ledgerWrite = ledgerWrite;
        this.accessRefresh = accessRefresh;
    }

    /** Refreshes the access the bindings with resolve_access need. */
    @Override
    void prepare() {
        try {
            accessRefresh.everyConnection();
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "refreshing access at start failed: {0}", e.toString());
        }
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
        Optional<Standing> standing = standing(bindingId);
        standing.map(Standing::doneAt).ifPresent(at -> state.setLastDeliveredAt(timestamp(at)));
        Pause pause = standing.map(Standing::pause).orElse(null);
        if (pause != null) {
            state.setState(DeliveryState.DELIVERY_STATE_PAUSED).setPause(DeliveryPause.newBuilder()
                    .setFirstFailureAt(timestamp(pause.since())).setNextTryAt(timestamp(pause.until()))
                    .setFailedTries(pause.tries()).setLastFailure(pause.failure()));
        }
        return state.build();
    }

    /** Every binding whose sink is registered, with the connections it delivers. */
    @Override
    Map<String, Assignment> assignments() {
        List<SinkBinding> bindings = SinkBindings.all(catalog);
        if (bindings.isEmpty()) {
            return Map.of();
        }
        Map<String, SinkRegistration> sinks = catalog.listSinks().getSinksList().stream()
                .collect(Collectors.toMap(sink -> sink.getSink().getSinkId(), Function.identity()));
        List<String> connections = SinkBindings.connections(catalog, "");
        Map<String, Assignment> assignments = new HashMap<>();
        for (SinkBinding binding : bindings) {
            SinkRegistration sink = sinks.get(binding.getSinkId());
            if (sink != null) {
                assignments.put(binding.getBindingId(), new Assignment(binding, sink, connections.stream()
                        .filter(connectionId -> SinkBindings.delivers(binding, connectionId, bindings)).toList()));
            }
        }
        return assignments;
    }

    /**
     * Delivers the due rows of the connections to one binding, on one stream
     * opened at the first. A round that settled a row after it held one back
     * wakes the worker again, since no write of the ledger tells of it.
     */
    @Override
    void round(Worker worker, Assignment assignment) {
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
                worker.wake();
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
            if (closed() || waits(e)) {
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
                worker.done();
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
            if (closed() || !stream.answered || e.getStatus().getCode() != Status.Code.CANCELLED) {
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
        Asset current;
        try {
            current = refetches.refetch(row, timeout(binding), "binding " + binding.getBindingId());
        } catch (Refetches.Unreadable e) {
            if (!closed()) {
                fail(row, binding, e.getMessage());
            }
            return Optional.empty();
        }
        if (!DeliveryRequests.due(current, binding)) {
            return Optional.empty();
        }
        request = requests.request(deliveryId, current, binding, secrets, refreshesAccess);
        if (request.isEmpty()) {
            fail(current, binding, "the payload store holds no envelope of revision "
                    + current.getRevisionId() + " and Fetch did not return it");
            return Optional.empty();
        }
        return Optional.of(new Delivery(request.get(), current));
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

        private final Context.CancellableContext call = call();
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
                    if (closed()) {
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
