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
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Delivers the recorded rows to the sinks bound in the catalog
 * (sink.proto). Each binding has a worker of its own, so a sink that is
 * slow or does not answer delays only its binding. A worker reads the rows
 * of the connections its binding delivers that are due for it
 * (LedgerService.ListUndelivered), oldest row version first, skips a
 * derived row while a row it derives from is due, and sends the rest on one
 * Deliver stream to the sink, several in flight at once but never two of one
 * row, recording each outcome as it is answered (RecordDelivery). A round
 * begins with one delivery in flight and adds one with each answer, so a sink
 * that is down is asked with one row. An UNAVAILABLE or RESOURCE_EXHAUSTED
 * answer pauses the binding for RetryInfo's delay or a backoff, and so does
 * an answer that does not come within the binding's delivery_timeout, or a sink or
 * connector that refuses the core's call token; any other status, and a
 * delivery larger than the sink accepts, fails the delivery for good. Such a
 * status that ends the stream names no delivery: with several in flight, each
 * is sent again on a stream of its own.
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

    /** The most deliveries of a binding in flight at once when no number is given. */
    static final int DEFAULT_IN_FLIGHT = 16;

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
    private final int inFlight;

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
     * @param inFlight the most deliveries of a binding in flight at once
     * @param poll the longest time between two rounds
     */
    SinkDeliveries(Catalog catalog, Connectors connectors, EntityRecorder recorder, Refetches refetches,
            PayloadStore payloads, LedgerServiceGrpc.LedgerServiceBlockingStub ledger,
            LedgerServiceGrpc.LedgerServiceStub ledgerWatch,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite, AccessRefresh accessRefresh,
            int inFlight, Duration poll) {
        super("binding", ledgerWatch, poll);
        this.catalog = catalog;
        this.connectors = connectors;
        this.recorder = recorder;
        this.refetches = refetches;
        this.requests = new DeliveryRequests(ledger, payloads);
        this.ledger = ledger;
        this.ledgerWrite = ledgerWrite;
        this.accessRefresh = accessRefresh;
        this.inFlight = inFlight;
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

    /** Delivers the due rows of the connections to one binding. */
    @Override
    void round(Worker worker, Assignment assignment) {
        try (Round round = new Round(worker, assignment)) {
            round.run();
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

    /**
     * One round of a binding, on one stream opened at the first delivery. A
     * round that settled a row after it held one back wakes the worker again,
     * since no write of the ledger tells of it, and so does one that passed
     * over a row written again while its earlier version was in flight.
     */
    private final class Round implements AutoCloseable {

        private final Worker worker;
        private final Assignment assignment;
        private final SinkBinding binding;
        /** How many deliveries may be in flight now. */
        private int window = 1;
        private Any secrets;
        private DeliverStream<Asset> stream;
        private boolean held;
        private boolean again;

        Round(Worker worker, Assignment assignment) {
            this.worker = worker;
            this.assignment = assignment;
            this.binding = assignment.binding();
        }

        /** Delivers until nothing is due; a failure that is not a row's ends the round. */
        void run() {
            try {
                for (String connectionId : assignment.connections()) {
                    deliver(connectionId);
                }
                while (unanswered() > 0) {
                    settleNext();
                }
            } catch (RuntimeException e) {
                settleRest(e);
                throw e;
            }
        }

        private void deliver(String connectionId) {
            String token = "";
            do {
                // What the page says of a row whose earlier version is in flight is out of date once that is answered.
                Set<String> inFlightBefore = stream == null ? Set.of() : stream.unanswered().stream()
                        .map(sent -> sent.kept().getAssetId()).collect(Collectors.toSet());
                ListUndeliveredResponse page = ledger.listUndelivered(due(binding, connectionId, token));
                for (Asset row : page.getAssetsList()) {
                    while (unanswered() > 0 && (stream.ready() || unanswered() >= window)) {
                        settleNext();
                    }
                    if (worker.superseded(assignment)) {
                        return;
                    }
                    if (inFlightBefore.contains(row.getAssetId())) {
                        again = true;
                    } else if (requests.held(row, binding, assignment.connections())) {
                        held = true;
                    } else {
                        send(row);
                    }
                }
                token = page.getNextPageToken();
            } while (!token.isEmpty() && !worker.superseded(assignment));
        }

        private int unanswered() {
            return stream == null ? 0 : stream.size();
        }

        private DeliverStream<Asset> open() {
            return new DeliverStream<>(connectors.channel(assignment.sink().getEndpoint()), call(),
                    timeout(binding), SinkDeliveries.this::closed);
        }

        private void send(Asset row) {
            if (secrets == null) {
                secrets = catalog.bindingSecrets(binding.getBindingId());
            }
            // With nothing in flight, what can be read is the end of the stream.
            if (stream != null && (stream.broken() || stream.size() == 0 && stream.ready())) {
                stream.close();
                stream = null;
            }
            if (stream == null) {
                stream = open();
            }
            Optional<Delivery> delivery = built(stream.nextId(), row, assignment, secrets);
            if (delivery.isPresent()) {
                stream.send(delivery.get().request(), delivery.get().row());
            }
        }

        /** Waits for an answer and records its outcome. */
        private void settleNext() {
            DeliverStream.Answered<Asset> answer;
            try {
                answer = stream.next();
            } catch (StatusRuntimeException e) {
                if (closed() || waits(e)) {
                    throw e;
                }
                streamFailed(e);
                return;
            }
            settle(answer);
        }

        /**
         * Settles the deliveries that were in flight on a stream that ended
         * with a status that is not retried. One alone is at fault, unless a
         * gRPC server reset the stream without a reason (CANCELLED), as it
         * does when it refuses a message on a stream it has answered on. That
         * one, and each of several, is sent again alone on a new stream, where
         * the refusal carries its status.
         */
        private void streamFailed(StatusRuntimeException failure) {
            List<DeliverStream.Sent<Asset>> sent = stream.unanswered();
            if (sent.size() == 1
                    && !(stream.answered() && failure.getStatus().getCode() == Status.Code.CANCELLED)) {
                refused(sent.getFirst().kept(), failure);
            } else {
                sent.forEach(this::sendAlone);
            }
            stream.close();
            stream = null;
        }

        private void sendAlone(DeliverStream.Sent<Asset> sent) {
            DeliverStream.Answered<Asset> answer;
            try (DeliverStream<Asset> alone = open()) {
                alone.send(sent.request(), sent.kept());
                answer = alone.next();
            } catch (StatusRuntimeException e) {
                if (closed() || waits(e)) {
                    throw e;
                }
                refused(sent.kept(), e);
                return;
            }
            settle(answer);
        }

        /** Records the failure of a row whose delivery ended its stream. */
        private void refused(Asset row, StatusRuntimeException failure) {
            Status status = failure.getStatus();
            failed(row, (GrpcTransport.messageTooLarge(status) ? "the delivery is larger than the sink accepts: "
                    : "the Deliver stream failed: ") + status.getCode() + ": " + status.getDescription());
        }

        private void settle(DeliverStream.Answered<Asset> answer) {
            Asset row = answer.delivery();
            DeliverResponse response = answer.response();
            switch (response.getOutcomeCase()) {
                case ACK -> {
                    record(row, binding, response.getAck());
                    worker.done();
                    settled();
                }
                case ERROR -> {
                    StatusRuntimeException error = StatusProto.toStatusRuntimeException(response.getError());
                    if (Retries.retryable(error.getStatus())) {
                        throw error;
                    }
                    failed(row, error.getStatus().getCode() + ": " + response.getError().getMessage());
                }
                default -> failed(row, "the sink answered delivery " + response.getDeliveryId()
                        + " with no outcome");
            }
        }

        private void failed(Asset row, String message) {
            fail(row, binding, message);
            worker.lift();
            settled();
        }

        private void settled() {
            again |= held;
            window = Math.min(inFlight, window + 1);
        }

        /**
         * Records the answers to what is still in flight when the round fails,
         * so that a row the sink has taken is not sent again; a delivery that
         * is not answered well stays due.
         */
        private void settleRest(RuntimeException failure) {
            while (!closed() && unanswered() > 0 && !stream.broken()) {
                try {
                    settle(stream.next());
                } catch (RuntimeException e) {
                    if (e != failure) {
                        failure.addSuppressed(e);
                    }
                }
            }
        }

        @Override
        public void close() {
            if (stream != null) {
                stream.close();
            }
            if (again) {
                worker.wake();
            }
        }
    }
}
