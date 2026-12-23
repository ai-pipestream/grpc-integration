package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.entity.SinkDeliveryTest.FakeSink;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeleteSinkBindingRequest;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryPause;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.ListSinkBindingStatesResponse;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.DebugInfo;
import com.google.rpc.RetryInfo;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The per-binding delivery workers over a real catalog, ledger and payload store, to two fake sinks. */
class SinkDeliveryWorkersTest {

    private static final String SILENT = "a-silent";
    private static final String ANSWERING = "b-answering";

    private final WritingConnector connector = new WritingConnector();
    private final FakeSink sink = new FakeSink();
    private final FakeSink other = new FakeSink("other-sink");
    private final List<Server> sinkServers = new ArrayList<>();
    private final List<String> sinkEndpoints = new ArrayList<>();
    private CoreFixture core;
    private EntityRecorder recorder;
    private EntityRecorder.Source source;
    private SinkDeliveries deliveries;
    private Handler logHandler;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        for (FakeSink one : List.of(sink, other)) {
            String name = InProcessServerBuilder.generateName();
            sinkServers.add(InProcessServerBuilder.forName(name).addService(one).build().start());
            sinkEndpoints.add(name);
            core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(name).build());
        }
        recorder = new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads);
        source = source(CoreFixture.CONNECTION);
        deliveries = core.service.deliveries();
    }

    @AfterEach
    void stop() {
        if (logHandler != null) {
            Logger.getLogger(SinkDeliveries.class.getName()).removeHandler(logHandler);
        }
        core.close();
        sinkServers.forEach(Server::shutdownNow);
    }

    private EntityRecorder.Source source(String connectionId) {
        ConnectorRegistration registration = core.catalog.listConnectors().getConnectors(0);
        return new EntityRecorder.Source(registration, connectionId, "run-1", Any.getDefaultInstance());
    }

    private SinkBinding bind(String bindingId, String sinkId, Consumer<SinkBinding.Builder> more) {
        SinkBinding.Builder binding = SinkBinding.newBuilder().setBindingId(bindingId).setSinkId(sinkId)
                .setConnectionId(CoreFixture.CONNECTION);
        more.accept(binding);
        return core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(binding).build())
                .getBinding();
    }

    private void bind(String bindingId, String sinkId) {
        bind(bindingId, sinkId, binding -> { });
    }

    /** The rows of the test's connection. */
    private List<Asset> rows() {
        List<Asset> rows = new ArrayList<>();
        String token = "";
        do {
            ListAssetsResponse page = core.ledger.listAssets(ListAssetsRequest.newBuilder()
                    .setConnectionId(CoreFixture.CONNECTION).setPageToken(token).build());
            rows.addAll(page.getAssetsList());
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return rows;
    }

    /** How many rows a binding has acknowledged at their current row version. */
    private long delivered(String bindingId) {
        return rows().stream().filter(row -> row.getDeliveriesList().stream()
                .anyMatch(entry -> entry.getBindingId().equals(bindingId)
                        && entry.getDeliveredRowVersion() == row.getRowVersion())).count();
    }

    /** The rows the ledger lists as still to deliver to a binding. */
    private List<Asset> undelivered(SinkBinding binding) {
        List<Asset> rows = new ArrayList<>();
        String token = "";
        do {
            var page = core.ledger.listUndelivered(ListUndeliveredRequest.newBuilder()
                    .setConnectionId(CoreFixture.CONNECTION).setBindingId(binding.getBindingId())
                    .addAllKinds(binding.getKindsList()).setAfterPosition(binding.getStartPosition())
                    .setResolveAccess(binding.getResolveAccess()).setPageToken(token).build());
            rows.addAll(page.getAssetsList());
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return rows;
    }

    private static List<String> nativeIds(List<DeliverRequest> requests) {
        return requests.stream().map(request -> request.getChange().getEntity().getRef().getNativeId()).toList();
    }

    /** Waits until a condition holds, failing after 30 seconds. */
    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("waiting for " + what).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    /** How the core lists one binding. */
    private SinkBindingState state(String bindingId) {
        ListSinkBindingStatesResponse listed = core.stub.listSinkBindingStates(ListSinkBindingStatesRequest
                .newBuilder().addBindingIds(bindingId).build());
        assertThat(listed.getStatesList()).extracting(SinkBindingState::getBindingId).containsExactly(bindingId);
        assertThat(listed.getNextPageToken()).isEmpty();
        return listed.getStates(0);
    }

    private static Instant at(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    /** An answer of a sink that is not available, with details. */
    private static Function<DeliverRequest, DeliverResponse> busy(Message... details) {
        com.google.rpc.Status.Builder status = com.google.rpc.Status.newBuilder().setCode(Code.UNAVAILABLE_VALUE)
                .setMessage("busy");
        for (Message detail : details) {
            status.addDetails(Any.pack(detail));
        }
        return request -> DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId()).setError(status)
                .build();
    }

    private static RetryInfo retryIn(long seconds) {
        return RetryInfo.newBuilder().setRetryDelay(Duration.newBuilder().setSeconds(seconds)).build();
    }

    /** What the deliverer logs from now on, until the test ends. */
    private List<LogRecord> logged() {
        List<LogRecord> logged = new CopyOnWriteArrayList<>();
        logHandler = new Handler() {
            @Override
            public void publish(LogRecord entry) {
                logged.add(entry);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger.getLogger(SinkDeliveries.class.getName()).addHandler(logHandler);
        return logged;
    }

    @Test
    void aSinkThatCannotBeReachedPausesItsBindingWithAWarningThatNamesItTheStatusAndTheWait() throws Exception {
        List<LogRecord> logged = logged();
        sinkServers.getFirst().shutdownNow();
        bind(SILENT, "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));

        core.service.startDeliveries();

        await("the binding paused", () -> deliveries.backoff(SILENT).isPresent());
        await("the pause logged", () -> logged.stream().anyMatch(entry -> entry.getLevel() == Level.WARNING
                && entry.getMessage().contains("is paused") && SILENT.equals(entry.getParameters()[0])
                && entry.getParameters()[1] instanceof java.time.Duration
                && String.valueOf(entry.getParameters()[2]).startsWith("UNAVAILABLE")));
        assertThat(logged).noneMatch(entry -> String.valueOf(entry.getParameters()[2]).contains("\tat "));
    }

    @Test
    void aBindingWhoseSinkCannotBeReachedIsListedAsPausedUntilARowIsDelivered() throws Exception {
        sinkServers.getFirst().shutdownNow();
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));

        Instant before = Instant.now();
        deliveries.deliverDue();
        Instant after = Instant.now();

        SinkBindingState first = state("b1");
        assertThat(first.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
        assertThat(first.hasLastDeliveredAt()).isFalse();
        DeliveryPause pause = first.getPause();
        assertThat(at(pause.getFirstFailureAt())).isBetween(before, after);
        assertThat(at(pause.getNextTryAt())).isEqualTo(at(pause.getFirstFailureAt()).plusSeconds(1));
        assertThat(pause.getFailedTries()).isEqualTo(1);
        assertThat(pause.getLastFailure().getCode()).isEqualTo(Code.UNAVAILABLE_VALUE);
        assertThat(pause.getLastFailure().getMessage()).isNotBlank()
                .doesNotContain("\tat ", "\n", "Exception", "cause=");

        await("the second try", () -> {
            deliveries.deliverDue();
            return state("b1").getPause().getFailedTries() == 2;
        });
        DeliveryPause longer = state("b1").getPause();
        assertThat(longer.getFirstFailureAt()).isEqualTo(pause.getFirstFailureAt());
        assertThat(at(longer.getNextTryAt())).isAfterOrEqualTo(at(pause.getNextTryAt()).plusSeconds(2));

        sinkServers.add(InProcessServerBuilder.forName(sinkEndpoints.getFirst()).addService(sink).build().start());
        await("the row delivered once the sink is back", () -> {
            deliveries.deliverDue();
            return delivered("b1") == 1;
        });

        SinkBindingState back = state("b1");
        assertThat(back.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING);
        assertThat(back.hasPause()).isFalse();
        assertThat(at(back.getLastDeliveredAt())).isBetween(at(longer.getNextTryAt()), Instant.now());
    }

    @Test
    void aBindingWhoseSinkDoesNotAnswerIsListedAsPausedWithADeadline() {
        sink.silent = true;
        bind("b1", "fake-sink", binding -> binding.setDeliveryTimeout(Duration.newBuilder().setNanos(300_000_000)));
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));

        deliveries.deliverDue();

        assertThat(state("b1").getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
        assertThat(state("b1").getPause().getLastFailure()).isEqualTo(com.google.rpc.Status.newBuilder()
                .setCode(Code.DEADLINE_EXCEEDED_VALUE)
                .setMessage("the sink did not answer delivery 1 of binding b1 within PT0.3S").build());
    }

    @Test
    void aPausedBindingIsListedWithTheDelayItsSinkAskedForAndNoneOfTheDetailsOfTheFailure() {
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));
        sink.answers.add(busy(retryIn(90), DebugInfo.newBuilder().addStackEntries("at sink.py:12").build()));

        deliveries.deliverDue();

        DeliveryPause pause = state("b1").getPause();
        assertThat(at(pause.getNextTryAt())).isEqualTo(at(pause.getFirstFailureAt()).plusSeconds(90));
        assertThat(pause.getLastFailure()).isEqualTo(com.google.rpc.Status.newBuilder()
                .setCode(Code.UNAVAILABLE_VALUE).setMessage("busy").build());
    }

    @Test
    void aBindingThatNeverFailedIsListedAsDelivering() {
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));
        assertThat(state("b1")).isEqualTo(SinkBindingState.newBuilder().setBindingId("b1")
                .setState(DeliveryState.DELIVERY_STATE_DELIVERING).build());

        Instant before = Instant.now();
        deliveries.deliverDue();
        SinkBindingState delivered = state("b1");
        deliveries.deliverDue();

        assertThat(delivered.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING);
        assertThat(delivered.hasPause()).isFalse();
        assertThat(at(delivered.getLastDeliveredAt())).isBetween(before, Instant.now());
        assertThat(state("b1")).isEqualTo(delivered);
    }

    @Test
    void aRowDeliveredEndsTheStreakOfFailedTriesWhileTheWaitGoesOnGrowing() {
        List<SinkBindingState> during = new CopyOnWriteArrayList<>();
        bind("b1", "fake-sink");
        for (int i = 1; i <= 3; i++) {
            recorder.record(source, upsert("c" + i, page("P" + i, "r1", i)));
        }
        sink.answers.add(busy(retryIn(0)));
        sink.answers.add(busy(retryIn(0)));
        deliveries.deliverDue();
        deliveries.deliverDue();
        assertThat(state("b1").getPause().getFailedTries()).isEqualTo(2);

        sink.answers.add(SinkDeliveryTest::ack);
        sink.answers.add(request -> {
            during.add(state("b1"));
            return SinkDeliveryTest.ack(request);
        });
        sink.answers.add(busy());
        deliveries.deliverDue();

        assertThat(during).singleElement().satisfies(state -> {
            assertThat(state.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING);
            assertThat(state.hasPause()).isFalse();
            assertThat(state.hasLastDeliveredAt()).isTrue();
        });
        SinkBindingState again = state("b1");
        assertThat(again.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
        assertThat(again.getPause().getFailedTries()).isEqualTo(1);
        assertThat(at(again.getPause().getFirstFailureAt())).isAfterOrEqualTo(at(again.getLastDeliveredAt()));
        assertThat(at(again.getPause().getNextTryAt()))
                .isEqualTo(at(again.getPause().getFirstFailureAt()).plusSeconds(4));
        assertThat(delivered("b1")).isEqualTo(2);
    }

    @Test
    void aRowTheSinkRefusesForGoodEndsThePauseAndIsNoDelivery() {
        List<SinkBindingState> during = new CopyOnWriteArrayList<>();
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 1)));
        recorder.record(source, upsert("c2", page("P2", "r1", 2)));
        sink.answers.add(busy(retryIn(0)));
        deliveries.deliverDue();

        sink.answers.add(request -> DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId())
                .setError(com.google.rpc.Status.newBuilder().setCode(Code.INVALID_ARGUMENT_VALUE)).build());
        sink.answers.add(request -> {
            during.add(state("b1"));
            return SinkDeliveryTest.ack(request);
        });
        deliveries.deliverDue();

        assertThat(during).containsExactly(SinkBindingState.newBuilder().setBindingId("b1")
                .setState(DeliveryState.DELIVERY_STATE_DELIVERING).build());
        assertThat(state("b1").hasLastDeliveredAt()).isTrue();
    }

    @Test
    void bindingStatesArePagedInIdOrderAndABindingTheCatalogDoesNotHoldIsNotFound() {
        for (String bindingId : List.of("b3", "b1", "b2")) {
            bind(bindingId, "fake-sink");
            bind(bindingId + "-other", "other-sink");
        }
        ListSinkBindingStatesRequest two = ListSinkBindingStatesRequest.newBuilder().setPageSize(2).build();

        ListSinkBindingStatesResponse first = core.stub.listSinkBindingStates(two);
        core.catalog.deleteSinkBinding(DeleteSinkBindingRequest.newBuilder().setBindingId("b1-other").build());
        ListSinkBindingStatesResponse second = core.stub.listSinkBindingStates(two.toBuilder()
                .setPageToken(first.getNextPageToken()).build());
        ListSinkBindingStatesResponse third = core.stub.listSinkBindingStates(two.toBuilder()
                .setPageToken(second.getNextPageToken()).build());
        ListSinkBindingStatesResponse named = core.stub.listSinkBindingStates(ListSinkBindingStatesRequest
                .newBuilder().addAllBindingIds(List.of("b3", "b1", "b3")).build());

        assertThat(first.getStatesList()).extracting(SinkBindingState::getBindingId).containsExactly("b1", "b1-other");
        assertThat(second.getStatesList()).extracting(SinkBindingState::getBindingId)
                .containsExactly("b2", "b2-other");
        assertThat(third.getStatesList()).extracting(SinkBindingState::getBindingId)
                .containsExactly("b3", "b3-other");
        assertThat(third.getNextPageToken()).isEmpty();
        assertThat(named.getStatesList()).extracting(SinkBindingState::getBindingId).containsExactly("b1", "b3");
        assertThat(refused(ListSinkBindingStatesRequest.newBuilder().addBindingIds("b1").addBindingIds("b1-other")))
                .satisfies(status -> {
                    assertThat(status.getCode()).isEqualTo(Status.Code.NOT_FOUND);
                    assertThat(status.getDescription()).isEqualTo("binding b1-other not found");
                });
        assertThat(refused(ListSinkBindingStatesRequest.newBuilder().setPageSize(-1)).getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    /** What the core refuses a listing with. */
    private Status refused(ListSinkBindingStatesRequest.Builder request) {
        return catchThrowableOfType(StatusRuntimeException.class,
                () -> core.stub.listSinkBindingStates(request.build())).getStatus();
    }

    @Test
    void aSinkThatNeverAnswersDelaysOnlyItsOwnBindingWhichIsPausedAndKeepsItsRowsDue() throws Exception {
        int count = 40;
        List<LogRecord> logged = logged();
        sink.silent = true;
        SinkBinding silent = bind(SILENT, "fake-sink",
                binding -> binding.setDeliveryTimeout(Duration.newBuilder().setNanos(300_000_000)));
        bind(ANSWERING, "other-sink");
        for (int i = 0; i < count; i++) {
            recorder.record(source, upsert("c" + i, page("P" + i, "r1", i)));
        }

        core.service.startDeliveries();

        await("every row delivered to the answering binding", () -> delivered(ANSWERING) == count);
        assertThat(other.received).hasSize(count);
        assertThat(delivered(SILENT)).isZero();

        await("the silent binding paused", () -> deliveries.backoff(SILENT).isPresent());
        await("the unanswered stream cancelled", () -> sink.cancelled.get() >= 1);
        await("the pause logged with its binding and its wait", () -> logged.stream().anyMatch(
                entry -> entry.getLevel() == Level.WARNING && entry.getMessage().contains("is paused")
                        && entry.getParameters() != null && SILENT.equals(entry.getParameters()[0])
                        && entry.getParameters()[1] instanceof java.time.Duration));
        await("the unanswered delivery sent again", () -> sink.received.size() >= 2);
        assertThat(sink.received.get(1).getChange().getChangeId())
                .isEqualTo(sink.received.get(0).getChange().getChangeId());
        await("a longer pause after the second unanswered delivery",
                () -> deliveries.backoff(SILENT).equals(Optional.of(java.time.Duration.ofSeconds(4))));
        assertThat(deliveries.backoff(ANSWERING)).isEmpty();
        assertThat(delivered(SILENT)).isZero();
        assertThat(undelivered(silent)).hasSize(count);
        assertThat(rows()).allSatisfy(row -> assertThat(row.getDeliveriesList())
                .extracting(entry -> entry.getBindingId()).containsExactly(ANSWERING));

        sink.silent = false;

        await("every row delivered once the sink answers", () -> delivered(SILENT) == count);
        await("the pause lifted", () -> deliveries.backoff(SILENT).isEmpty());
        assertThat(undelivered(silent)).isEmpty();
    }

    @Test
    void aConnectorThatNeverAnswersTheFetchOfAMissingEnvelopePausesTheBindingAndTheRowStaysDue() throws Exception {
        SinkBinding binding = bind("b1", "fake-sink",
                more -> more.setDeliveryTimeout(Duration.newBuilder().setNanos(300_000_000)));
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        core.payloads.remove(rows().getFirst().getAssetId());
        connector.fetched = page("P1", "r1", 5);
        connector.fetchSilent = true;

        core.service.startDeliveries();

        await("the binding paused", () -> deliveries.backoff("b1").isPresent());
        com.google.rpc.Status failure = state("b1").getPause().getLastFailure();
        assertThat(failure.getCode()).isEqualTo(Code.DEADLINE_EXCEEDED_VALUE);
        assertThat(failure.getMessage()).isEqualTo("connector fake did not answer the Fetch of "
                + rows().getFirst().getAssetId() + " for binding b1 within PT0.3S");
        await("the entity fetched once more after the pause", () -> connector.fetchDeadlines.size() >= 2);
        await("a longer pause after the second unanswered Fetch",
                () -> deliveries.backoff("b1").equals(Optional.of(java.time.Duration.ofSeconds(4))));
        assertThat(rows().getFirst().getDeliveriesList()).isEmpty();
        assertThat(undelivered(binding)).hasSize(1);
        assertThat(sink.received).isEmpty();

        connector.fetchSilent = false;

        await("the row delivered once the connector answers", () -> delivered("b1") == 1);
        await("the pause lifted", () -> deliveries.backoff("b1").isEmpty());
        assertThat(nativeIds(sink.received)).containsExactly("P1");
    }

    @Test
    void anEntityIsFetchedAgainWithinTheBindingsDeliveryTimeoutOrTheDefault() {
        bind("b1", "fake-sink", more -> more.setDeliveryTimeout(Duration.newBuilder().setSeconds(90)));
        bind("b2", "other-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        String assetId = rows().getFirst().getAssetId();
        connector.fetched = page("P1", "r1", 5);

        core.payloads.remove(assetId);
        deliveries.deliverDue();

        assertThat(delivered("b1")).isEqualTo(1);
        assertThat(delivered("b2")).isEqualTo(1);
        recorder.record(source, upsert("c2", page("P1", "r2", 6)));
        bind("b1", "fake-sink", more -> more.addKinds("group"));
        connector.fetched = page("P1", "r2", 6);
        core.payloads.remove(assetId);
        deliveries.deliverDue();

        assertThat(delivered("b2")).isEqualTo(1);
        assertThat(connector.fetchDeadlines).hasSize(2);
        assertThat(connector.fetchDeadlines.get(0).orElseThrow().timeRemaining(TimeUnit.SECONDS)).isBetween(30L, 90L);
        assertThat(connector.fetchDeadlines.get(1).orElseThrow().timeRemaining(TimeUnit.SECONDS))
                .isBetween(540L, 600L);
    }

    @Test
    void closingWhileAnEntityIsFetchedAgainLeavesItsRowDue() throws Exception {
        SinkBinding binding = bind("b1", "fake-sink", more -> { });
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        core.payloads.remove(rows().getFirst().getAssetId());
        connector.fetchSilent = true;
        core.service.startDeliveries();
        await("the Fetch in flight", () -> connector.fetchDeadlines.size() == 1);

        deliveries.close();

        assertThat(core.ledgerWrites).doesNotContain("RecordDelivery");
        assertThat(undelivered(binding)).hasSize(1);
    }

    @Test
    void closingStopsAWorkerThatWaitsForAnAnswerAndCancelsItsStream() throws Exception {
        sink.silent = true;
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        core.service.startDeliveries();
        await("the delivery in flight", () -> sink.received.size() == 1);

        long before = System.nanoTime();
        deliveries.close();

        assertThat(java.time.Duration.ofNanos(System.nanoTime() - before)).isLessThan(java.time.Duration.ofSeconds(5));
        await("the stream cancelled", () -> sink.cancelled.get() == 1);
        assertThat(delivered("b1")).isZero();
    }

    @Test
    void rowsAreDeliveredOldestRowVersionFirst() {
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P2", "r1", 1)));
        recorder.record(source, upsert("c2", page("P3", "r1", 2)));
        recorder.record(source, upsert("c3", page("P1", "r1", 3)));
        recorder.record(source, upsert("c4", page("P2", "r2", 4)));

        deliveries.deliverDue();

        assertThat(nativeIds(sink.received)).containsExactly("P3", "P1", "P2");
        assertThat(sink.received.get(2).getChange().getEntity().getRevisionId()).isEqualTo("r2");
        assertThat(sink.received).extracting(request -> request.getChange().getRowVersion()).isSorted();
    }

    @Test
    void aBindingWhoseKindsChangeReceivesTheRowsItNowTakes() {
        bind("b1", "fake-sink", binding -> binding.addKinds("page"));
        recorder.record(source, upsert("g1", Entity.newBuilder().setRef(ref("group", "G1")).setRevisionId("g-r1")
                .setObservedAt(READ_AT).setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build())).build()));
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));

        deliveries.deliverDue();
        assertThat(nativeIds(sink.received)).containsExactly("P1");

        bind("b1", "fake-sink");
        deliveries.deliverDue();
        assertThat(nativeIds(sink.received)).containsExactly("P1", "G1");

        bind("b1", "fake-sink", binding -> binding.addKinds("group"));
        recorder.record(source, upsert("c2", page("P1", "r2", 6)));
        deliveries.deliverDue();
        assertThat(nativeIds(sink.received)).containsExactly("P1", "G1");

        bind("b1", "fake-sink");
        deliveries.deliverDue();
        assertThat(nativeIds(sink.received)).containsExactly("P1", "G1", "P1");
    }

    @Test
    void aDeletedBindingReceivesNothingMoreAndIsNoLongerPaused() {
        bind("b1", "fake-sink");
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        recorder.record(source, upsert("c2", page("P2", "r1", 6)));
        sink.answers.add(SinkDeliveryTest::ack);
        sink.answers.add(request -> ai.pipestream.integration.v1.DeliverResponse.newBuilder()
                .setDeliveryId(request.getDeliveryId()).setError(com.google.rpc.Status.newBuilder()
                        .setCode(com.google.rpc.Code.UNAVAILABLE_VALUE).setMessage("busy")).build());

        deliveries.deliverDue();
        assertThat(sink.received).hasSize(2);
        assertThat(deliveries.backoff("b1")).contains(java.time.Duration.ofSeconds(2));

        core.catalog.deleteSinkBinding(DeleteSinkBindingRequest.newBuilder().setBindingId("b1").build());
        deliveries.deliverDue();

        assertThat(deliveries.backoff("b1")).isEmpty();
        assertThat(sink.received).hasSize(2);
    }

    @Test
    void workersStartAndStopWithTheirBindingsWhileDeliveriesRun() throws Exception {
        bind("b1", "fake-sink");
        core.service.startDeliveries();
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        await("the row delivered to the first binding", () -> delivered("b1") == 1);

        core.catalog.deleteSinkBinding(DeleteSinkBindingRequest.newBuilder().setBindingId("b1").build());
        bind("b2", "other-sink", binding -> binding.setBackfill(true));
        recorder.record(source, upsert("c2", page("P2", "r1", 6)));
        await("both rows delivered to the binding put while running", () -> delivered("b2") == 2);
        recorder.record(source, upsert("c3", page("P3", "r1", 7)));
        await("the next row delivered to it", () -> delivered("b2") == 3);

        assertThat(nativeIds(other.received)).containsExactly("P1", "P2", "P3");
        assertThat(nativeIds(sink.received)).doesNotContain("P3");
        assertThat(deliveries.backoff("b1")).isEmpty();
    }

    @Test
    void aDerivedRowDoesNotWaitForASourceOfAConnectionItsBindingDoesNotDeliver() {
        core.catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-2").setConnectorId("fake").setDisplayName("Two")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
        bind("b1", "fake-sink");
        EntityRef elsewhere = ref("page", "X1").toBuilder().setConnectionId("conn-2").build();
        Entity far = page("X1", "x-r1", 5);
        recorder.record(source("conn-2"), upsert("x1", far.toBuilder().setRef(elsewhere)
                .setScope(far.getScope().toBuilder().setConnectionId("conn-2")).clearParents()
                .addParents(far.getParents(0).toBuilder().setConnectionId("conn-2")).build()));
        EntityRevision subject = EntityRevision.newBuilder().setRef(elsewhere).setRevisionId("x-r1").build();
        Lineage lineage = Lineage.newBuilder().addDerivedFrom(subject).setProducedBy(Action.ACTION_EXTRACT)
                .setProducerKind(ProducerKind.PRODUCER_KIND_HOOK).setProducerId("digester").setProducerVersion("1")
                .setDepth(1).build();
        Entity digest = Entity.newBuilder().setRef(ref("digest", "D1")).setRevisionId("d-D1").setFingerprint("f-D1")
                .setObservedAt(READ_AT).setLineage(lineage)
                .setPayload(Any.pack(Duration.newBuilder().setSeconds(3).build())).build();
        Asset row = core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder()
                .setRef(digest.getRef()).setRevisionId(digest.getRevisionId()).setFingerprint(digest.getFingerprint())
                .setRunId("run-1").setObservedAt(READ_AT).setLineage(lineage)).build()).getAsset();
        core.payloads.put(row.getAssetId(), digest);

        deliveries.deliverDue();

        assertThat(nativeIds(sink.received)).containsExactly("D1");
        assertThat(sink.received.getFirst().getSources(0).getRevision()).isEqualTo(subject);
        assertThat(sink.received.getFirst().getSources(0).hasAccession()).isFalse();
    }

    @Test
    void rowsRecordedWhileTwoBindingsDeliverReachEachBindingOnceInRowVersionOrder() throws Exception {
        int writers = 4;
        int each = 100;
        bind("b1", "fake-sink");
        bind("b2", "other-sink");
        core.service.startDeliveries();

        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> writing = new ArrayList<>();
            for (int writer = 0; writer < writers; writer++) {
                int w = writer;
                writing.add(threads.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        recorder.record(source, upsert("c" + w + "-" + i, page("P" + w + "-" + i, "r1", i)));
                    }
                }));
            }
            for (Future<?> one : writing) {
                one.get();
            }
        }

        await("every row delivered to both bindings",
                () -> delivered("b1") == writers * each && delivered("b2") == writers * each);
        for (FakeSink one : List.of(sink, other)) {
            assertThat(one.received).hasSize(writers * each);
            assertThat(one.received).extracting(request -> request.getChange().getRowVersion())
                    .doesNotHaveDuplicates().isSorted();
        }
    }
}
