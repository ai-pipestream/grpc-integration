package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.rpc.Code;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Several deliveries of one binding in flight, over a real catalog, ledger
 * and payload store, to a sink the test answers for.
 */
class SinkDeliveryWindowTest {

    /** The most deliveries in flight in these tests. */
    private static final int WINDOW = 4;

    /** One delivery as the sink holds it, on the stream it came on. */
    private record Held(DeliverRequest request, StreamObserver<DeliverResponse> stream) {

        String nativeId() {
            return request.getChange().getEntity().getRef().getNativeId();
        }

        void ack() {
            stream.onNext(SinkDeliveryTest.ack(request));
        }

        void error(Code code) {
            stream.onNext(DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId())
                    .setError(com.google.rpc.Status.newBuilder().setCode(code.getNumber()).setMessage("sink says "
                            + code)).build());
        }
    }

    /** A sink that keeps every delivery until the test answers it. */
    private static final class HoldingSink extends SinkServiceGrpc.SinkServiceImplBase {

        private final BlockingQueue<Held> held = new LinkedBlockingQueue<>();
        private final List<Object> streams = new CopyOnWriteArrayList<>();

        @Override
        public void describeSink(ai.pipestream.integration.v1.DescribeSinkRequest request,
                StreamObserver<ai.pipestream.integration.v1.DescribeSinkResponse> observer) {
            new SinkDeliveryTest.FakeSink().describeSink(request, observer);
        }

        @Override
        public StreamObserver<DeliverRequest> deliver(StreamObserver<DeliverResponse> observer) {
            streams.add(observer);
            return new StreamObserver<>() {
                @Override
                public void onNext(DeliverRequest request) {
                    held.add(new Held(request, observer));
                }

                @Override
                public void onError(Throwable failure) {
                    // The core gave the stream up.
                }

                @Override
                public void onCompleted() {
                    observer.onCompleted();
                }
            };
        }

        /** The next deliveries, in the order they came; fails when they do not come within ten seconds. */
        List<Held> next(int count) throws InterruptedException {
            List<Held> next = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                Held one = held.poll(10, TimeUnit.SECONDS);
                assertThat(one).as("delivery %s of the next %s", i + 1, count).isNotNull();
                next.add(one);
            }
            return next;
        }

        /** True when no delivery comes within a moment. */
        boolean quiet() throws InterruptedException {
            Held more = held.poll(300, TimeUnit.MILLISECONDS);
            if (more != null) {
                held.add(more);
            }
            return more == null;
        }
    }

    private final HoldingSink sink = new HoldingSink();
    private CoreFixture core;
    private Server sinkServer;
    private EntityRecorder recorder;
    private EntityRecorder.Source source;

    @BeforeEach
    void start() throws Exception {
        // Two rows a page, so that deliveries are in flight while the next page is read.
        core = CoreFixture.delivering(new WritingConnector(), 2, WINDOW);
        String name = InProcessServerBuilder.generateName();
        sinkServer = InProcessServerBuilder.forName(name).addService(sink).build().start();
        core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(name).build());
        recorder = new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads);
        ConnectorRegistration registration = core.catalog.listConnectors().getConnectors(0);
        source = new EntityRecorder.Source(registration, CoreFixture.CONNECTION, "run-1", Any.getDefaultInstance());
    }

    @AfterEach
    void stop() {
        core.close();
        sinkServer.shutdownNow();
    }

    private void bind(Duration timeout) {
        SinkBinding.Builder binding = SinkBinding.newBuilder().setBindingId("b1").setSinkId("fake-sink")
                .setConnectionId(CoreFixture.CONNECTION);
        if (timeout != null) {
            binding.setDeliveryTimeout(timeout);
        }
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(binding).build());
    }

    private void record(int from, int to) {
        for (int i = from; i <= to; i++) {
            recorder.record(source, upsert("c" + i, page("P" + i, "r1", i)));
        }
    }

    private Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    private SinkDelivery entry(EntityRef ref) {
        return row(ref).getDeliveriesList().stream().findFirst().orElse(SinkDelivery.getDefaultInstance());
    }

    private boolean delivered(String nativeId) {
        Asset row = row(ref("page", nativeId));
        return entry(row.getRef()).getDeliveredRowVersion() == row.getRowVersion();
    }

    private void awaitDelivered(String... nativeIds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (String nativeId : nativeIds) {
            while (!delivered(nativeId)) {
                assertThat(System.nanoTime()).as("waiting for the ack of " + nativeId).isLessThan(deadline);
                Thread.sleep(10);
            }
        }
    }

    private static List<String> ids(List<Held> deliveries) {
        return deliveries.stream().map(Held::nativeId).toList();
    }

    /** Acks one, two and then three deliveries, after which the window is full; the rows are P1 to P6. */
    private void openWindow() throws InterruptedException {
        sink.next(1).forEach(Held::ack);
        sink.next(2).forEach(Held::ack);
        sink.next(1).forEach(Held::ack);
    }

    @Test
    void aRoundBeginsWithOneDeliveryAndAddsOneWithEachAnswerUpToTheMostInFlight() throws Exception {
        bind(null);
        record(1, 12);
        core.service.startDeliveries();

        List<Held> first = sink.next(1);
        assertThat(sink.quiet()).isTrue();
        first.getFirst().ack();
        List<Held> second = sink.next(2);
        assertThat(sink.quiet()).isTrue();
        second.forEach(Held::ack);
        List<Held> third = sink.next(4);
        assertThat(sink.quiet()).isTrue();
        third.getFirst().ack();
        List<Held> fourth = sink.next(1);

        assertThat(sink.quiet()).as("no more than " + WINDOW + " in flight").isTrue();
        assertThat(ids(first)).containsExactly("P1");
        assertThat(ids(second)).containsExactly("P2", "P3");
        assertThat(ids(third)).containsExactly("P4", "P5", "P6", "P7");
        assertThat(ids(fourth)).containsExactly("P8");
        assertThat(sink.streams).hasSize(1);
    }

    @Test
    void answersInAnyOrderAreRecordedForTheirOwnRows() throws Exception {
        bind(null);
        record(1, 8);
        core.service.startDeliveries();
        openWindow();

        List<Held> held = sink.next(4);
        assertThat(ids(held)).containsExactly("P5", "P6", "P7", "P8");
        held.get(3).ack();
        held.get(1).error(Code.INVALID_ARGUMENT);
        awaitDelivered("P8");
        assertThat(delivered("P5")).isFalse();
        assertThat(delivered("P7")).isFalse();
        held.get(2).ack();
        held.get(0).ack();

        awaitDelivered("P5", "P7");
        for (String nativeId : List.of("P5", "P7", "P8")) {
            assertThat(entry(ref("page", nativeId)).getAccession().getDocId()).isEqualTo(nativeId);
        }
        assertThat(entry(ref("page", "P6")).getErrorMessage()).isEqualTo("INVALID_ARGUMENT: sink says INVALID_ARGUMENT");
        assertThat(entry(ref("page", "P6")).getDeliveredRowVersion()).isZero();
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void whatASinkTookBeforeItAskedToWaitIsNotSentAgain() throws Exception {
        bind(null);
        record(1, 8);
        core.service.startDeliveries();
        openWindow();

        List<Held> held = sink.next(4);
        held.get(1).error(Code.UNAVAILABLE);
        held.get(0).ack();
        held.get(3).ack();
        held.get(2).error(Code.UNAVAILABLE);

        List<Held> again = sink.next(1);
        assertThat(ids(again)).containsExactly("P6");
        awaitDelivered("P5", "P8");
        again.forEach(Held::ack);
        List<Held> last = sink.next(1);
        assertThat(ids(last)).containsExactly("P7");
        last.forEach(Held::ack);
        awaitDelivered("P6", "P7");
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void aFailureThatEndsTheStreamFailsOnlyTheRowThatCausesItAgainAlone() throws Exception {
        bind(null);
        record(1, 8);
        core.service.startDeliveries();
        openWindow();
        Status tooLarge = Status.RESOURCE_EXHAUSTED.withDescription("gRPC message exceeds maximum size 100: 200");

        List<Held> held = sink.next(4);
        held.getFirst().stream().onError(tooLarge.asRuntimeException());
        for (String nativeId : List.of("P5", "P6", "P7", "P8")) {
            Held alone = sink.next(1).getFirst();
            assertThat(alone.nativeId()).isEqualTo(nativeId);
            assertThat(sink.held).isEmpty();
            if (nativeId.equals("P6")) {
                alone.stream().onError(tooLarge.asRuntimeException());
            } else {
                alone.ack();
            }
        }

        awaitDelivered("P5", "P7", "P8");
        assertThat(entry(ref("page", "P6")).getErrorMessage()).startsWith("the delivery is larger than the sink accepts");
        assertThat(core.service.deliveries().backoff("b1")).isEmpty();
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void aStreamLostWithSeveralInFlightLeavesTheirRowsDue() throws Exception {
        bind(null);
        record(1, 8);
        core.service.startDeliveries();
        openWindow();

        sink.next(4).getFirst().stream().onError(Status.UNAVAILABLE.withDescription("restarting").asRuntimeException());

        List<String> again = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Held one = sink.next(1).getFirst();
            again.add(one.nativeId());
            one.ack();
        }
        assertThat(again).containsExactly("P5", "P6", "P7", "P8");
        awaitDelivered("P5", "P6", "P7", "P8");
        assertThat(entry(ref("page", "P5")).getFailedRowVersion()).isZero();
    }

    @Test
    void oneUnansweredDeliveryPausesTheBindingAndTheAnsweredOnesStayDelivered() throws Exception {
        bind(Duration.newBuilder().setSeconds(1).build());
        record(1, 8);
        core.service.startDeliveries();
        openWindow();

        List<Held> held = sink.next(4);
        held.get(0).ack();
        held.get(2).ack();
        held.get(3).ack();

        List<Held> again = sink.next(1);
        assertThat(ids(again)).containsExactly("P6");
        again.forEach(Held::ack);
        awaitDelivered("P5", "P6", "P7", "P8");
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void aRowWrittenAgainWaitsForTheAnswerToItsEarlierVersionAndCarriesItsAccession() throws Exception {
        bind(null);
        record(1, 5);
        core.service.startDeliveries();
        openWindow();
        Held earlier = sink.next(1).getFirst();
        assertThat(earlier.nativeId()).isEqualTo("P5");

        recorder.record(source, upsert("c6", page("P5", "r2", 6)));
        record(7, 7);

        assertThat(sink.quiet()).isTrue();
        earlier.ack();
        List<Held> later = new ArrayList<>(sink.next(1));
        later.getFirst().ack();
        later.addAll(sink.next(1));
        later.get(1).ack();
        assertThat(ids(later)).containsExactly("P5", "P7");
        DeliverRequest second = later.getFirst().request();
        assertThat(second.getChange().getEntity().getRevisionId()).isEqualTo("r2");
        assertThat(second.getBase().getRevision()).isEqualTo(earlier.request().getChange().getRowVersion());
        awaitDelivered("P5", "P7");
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void aRowWrittenAgainDuringARoundIsNotInFlightTwice() throws Exception {
        bind(null);
        record(1, 10);
        core.service.startDeliveries();
        openWindow();
        List<Held> held = sink.next(4);
        assertThat(ids(held)).containsExactly("P5", "P6", "P7", "P8");

        // The page that lists the new version is read while the earlier one is in flight.
        recorder.record(source, upsert("c11", page("P5", "r2", 11)));
        record(12, 12);
        held.get(1).ack();
        held.get(2).ack();
        held.get(3).ack();
        List<Held> others = sink.next(3);
        assertThat(ids(others)).containsExactly("P9", "P10", "P12");
        others.forEach(Held::ack);
        assertThat(sink.quiet()).isTrue();
        held.getFirst().ack();

        Held second = sink.next(1).getFirst();
        assertThat(second.nativeId()).isEqualTo("P5");
        assertThat(second.request().getBase().getRevision())
                .isEqualTo(held.getFirst().request().getChange().getRowVersion());
        second.ack();
        awaitDelivered("P5", "P9", "P10", "P12");
        assertThat(sink.quiet()).isTrue();
    }

    @Test
    void aDerivedRowWaitsWhileItsSourceIsInFlightAndFollowsItsAnswer() throws Exception {
        bind(null);
        record(1, 5);
        derived("D1", "P5");
        record(6, 7);
        core.service.startDeliveries();
        openWindow();

        List<Held> held = sink.next(3);
        assertThat(ids(held)).containsExactly("P5", "P6", "P7");
        assertThat(sink.quiet()).isTrue();
        held.forEach(Held::ack);

        Held digest = sink.next(1).getFirst();
        assertThat(digest.nativeId()).isEqualTo("D1");
        assertThat(digest.request().getSources(0).getAccession().getDocId()).isEqualTo("P5");
        digest.ack();
        assertThat(sink.quiet()).isTrue();
    }

    /** Records a derived digest of a page on the ledger, with its envelope. */
    private void derived(String nativeId, String pageId) {
        Lineage lineage = Lineage.newBuilder().addDerivedFrom(EntityRevision.newBuilder().setRef(ref("page", pageId))
                .setRevisionId("r1")).setProducedBy(Action.ACTION_EXTRACT)
                .setProducerKind(ProducerKind.PRODUCER_KIND_HOOK).setProducerId("digester").setProducerVersion("1")
                .setDepth(1).build();
        Entity entity = Entity.newBuilder().setRef(ref("digest", nativeId)).setRevisionId("d-" + nativeId)
                .setFingerprint("f-" + nativeId).setObservedAt(READ_AT).setLineage(lineage)
                .setPayload(Any.pack(Duration.newBuilder().setSeconds(3).build())).build();
        Asset row = core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder()
                .setRef(entity.getRef()).setRevisionId(entity.getRevisionId()).setFingerprint(entity.getFingerprint())
                .setRunId("run-1").setObservedAt(READ_AT).setLineage(lineage)).build()).getAsset();
        core.payloads.put(row.getAssetId(), entity);
    }
}
