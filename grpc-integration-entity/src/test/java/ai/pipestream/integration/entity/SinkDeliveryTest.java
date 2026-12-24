package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.DocumentAccession;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.RetryInfo;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Sink delivery over a real catalog, ledger and payload store, to a fake sink. */
class SinkDeliveryTest {

    private static final Any SETTINGS = Any.pack(Duration.newBuilder().setSeconds(7).build());
    private static final Any SECRETS = Any.pack(Timestamp.newBuilder().setSeconds(9).build());

    /**
     * A sink that acks every delivery with an accession of the row version,
     * unless a test queues an answer or makes it silent.
     */
    static final class FakeSink extends SinkServiceGrpc.SinkServiceImplBase {

        /** Every delivery received, in order. */
        final List<DeliverRequest> received = new CopyOnWriteArrayList<>();
        /** The answers of the next deliveries; with none left, an ack. */
        final Queue<Function<DeliverRequest, DeliverResponse>> answers = new ConcurrentLinkedQueue<>();
        /** The Deliver streams the core cancelled. */
        final AtomicInteger cancelled = new AtomicInteger();
        /** While true, a delivery is received and never answered. */
        volatile boolean silent;
        /** When set, the next delivery ends its stream with it. */
        final AtomicReference<Status> refusal = new AtomicReference<>();
        /** SinkDescriptor.refreshes_access, read when the sink is registered. */
        volatile boolean refreshesAccess;
        private final String sinkId;

        /** A sink registered as "fake-sink". */
        FakeSink() {
            this("fake-sink");
        }

        /**
         * A sink registered under an id.
         *
         * @param sinkId the sink id it describes itself with
         */
        FakeSink(String sinkId) {
            this.sinkId = sinkId;
        }

        @Override
        public void describeSink(DescribeSinkRequest request, StreamObserver<DescribeSinkResponse> observer) {
            observer.onNext(DescribeSinkResponse.newBuilder().setSink(SinkDescriptor.newBuilder()
                    .setSinkId(sinkId).setDisplayName("Fake sink").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(WritingConnector.TYPES).setRefreshesAccess(refreshesAccess)).build());
            observer.onCompleted();
        }

        @Override
        public StreamObserver<DeliverRequest> deliver(StreamObserver<DeliverResponse> observer) {
            return new StreamObserver<>() {
                @Override
                public void onNext(DeliverRequest request) {
                    received.add(request);
                    if (silent) {
                        return;
                    }
                    Status refused = refusal.getAndSet(null);
                    if (refused != null) {
                        observer.onError(refused.asRuntimeException());
                        return;
                    }
                    Function<DeliverRequest, DeliverResponse> answer = answers.poll();
                    observer.onNext(answer == null ? ack(request) : answer.apply(request));
                }

                @Override
                public void onError(Throwable failure) {
                    cancelled.incrementAndGet();
                }

                @Override
                public void onCompleted() {
                    observer.onCompleted();
                }
            };
        }
    }

    private final WritingConnector connector = new WritingConnector();
    private final FakeSink sink = new FakeSink();
    private CoreFixture core;
    private Server sinkServer;
    private EntityRecorder recorder;
    private EntityRecorder.Source source;
    private SinkDeliveries deliveries;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        String name = InProcessServerBuilder.generateName();
        sinkServer = InProcessServerBuilder.forName(name).addService(sink).build().start();
        core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(name).build());
        recorder = new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads);
        ConnectorRegistration registration = core.catalog.listConnectors().getConnectors(0);
        source = new EntityRecorder.Source(registration, CoreFixture.CONNECTION, "run-1", Any.getDefaultInstance());
        deliveries = core.service.deliveries();
    }

    @AfterEach
    void stop() {
        core.close();
        sinkServer.shutdownNow();
    }

    /**
     * The ack of a delivery: an accession of the entity's native id at the row version.
     *
     * @param request the delivery
     * @return the answer
     */
    static DeliverResponse ack(DeliverRequest request) {
        return DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId()).setAck(DeliveryAck.newBuilder()
                .setAccession(DocumentAccession.newBuilder()
                        .setDocId(request.getChange().getEntity().getRef().getNativeId())
                        .setRevision(request.getChange().getRowVersion()))
                .setReceipt("saved")).build();
    }

    private static Function<DeliverRequest, DeliverResponse> error(Code code, boolean retryNow) {
        com.google.rpc.Status.Builder status = com.google.rpc.Status.newBuilder().setCode(code.getNumber())
                .setMessage("sink says " + code);
        if (retryNow) {
            status.addDetails(Any.pack(RetryInfo.newBuilder().setRetryDelay(Duration.getDefaultInstance()).build()));
        }
        return request -> DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId()).setError(status)
                .build();
    }

    private void bind(String bindingId, boolean resolveAccess) {
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId(bindingId).setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setResolveAccess(resolveAccess).setSettings(SETTINGS).setSecrets(SECRETS)).build());
    }

    private Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    private static Optional<SinkDelivery> entry(Asset row, String bindingId) {
        return row.getDeliveriesList().stream().filter(entry -> entry.getBindingId().equals(bindingId)).findFirst();
    }

    private List<DeliverRequest> received(String kind) {
        return sink.received.stream().filter(request -> request.getChange().getEntity().getRef().getKind()
                .equals(kind)).toList();
    }

    @Test
    void aDueRowIsDeliveredWithItsPayloadSettingsAndSecretsAndItsAckIsRecorded() {
        bind("b1", false);
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));

        deliveries.deliverDue();

        Asset row = row(ref("page", "P1"));
        assertThat(sink.received).hasSize(1);
        DeliverRequest sent = sink.received.getFirst();
        assertThat(sent.getBindingId()).isEqualTo("b1");
        assertThat(sent.getSettings()).isEqualTo(SETTINGS);
        assertThat(sent.getSecrets()).isEqualTo(SECRETS);
        assertThat(sent.getRunId()).isEqualTo("run-1");
        assertThat(sent.hasBase()).isFalse();
        assertThat(sent.getChange().getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
        assertThat(sent.getChange().getChangeId()).isEqualTo(row.getAssetId() + "@" + row.getRowVersion());
        assertThat(sent.getChange().getRowVersion()).isEqualTo(row.getRowVersion());
        assertThat(sent.getChange().getAccessOnly()).isFalse();
        assertThat(sent.getChange().getEntity().getRevisionId()).isEqualTo("r1");
        assertThat(sent.getChange().getEntity().getPayload()).isEqualTo(page("P1", "r1", 5).getPayload());
        SinkDelivery delivered = entry(row, "b1").orElseThrow();
        assertThat(delivered.getDeliveredRowVersion()).isEqualTo(row.getRowVersion());
        assertThat(delivered.getAccession().getDocId()).isEqualTo("P1");

        deliveries.deliverDue();
        assertThat(sink.received).hasSize(1);

        recorder.record(source, upsert("c2", page("P1", "r2", 6)));
        deliveries.deliverDue();

        assertThat(sink.received).hasSize(2);
        assertThat(sink.received.get(1).getBase()).isEqualTo(delivered.getAccession());
        assertThat(sink.received.get(1).getChange().getEntity().getRevisionId()).isEqualTo("r2");
    }

    @Test
    void anUnavailableAnswerIsSentAgainAndAnyOtherFailsTheRowForGood() {
        bind("b1", false);
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        sink.answers.add(error(Code.UNAVAILABLE, true));

        deliveries.deliverDue();
        assertThat(sink.received).hasSize(1);
        assertThat(entry(row(ref("page", "P1")), "b1")).isEmpty();

        deliveries.deliverDue();
        assertThat(sink.received).hasSize(2);
        long delivered = entry(row(ref("page", "P1")), "b1").orElseThrow().getDeliveredRowVersion();
        assertThat(delivered).isEqualTo(row(ref("page", "P1")).getRowVersion());

        recorder.record(source, upsert("c2", page("P1", "r2", 6)));
        sink.answers.add(error(Code.INVALID_ARGUMENT, false));
        deliveries.deliverDue();

        Asset row = row(ref("page", "P1"));
        SinkDelivery failed = entry(row, "b1").orElseThrow();
        assertThat(failed.getFailedRowVersion()).isEqualTo(row.getRowVersion());
        assertThat(failed.getDeliveredRowVersion()).isEqualTo(delivered);
        assertThat(failed.getErrorMessage()).isEqualTo("INVALID_ARGUMENT: sink says INVALID_ARGUMENT");

        deliveries.deliverDue();
        assertThat(sink.received).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SERVER: Received message larger than max (5000000 vs. 4194304)",
            "grpc: received message larger than max (5000000 vs. 4194304)",
            "Received message larger than max (5000000 vs 4194304)",
            "Received message exceeds the maximum configured message size."})
    void aDeliveryTooLargeForASinkInAnotherLanguageFailsItsRowForGoodAndTheBindingGoesOn(String text) {
        bind("b1", false);
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));
        recorder.record(source, upsert("c2", page("P2", "r1", 6)));
        sink.refusal.set(Status.RESOURCE_EXHAUSTED.withDescription(text));

        deliveries.deliverDue();
        deliveries.deliverDue();

        assertThat(sink.received).extracting(request -> request.getChange().getEntity().getRef().getNativeId())
                .containsExactly("P1", "P2");
        assertThat(deliveries.backoff("b1")).isEmpty();
        Asset large = row(ref("page", "P1"));
        SinkDelivery failed = entry(large, "b1").orElseThrow();
        assertThat(failed.getFailedRowVersion()).isEqualTo(large.getRowVersion());
        assertThat(failed.getErrorMessage())
                .isEqualTo("the delivery is larger than the sink accepts: RESOURCE_EXHAUSTED: " + text);
        Asset next = row(ref("page", "P2"));
        assertThat(entry(next, "b1").orElseThrow().getDeliveredRowVersion()).isEqualTo(next.getRowVersion());
    }

    @Test
    void aDerivedRowWaitsForItsSourceAndCarriesTheSourceAccession() {
        bind("b1", false);
        EntityRevision subject = EntityRevision.newBuilder().setRef(ref("page", "P1")).setRevisionId("r1").build();
        derived("D1", subject, true);
        derived("D2", subject, false);
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));

        deliveries.deliverDue();
        assertThat(sink.received).extracting(request -> request.getChange().getEntity().getRef().getNativeId())
                .containsExactly("P1");

        deliveries.deliverDue();
        List<DeliverRequest> digests = received("digest");
        assertThat(digests).hasSize(1);
        DeliverRequest digest = digests.getFirst();
        assertThat(digest.getChange().getEntity().getRef().getNativeId()).isEqualTo("D1");
        assertThat(digest.getSourcesList()).hasSize(1);
        assertThat(digest.getSources(0).getRevision()).isEqualTo(subject);
        assertThat(digest.getSources(0).getAccession())
                .isEqualTo(entry(row(ref("page", "P1")), "b1").orElseThrow().getAccession());
        SinkDelivery missing = entry(row(ref("digest", "D2")), "b1").orElseThrow();
        assertThat(missing.getFailedRowVersion()).isPositive();
        assertThat(missing.getErrorMessage()).contains("no envelope of derived revision d-D2");
    }

    @Test
    void aStartedDelivererSendsADerivedRowAsSoonAsTheSourceItWaitedForIsDelivered() throws InterruptedException {
        bind("b1", false);
        derived("D1", EntityRevision.newBuilder().setRef(ref("page", "P1")).setRevisionId("r1").build(), true);
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));

        core.service.startDeliveries();

        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
        while (received("digest").isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertThat(sink.received).extracting(request -> request.getChange().getEntity().getRef().getNativeId())
                .containsExactly("P1", "D1");
    }

    /** Records a derived digest of a page on the ledger, with its envelope when asked. */
    private void derived(String nativeId, EntityRevision subject, boolean withEnvelope) {
        Lineage lineage = Lineage.newBuilder().addDerivedFrom(subject).setProducedBy(Action.ACTION_EXTRACT)
                .setProducerKind(ProducerKind.PRODUCER_KIND_HOOK).setProducerId("digester").setProducerVersion("1")
                .setDepth(1).build();
        Entity entity = Entity.newBuilder().setRef(ref("digest", nativeId)).setRevisionId("d-" + nativeId)
                .setFingerprint("f-" + nativeId).setObservedAt(READ_AT).setLineage(lineage)
                .setPayload(Any.pack(Duration.newBuilder().setSeconds(3).build())).build();
        Asset row = core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder()
                .setRef(entity.getRef()).setRevisionId(entity.getRevisionId()).setFingerprint(entity.getFingerprint())
                .setRunId("run-1").setObservedAt(READ_AT).setLineage(lineage)).build()).getAsset();
        if (withEnvelope) {
            core.payloads.put(row.getAssetId(), entity);
        }
    }

    @Test
    void aRowWithoutItsEnvelopeIsFetchedAgainAndAnEntityGoneUpstreamIsDeliveredAsADelete() {
        bind("b1", false);
        recorder.record(source, past(upsert("c1", page("P1", "r1", 5)), 0));
        String assetId = row(ref("page", "P1")).getAssetId();
        core.payloads.remove(assetId);
        connector.fetched = past(upsert("c1", page("P1", "r1", 5)), 0).getEntity();

        deliveries.deliverDue();

        assertThat(connector.calls).filteredOn(FetchRequest.class::isInstance).hasSize(1);
        FetchRequest fetch = (FetchRequest) connector.calls.stream().filter(FetchRequest.class::isInstance)
                .findFirst().orElseThrow();
        assertThat(fetch.getRef()).isEqualTo(ref("page", "P1"));
        assertThat(fetch.getConnection().getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(sink.received).hasSize(1);
        assertThat(sink.received.getFirst().getChange().getEntity().getPayload())
                .isEqualTo(page("P1", "r1", 5).getPayload());
        assertThat(core.payloads.get(assetId)).isPresent();

        recorder.record(source, past(upsert("c2", page("P1", "r2", 6)), 1));
        core.payloads.remove(assetId);
        connector.fetched = null;
        deliveries.deliverDue();

        Asset row = row(ref("page", "P1"));
        assertThat(row.hasDeletedAt()).isTrue();
        assertThat(sink.received).hasSize(2);
        DeliverRequest delete = sink.received.get(1);
        assertThat(delete.getChange().getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
        assertThat(delete.getChange().getEntity()).isEqualTo(Entity.newBuilder().setRef(ref("page", "P1")).build());
        assertThat(delete.getChange().getRowVersion()).isEqualTo(row.getRowVersion());
        assertThat(entry(row, "b1").orElseThrow().getDeliveredRowVersion()).isEqualTo(row.getRowVersion());
    }

    /** A change read before now, so a delete observed now is not late. */
    private static Change past(Change change, long plusSeconds) {
        Timestamp at = Timestamp.newBuilder().setSeconds(1_700_000_000L + plusSeconds).build();
        return change.toBuilder().setOccurredAt(at)
                .setEntity(change.getEntity().toBuilder().setObservedAt(at)).build();
    }

    @Test
    void aResolveAccessBindingGetsTheGuardingControlsAndTheirChangesAsAccessOnly() {
        bind("b1", true);
        recorder.record(source, upsert("g1", group("G1", "g-r1")));
        EntityAccess access = EntityAccess.newBuilder().addControls(ref("group", "G1"))
                .addControls(ref("group", "G9")).setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE).build();
        recorder.record(source, upsert("c1", page("P1", "r1", 5).toBuilder().setAccess(access).build()));

        deliveries.deliverDue();

        List<DeliverRequest> pages = received("page");
        assertThat(pages).hasSize(1);
        DeliverRequest first = pages.getFirst();
        assertThat(first.getAccessControlsList()).extracting(Entity::getRevisionId).containsExactly("g-r1");
        assertThat(first.getChange().getEntity().getAccess().getCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(first.getChange().getEntity().getAccess().getControlsList())
                .containsExactly(ref("group", "G1"), ref("group", "G9"));

        recorder.record(source, upsert("g2", group("G1", "g-r2")));
        deliveries.deliverDue();

        pages = received("page");
        assertThat(pages).hasSize(2);
        DeliverRequest refreshed = pages.get(1);
        assertThat(refreshed.getChange().getAccessOnly()).isTrue();
        assertThat(refreshed.getChange().getEntity().getRevisionId()).isEqualTo("r1");
        assertThat(refreshed.getAccessControlsList()).extracting(Entity::getRevisionId).containsExactly("g-r2");
        assertThat(refreshed.getChange().getEntity().getPayload()).as("the sink did not say it needs none")
                .isEqualTo(page("P1", "r1", 5).getPayload());
    }

    @Test
    void aSinkThatRefreshesAccessGetsARefreshWithoutPayloadAndAnyOtherChangeWithIt() {
        sink.refreshesAccess = true;
        core.catalog.registerSink(RegisterSinkRequest.newBuilder()
                .setEndpoint(core.catalog.listSinks().getSinks(0).getEndpoint()).build());
        bind("b1", true);
        recorder.record(source, upsert("g1", group("G1", "g-r1")));
        EntityAccess access = EntityAccess.newBuilder().addControls(ref("group", "G1"))
                .setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE).build();
        Entity page = page("P1", "r1", 5).toBuilder().setAccess(access).setContentRevisionId("content-1").build();
        recorder.record(source, upsert("c1", page));
        deliveries.deliverDue();
        Asset first = row(ref("page", "P1"));

        recorder.record(source, upsert("g2", group("G1", "g-r2")));
        core.payloads.remove(first.getAssetId());
        deliveries.deliverDue();

        DeliverRequest refresh = received("page").getLast();
        assertThat(received("page")).hasSize(2);
        assertThat(refresh.getChange().getAccessOnly()).isTrue();
        assertThat(refresh.getChange().getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
        assertThat(refresh.getChange().getRowVersion()).isGreaterThan(first.getRowVersion());
        assertThat(refresh.getChange().getEntity()).isEqualTo(Entity.newBuilder().setRef(ref("page", "P1"))
                .setRevisionId("r1").setContentRevisionId("content-1").setScope(page.getScope()).setAccess(access)
                .build());
        assertThat(refresh.getBase()).isEqualTo(entry(first, "b1").orElseThrow().getAccession());
        assertThat(refresh.getAccessControlsList()).extracting(Entity::getRevisionId).containsExactly("g-r2");
        assertThat(connector.calls).as("no payload was read again").noneMatch(FetchRequest.class::isInstance);
        Asset row = row(ref("page", "P1"));
        assertThat(entry(row, "b1").orElseThrow().getDeliveredRowVersion()).isEqualTo(row.getRowVersion());

        recorder.record(source, upsert("c2", page.toBuilder().setAccess(access.toBuilder()
                .addControls(ref("group", "G2"))).build()));
        deliveries.deliverDue();

        DeliverRequest changed = received("page").getLast();
        assertThat(received("page")).hasSize(3);
        assertThat(changed.getChange().getAccessOnly()).isTrue();
        assertThat(changed.getChange().getEntity().getPayload()).isEqualTo(page.getPayload());
    }

    private static Entity group(String nativeId, String revisionId) {
        return Entity.newBuilder().setRef(ref("group", nativeId)).setRevisionId(revisionId).setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build())).build();
    }

    @Test
    void startedDeliveriesFollowTheLedger() throws InterruptedException {
        bind("b1", false);
        core.service.startDeliveries();
        recorder.record(source, upsert("c1", page("P1", "r1", 5)));

        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
        while (entry(row(ref("page", "P1")), "b1").isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertThat(entry(row(ref("page", "P1")), "b1")).isPresent();
        assertThat(sink.received).hasSize(1);
    }

    @Test
    void aDefaultBindingDeliversTheConnectionsWithoutABindingOfItsSink() {
        SinkBinding fallback = SinkBinding.newBuilder().setBindingId("d").setSinkId("a").build();
        SinkBinding own = SinkBinding.newBuilder().setBindingId("o").setSinkId("a").setConnectionId("conn-2").build();
        SinkBinding other = SinkBinding.newBuilder().setBindingId("x").setSinkId("b").setConnectionId("conn-1")
                .build();
        List<SinkBinding> all = List.of(fallback, own, other);

        assertThat(SinkBindings.delivers(fallback, "conn-1", all)).isTrue();
        assertThat(SinkBindings.delivers(fallback, "conn-2", all)).isFalse();
        assertThat(SinkBindings.delivers(own, "conn-2", all)).isTrue();
        assertThat(SinkBindings.delivers(own, "conn-1", all)).isFalse();
    }
}
