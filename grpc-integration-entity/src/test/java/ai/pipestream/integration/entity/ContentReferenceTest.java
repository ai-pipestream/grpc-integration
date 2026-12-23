package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.ReadContentTest.READ_AT;
import static ai.pipestream.integration.entity.ReadContentTest.bytes;
import static ai.pipestream.integration.entity.ReadContentTest.ref;
import static ai.pipestream.integration.entity.ReadContentTest.sha256;
import static ai.pipestream.integration.entity.ReadContentTest.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DiscoverEntitiesRequest;
import ai.pipestream.integration.v1.DiscoverEntitiesResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchEntityResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Where a connector's download locator goes, over a real catalog, ledger, payload store, hook and
 * sink: nowhere. What is recorded and handed out carries the core's claim check.
 */
class ContentReferenceTest {

    /** What every locator of the connector holds, and nothing else does. */
    private static final String TOKEN = "eyJhbGciOiJ-s3cr3t";

    /** Reads its subject's content from the core by claim check, then emits one {@code text} entity. */
    private final class ReadingHook extends HookServiceGrpc.HookServiceImplBase {

        final List<InvokeRequest> calls = new CopyOnWriteArrayList<>();
        final List<ByteString> read = new CopyOnWriteArrayList<>();
        /** The content of the next output; null = the subject's, copied. */
        volatile Content emitted;

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            calls.add(request);
            Metadata chain = new Metadata();
            chain.put(HookChain.HEADER, request.getChainToken());
            Content content = request.getSubject().getContent();
            if (content.hasReference()) {
                read.add(content(core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain)),
                        ReadContentRequest.newBuilder().setReference(content.getReference())));
            }
            observer.onNext(InvokeResponse.newBuilder().setChange(Change.newBuilder().setChangeId("t1")
                    .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(Entity.newBuilder()
                            .setRef(EntityRef.newBuilder().setKind("text")
                                    .setNativeId(request.getSubject().getRef().getNativeId() + "/text"))
                            .setPayload(Any.pack(Duration.newBuilder().setSeconds(1).build()))
                            .setContent(emitted == null ? content : emitted))).build());
            observer.onNext(InvokeResponse.newBuilder().setCompleted(HookCompleted.newBuilder().setEmitted(1))
                    .build());
            observer.onCompleted();
        }
    }

    private final ReadContentTest.ContentConnector connector = new ReadContentTest.ContentConnector();
    private final ReadingHook hook = new ReadingHook();
    private final SinkDeliveryTest.FakeSink sink = new SinkDeliveryTest.FakeSink();
    private CoreFixture core;
    private Server hookServer;
    private Server sinkServer;
    private int locators;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(10));
        String hookName = InProcessServerBuilder.generateName();
        hookServer = InProcessServerBuilder.forName(hookName).addService(hook).build().start();
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("read-text").setVersion("1").setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake").setEndpoint(hookName).addKinds("file")
                .addEmits(EntityKind.newBuilder().setKind("text").setPayloadType("google.protobuf.Duration")))
                .build());
        String sinkName = InProcessServerBuilder.generateName();
        sinkServer = InProcessServerBuilder.forName(sinkName).addService(sink).build().start();
        core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(sinkName).build());
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("b1").setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
    }

    @AfterEach
    void stop() {
        core.close();
        hookServer.shutdownNow();
        sinkServer.shutdownNow();
    }

    /** An entity as the connector reads it: every read gives its content another locator. */
    private Entity observed(String kind, String nativeId, String revisionId, ByteString bytes) {
        return Entity.newBuilder().setRef(ref(kind, nativeId)).setRevisionId(revisionId).setTitle(nativeId)
                .setObservedAt(READ_AT).setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build()))
                .setContent(Content.newBuilder().setMediaType("application/pdf").setSizeBytes(bytes.size())
                        .setSha256(sha256(bytes))
                        .setReference("https://files.example/" + nativeId + "?tempauth=" + TOKEN + "-" + ++locators))
                .build();
    }

    /** Makes an entity what the source holds. */
    private Entity held(Entity entity, ByteString bytes) {
        ReadContentTest.Upstream upstream = new ReadContentTest.Upstream(entity, bytes);
        connector.upstream.put(entity.getRef().getNativeId(), upstream);
        connector.upstream.put(entity.getRef().getNativeId() + "@" + entity.getRevisionId(), upstream);
        return entity;
    }

    /** Runs one Extract pass over the entities and returns its log. */
    private List<WatchRunResponse> extract(Entity... entities) {
        List<ExtractEvent> frames = new ArrayList<>();
        for (Entity entity : entities) {
            frames.add(ExtractEvent.newBuilder().setChange(upsert(entity)).build());
        }
        frames.add(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        connector.extractFrames = frames;
        String runId = core.stub.startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(20, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(log::add);
        return log;
    }

    private static List<Change> changes(List<WatchRunResponse> log) {
        return log.stream().filter(frame -> frame.getConnector().hasChange())
                .map(frame -> frame.getConnector().getChange()).toList();
    }

    /** The text the hook {@code read-text} derives from a file. */
    private static EntityRef text(String file) {
        return ref("text", file + "/text").toBuilder().setConnectorId("read-text").build();
    }

    private Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    private static ByteString content(EntityServiceGrpc.EntityServiceBlockingStub stub,
            ReadContentRequest.Builder request) {
        ByteString bytes = ByteString.EMPTY;
        for (Iterator<ReadContentResponse> frames = stub.readContent(request.build()); frames.hasNext();) {
            bytes = bytes.concat(frames.next().getChunk());
        }
        return bytes;
    }

    private static void holdsNoLocator(Message message) {
        assertThat(message.toByteString().toStringUtf8()).doesNotContain(TOKEN).doesNotContain("files.example");
    }

    @Test
    void whatIsRecordedAndHandedOutCarriesTheClaimCheckAndNeverTheLocator() {
        ByteString bytes = bytes(2500, 1);
        Entity file = held(observed("file", "F1", "", bytes), bytes);

        List<WatchRunResponse> log = extract(file);
        core.service.deliveries().deliverDue();
        core.service.deliveries().deliverDue();

        assertThat(file.toByteString().toStringUtf8()).contains(TOKEN);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        Asset row = row(file.getRef());
        String claimCheck = ClaimChecks.mint(row.getRef(), row.getRevisionId());
        Content claimed = file.getContent().toBuilder().setReference(claimCheck).build();
        assertThat(row.getContent()).isEqualTo(claimed);
        assertThat(core.payloads.get(row.getAssetId()).orElseThrow().getContent()).isEqualTo(claimed);
        assertThat(changes(log)).singleElement()
                .satisfies(change -> assertThat(change.getEntity().getContent()).isEqualTo(claimed));
        assertThat(hook.calls).singleElement()
                .satisfies(call -> assertThat(call.getSubject().getContent()).isEqualTo(claimed));
        assertThat(sink.received).extracting(delivery -> delivery.getChange().getEntity().getRef().getKind())
                .containsExactly("file", "text");
        assertThat(sink.received).allSatisfy(delivery ->
                assertThat(delivery.getChange().getEntity().getContent()).isEqualTo(claimed));

        log.forEach(ContentReferenceTest::holdsNoLocator);
        hook.calls.forEach(ContentReferenceTest::holdsNoLocator);
        sink.received.forEach(ContentReferenceTest::holdsNoLocator);
        List<Asset> rows = core.ledger.listAssets(ListAssetsRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getAssetsList();
        assertThat(rows).hasSize(2).allSatisfy(asset -> {
            holdsNoLocator(asset);
            holdsNoLocator(core.payloads.get(asset.getAssetId()).orElseThrow());
        });
    }

    @Test
    void anEntityFetchedAgainForADeliveryCarriesTheClaimCheck() {
        ByteString bytes = bytes(100, 2);
        extract(held(observed("page", "P1", "v1", bytes), bytes));
        Asset row = row(ref("page", "P1"));
        core.payloads.remove(row.getAssetId());

        core.service.deliveries().deliverDue();

        DeliverRequest delivery = sink.received.getFirst();
        assertThat(connector.fetches).hasSize(1);
        assertThat(delivery.getChange().getEntity().getContent().getReference())
                .isEqualTo(ClaimChecks.mint(row.getRef(), "v1"));
        holdsNoLocator(delivery);
    }

    @Test
    void aLocatorThatDiffersOnEveryPassMakesNoRevisionAndNoConflict() {
        ByteString bytes = bytes(100, 3);
        extract(held(observed("file", "F1", "", bytes), bytes), held(observed("page", "P1", "v1", bytes), bytes));
        Asset file = row(ref("file", "F1"));
        Asset page = row(ref("page", "P1"));

        List<WatchRunResponse> second = extract(observed("file", "F1", "", bytes),
                observed("page", "P1", "v1", bytes));

        assertThat(second.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(second.getLast().getCompleted().getErrors()).isZero();
        assertThat(second).noneMatch(frame -> frame.getConnector().hasEntityError());
        assertThat(changes(second)).hasSize(2).allSatisfy(change -> assertThat(change.getRowVersion()).isZero());
        assertThat(changes(second)).extracting(change -> change.getEntity().getContent())
                .containsExactly(file.getContent(), page.getContent());
        for (Asset before : List.of(file, page)) {
            Asset after = row(before.getRef());
            assertThat(after.getRevisionId()).isEqualTo(before.getRevisionId());
            assertThat(after.getFingerprint()).isEqualTo(before.getFingerprint());
            assertThat(after.getRowVersion()).isEqualTo(before.getRowVersion());
            assertThat(after.getContent()).isEqualTo(before.getContent());
        }
        assertThat(hook.calls).hasSize(1);
        assertThat(content(core.stub, ReadContentRequest.newBuilder()
                .setReference(file.getContent().getReference()))).isEqualTo(bytes);
    }

    @Test
    void aHookReadsItsSubjectByClaimCheckAndMayCopyItToItsOutput() {
        ByteString bytes = bytes(3500, 4);
        Entity file = held(observed("file", "F1", "", bytes), bytes);

        extract(file);

        assertThat(hook.read).containsExactly(bytes);
        Asset source = row(file.getRef());
        Asset text = row(text("F1"));
        assertThat(text.getContent().getReference()).isEqualTo(source.getContent().getReference());
        assertThat(content(core.stub, ReadContentRequest.newBuilder()
                .setReference(text.getContent().getReference()))).isEqualTo(bytes);
        assertThat(content(core.stub, ReadContentRequest.newBuilder().setRevision(EntityRevision.newBuilder()
                .setRef(text.getRef()).setRevisionId(text.getRevisionId())).setOffset(3000))).isEqualTo(
                        bytes.substring(3000));

        ByteString changed = bytes(3500, 5);
        connector.upstream.put("F1", new ReadContentTest.Upstream(observed("file", "F1", "", changed), changed));
        assertThatThrownBy(() -> content(core.stub, ReadContentRequest.newBuilder().setRevision(EntityRevision
                .newBuilder().setRef(text.getRef()).setRevisionId(text.getRevisionId()))))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
    }

    @Test
    void aHookThatSendsAnyOtherReferenceFailsAndNothingIsRecorded() {
        ByteString bytes = bytes(100, 6);
        Entity other = held(observed("page", "P1", "v1", bytes), bytes);
        extract(other);
        Entity file = held(observed("file", "F1", "", bytes), bytes);
        Entity withoutContent = observed("file", "F2", "", bytes).toBuilder().clearContent().build();

        for (Entity subject : List.of(file, withoutContent)) {
            for (String reference : List.of("", "https://parser.example/out/1?key=" + TOKEN,
                    ClaimChecks.mint(other.getRef(), "v1"),
                    ClaimChecks.mint(text(subject.getRef().getNativeId()), "r1"))) {
                hook.emitted = Content.newBuilder().setMediaType("text/plain").setReference(reference).build();

                List<WatchRunResponse> log = extract(subject);

                assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
                HookOutcome outcome = log.stream().filter(WatchRunResponse::hasHook).map(WatchRunResponse::getHook)
                        .findFirst().orElseThrow();
                assertThat(outcome.getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
                assertThat(outcome.getErrorMessage()).contains("content.reference");
                log.forEach(ContentReferenceTest::holdsNoLocator);
                assertThatThrownBy(() -> row(text(subject.getRef().getNativeId())))
                        .hasMessageContaining("NOT_FOUND");
            }
        }

        hook.emitted = Content.newBuilder().setMediaType("text/plain").setInline(bytes).build();
        assertThat(extract(file).getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        Asset text = row(text("F1"));
        assertThat(content(core.stub, ReadContentRequest.newBuilder().setRevision(EntityRevision.newBuilder()
                .setRef(text.getRef()).setRevisionId(text.getRevisionId())))).isEqualTo(bytes);
    }

    private static void holdsNoBytes(Message message, ByteString bytes) {
        assertThat(message.toByteString().toStringUtf8()).doesNotContain(bytes.toStringUtf8());
    }

    @Test
    void contentRecordedInlineIsKeptInThePayloadStoreAndHandedOutByClaimCheck() {
        ByteString pdf = bytes(100, 8);
        Entity file = held(observed("file", "F1", "", pdf), pdf);
        ByteString words = ByteString.copyFromUtf8("the words of the file, ".repeat(200));
        hook.emitted = Content.newBuilder().setMediaType("text/plain").setInline(words).build();

        List<WatchRunResponse> log = extract(file);
        core.service.deliveries().deliverDue();
        core.service.deliveries().deliverDue();

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        Asset text = row(text("F1"));
        Content claimed = Content.newBuilder().setMediaType("text/plain").setSizeBytes(words.size())
                .setReference(ClaimChecks.mint(text.getRef(), text.getRevisionId())).build();
        assertThat(text.getContent()).isEqualTo(claimed);
        assertThat(core.payloads.get(text.getAssetId()).orElseThrow().getContent().getInline()).isEqualTo(words);
        assertThat(log.stream().filter(WatchRunResponse::hasDerived).map(WatchRunResponse::getDerived))
                .singleElement().satisfies(derived -> assertThat(derived.getEntity().getContent())
                        .isEqualTo(claimed));
        assertThat(sink.received).filteredOn(delivery -> delivery.getChange().getEntity().getRef()
                .equals(text.getRef())).singleElement().satisfies(delivery ->
                        assertThat(delivery.getChange().getEntity().getContent()).isEqualTo(claimed));
        log.forEach(frame -> holdsNoBytes(frame, words));
        sink.received.forEach(delivery -> holdsNoBytes(delivery, words));
        core.ledger.listAssets(ListAssetsRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION).build())
                .getAssetsList().forEach(row -> holdsNoBytes(row, words));
        assertThat(content(core.stub, ReadContentRequest.newBuilder().setReference(claimed.getReference())))
                .isEqualTo(words);
        assertThat(content(core.stub, ReadContentRequest.newBuilder().setReference(claimed.getReference())
                .setOffset(10).setLength(5))).isEqualTo(words.substring(10, 15));
    }

    @Test
    void aSubjectWhoseContentWasRecordedInlineReachesItsHookByClaimCheck() {
        ByteString words = ByteString.copyFromUtf8("a note kept whole, ".repeat(100));
        Entity note = Entity.newBuilder().setRef(ref("file", "N1")).setRevisionId("n1").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build()))
                .setContent(Content.newBuilder().setMediaType("text/plain").setInline(words)).build();

        List<WatchRunResponse> log = extract(note);
        core.service.deliveries().deliverDue();
        core.service.deliveries().deliverDue();

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        Content claimed = Content.newBuilder().setMediaType("text/plain").setSizeBytes(words.size())
                .setReference(ClaimChecks.mint(note.getRef(), "n1")).build();
        assertThat(row(note.getRef()).getContent()).isEqualTo(claimed);
        assertThat(changes(log)).singleElement()
                .satisfies(change -> assertThat(change.getEntity().getContent()).isEqualTo(claimed));
        assertThat(hook.calls).singleElement().satisfies(call -> {
            assertThat(call.getSubject().getContent()).isEqualTo(claimed);
            holdsNoBytes(call, words);
        });
        assertThat(hook.read).containsExactly(words);
        assertThat(connector.fetches).isEmpty();
        assertThat(sink.received).hasSize(2).allSatisfy(delivery -> {
            assertThat(delivery.getChange().getEntity().getContent()).isEqualTo(claimed);
            holdsNoBytes(delivery, words);
        });
        assertThat(content(core.stub, ReadContentRequest.newBuilder().setReference(row(text("N1")).getContent()
                .getReference()))).as("the output that copied its subject's claim check").isEqualTo(words);
    }

    @Test
    void anEntityPassedOnWithoutBeingRecordedCarriesNoReference() {
        ByteString bytes = bytes(1500, 7);
        Entity file = observed("file", "F1", "", bytes);
        connector.upstream.put("F1", new ReadContentTest.Upstream(file, bytes));
        Entity passedOn = file.toBuilder().setContent(file.getContent().toBuilder().clearReference()).build();

        List<FetchEntityResponse> fetched = new ArrayList<>();
        core.stub.fetchEntity(FetchEntityRequest.newBuilder().setRef(file.getRef()).setIncludeContent(true).build())
                .forEachRemaining(fetched::add);
        List<DiscoverEntitiesResponse> discovered = new ArrayList<>();
        core.stub.discoverEntities(DiscoverEntitiesRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).forEachRemaining(discovered::add);

        assertThat(fetched.getFirst().getFrame().getEntity()).isEqualTo(passedOn);
        assertThat(fetched.stream().map(frame -> frame.getFrame().getContentChunk())
                .reduce(ByteString.EMPTY, ByteString::concat)).isEqualTo(bytes);
        assertThat(fetched.getLast().getFrame().getCompleted().getContentBytes()).isEqualTo(1500);
        fetched.forEach(ContentReferenceTest::holdsNoLocator);
        assertThat(discovered).containsExactly(DiscoverEntitiesResponse.newBuilder().setEntity(passedOn).build());
    }
}
