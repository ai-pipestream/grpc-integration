package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetLineageResponse;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.LineageEdge;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** GetLineage over a real ledger: hook outputs of Extract passes, and derived rows recorded several hops deep. */
class LineageTest {

    /** A POST hook that emits one {@code summary} per page, under the page's id or under one id for all. */
    private static final class SummaryHook extends HookServiceGrpc.HookServiceImplBase {

        /** The native id of every output; empty = {@code <page>/summary}. */
        private volatile String sharedId = "";

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            observer.onNext(InvokeResponse.newBuilder().setChange(Change.newBuilder().setChangeId("s1")
                    .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(Entity.newBuilder()
                            .setRef(EntityRef.newBuilder().setKind("summary")
                                    .setNativeId(sharedId.isEmpty()
                                            ? request.getSubject().getRef().getNativeId() + "/summary" : sharedId))
                            .setPayload(Any.pack(Duration.getDefaultInstance())))).build());
            observer.onNext(InvokeResponse.newBuilder().setCompleted(HookCompleted.newBuilder().setEmitted(1))
                    .build());
            observer.onCompleted();
        }
    }

    private final WritingConnector connector = new WritingConnector();
    private final SummaryHook summaries = new SummaryHook();
    private final String hookName = InProcessServerBuilder.generateName();
    private CoreFixture core;
    private Server hookServer;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        hookServer = InProcessServerBuilder.forName(hookName).directExecutor().addService(summaries).build()
                .start();
    }

    @AfterEach
    void stop() {
        hookServer.shutdownNow();
        core.close();
    }

    /** A revision of an entity of the connector, or for kind {@code summary} of the hook, which owns that kind. */
    private static EntityRevision revision(String kind, String nativeId, String revisionId) {
        return EntityRevision.newBuilder().setRef(entity(kind, nativeId)).setRevisionId(revisionId).build();
    }

    private static EntityRef entity(String kind, String nativeId) {
        EntityRef ref = ref(kind, nativeId);
        return kind.equals("summary") ? ref.toBuilder().setConnectorId("summarize").build() : ref;
    }

    private static GetLineageRequest.Builder upstream(EntityRevision start) {
        return GetLineageRequest.newBuilder().setRevision(start)
                .setDirection(LineageDirection.LINEAGE_DIRECTION_UPSTREAM);
    }

    private static GetLineageRequest.Builder downstream(EntityRevision start) {
        return GetLineageRequest.newBuilder().setRevision(start)
                .setDirection(LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM);
    }

    private GetLineageResponse lineage(GetLineageRequest.Builder request) {
        return core.stub.getLineage(request.build());
    }

    /** The edges of a walk as "derived@revision <- source@revision". */
    private static List<String> edges(GetLineageResponse response) {
        return response.getEdgesList().stream().map(edge -> name(edge.getDerived()) + " <- "
                + name(edge.getSource())).toList();
    }

    private static String name(EntityRevision revision) {
        return revision.getRef().getNativeId() + "@" + revision.getRevisionId();
    }

    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(entity(kind, nativeId)).build()).getAsset();
    }

    private void extract(Entity... entities) {
        assertThat(run(entities).getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
    }

    /** Runs one Extract pass over the entities and returns its log. */
    private List<WatchRunResponse> run(Entity... entities) {
        List<ExtractEvent> frames = new ArrayList<>();
        for (Entity entity : entities) {
            frames.add(ExtractEvent.newBuilder().setChange(upsert(entity.getRef().getNativeId(), entity)).build());
        }
        frames.add(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        connector.extractFrames = frames;
        String run = core.stub.startExtract(StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(run)
                .build()).forEachRemaining(log::add);
        return log;
    }

    private static StatusRuntimeException refused(Status.Code code, Runnable call) {
        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class, call::run);
        assertThat(failure.getStatus().getCode()).as(failure.toString()).isEqualTo(code);
        return failure;
    }

    /** Records a revision, derived from the given ones when there are any. */
    private Asset record(String nativeId, String revisionId, EntityRevision... sources) {
        return core.ledgerWrite.recordAsset(asset(nativeId, revisionId, sources).build()).getAsset();
    }

    private static RecordAssetRequest.Builder asset(String nativeId, String revisionId, EntityRevision... sources) {
        Asset.Builder asset = Asset.newBuilder().setRef(ref("doc", nativeId)).setRevisionId(revisionId)
                .setRunId("run-1").setFingerprint("f-" + revisionId).setObservedAt(READ_AT);
        if (sources.length > 0) {
            asset.setLineage(Lineage.newBuilder().addAllDerivedFrom(List.of(sources)).setProducerId("mapper"));
        }
        return RecordAssetRequest.newBuilder().setAsset(asset);
    }

    private static EntityRevision doc(String nativeId, String revisionId) {
        return revision("doc", nativeId, revisionId);
    }

    @Test
    void theOutputsOfAHookAreWalkedInBothDirectionsAtTheirExactRevisions() {
        registerSummaries();
        extract(page("P1", "v1", 1), page("P2", "v1", 1));
        Asset first = row("summary", "P1/summary");
        extract(page("P1", "v2", 2));
        Asset second = row("summary", "P1/summary");

        assertThat(second.getRevisionId()).isNotEqualTo(first.getRevisionId());
        assertThat(lineage(upstream(revision("summary", "P1/summary", second.getRevisionId()))).getEdgesList())
                .containsExactly(LineageEdge.newBuilder().setVia(second.getLineage())
                        .setDerived(revision("summary", "P1/summary", second.getRevisionId()))
                        .setSource(revision("page", "P1", "v2")).build());
        assertThat(second.getLineage().getProducerId()).isEqualTo("summarize");
        assertThat(lineage(downstream(revision("page", "P1", "v1"))).getEdgesList())
                .containsExactly(LineageEdge.newBuilder().setVia(first.getLineage())
                        .setDerived(revision("summary", "P1/summary", first.getRevisionId()))
                        .setSource(revision("page", "P1", "v1")).build());
        assertThat(edges(lineage(downstream(revision("page", "P1", "v2")))))
                .containsExactly("P1/summary@" + second.getRevisionId() + " <- P1@v2");
        assertThat(lineage(GetLineageRequest.newBuilder()
                .setRevision(revision("summary", "P1/summary", first.getRevisionId()))))
                .as("no direction walks upstream")
                .isEqualTo(lineage(upstream(revision("summary", "P1/summary", first.getRevisionId()))));
    }

    private void registerSummaries() {
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("summarize").setVersion("1").setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake").setEndpoint(hookName).addKinds("page")
                .addEmits(EntityKind.newBuilder().setKind("summary")
                        .setPayloadType("google.protobuf.Duration"))).build());
    }

    @Test
    void aSecondSourceThatDerivesALiveRowOfAnotherIsRefusedAndTheRowKeepsItsLineage() {
        registerSummaries();
        summaries.sharedId = "shared";
        extract(page("P1", "v1", 1));
        Asset owned = row("summary", "shared");

        List<WatchRunResponse> log = run(page("P2", "v1", 1));

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        HookOutcome outcome = log.stream().filter(WatchRunResponse::hasHook).map(WatchRunResponse::getHook)
                .findFirst().orElseThrow();
        assertThat(outcome.getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(outcome.getErrorMessage()).contains("summary shared").contains("fake:conn-1:page:P1");
        assertThat(log.stream().filter(WatchRunResponse::hasDerived)).isEmpty();
        Asset kept = row("summary", "shared");
        assertThat(kept.getRevisionId()).isEqualTo(owned.getRevisionId());
        assertThat(kept.getLineage()).isEqualTo(owned.getLineage());
        assertThat(kept.getRowVersion()).isEqualTo(owned.getRowVersion());
        assertThat(row("page", "P2").getHookRunsList()).isEmpty();
        assertThat(edges(lineage(downstream(revision("page", "P1", "v1")))))
                .containsExactly("shared@" + owned.getRevisionId() + " <- P1@v1");
        assertThat(lineage(downstream(revision("page", "P2", "v1"))).getEdgesList()).isEmpty();
    }

    @Test
    void aSourceTakesOverTheRowAnotherNoLongerDerives() {
        registerSummaries();
        summaries.sharedId = "shared";
        extract(page("P1", "v1", 1));
        Asset first = row("summary", "shared");
        summaries.sharedId = "";
        extract(page("P1", "v2", 2));
        assertThat(row("summary", "shared").hasDeletedAt()).isTrue();

        summaries.sharedId = "shared";
        extract(page("P2", "v1", 1));

        Asset second = row("summary", "shared");
        assertThat(second.hasDeletedAt()).isFalse();
        assertThat(second.getLineage().getDerivedFromList()).containsExactly(revision("page", "P2", "v1"));
        assertThat(edges(lineage(downstream(revision("page", "P2", "v1")))))
                .containsExactly("shared@" + second.getRevisionId() + " <- P2@v1");
        assertThat(edges(lineage(upstream(revision("summary", "shared", first.getRevisionId())))))
                .containsExactly("shared@" + first.getRevisionId() + " <- P1@v1");
    }

    @Test
    void aRevisionWithNoLineageHasNoEdgesAndAnUnknownOneIsNotFound() {
        extract(page("P1", "v1", 1));

        assertThat(lineage(upstream(revision("page", "P1", "v1")))).isEqualTo(GetLineageResponse.getDefaultInstance());
        assertThat(lineage(downstream(revision("page", "P1", "v1"))))
                .isEqualTo(GetLineageResponse.getDefaultInstance());
        refused(Status.Code.NOT_FOUND, () -> lineage(upstream(revision("page", "P1", "v2"))));
        refused(Status.Code.NOT_FOUND, () -> lineage(downstream(revision("page", "P7", "v1"))));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(GetLineageRequest.newBuilder()));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(upstream(revision("page", "P1", ""))));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(upstream(revision("page", "", "v1"))));
    }

    /** a@1 maps to b@1 and c@1, both map to d@1, and d@1 to e@1. */
    private void recordDiamond() {
        record("a", "1");
        record("b", "1", doc("a", "1"));
        record("c", "1", doc("a", "1"));
        record("d", "1", doc("b", "1"), doc("c", "1"));
        record("e", "1", doc("d", "1"));
    }

    @Test
    void theWalkGoesBreadthFirstAsDeepAsAsked() {
        recordDiamond();

        assertThat(edges(lineage(downstream(doc("a", "1"))))).containsExactly("b@1 <- a@1", "c@1 <- a@1",
                "d@1 <- b@1", "d@1 <- c@1", "e@1 <- d@1");
        assertThat(edges(lineage(upstream(doc("e", "1"))))).containsExactly("e@1 <- d@1", "d@1 <- b@1",
                "d@1 <- c@1", "b@1 <- a@1", "c@1 <- a@1");
        assertThat(edges(lineage(downstream(doc("a", "1")).setDepth(1)))).containsExactly("b@1 <- a@1",
                "c@1 <- a@1");
        assertThat(edges(lineage(upstream(doc("e", "1")).setDepth(2)))).containsExactly("e@1 <- d@1",
                "d@1 <- b@1", "d@1 <- c@1");
        assertThat(lineage(downstream(doc("a", "1")).setDepth(LineageWalk.MAX_DEPTH)).getEdgesCount()).isEqualTo(5);
        assertThat(lineage(downstream(doc("a", "1")).setDepth(1)).getNextPageToken()).isEmpty();
        refused(Status.Code.INVALID_ARGUMENT,
                () -> lineage(downstream(doc("a", "1")).setDepth(LineageWalk.MAX_DEPTH + 1)));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(downstream(doc("a", "1")).setDepth(-1)));
    }

    @Test
    void thePagesOfAWalkJoinToTheWholeOfIt() {
        recordDiamond();
        for (GetLineageRequest.Builder walk : List.of(downstream(doc("a", "1")), upstream(doc("e", "1")))) {
            List<String> paged = new ArrayList<>();
            List<Integer> sizes = new ArrayList<>();
            GetLineageResponse page = GetLineageResponse.getDefaultInstance();
            do {
                page = lineage(walk.setPageSize(2).setPageToken(page.getNextPageToken()));
                paged.addAll(edges(page));
                sizes.add(page.getEdgesCount());
            } while (!page.getNextPageToken().isEmpty());

            assertThat(sizes).containsExactly(2, 2, 1);
            assertThat(paged).isEqualTo(edges(lineage(walk.clone().clearPageSize().clearPageToken())));
        }
        assertThat(lineage(downstream(doc("a", "1")).setPageSize(5)).getNextPageToken()).isEmpty();
        String token = lineage(downstream(doc("a", "1")).setPageSize(1)).getNextPageToken();
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(downstream(doc("d", "1")).setPageToken(token)));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(downstream(doc("a", "1")).setPageToken("?")));
        refused(Status.Code.INVALID_ARGUMENT, () -> lineage(downstream(doc("a", "1")).setPageSize(-1)));
    }

    @Test
    void anEdgeOutlivesTheRowsAndRevisionsItJoins() {
        record("a", "1");
        record("b", "1", doc("a", "1"));
        record("b", "2", doc("a", "1"));
        record("a", "2");
        record("b", "3", doc("a", "2"));
        core.ledgerWrite.deleteAsset(DeleteAssetRequest.newBuilder().setRef(ref("doc", "a")).setRunId("run-2")
                .build()).forEachRemaining(row -> { });

        assertThat(row("doc", "b").hasDeletedAt()).isTrue();
        assertThat(edges(lineage(downstream(doc("a", "1"))))).containsExactly("b@2 <- a@1", "b@1 <- a@1");
        assertThat(edges(lineage(downstream(doc("a", "2"))))).containsExactly("b@3 <- a@2");
        assertThat(edges(lineage(upstream(doc("b", "1"))))).containsExactly("b@1 <- a@1");
    }

    @Test
    void anOutputThatCameTooLateToBeWrittenNamesItsSourceButIsNoDerivative() {
        record("a", "1");
        record("a", "2");
        record("b", "2", doc("a", "2"));
        assertThat(core.ledgerWrite.recordAsset(asset("b", "1", doc("a", "1")).setSourceGuard(SourceGuard.newBuilder()
                .setSource(ref("doc", "a")).setRevisionId("1")).build()).getStaleSource()).isTrue();

        assertThat(lineage(downstream(doc("a", "1"))).getEdgesList()).isEmpty();
        assertThat(edges(lineage(upstream(doc("b", "1"))))).containsExactly("b@1 <- a@1");
    }

    @Test
    void aHookMayReadLineage() {
        recordDiamond();
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");
        EntityServiceGrpc.EntityServiceBlockingStub fromHook =
                core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain));

        assertThat(fromHook.getLineage(upstream(doc("b", "1")).build()).getEdgesCount()).isEqualTo(1);
    }
}
