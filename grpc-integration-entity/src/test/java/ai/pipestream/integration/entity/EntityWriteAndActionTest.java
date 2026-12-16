package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionDescriptor;
import ai.pipestream.integration.v1.ActionScope;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.DeleteMode;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeEntityActionRequest;
import ai.pipestream.integration.v1.InvokeEntityActionResponse;
import ai.pipestream.integration.v1.KindRef;
import ai.pipestream.integration.v1.ListActionsRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.WriteEntityRequest;
import ai.pipestream.integration.v1.WriteEntityResponse;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteRequest;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** InvokeEntityAction, WriteEntity and the actions ListActions names for them, over a real catalog and ledger. */
class EntityWriteAndActionTest {

    private static final Timestamp SECRET = Timestamp.newBuilder().setSeconds(4242).build();

    private final WritingConnector connector = new WritingConnector();
    private CoreFixture core;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, SECRET, java.time.Duration.ofSeconds(5));
    }

    @AfterEach
    void stop() {
        core.close();
    }

    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build()).getAsset();
    }

    private static Any patch(long seconds) {
        return Any.pack(Duration.newBuilder().setSeconds(seconds).build());
    }

    private WriteHeader sentHeader() {
        return ((WriteRequest) connector.calls.getLast()).getHeader();
    }

    private static String reason(StatusRuntimeException e) throws Exception {
        for (Any detail : StatusProto.fromThrowable(e).getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                return detail.unpack(ErrorInfo.class).getReason();
            }
        }
        return "";
    }

    private void assertRefused(WriteEntityRequest request, Status.Code code, String reason) throws Exception {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> core.stub.writeEntity(request));
        assertThat(e.getStatus().getCode()).isEqualTo(code);
        assertThat(reason(e)).isEqualTo(reason);
    }

    @Test
    void listActionsNamesTheWriteAndTheCustomActionsOfAKind() {
        List<ActionDescriptor> actions = core.stub.listActions(ListActionsRequest.newBuilder()
                .setKind(KindRef.newBuilder().setConnectorId("fake").setKind("page")).build()).getActionsList();

        assertThat(actions).extracting(ActionDescriptor::getAction).containsExactly(Action.ACTION_PROBE,
                Action.ACTION_EXTRACT, Action.ACTION_FETCH, Action.ACTION_WRITE, Action.ACTION_WATCH,
                Action.ACTION_CUSTOM, Action.ACTION_CUSTOM);
        assertThat(actions.get(1).getRpc()).isEqualTo("ai.pipestream.integration.v1.EntityService.StartExtract");
        assertThat(actions.get(1).getOptionsType()).isEqualTo("google.protobuf.Duration");
        assertThat(actions.get(1).getScope()).isEqualTo(ActionScope.ACTION_SCOPE_CONNECTION);
        assertThat(actions.get(4).getRpc()).isEqualTo("ai.pipestream.integration.v1.EntityService.StartWatch");
        assertThat(actions.get(4).getScope()).isEqualTo(ActionScope.ACTION_SCOPE_CONNECTION);
        actions = new ArrayList<>(actions);
        actions.remove(4);
        actions = actions.subList(1, actions.size());
        ActionDescriptor write = actions.get(2);
        assertThat(write.getRpc()).isEqualTo("ai.pipestream.integration.v1.EntityService.WriteEntity");
        assertThat(write.getWriteType()).isEqualTo("google.protobuf.Duration");
        assertThat(write.getScope()).isEqualTo(ActionScope.ACTION_SCOPE_ENTITY);
        assertThat(actions.get(3).getCustomAction().getCustomActionId()).isEqualTo("copy_page");
        assertThat(actions.get(3).getScope()).isEqualTo(ActionScope.ACTION_SCOPE_ENTITY);
        assertThat(actions.get(3).getRpc()).isEqualTo("ai.pipestream.integration.v1.EntityService.InvokeEntityAction");
        assertThat(actions.get(4).getCustomAction().getCustomActionId()).isEqualTo("refresh");
        assertThat(actions.get(4).getScope()).isEqualTo(ActionScope.ACTION_SCOPE_CONNECTION);
    }

    @Test
    void aCustomActionStoresItsReceiptThenRecordsItsChangeAsTheEchoOfIt() {
        List<InvokeEntityActionResponse> frames = new ArrayList<>();
        core.stub.invokeEntityAction(InvokeEntityActionRequest.newBuilder().setRef(ref("page", "P1"))
                .setCustomActionId("copy_page").setRequest(patch(2)).build()).forEachRemaining(frames::add);

        assertThat(frames).extracting(InvokeEntityActionResponse::getEventCase).containsExactly(
                InvokeEntityActionResponse.EventCase.RESULT, InvokeEntityActionResponse.EventCase.RECEIPT,
                InvokeEntityActionResponse.EventCase.CHANGE);
        Change change = frames.get(2).getChange();
        assertThat(change.getSelfWrite()).isTrue();
        assertThat(change.getEntity().getFingerprint()).hasSize(64);
        Asset row = row("page", "P2");
        assertThat(change.getRowVersion()).isEqualTo(row.getRowVersion()).isPositive();
        assertThat(row.getLastWrite().getRevisionId()).isEqualTo("r1");
        assertThat(row.getSelfWrite()).isTrue();
        assertThat(row.getRunId()).startsWith("action-");
        InvokeActionRequest sent = (InvokeActionRequest) connector.calls.getFirst();
        assertThat(sent.getConnection().getSecrets()).isEqualTo(Any.pack(SECRET));
        assertThat(sent.getTarget()).isEqualTo(ref("page", "P1"));
        assertThat(sent.getIdempotencyKey()).isNotEmpty();
        assertThat(sent.getRunId()).isEqualTo(row.getRunId());
    }

    @Test
    void anActionTheConnectorLacksOrThatDoesNotFitTheSubjectIsRefused() throws Exception {
        StatusRuntimeException missing = assertThrows(StatusRuntimeException.class,
                () -> core.stub.invokeEntityAction(InvokeEntityActionRequest.newBuilder()
                        .setConnectionId(CoreFixture.CONNECTION).setCustomActionId("teleport").build()).hasNext());
        assertThat(missing.getStatus().getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);
        assertThat(reason(missing)).isEqualTo("ACTION_UNSUPPORTED");

        List<InvokeEntityActionRequest> wrong = List.of(
                InvokeEntityActionRequest.newBuilder().setRef(ref("space", "S1")).setCustomActionId("copy_page")
                        .build(),
                InvokeEntityActionRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                        .setCustomActionId("copy_page").build(),
                InvokeEntityActionRequest.newBuilder().setRef(ref("page", "P1")).setCustomActionId("copy_page")
                        .setRequest(Any.pack(Timestamp.getDefaultInstance())).build());
        for (InvokeEntityActionRequest request : wrong) {
            assertThatThrownBy(() -> core.stub.invokeEntityAction(request).hasNext())
                    .hasMessageContaining("INVALID_ARGUMENT");
        }
        assertThat(connector.calls).isEmpty();
    }

    @Test
    void anEntityAnActionAnswersThatBreaksItsKindFailsTheCall() {
        assertThatThrownBy(() -> core.stub.invokeEntityAction(InvokeEntityActionRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).setCustomActionId("refresh").build())
                .forEachRemaining(frame -> { }))
                .hasMessageContaining("INTERNAL").hasMessageContaining("no scope");
        assertThatThrownBy(() -> row("page", "P3")).hasMessageContaining("NOT_FOUND");
    }

    @Test
    void anUpdateSendsOneWriteAndStoresItsReceipt() {
        WriteEntityResponse response = core.stub.writeEntity(WriteEntityRequest.newBuilder()
                .setRef(ref("page", "P1")).setExpectedRevisionId("v1").setPatch(patch(4)).build());

        assertThat(response.getReceipt().getRevisionId()).isEqualTo("w4");
        WriteHeader header = sentHeader();
        assertThat(header.getOperation()).isEqualTo(WriteOperation.WRITE_OPERATION_UPDATE);
        assertThat(header.getTarget()).isEqualTo(ref("page", "P1"));
        assertThat(header.getExpectedRevisionId()).isEqualTo("v1");
        assertThat(header.getConnection().getSecrets()).isEqualTo(Any.pack(SECRET));
        assertThat(header.getIdempotencyKey()).isNotEmpty();
        assertThat(header.getRunId()).startsWith("write-");
        Asset row = row("page", "P1");
        assertThat(row.getLastWrite()).isEqualTo(response.getReceipt());
        assertThat(row.getLastWriteBindingId()).isEmpty();
    }

    @Test
    void theRecordedRevisionIsExpectedWhenAsked() {
        core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder()
                .setRef(ref("page", "P1")).setRevisionId("v7").setFingerprint("f7").setRunId("run-0")).build());

        core.stub.writeEntity(WriteEntityRequest.newBuilder().setRef(ref("page", "P1"))
                .setExpectRecordedRevision(true).setPatch(patch(4)).build());

        assertThat(sentHeader().getExpectedRevisionId()).isEqualTo("v7");
        assertThatThrownBy(() -> core.stub.writeEntity(WriteEntityRequest.newBuilder().setRef(ref("page", "P5"))
                .setExpectRecordedRevision(true).setPatch(patch(4)).build())).hasMessageContaining("NOT_FOUND");
    }

    @Test
    void aCreateGoesUnderTheParentAndStoresTheReceiptOfTheNewEntity() {
        WriteEntityResponse response = core.stub.writeEntity(WriteEntityRequest.newBuilder()
                .setRef(ref("space", "S1")).setOperation(WriteOperation.WRITE_OPERATION_CREATE).setPatch(patch(8))
                .build());

        WriteHeader header = sentHeader();
        assertThat(header.getParent()).isEqualTo(ref("space", "S1"));
        assertThat(header.hasTarget()).isFalse();
        assertThat(response.getReceipt().getEntity()).isEqualTo(ref("page", "P9"));
        assertThat(row("page", "P9").getLastWrite().getRevisionId()).isEqualTo("w8");
    }

    @Test
    void aDryRunAndADeleteStoreNoReceipt() {
        core.stub.writeEntity(WriteEntityRequest.newBuilder().setRef(ref("page", "P1")).setPatch(patch(4))
                .setDryRun(true).build());
        assertThat(sentHeader().getDryRun()).isTrue();
        core.stub.writeEntity(WriteEntityRequest.newBuilder().setRef(ref("page", "P2"))
                .setOperation(WriteOperation.WRITE_OPERATION_DELETE)
                .setDeleteMode(DeleteMode.DELETE_MODE_PERMANENT).build());
        assertThat(sentHeader().getDeleteMode()).isEqualTo(DeleteMode.DELETE_MODE_PERMANENT);

        assertThatThrownBy(() -> row("page", "P1")).hasMessageContaining("NOT_FOUND");
        assertThatThrownBy(() -> row("page", "P2")).hasMessageContaining("NOT_FOUND");
    }

    @Test
    void aWriteTheKindCannotTakeIsRefusedBeforeTheConnectorIsCalled() throws Exception {
        assertRefused(WriteEntityRequest.newBuilder().setRef(ref("space", "S1")).setPatch(patch(4)).build(),
                Status.Code.FAILED_PRECONDITION, "WRITE_UNSUPPORTED");
        assertRefused(WriteEntityRequest.newBuilder().setRef(ref("page", "P1"))
                .setPatch(Any.pack(Timestamp.getDefaultInstance())).build(),
                Status.Code.INVALID_ARGUMENT, "WRITE_INVALID_PATCH");
        assertRefused(WriteEntityRequest.newBuilder().setRef(ref("page", "P1"))
                .setOperation(WriteOperation.WRITE_OPERATION_CREATE).setPatch(patch(4)).build(),
                Status.Code.INVALID_ARGUMENT, "WRITE_INVALID_PATCH");
        assertRefused(WriteEntityRequest.newBuilder().setRef(ref("space", "S1"))
                .setOperation(WriteOperation.WRITE_OPERATION_DELETE).build(),
                Status.Code.FAILED_PRECONDITION, "WRITE_UNSUPPORTED");
        assertThat(connector.calls).isEmpty();
    }

    @Test
    void theConnectorsRefusalOfAWriteReachesTheCaller() throws Exception {
        assertRefused(WriteEntityRequest.newBuilder().setRef(ref("page", "P1")).setPatch(patch(13)).build(),
                Status.Code.FAILED_PRECONDITION, "WRITE_CONFLICT");
        assertThatThrownBy(() -> row("page", "P1")).hasMessageContaining("NOT_FOUND");
    }

    @Test
    void aRecordedEchoOfAWriteIsASelfWrite() {
        core.stub.writeEntity(WriteEntityRequest.newBuilder().setRef(ref("page", "P1")).setPatch(patch(4)).build());
        EntityRecorder recorder = new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads);

        Change echo = recorder.record(new EntityRecorder.Source(core.catalog.listConnectors().getConnectors(0),
                CoreFixture.CONNECTION, "run-2", Any.getDefaultInstance()),
                WritingConnector.upsert("e1", page("P1", "w4", 4))).getFirst().change();

        assertThat(echo.getSelfWrite()).isTrue();
        assertThat(row("page", "P1").getRevisionId()).isEqualTo("w4");
    }
}
