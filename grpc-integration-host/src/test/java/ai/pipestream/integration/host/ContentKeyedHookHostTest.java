package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHookDueRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The content of a content-keyed hook's output in the core process over real ports: the output
 * carries the claim check of the subject revision the hook ran on, and the hook does not run again
 * while the subject's content stays the same.
 */
class ContentKeyedHookHostTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
    private static final EntityRef FILE = EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1")
            .setKind("file").setNativeId("F1").build();
    private static final EntityRef TEXT = EntityRef.newBuilder().setConnectorId("read-text")
            .setConnectionId("conn-1").setKind("text").setNativeId("F1/text").build();

    /** The revision and the content revision the source holds of the file. */
    private volatile String revision = "v1";
    private volatile String contentRevision = "c1";
    private final List<InvokeRequest> invocations = new CopyOnWriteArrayList<>();
    private Server source;
    private IntegrationHost host;
    private ManagedChannel channel;

    /** A connector of one file that fetches its current revision only, and a content-keyed hook on it. */
    @BeforeEach
    void start() throws Exception {
        source = TRANSPORT.server(0).addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
            @Override
            public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
                observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                        .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                        .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                        .setTypes(TYPES)
                        .addKinds(EntityKind.newBuilder().setKind("file")
                                .setPayloadType("google.protobuf.Timestamp")
                                .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                                .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH)))).build());
                observer.onCompleted();
            }

            @Override
            public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
                observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder().setChange(Change
                        .newBuilder().setChangeId("c1").setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                        .setEntity(file()).setOccurredAt(READ_AT))).build());
                observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder()
                        .setPassCompleted(PassCompleted.getDefaultInstance())).build());
                observer.onCompleted();
            }

            @Override
            public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
                ByteString bytes = bytes(contentRevision);
                observer.onNext(frame(FetchFrame.newBuilder().setEntity(file())));
                observer.onNext(frame(FetchFrame.newBuilder().setContentChunk(bytes)));
                observer.onNext(frame(FetchFrame.newBuilder().setCompleted(FetchCompleted.newBuilder()
                        .setContentBytes(bytes.size()).setSha256(sha256(bytes)))));
                observer.onCompleted();
            }
        }).addService(new HookServiceGrpc.HookServiceImplBase() {
            @Override
            public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
                invocations.add(request);
                observer.onNext(InvokeResponse.newBuilder().setChange(Change.newBuilder().setChangeId("t1")
                        .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(Entity.newBuilder()
                                .setRef(EntityRef.newBuilder().setKind("text").setNativeId("F1/text"))
                                .setPayload(Any.pack(Duration.getDefaultInstance()))
                                .setContent(request.getSubject().getContent()))).build());
                observer.onNext(InvokeResponse.newBuilder().setCompleted(HookCompleted.newBuilder().setEmitted(1))
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        host = IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_GRPC_PORT, "0",
                GrpcTransport.ENV_SECURITY, "plaintext",
                HostSettings.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(key))));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
        String endpoint = "localhost:" + source.getPort();
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("read-text").setVersion("1").setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake").setEndpoint(endpoint).addKinds("file")
                .setContentKeyed(true)
                .addEmits(EntityKind.newBuilder().setKind("text").setPayloadType("google.protobuf.Duration")))
                .build());
    }

    @AfterEach
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
        source.shutdownNow().awaitTermination();
    }

    /** The file as the source holds it now, with its content by a locator. */
    private Entity file() {
        return Entity.newBuilder().setRef(FILE).setRevisionId(revision).setContentRevisionId(contentRevision)
                .setTitle("renamed at " + revision).setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.getDefaultInstance()))
                .setContent(Content.newBuilder().setMediaType("text/plain")
                        .setSizeBytes(bytes(contentRevision).size()).setReference("https://files.example/F1"))
                .build();
    }

    private static ByteString bytes(String contentRevision) {
        return ByteString.copyFromUtf8("the words of " + contentRevision);
    }

    private static String sha256(ByteString bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static FetchResponse frame(FetchFrame.Builder frame) {
        return FetchResponse.newBuilder().setFrame(frame).build();
    }

    /** Runs one Extract pass over the file as the source holds it, and the hook on what is due after it. */
    private void extract(String revisionId, String contentRevisionId) {
        revision = revisionId;
        contentRevision = contentRevisionId;
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(channel);
        String run = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1").build())
                .getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities.withDeadlineAfter(30, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(run)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        awaitHooks();
    }

    /** Waits until no row is due for the hook {@code read-text}. */
    private void awaitHooks() {
        HookRegistration hook = CatalogServiceGrpc.newBlockingStub(channel)
                .listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0);
        ListHookDueRequest due = ListHookDueRequest.newBuilder().setConnectionId("conn-1")
                .setHookId(hook.getHookId()).setHookVersion(hook.getVersion()).addAllKinds(hook.getKindsList())
                .setContentKeyed(hook.getContentKeyed()).setAfterPosition(hook.getStartPosition()).build();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (LedgerServiceGrpc.newBlockingStub(channel).listHookDue(due).getAssetsCount() > 0) {
            assertThat(System.nanoTime()).as("waited 20 seconds").isLessThan(end);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
        }
    }

    private Asset row(EntityRef ref) {
        return LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder().setRef(ref).build())
                .getAsset();
    }

    /** Reads content through the core as a sink does, and joins the chunks. */
    private ByteString read(ReadContentRequest.Builder request) {
        Iterator<ReadContentResponse> frames = EntityServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(30, TimeUnit.SECONDS).readContent(request.build());
        ByteString bytes = ByteString.EMPTY;
        while (frames.hasNext()) {
            bytes = bytes.concat(frames.next().getChunk());
        }
        return bytes;
    }

    private static ReadContentRequest.Builder byClaimCheck(Asset row) {
        return ReadContentRequest.newBuilder().setReference(row.getContent().getReference());
    }

    @Test
    void theOutputStaysReadableAfterANewRevisionOfItsSubjectWithTheSameContent() {
        extract("v1", "c1");
        Asset text = row(TEXT);
        assertThat(text.getContent().getReference()).isNotEmpty().isEqualTo(row(FILE).getContent().getReference());
        assertThat(text.getLineage().getDerivedFromList()).containsExactly(EntityRevision.newBuilder().setRef(FILE)
                .setRevisionId("v1").build());

        extract("v2", "c1");

        assertThat(invocations).hasSize(1);
        assertThat(row(FILE).getRevisionId()).isEqualTo("v2");
        assertThat(row(TEXT)).isEqualTo(text);
        assertThat(read(byClaimCheck(text))).isEqualTo(bytes("c1"));
        assertThat(read(ReadContentRequest.newBuilder().setRevision(EntityRevision.newBuilder().setRef(TEXT)
                .setRevisionId(text.getRevisionId())))).isEqualTo(bytes("c1"));
        assertThat(read(ReadContentRequest.newBuilder().setRevision(EntityRevision.newBuilder().setRef(FILE)
                .setRevisionId("v1")).setOffset(4).setLength(5))).isEqualTo(bytes("c1").substring(4, 9));
    }

    @Test
    void theClaimCheckOfAnEarlierOutputIsUnavailableOnceTheContentOfItsSubjectChanged() throws Exception {
        extract("v1", "c1");
        Asset first = row(TEXT);
        extract("v2", "c1");

        extract("v3", "c2");

        Asset second = row(TEXT);
        assertThat(invocations).hasSize(2);
        assertThat(second.getContent().getReference()).isEqualTo(row(FILE).getContent().getReference())
                .isNotEqualTo(first.getContent().getReference());
        assertThat(read(byClaimCheck(second))).isEqualTo(bytes("c2"));
        StatusRuntimeException refused = assertThrows(StatusRuntimeException.class, () -> read(byClaimCheck(first)));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(StatusProto.fromThrowable(refused).getDetails(0).unpack(ErrorInfo.class).getReason())
                .isEqualTo("CONTENT_UNAVAILABLE");
    }
}
