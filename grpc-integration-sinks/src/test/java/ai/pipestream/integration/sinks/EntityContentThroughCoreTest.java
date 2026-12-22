package ai.pipestream.integration.sinks;

import ai.pipestream.server.GrpcTransport;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.host.HostSettings;
import ai.pipestream.integration.host.IntegrationHost;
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
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.OutputStream;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The sink's content reader against the core process: a recorded file's bytes come from its connector, by the claim
 * check the core delivers in place of the connector's locator.
 */
class EntityContentThroughCoreTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
    private static final EntityRef FILE = EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1")
            .setKind("file").setNativeId("F1").build();
    private static final int CHUNK_BYTES = 50_000;

    private volatile long payloadSeconds = 1;
    private ByteString bytes;
    private Server source;
    private IntegrationHost host;
    private ManagedChannel channel;
    private EntityContent content;

    @BeforeEach
    void start() throws Exception {
        byte[] file = new byte[330_000];
        for (int i = 0; i < file.length; i++) {
            file[i] = (byte) (i * 17);
        }
        bytes = ByteString.copyFrom(file);
        source = TRANSPORT.server(0).addService(new FileConnector()).build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        host = IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_GRPC_PORT, "0",
                GrpcTransport.ENV_SECURITY, "plaintext",
                HostSettings.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(key))));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint("localhost:" + source.getPort()).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(channel);
        String runId = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1").build())
                .getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities.withDeadlineAfter(30, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        content = EntityContent.through(TRANSPORT.channel("localhost:" + host.port())
                .build());
    }

    @AfterEach
    void stop() throws Exception {
        content.close();
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
        source.shutdownNow().awaitTermination();
    }

    /** One file with its content by reference; Fetch streams the bytes in chunks. */
    private final class FileConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        private Entity file() {
            return Entity.newBuilder().setRef(FILE).setTitle("report.pdf").setObservedAt(READ_AT)
                    .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(payloadSeconds).build()))
                    .setContent(Content.newBuilder().setMediaType("application/pdf").setSizeBytes(bytes.size())
                            .setReference("https://files.example/F1"))
                    .build();
        }

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(TYPES)
                    .addKinds(EntityKind.newBuilder().setKind("file").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH))))
                    .build());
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
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder().setEntity(file())).build());
            for (int from = 0; from < bytes.size(); from += CHUNK_BYTES) {
                observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder().setContentChunk(
                        bytes.substring(from, Math.min(bytes.size(), from + CHUNK_BYTES)))).build());
            }
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder()
                    .setCompleted(FetchCompleted.newBuilder().setContentBytes(bytes.size()))).build());
            observer.onCompleted();
        }
    }

    /** The entity as a delivery carries it: the recorded revision, content by reference. */
    private Entity delivered() {
        Asset row = LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder().setRef(FILE)
                .build()).getAsset();
        return Entity.newBuilder().setRef(row.getRef()).setRevisionId(row.getRevisionId())
                .setContent(row.getContent()).build();
    }

    @Test
    void theBytesOfADeliveredFileComeFromItsConnectorThroughTheCore() throws Exception {
        Entity delivered = delivered();

        assertThat(delivered.getContent().getReference()).isNotEmpty().doesNotContain("files.example");
        ByteString.Output read = ByteString.newOutput();
        assertThat(content.read(delivered, read)).isTrue();
        assertThat(read.toByteString()).isEqualTo(bytes);
    }

    @Test
    void aFileThatChangedAtTheSourceSinceItsDeliveryFailsTheRead() {
        Entity delivered = delivered();
        payloadSeconds = 2;

        assertThatThrownBy(() -> content.read(delivered, OutputStream.nullOutputStream()))
                .isInstanceOfSatisfying(SinkFailure.class, failure -> {
            assertThat(failure.status().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
            assertThat(failure).hasMessageContaining("file F1");
        });
    }
}
