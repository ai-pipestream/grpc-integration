package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.okf.OkfRuleException;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The sink process. */
class SinkServerTest {

    @TempDir
    Path root;

    @Test
    void eachSinkIdServesThatSink() throws Exception {
        for (String sinkId : new String[] {"filesystem", "s3", "kafka", "okf"}) {
            try (SinkServer server = SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, sinkId,
                    SinkServer.ENV_GRPC_PORT, "0", SinkServer.ENV_PLUGIN_DIR, plugins().toString()))) {
                ManagedChannel channel = channel(server);
                try {
                    assertThat(SinkServiceGrpc.newBlockingStub(channel)
                            .describeSink(DescribeSinkRequest.getDefaultInstance()).getSink().getSinkId())
                            .isEqualTo(sinkId);
                } finally {
                    channel.shutdownNow();
                }
            }
        }
    }

    private static ManagedChannel channel(SinkServer server) {
        return GrpcTransport.from(Map.of()).channel("localhost:" + server.port()).build();
    }

    private Path plugins() throws Exception {
        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfTestRules.write(plugins);
        return plugins;
    }

    @Test
    void theOkfSinkMapsWithTheRulesOfThePluginDirectory() throws Exception {
        Map<String, String> env = Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0",
                SinkServer.ENV_PLUGIN_DIR, plugins().toString());

        assertThat(deliver(env, "fake").hasAck()).isTrue();
        assertThat(deliver(env, "other").getError().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION.value());
    }

    @Test
    void theOkfSinkNeedsRuleFilesThatCompile(@TempDir Path empty) throws Exception {
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SINK_PLUGIN_DIR is required");
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_PLUGIN_DIR, empty.toString())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("no *.okf.txtpb file");
        Path plugins = plugins();
        Files.writeString(plugins.resolve("fake.okf.txtpb"), OkfTestRules.FAKE.replace("entity.ref.kind",
                "entity.ref.nope"), StandardCharsets.UTF_8);
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_PLUGIN_DIR, plugins.toString())))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("does not compile");
        Files.delete(plugins.resolve("fake.okf.binpb"));
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_PLUGIN_DIR, plugins.toString())))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("fake.okf.binpb");
    }

    @Test
    void aDeliveryOverTheMessageLimitOfTheProcessIsRefused() throws Exception {
        Map<String, String> env = new HashMap<>(Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0",
                SinkServer.ENV_PLUGIN_DIR, plugins().toString(), GrpcTransport.ENV_MAX_MESSAGE_BYTES, "10000"));
        assertThat(deliver(env, "fake").hasAck()).isTrue();

        env.put(GrpcTransport.ENV_MAX_MESSAGE_BYTES, "100");

        assertThatThrownBy(() -> deliver(env, "fake")).isInstanceOf(ExecutionException.class).cause()
                .satisfies(refused -> assertThat(GrpcTransport.messageTooLarge(Status.fromThrowable(refused)))
                        .isTrue());
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "s3",
                GrpcTransport.ENV_MAX_MESSAGE_BYTES, "4MiB"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("GRPC_MAX_MESSAGE_BYTES");
    }

    private DeliverResponse deliver(Map<String, String> env, String connectorId) throws Exception {
        try (SinkServer server = SinkServer.start(env)) {
            ManagedChannel channel = channel(server);
            try {
                CompletableFuture<DeliverResponse> answer = new CompletableFuture<>();
                StreamObserver<DeliverRequest> stream = SinkServiceGrpc.newStub(channel).deliver(
                        new StreamObserver<>() {
                            @Override
                            public void onNext(DeliverResponse response) {
                                answer.complete(response);
                            }

                            @Override
                            public void onError(Throwable failure) {
                                answer.completeExceptionally(failure);
                            }

                            @Override
                            public void onCompleted() {
                            }
                        });
                stream.onNext(SinkTestSupport.request("d1", OkfSinkSettings.newBuilder().setFilesystem(
                        FilesystemSinkSettings.newBuilder().setDirectory(root.toString())).build(),
                        SinkTestSupport.change(ChangeOperation.CHANGE_OPERATION_UPSERT, EntityRef.newBuilder()
                                .setConnectorId(connectorId).setConnectionId("c").setKind("page").setNativeId("p1")
                                .build(), 1)));
                stream.onCompleted();
                return answer.get(10, TimeUnit.SECONDS);
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void anUnknownSinkIdOrPortIsRefused() {
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "warc")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SINK_ID");
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "s3",
                SinkServer.ENV_GRPC_PORT, "x"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SINK_GRPC_PORT");
    }
}
