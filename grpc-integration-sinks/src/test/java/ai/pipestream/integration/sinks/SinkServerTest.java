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
import ai.pipestream.okf.OkfEntityMapper;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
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
                    SinkServer.ENV_GRPC_PORT, "0"))) {
                ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext()
                        .build();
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

    @Test
    void theOkfSinkLoadsMappersFromThePluginDirectory(@TempDir Path plugins) throws Exception {
        try (JarOutputStream jar = new JarOutputStream(Files.newOutputStream(plugins.resolve("plugin.jar")))) {
            jar.putNextEntry(new JarEntry("META-INF/services/" + OkfEntityMapper.class.getName()));
            jar.write(PluginMapper.class.getName().getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
        }

        assertThat(deliverPluginEntity(Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0",
                SinkServer.ENV_PLUGIN_DIR, plugins.toString())).hasAck()).isTrue();
        assertThat(deliverPluginEntity(Map.of(SinkServer.ENV_SINK_ID, "okf", SinkServer.ENV_GRPC_PORT, "0"))
                .getError().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION.value());
    }

    private DeliverResponse deliverPluginEntity(Map<String, String> env) throws Exception {
        try (SinkServer server = SinkServer.start(env)) {
            ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext()
                    .build();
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
                                .setConnectorId("plugin").setConnectionId("c").setKind("item").setNativeId("i1")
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
