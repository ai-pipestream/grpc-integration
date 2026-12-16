package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The sink process. */
class SinkServerTest {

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
    void anUnknownSinkIdOrPortIsRefused() {
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "warc")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SINK_ID");
        assertThatThrownBy(() -> SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "s3",
                SinkServer.ENV_GRPC_PORT, "x"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SINK_GRPC_PORT");
    }
}
