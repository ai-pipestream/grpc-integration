package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Reading delivered entities' bytes from the core. */
class EntityContentTest {

    private final List<ReadContentRequest> requests = new CopyOnWriteArrayList<>();
    private Server server;
    private EntityContent content;
    private final CountDownLatch cancelled = new CountDownLatch(1);
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    /** A core whose content is the six bytes "abcdef", in two chunks; the read of "endless" sends one byte and never ends. */
    private final class Core extends EntityServiceGrpc.EntityServiceImplBase {

        @Override
        public void readContent(ReadContentRequest request, StreamObserver<ReadContentResponse> out) {
            requests.add(request);
            if (request.getRevision().getRef().getNativeId().equals("gone")) {
                out.onError(Status.NOT_FOUND.withDescription("no such revision").asRuntimeException());
                return;
            }
            if (request.getRevision().getRef().getNativeId().equals("endless")) {
                ((ServerCallStreamObserver<ReadContentResponse>) out).setOnCancelHandler(cancelled::countDown);
                out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFromUtf8("a")).build());
                return;
            }
            out.onNext(ReadContentResponse.newBuilder().setHeader(Content.newBuilder().setSizeBytes(6)).build());
            out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFromUtf8("abc")).build());
            out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFromUtf8("def")).build());
            out.onCompleted();
        }
    }

    @BeforeEach
    void start() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(new Core()).build().start();
        content = EntityContent.through(InProcessChannelBuilder.forName(name).directExecutor().build());
    }

    @AfterEach
    void stop() {
        content.close();
        server.shutdownNow();
    }

    private static Entity entity(String nativeId, Content body) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("c").setConnectionId("conn")
                .setKind("file").setNativeId(nativeId)).setRevisionId("r7").setContent(body).build();
    }

    @Test
    void referencedBytesAreReadAtTheDeliveredRevision() throws Exception {
        List<String> writes = new ArrayList<>();
        boolean read = content.read(entity("f1", Content.newBuilder().setReference("claim").build()),
                new OutputStream() {
                    @Override
                    public void write(int b) {
                        writes.add(String.valueOf((char) b));
                    }

                    @Override
                    public void write(byte[] chunk, int offset, int length) {
                        writes.add(new String(chunk, offset, length, StandardCharsets.UTF_8));
                    }
                });

        assertThat(read).isTrue();
        assertThat(writes).as("each chunk as it came").containsExactly("abc", "def");
        assertThat(requests).singleElement().satisfies(request -> {
            assertThat(request.getRevision().getRef().getNativeId()).isEqualTo("f1");
            assertThat(request.getRevision().getRevisionId()).isEqualTo("r7");
        });
    }

    @Test
    void inlineBytesAndNoBytesNeedNoRead() throws Exception {
        assertThat(content.read(entity("f1", Content.newBuilder().setMediaType("text/plain").build()), bytes))
                .isFalse();
        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEmpty();
        assertThat(content.read(entity("f1", Content.newBuilder().setInline(ByteString.copyFromUtf8("x")).build()),
                bytes)).isTrue();
        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEqualTo("x");
        assertThat(requests).isEmpty();
    }

    @Test
    void aReadWhoseBytesAreNotTakenIsCancelled() throws Exception {
        OutputStream full = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("disk full");
            }
        };

        assertThatThrownBy(() -> content.read(entity("endless", Content.newBuilder().setReference("claim").build()),
                full)).isInstanceOf(IOException.class).hasMessage("disk full");

        assertThat(cancelled.await(10, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void aRefusedReadFailsTheDeliveryWithTheCoresStatus() {
        assertThatThrownBy(() -> content.read(entity("gone", Content.newBuilder().setReference("claim").build()),
                bytes))
                .isInstanceOfSatisfying(SinkFailure.class, failure -> {
                    assertThat(failure.status().getCode()).isEqualTo(Status.Code.NOT_FOUND);
                    assertThat(failure).hasMessageContaining("file gone").hasMessageContaining("no such revision");
                });
    }

    @Test
    void aFrameLargerThanTheSinkAcceptsFailsTheDeliveryForGood() throws Exception {
        Server remote = GrpcTransport.from(Map.of()).server(0).addService(new Core()).build().start();
        try (EntityContent limited = EntityContent.through(GrpcTransport.from(
                Map.of(GrpcTransport.ENV_MAX_MESSAGE_BYTES, "4")).channel("localhost:" + remote.getPort()).build())) {
            assertThatThrownBy(() -> limited.read(entity("f1", Content.newBuilder().setReference("claim").build()),
                    bytes))
                    .isInstanceOfSatisfying(SinkFailure.class, failure -> {
                        assertThat(failure.status().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                        assertThat(failure).hasMessageContaining("gRPC message exceeds maximum size 4: 5");
                    });
        } finally {
            remote.shutdownNow();
        }
    }
}
