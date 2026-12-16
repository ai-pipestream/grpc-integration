package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Reading delivered entities' bytes from the core. */
class EntityContentTest {

    private final List<ReadContentRequest> requests = new CopyOnWriteArrayList<>();
    private Server server;
    private EntityContent content;

    @BeforeEach
    void start() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new EntityServiceGrpc.EntityServiceImplBase() {
                    @Override
                    public void readContent(ReadContentRequest request, StreamObserver<ReadContentResponse> out) {
                        requests.add(request);
                        if (request.getRevision().getRef().getNativeId().equals("gone")) {
                            out.onError(Status.NOT_FOUND.withDescription("no such revision").asRuntimeException());
                            return;
                        }
                        out.onNext(ReadContentResponse.newBuilder()
                                .setHeader(Content.newBuilder().setSizeBytes(6)).build());
                        out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFromUtf8("abc")).build());
                        out.onNext(ReadContentResponse.newBuilder().setChunk(ByteString.copyFromUtf8("def")).build());
                        out.onCompleted();
                    }
                }).build().start();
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
        ByteString bytes = content.read(entity("f1", Content.newBuilder().setReference("claim").build()));

        assertThat(bytes.toStringUtf8()).isEqualTo("abcdef");
        assertThat(requests).singleElement().satisfies(request -> {
            assertThat(request.getRevision().getRef().getNativeId()).isEqualTo("f1");
            assertThat(request.getRevision().getRevisionId()).isEqualTo("r7");
        });
    }

    @Test
    void inlineBytesAndNoBytesNeedNoRead() throws Exception {
        assertThat(content.read(entity("f1", Content.newBuilder().setInline(ByteString.copyFromUtf8("x")).build()))
                .toStringUtf8()).isEqualTo("x");
        assertThat(content.read(entity("f1", Content.newBuilder().setMediaType("text/plain").build()))).isEmpty();
        assertThat(requests).isEmpty();
    }

    @Test
    void aRefusedReadFailsTheDeliveryWithTheCoresStatus() {
        assertThatThrownBy(() -> content.read(entity("gone", Content.newBuilder().setReference("claim").build())))
                .isInstanceOfSatisfying(SinkFailure.class, failure -> {
                    assertThat(failure.status().getCode()).isEqualTo(Status.Code.NOT_FOUND);
                    assertThat(failure).hasMessageContaining("file gone").hasMessageContaining("no such revision");
                });
    }
}
