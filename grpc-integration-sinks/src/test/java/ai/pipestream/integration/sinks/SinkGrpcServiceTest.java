package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.SinkDescriptor;
import io.grpc.Status;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** What a delivery is answered when its sink fails in a way it did not foresee. */
class SinkGrpcServiceTest {

    /** A sink whose every delivery fails with one throwable. */
    private record Failing(Throwable failure) implements DeliverySink {

        @Override
        public SinkDescriptor descriptor() {
            return SinkDescriptor.getDefaultInstance();
        }

        @Override
        public CompletableFuture<DeliveryAck> deliver(DeliverRequest request) {
            return CompletableFuture.failedFuture(failure);
        }

        @Override
        public void close() {
        }
    }

    private static com.google.rpc.Status answer(Throwable failure) throws Exception {
        try (SinkTestSupport sink = new SinkTestSupport(new Failing(failure))) {
            List<DeliverResponse> answers = sink.deliver(request("d1", FilesystemSinkSettings.getDefaultInstance(),
                    change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));
            assertThat(answers).hasSize(1);
            return answers.getFirst().getError();
        }
    }

    @Test
    void anUnforeseenFailureIsInternalNamedWithoutItsPackageOrCause() throws Exception {
        com.google.rpc.Status described = answer(new IllegalStateException("no more room", new IOException("disk")));
        com.google.rpc.Status bare = answer(new UnsupportedOperationException());

        assertThat(described.getCode()).isEqualTo(Status.Code.INTERNAL.value());
        assertThat(described.getMessage()).isEqualTo("IllegalStateException: no more room");
        assertThat(bare.getMessage()).isEqualTo("UnsupportedOperationException");
    }
}
