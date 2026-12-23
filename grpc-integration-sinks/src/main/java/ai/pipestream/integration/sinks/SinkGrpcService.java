package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CompletionException;

/**
 * SinkService over one {@link DeliverySink}. Deliveries of a stream run
 * concurrently; each is answered once, in the order they finish.
 */
final class SinkGrpcService extends SinkServiceGrpc.SinkServiceImplBase {

    private final DeliverySink sink;

    /**
     * Serves {@code sink}.
     *
     * @param sink the sink
     */
    SinkGrpcService(DeliverySink sink) {
        this.sink = sink;
    }

    @Override
    public void describeSink(DescribeSinkRequest request, StreamObserver<DescribeSinkResponse> observer) {
        observer.onNext(DescribeSinkResponse.newBuilder().setSink(sink.descriptor()).build());
        observer.onCompleted();
    }

    @Override
    public StreamObserver<DeliverRequest> deliver(StreamObserver<DeliverResponse> observer) {
        return new Deliveries(observer);
    }

    /** One Deliver stream. */
    private final class Deliveries implements StreamObserver<DeliverRequest> {

        private final StreamObserver<DeliverResponse> observer;
        private int open = 1;
        private boolean done;

        Deliveries(StreamObserver<DeliverResponse> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(DeliverRequest request) {
            synchronized (this) {
                open++;
            }
            sink.deliver(request).whenComplete((ack, failure) -> {
                DeliverResponse.Builder response = DeliverResponse.newBuilder()
                        .setDeliveryId(request.getDeliveryId());
                if (failure == null) {
                    response.setAck(ack);
                } else {
                    Status status = status(failure);
                    response.setError(com.google.rpc.Status.newBuilder().setCode(status.getCode().value())
                            .setMessage(status.getDescription() == null ? "" : status.getDescription()));
                }
                answer(response.build());
            });
        }

        private synchronized void answer(DeliverResponse response) {
            if (!done) {
                observer.onNext(response);
            }
            finished();
        }

        @Override
        public synchronized void onError(Throwable failure) {
            done = true;
        }

        @Override
        public synchronized void onCompleted() {
            finished();
        }

        private void finished() {
            open--;
            if (open == 0 && !done) {
                done = true;
                observer.onCompleted();
            }
        }
    }

    private static Status status(Throwable failure) {
        Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause() : failure;
        if (cause instanceof SinkFailure sinkFailure) {
            return sinkFailure.status();
        }
        return Status.INTERNAL.withDescription(SinkFailure.describe(cause));
    }
}
