package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.SinkDescriptor;
import java.util.concurrent.CompletableFuture;

/** One sink behind {@link SinkGrpcService}. */
interface DeliverySink extends AutoCloseable {

    /**
     * The sink's self-description.
     *
     * @return the descriptor
     */
    SinkDescriptor descriptor();

    /**
     * Delivers one change.
     *
     * @param request the delivery
     * @return the ack, or a future failed with a {@link SinkFailure}
     */
    CompletableFuture<DeliveryAck> deliver(DeliverRequest request);

    /** Releases what the sink holds open for its bindings. */
    @Override
    void close();
}
