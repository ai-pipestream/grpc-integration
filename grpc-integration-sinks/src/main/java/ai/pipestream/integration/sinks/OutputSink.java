package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.output.OutputObject;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Keeps the latest {@code SinkRecord} of each delivered entity in an output
 * store, as protobuf bytes at {@link SinkRecords#key} plus {@code .pb}. The ack's receipt is the object key.
 */
final class OutputSink implements DeliverySink {

    private final OutputTargets targets;
    private final BindingCache<OutputTarget> open;
    /** Media type of a written record. */
    static final String MEDIA_TYPE = "application/x-protobuf";

    private final ExecutorService writes = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * Creates a sink over a kind of store.
     *
     * @param targets opens the store of each binding
     */
    OutputSink(OutputTargets targets) {
        this.targets = targets;
        this.open = new BindingCache<>(targets::open);
    }

    @Override
    public SinkDescriptor descriptor() {
        return targets.descriptor();
    }

    @Override
    public CompletableFuture<DeliveryAck> deliver(DeliverRequest request) {
        CompletableFuture<DeliveryAck> ack = new CompletableFuture<>();
        writes.execute(() -> {
            try {
                ack.complete(write(request));
            } catch (SinkFailure | RuntimeException failure) {
                ack.completeExceptionally(failure);
            }
        });
        return ack;
    }

    private DeliveryAck write(DeliverRequest request) throws SinkFailure {
        if (!request.hasChange() || !request.getChange().getEntity().hasRef()) {
            throw SinkFailure.invalid("the delivery carries no entity");
        }
        OutputTarget target = open.get(request.getBindingId(), request.getSettings(), request.getSecrets());
        String key = SinkRecords.key(target.prefix(), request.getChange().getEntity().getRef()) + ".pb";
        try {
            target.store().put(OutputObject.of(key, SinkRecords.of(request).toByteArray(), MEDIA_TYPE));
        } catch (IllegalArgumentException e) {
            throw SinkFailure.invalid("the store cannot hold the record: " + e.getMessage());
        } catch (IOException | RuntimeException e) {
            throw new SinkFailure(targets.status(e));
        }
        return DeliveryAck.newBuilder().setReceipt(key).build();
    }

    @Override
    public void close() {
        writes.shutdownNow();
        open.close();
    }
}
