package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.server.GrpcTransport;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Iterator;

/** Reads the content bytes of a delivered entity. */
@FunctionalInterface
interface EntityContent extends AutoCloseable {

    /** Where a refusal of the sink's call token is logged. */
    System.Logger LOG = System.getLogger(EntityContent.class.getName());

    /** Reads nothing: no entity has content. */
    EntityContent NONE = (entity, out) -> false;

    /**
     * Writes the entity's content bytes as they are read.
     *
     * @param entity the delivered entity
     * @param out where they go; not closed
     * @return whether the entity has content, which may be empty
     * @throws SinkFailure when they cannot be read
     * @throws IOException when {@code out} does not take them
     */
    boolean read(Entity entity, OutputStream out) throws SinkFailure, IOException;

    /** Releases what the reader holds open. */
    @Override
    default void close() {
    }

    /**
     * Reads inline bytes from the entity and referenced bytes through
     * {@code EntityService.ReadContent} by the entity's claim check, one
     * response at a time. A refused read fails with the core's status; a
     * frame larger than the sink accepts fails with FAILED_PRECONDITION, so
     * the core does not send the delivery again, and a core that does not
     * accept the sink's call token with UNAVAILABLE, so it does.
     *
     * @param core a channel to the core; closing the reader shuts it down
     * @return the reader
     */
    static EntityContent through(ManagedChannel core) {
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(core);
        return new EntityContent() {
            @Override
            public boolean read(Entity entity, OutputStream out) throws SinkFailure, IOException {
                if (entity.getContent().hasInline()) {
                    entity.getContent().getInline().writeTo(out);
                    return true;
                }
                if (!entity.getContent().hasReference()) {
                    return false;
                }
                Context.CancellableContext call = Context.current().withCancellation();
                Context caller = call.attach();
                try {
                    Iterator<ReadContentResponse> frames = entities.readContent(ReadContentRequest.newBuilder()
                            .setReference(entity.getContent().getReference()).build());
                    while (frames.hasNext()) {
                        ReadContentResponse frame = frames.next();
                        if (frame.hasChunk()) {
                            frame.getChunk().writeTo(out);
                        }
                    }
                    return true;
                } catch (StatusRuntimeException e) {
                    Status status = e.getStatus();
                    if (GrpcTransport.messageTooLarge(status)) {
                        status = Status.FAILED_PRECONDITION.withDescription(status.getDescription());
                    } else if (GrpcTransport.callerRefused(e)) {
                        status = Status.UNAVAILABLE.withDescription(status.getDescription());
                        LOG.log(System.Logger.Level.WARNING, "reading content was refused: {0}",
                                status.getDescription());
                    }
                    throw new SinkFailure(status.withDescription("reading the content of "
                            + entity.getRef().getKind() + " " + entity.getRef().getNativeId() + " failed: "
                            + status.getDescription()));
                } finally {
                    call.detachAndCancel(caller, null);
                }
            }

            @Override
            public void close() {
                core.shutdownNow();
            }
        };
    }
}
