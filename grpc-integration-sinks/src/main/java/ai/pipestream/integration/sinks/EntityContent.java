package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Iterator;

/** Reads the content bytes of a delivered entity. */
@FunctionalInterface
interface EntityContent extends AutoCloseable {

    /** Reads nothing: every entity's content is empty. */
    EntityContent NONE = entity -> ByteString.EMPTY;

    /**
     * The entity's content bytes.
     *
     * @param entity the delivered entity
     * @return the bytes; empty when the entity has none
     * @throws SinkFailure when they cannot be read
     */
    ByteString read(Entity entity) throws SinkFailure;

    /** Releases what the reader holds open. */
    @Override
    default void close() {
    }

    /**
     * Reads inline bytes from the entity and referenced bytes through
     * {@code EntityService.ReadContent} at the delivered revision. A refused
     * read fails with the core's status; a frame larger than the sink accepts
     * fails with FAILED_PRECONDITION, so the core does not send the delivery
     * again.
     *
     * @param core a channel to the core; closing the reader shuts it down
     * @return the reader
     */
    static EntityContent through(ManagedChannel core) {
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(core);
        EntityContent reader = entity -> {
            if (entity.getContent().hasInline()) {
                return entity.getContent().getInline();
            }
            if (!entity.getContent().hasReference()) {
                return ByteString.EMPTY;
            }
            ReadContentRequest request = ReadContentRequest.newBuilder()
                    .setRevision(EntityRevision.newBuilder().setRef(entity.getRef())
                            .setRevisionId(entity.getRevisionId()))
                    .build();
            try {
                Iterator<ReadContentResponse> frames = entities.readContent(request);
                ByteString bytes = ByteString.EMPTY;
                while (frames.hasNext()) {
                    ReadContentResponse frame = frames.next();
                    if (frame.hasChunk()) {
                        bytes = bytes.concat(frame.getChunk());
                    }
                }
                return bytes;
            } catch (StatusRuntimeException e) {
                Status status = GrpcTransport.messageTooLarge(e.getStatus())
                        ? Status.FAILED_PRECONDITION.withDescription(e.getStatus().getDescription()) : e.getStatus();
                throw new SinkFailure(status.withDescription("reading the content of " + entity.getRef().getKind()
                        + " " + entity.getRef().getNativeId() + " failed: " + status.getDescription()));
            }
        };
        return new EntityContent() {
            @Override
            public ByteString read(Entity entity) throws SinkFailure {
                return reader.read(entity);
            }

            @Override
            public void close() {
                core.shutdownNow();
            }
        };
    }
}
