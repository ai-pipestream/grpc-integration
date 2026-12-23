package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.Base64;
import java.util.Optional;

/**
 * The core's claim checks: the {@code Content.reference} of a recorded
 * envelope. One is {@value #PREFIX} followed by the unpadded base64url form
 * of the {@code EntityRevision} it stands for. It holds no secret, and
 * reading by it is reading by that revision. An envelope the core hands on
 * (a ledger row, a run frame, a hook subject, a delivery) carries one in
 * place of inline content bytes as well.
 */
final class ClaimChecks {

    /** Starts every claim check and names its version; the dot is not a base64url character. */
    static final String PREFIX = "cc1.";

    private ClaimChecks() {
    }

    /**
     * The claim check of one revision; the same for the same revision.
     *
     * @param ref the entity
     * @param revisionId its revision
     * @return the claim check
     */
    static String mint(EntityRef ref, String revisionId) {
        EntityRevision revision = EntityRevision.newBuilder().setRef(EntityRef.newBuilder()
                .setConnectorId(ref.getConnectorId()).setConnectionId(ref.getConnectionId())
                .setKind(ref.getKind()).setNativeId(ref.getNativeId())).setRevisionId(revisionId).build();
        return PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(revision.toByteArray());
    }

    /**
     * An envelope as the core hands it on: inline content bytes are replaced
     * by the claim check of the envelope's own revision, and their count is
     * declared when the producer declared none.
     *
     * @param entity a recorded envelope, with its ref and revision
     * @return the envelope without content bytes; the same envelope when it holds none
     */
    static Entity byReference(Entity entity) {
        Content content = entity.getContent();
        if (!content.hasInline()) {
            return entity;
        }
        Content.Builder summary = content.toBuilder().setReference(mint(entity.getRef(), entity.getRevisionId()));
        if (summary.getSizeBytes() == 0) {
            summary.setSizeBytes(content.getInline().size());
        }
        return entity.toBuilder().setContent(summary).build();
    }

    /**
     * The revision a claim check stands for.
     *
     * @param reference what a caller sent
     * @return the revision; empty when {@link #mint} makes no such string
     */
    static Optional<EntityRevision> parse(String reference) {
        if (!reference.startsWith(PREFIX)) {
            return Optional.empty();
        }
        EntityRevision revision;
        try {
            revision = EntityRevision.parseFrom(Base64.getUrlDecoder().decode(reference.substring(PREFIX.length())));
        } catch (IllegalArgumentException | InvalidProtocolBufferException e) {
            return Optional.empty();
        }
        boolean named = !revision.getRef().getNativeId().isEmpty() && !revision.getRevisionId().isEmpty();
        return named && mint(revision.getRef(), revision.getRevisionId()).equals(reference)
                ? Optional.of(revision) : Optional.empty();
    }
}
