package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.Lineage;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Function;

/**
 * Computes the fingerprints the core sets on an entity: of the envelope, and
 * of the request options it was produced under. A packed message is hashed
 * in its canonical form: parsed under its descriptor and written in
 * deterministic serialization.
 */
final class Fingerprints {

    /** Orders parents, whose order carries no meaning. */
    private static final Comparator<EntityRef> REF_ORDER = Comparator.comparing(EntityRef::getConnectorId)
            .thenComparing(EntityRef::getConnectionId)
            .thenComparing(EntityRef::getKind)
            .thenComparing(EntityRef::getNativeId);

    private Fingerprints() {
    }

    /**
     * Computes the fingerprint of an envelope. It leaves out what can differ
     * between two observations of one revision (fingerprint,
     * previous_revision_id, observed_at, Content.reference,
     * Lineage.produced_at, access, attributes) and what describes how the
     * envelope was produced rather than what it holds (revision_id,
     * schema_fingerprint, partial, options_fingerprint). Parents are hashed
     * in ref order.
     *
     * @param entity the envelope
     * @param types finds the descriptor of a packed type by full name; null
     *     when unknown
     * @return 64 lowercase hex characters
     * @throws IllegalArgumentException when the payload does not parse under
     *     its descriptor
     */
    static String entity(Entity entity, Function<String, Descriptor> types) {
        Entity.Builder canonical = entity.toBuilder()
                .clearRevisionId()
                .clearPreviousRevisionId()
                .clearFingerprint()
                .clearSchemaFingerprint()
                .clearObservedAt()
                .clearPartial()
                .clearOptionsFingerprint()
                .clearAccess()
                .clearAttributes();
        List<EntityRef> parents = entity.getParentsList().stream().sorted(REF_ORDER).toList();
        canonical.clearParents().addAllParents(parents);
        if (entity.getContent().getLocationCase() == Content.LocationCase.REFERENCE) {
            canonical.setContent(entity.getContent().toBuilder().clearReference());
        }
        if (entity.hasLineage()) {
            canonical.setLineage(entity.getLineage().toBuilder().clearProducedAt());
        }
        if (entity.hasPayload()) {
            canonical.setPayload(canonical(entity.getPayload(), types));
        }
        return sha256("entity", canonical.build());
    }

    /**
     * Computes the fingerprint of the options a request carried.
     *
     * @param options the packed options
     * @param types finds the descriptor of a packed type by full name; null
     *     when unknown
     * @return 64 lowercase hex characters
     * @throws IllegalArgumentException when the options do not parse under
     *     their descriptor
     */
    static String options(Any options, Function<String, Descriptor> types) {
        return sha256("options", canonical(options, types));
    }

    /**
     * Rewrites a packed message in deterministic serialization under its
     * descriptor; returns it unchanged when the descriptor is unknown.
     */
    private static Any canonical(Any packed, Function<String, Descriptor> types) {
        Descriptor type = types.apply(typeName(packed.getTypeUrl()));
        if (type == null) {
            return packed;
        }
        try {
            DynamicMessage message = DynamicMessage.parseFrom(type, packed.getValue());
            return packed.toBuilder().setValue(ByteString.copyFrom(deterministic(message)))
                    .build();
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(packed.getTypeUrl() + " does not parse under its descriptor: "
                    + e.getMessage(), e);
        }
    }

    /**
     * Computes the revision of a derived entity: a hash of its sorted source
     * revisions, its producer id and its producer version, and of the
     * invocation nonce when the producer is not deterministic.
     *
     * @param lineage the entity's lineage
     * @param nonce the invocation nonce; empty for a deterministic producer
     * @return 64 lowercase hex characters
     */
    static String derivedRevision(Lineage lineage, String nonce) {
        List<EntityRevision> sources = new ArrayList<>(lineage.getDerivedFromList());
        sources.sort(Comparator.comparing(EntityRevision::getRef, REF_ORDER)
                .thenComparing(EntityRevision::getRevisionId));
        Lineage canonical = Lineage.newBuilder().addAllDerivedFrom(sources).setProducerId(lineage.getProducerId())
                .setProducerVersion(lineage.getProducerVersion()).build();
        return sha256(nonce.isEmpty() ? "derived" : "derived " + nonce, canonical);
    }

    /**
     * The full type name of a type URL.
     *
     * @param typeUrl such as {@code type.googleapis.com/a.b.C}
     * @return the part after the last {@code /}
     */
    static String typeName(String typeUrl) {
        return typeUrl.substring(typeUrl.lastIndexOf('/') + 1);
    }

    private static String sha256(String label, MessageLite message) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing from this Java runtime", e);
        }
        digest.update(label.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
        digest.update(deterministic(message));
        return HexFormat.of().formatHex(digest.digest());
    }

    private static byte[] deterministic(MessageLite message) {
        byte[] bytes = new byte[message.getSerializedSize()];
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            message.writeTo(out);
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes;
    }
}
