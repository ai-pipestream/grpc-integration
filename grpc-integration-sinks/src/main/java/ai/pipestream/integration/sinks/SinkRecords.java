package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.output.ObjectKeys;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** The record a sink writes for a delivery, and where it goes. */
final class SinkRecords {

    private static final int MAX_SEGMENT = 120;

    private SinkRecords() {
    }

    /**
     * The record of a delivery.
     *
     * @param request the delivery
     * @return the change with its binding, run and resolved access
     */
    static SinkRecord of(DeliverRequest request) {
        return SinkRecord.newBuilder().setBindingId(request.getBindingId()).setRunId(request.getRunId())
                .setChange(request.getChange()).addAllAccessControls(request.getAccessControlsList())
                .addAllDeletedAccessControls(request.getDeletedAccessControlsList()).build();
    }

    /**
     * The asset id of the delivered entity: {@code connector:connection:kind:native_id}.
     *
     * @param ref the entity
     * @return the id
     */
    static String assetId(EntityRef ref) {
        return ref.getConnectorId() + ':' + ref.getConnectionId() + ':' + ref.getKind() + ':' + ref.getNativeId();
    }

    /**
     * Where the bundle of a connection goes: {@code prefix/connector/connection},
     * the segments as {@link #key} writes them.
     *
     * @param prefix store prefix, possibly empty
     * @param connectorId the connector
     * @param connectionId the connection
     * @return the prefix of the bundle's keys
     */
    static String place(String prefix, String connectorId, String connectionId) {
        return ObjectKeys.under(prefix, ObjectKeys.join(segment(connectorId), segment(connectionId)));
    }

    /**
     * The store key of an entity, without extension:
     * {@code prefix/connector/connection/kind/native_id}. A segment that is not
     * filesystem-safe as it stands, holds {@code ..} or is long, is sanitized
     * and given the start of its SHA-256, so two ids never share a key.
     *
     * @param prefix store prefix, possibly empty
     * @param ref the entity
     * @return the key
     */
    static String key(String prefix, EntityRef ref) {
        return ObjectKeys.join(place(prefix, ref.getConnectorId(), ref.getConnectionId()), segment(ref.getKind()),
                segment(ref.getNativeId()));
    }

    private static String segment(String raw) {
        String safe = ObjectKeys.segment(raw);
        if (safe.equals(raw) && safe.length() <= MAX_SEGMENT && !safe.contains("..") && !safe.equals(".")) {
            return safe;
        }
        String undotted = safe.replace('.', '_');
        String head = undotted.length() > MAX_SEGMENT ? undotted.substring(0, MAX_SEGMENT) : undotted;
        return head + "~" + sha256(raw).substring(0, 16);
    }

    private static String sha256(String raw) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(raw.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing from the JDK", e);
        }
    }
}
