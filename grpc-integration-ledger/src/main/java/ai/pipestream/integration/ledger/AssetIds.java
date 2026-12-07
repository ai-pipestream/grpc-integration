package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.EntityRef;

/** Derives the ledger row key from an entity identity. */
final class AssetIds {

    private AssetIds() {
    }

    /**
     * Builds {@code connector_id:connection_id:kind:native_id}.
     *
     * @param ref the identity; every part is required and only native_id may hold ':'
     * @return the row key
     */
    static String of(EntityRef ref) {
        require(ref.getConnectorId(), "ref.connector_id");
        require(ref.getConnectionId(), "ref.connection_id");
        require(ref.getKind(), "ref.kind");
        if (ref.getNativeId().isEmpty()) {
            throw LedgerErrors.invalid("ref.native_id is required");
        }
        return ref.getConnectorId() + ':' + ref.getConnectionId() + ':' + ref.getKind() + ':'
                + ref.getNativeId();
    }

    private static void require(String part, String name) {
        if (part.isEmpty()) {
            throw LedgerErrors.invalid(name + " is required");
        }
        if (part.indexOf(':') >= 0) {
            throw LedgerErrors.invalid(name + " must not contain ':'");
        }
    }
}
