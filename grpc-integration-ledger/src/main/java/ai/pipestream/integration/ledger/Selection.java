package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.ListAssetsRequest;

import java.util.List;
import java.util.Set;

/**
 * The rows a store reads for a list request: those an index holds under some
 * keys, within a range of asset ids. It holds every row the request matches.
 *
 * @param by what the index is on
 * @param keys the keys read, each a value of every part of the index; a row is under one of them at most
 * @param from asset ids after this one
 * @param to asset ids before this one; empty for no end
 */
record Selection(By by, List<List<String>> keys, String from, String to) {

    /** What rows are looked up by. */
    enum By {
        /** The entity a row is derived from, by asset id. */
        SOURCE,
        /** An access control a row's access names, by asset id. */
        CONTROL,
        /** The scope of a row, by asset id. */
        SCOPE,
        /** The connection and the kind of a row. */
        KIND,
        /** The connection of a row. */
        CONNECTION,
        /** Nothing: every row. */
        ALL
    }

    /** Most keys one read merges; a request with more kinds reads its whole connection. */
    private static final int MOST_KEYS = 100;

    /**
     * Picks the index that narrows a list request most.
     *
     * @param request the list request
     * @param assetId rows after this key; empty starts at the first
     * @return what to read
     */
    static Selection of(ListAssetsRequest request, String assetId) {
        String from = assetId;
        String to = "";
        if (!request.getConnectorId().isEmpty()) {
            String prefix = AssetIds.prefix(request.getConnectorId(), request.getConnectionId());
            from = AssetIds.ORDER.compare(assetId, prefix) < 0 ? prefix : assetId;
            to = prefix.substring(0, prefix.length() - 1) + (char) (':' + 1);
        }
        String connection = request.getConnectionId();
        Set<String> kinds = Set.copyOf(request.getKindsList());
        if (request.hasDerivedFrom()) {
            return new Selection(By.SOURCE, List.of(List.of(AssetIds.of(request.getDerivedFrom()))), from, to);
        }
        if (request.hasAccessControl()) {
            return new Selection(By.CONTROL, List.of(List.of(AssetIds.of(request.getAccessControl()))), from, to);
        }
        if (request.hasScope()) {
            return new Selection(By.SCOPE, List.of(List.of(AssetIds.of(request.getScope()))), from, to);
        }
        if (connection.isEmpty()) {
            return new Selection(By.ALL, List.of(List.of()), from, to);
        }
        if (kinds.isEmpty() || kinds.size() > MOST_KEYS) {
            return new Selection(By.CONNECTION, List.of(List.of(connection)), from, to);
        }
        return new Selection(By.KIND, kinds.stream().map(kind -> List.of(connection, kind)).toList(), from, to);
    }
}
