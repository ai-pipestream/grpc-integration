package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.EntityRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** {@link OkfChanges} in memory: lost when the process stops. */
final class MemoryOkfChanges implements OkfChanges {

    private final Map<String, Map<String, Change>> bindings = new TreeMap<>();

    @Override
    public synchronized void put(String bindingId, Change change) {
        Map<String, Change> changes = bindings.computeIfAbsent(bindingId, id -> new TreeMap<>());
        String assetId = SinkRecords.assetId(change.getEntity().getRef());
        changes.put(assetId, OkfChanges.kept(changes.get(assetId), change));
    }

    @Override
    public synchronized List<Change> connection(String bindingId, String connectorId, String connectionId) {
        List<Change> found = new ArrayList<>();
        for (Change change : bindings.getOrDefault(bindingId, Map.of()).values()) {
            EntityRef ref = change.getEntity().getRef();
            if (ref.getConnectorId().equals(connectorId) && ref.getConnectionId().equals(connectionId)) {
                found.add(change);
            }
        }
        return found;
    }

    @Override
    public void close() {
    }
}
