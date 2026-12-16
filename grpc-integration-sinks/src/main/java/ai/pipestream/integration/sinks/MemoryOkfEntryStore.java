package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.v1.OkfEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** {@link OkfEntryStore} in memory: lost when the process stops. */
final class MemoryOkfEntryStore implements OkfEntryStore {

    private record Kept(EntityRef ref, OkfEntry entry) {
    }

    private final Map<String, Map<String, Kept>> bindings = new TreeMap<>();

    @Override
    public synchronized void put(String bindingId, EntityRef ref, OkfEntry entry) {
        bindings.computeIfAbsent(bindingId, id -> new TreeMap<>()).put(SinkRecords.assetId(ref), new Kept(ref, entry));
    }

    @Override
    public synchronized Optional<OkfEntry> get(String bindingId, EntityRef ref) {
        return Optional.ofNullable(bindings.getOrDefault(bindingId, Map.of()).get(SinkRecords.assetId(ref)))
                .map(Kept::entry);
    }

    @Override
    public synchronized List<OkfEntry> connection(String bindingId, String connectorId, String connectionId) {
        List<OkfEntry> found = new ArrayList<>();
        for (Kept kept : bindings.getOrDefault(bindingId, Map.of()).values()) {
            if (kept.ref().getConnectorId().equals(connectorId) && kept.ref().getConnectionId().equals(connectionId)) {
                found.add(kept.entry());
            }
        }
        return found;
    }

    @Override
    public void close() {
    }
}
