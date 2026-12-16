package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** A {@link PayloadStore} in memory. */
final class MemoryPayloadStore implements PayloadStore {

    private final Map<String, Entity> envelopes = new ConcurrentHashMap<>();

    @Override
    public void put(String assetId, Entity entity) {
        envelopes.put(assetId, entity);
    }

    @Override
    public Optional<Entity> get(String assetId) {
        return Optional.ofNullable(envelopes.get(assetId));
    }

    @Override
    public void remove(String assetId) {
        envelopes.remove(assetId);
    }

    @Override
    public void close() {
        envelopes.clear();
    }
}
