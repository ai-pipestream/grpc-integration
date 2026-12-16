package ai.pipestream.integration.sinks;

import ai.pipestream.output.OutputStore;

/**
 * An opened output store and the key prefix a binding writes under.
 *
 * @param store the store
 * @param prefix the key prefix, possibly empty
 */
record OutputTarget(OutputStore store, String prefix) implements AutoCloseable {

    @Override
    public void close() {
        store.close();
    }
}
