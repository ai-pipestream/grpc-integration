package ai.pipestream.output;

import java.io.IOException;

/** A destination for output objects: a directory, a bucket. */
public interface OutputStore extends AutoCloseable {

    /**
     * Refuses a key the store cannot hold an object at.
     *
     * @param key the key
     * @throws IllegalArgumentException when no write of the key can succeed
     */
    void requireKey(String key);

    /**
     * Writes one object, streaming its content. A reader of the key sees the
     * whole object once this returns, and until then what was there before;
     * a write that fails leaves that in place.
     *
     * @param object the object
     * @throws IOException if the write fails
     * @throws IllegalArgumentException when the store cannot hold an object at the key
     */
    void put(OutputObject object) throws IOException;

    /**
     * Removes an object; does nothing when there is none.
     *
     * @param key its key
     * @throws IOException if the removal fails
     * @throws IllegalArgumentException when the store cannot hold an object at the key
     */
    void delete(String key) throws IOException;

    /**
     * Releases resources. Default is a no-op.
     */
    @Override
    default void close() {
    }
}
