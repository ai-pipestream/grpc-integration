package ai.pipestream.output;

import java.io.IOException;

/** A destination for output objects: a directory, a bucket. */
public interface OutputStore extends AutoCloseable {

    /**
     * Writes one object.
     *
     * @param object the object
     * @throws IOException if the write fails
     */
    void put(OutputObject object) throws IOException;

    /**
     * Releases resources. Default is a no-op.
     */
    @Override
    default void close() {
    }
}
