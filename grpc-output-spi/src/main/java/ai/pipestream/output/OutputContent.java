package ai.pipestream.output;

import java.io.IOException;
import java.io.OutputStream;

/** The bytes of an output object, written out on demand. */
@FunctionalInterface
public interface OutputContent {

    /**
     * Writes the bytes, from the first to the last.
     *
     * @param out where they go; not closed
     * @throws IOException when they cannot be read or written
     */
    void writeTo(OutputStream out) throws IOException;

    /**
     * Bytes held in memory.
     *
     * @param bytes the bytes, copied
     * @return the content
     */
    static OutputContent of(byte[] bytes) {
        byte[] copy = bytes.clone();
        return out -> out.write(copy);
    }
}
