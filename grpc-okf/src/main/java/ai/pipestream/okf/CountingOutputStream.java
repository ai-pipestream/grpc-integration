package ai.pipestream.okf;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/** Counts the bytes that pass; {@link #close()} flushes and leaves the stream behind it open. */
final class CountingOutputStream extends FilterOutputStream {

    private long count;

    /**
     * Counts what is written to a stream.
     *
     * @param out the stream
     */
    CountingOutputStream(OutputStream out) {
        super(out);
    }

    /** The bytes written so far. */
    long count() {
        return count;
    }

    @Override
    public void write(int b) throws IOException {
        out.write(b);
        count++;
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
        out.write(bytes, offset, length);
        count += length;
    }

    @Override
    public void close() throws IOException {
        flush();
    }
}
