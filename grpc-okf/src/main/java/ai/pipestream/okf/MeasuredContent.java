package ai.pipestream.okf;

import ai.pipestream.okf.warc.WarcDigest;
import ai.pipestream.output.OutputContent;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.Objects;

/**
 * Bytes whose length and SHA-1 are known before they are written. They can
 * be written any number of times and are the same each time.
 *
 * @param size length in bytes
 * @param sha1 the digest as WARC writes it ({@link WarcDigest#sha1Label})
 * @param bytes writes them
 */
public record MeasuredContent(long size, String sha1, OutputContent bytes) implements OutputContent {

    /** No bytes. */
    public static final MeasuredContent EMPTY = of(new byte[0]);

    /**
     * Checks that every part is given.
     *
     * @param size length in bytes
     * @param sha1 the digest as WARC writes it
     * @param bytes writes them
     */
    public MeasuredContent {
        Objects.requireNonNull(sha1, "sha1");
        Objects.requireNonNull(bytes, "bytes");
    }

    /**
     * Bytes held in memory.
     *
     * @param bytes the bytes, copied
     * @return the content
     */
    public static MeasuredContent of(byte[] bytes) {
        return new MeasuredContent(bytes.length, WarcDigest.sha1Label(WarcDigest.sha1().digest(bytes)),
                OutputContent.of(bytes));
    }

    /**
     * Measures a content by writing it once to nowhere.
     *
     * @param bytes writes the bytes, the same ones each time
     * @return the content
     * @throws IOException when they cannot be read
     */
    public static MeasuredContent measure(OutputContent bytes) throws IOException {
        MessageDigest sha1 = WarcDigest.sha1();
        CountingOutputStream counted = new CountingOutputStream(
                new DigestOutputStream(OutputStream.nullOutputStream(), sha1));
        bytes.writeTo(counted);
        return new MeasuredContent(counted.count(), WarcDigest.sha1Label(sha1.digest()), bytes);
    }

    /**
     * Writes the bytes.
     *
     * @param out where they go; not closed
     * @throws IOException when they cannot be read or written, or are not {@link #size()} bytes
     */
    @Override
    public void writeTo(OutputStream out) throws IOException {
        CountingOutputStream counted = new CountingOutputStream(out);
        bytes.writeTo(counted);
        if (counted.count() != size) {
            throw new IOException("a content measured as " + size + " bytes was written as " + counted.count());
        }
    }
}
