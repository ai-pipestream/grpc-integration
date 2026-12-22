package ai.pipestream.integration.sinks;

import ai.pipestream.okf.v1.OkfContent;
import ai.pipestream.okf.warc.WarcDigest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

/**
 * The bytes of one delivery's resource on their way into the
 * {@link OkfState}: whole chunks as they fill, the rest with the entry they
 * belong to. Closing drops the chunks unless that entry was kept.
 */
final class OkfStateContent extends OutputStream {

    /** Bytes per chunk: what a delivery holds in memory of its content. */
    static final int CHUNK_BYTES = 1024 * 1024;

    private final OkfState state;
    private final String id = UUID.randomUUID().toString();
    private final MessageDigest sha1 = WarcDigest.sha1();
    private final MessageDigest sha256;
    private final ByteArrayOutputStream chunk = new ByteArrayOutputStream();
    private int chunks;
    private long size;
    private String sha1Label;
    private OkfContent measured;
    private boolean kept;

    /**
     * Starts an empty content.
     *
     * @param state keeps it
     */
    OkfStateContent(OkfState state) {
        this.state = state;
        try {
            this.sha256 = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing from the JDK", e);
        }
    }

    @Override
    public void write(int b) throws IOException {
        write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
        sha1.update(bytes, offset, length);
        sha256.update(bytes, offset, length);
        size += length;
        int from = offset;
        int left = length;
        while (left > 0) {
            int taken = Math.min(left, CHUNK_BYTES - chunk.size());
            chunk.write(bytes, from, taken);
            from += taken;
            left -= taken;
            if (chunk.size() == CHUNK_BYTES) {
                state.keepChunk(id, chunks, chunk.toByteArray());
                chunks++;
                chunk.reset();
            }
        }
    }

    /**
     * Ends the content.
     *
     * @return its length and digest
     */
    OkfContent measured() {
        if (measured == null) {
            sha1Label = WarcDigest.sha1Label(sha1.digest());
            measured = OkfContent.newBuilder().setSizeBytes(size)
                    .setSha256(HexFormat.of().formatHex(sha256.digest())).build();
        }
        return measured;
    }

    /** Keeps what follows the last whole chunk in the running transaction. */
    void keepRest() throws SQLException {
        if (chunk.size() > 0) {
            state.insertChunk(id, chunks, chunk.toByteArray());
        }
    }

    /** Notes that the entry this content belongs to was kept. */
    void kept() {
        kept = true;
    }

    /** The content's id. */
    String id() {
        return id;
    }

    /** The content's length in bytes. */
    long size() {
        return size;
    }

    /** The content's digest as WARC writes it. */
    String sha1() {
        measured();
        return sha1Label;
    }

    @Override
    public void close() {
        if (!kept && chunks > 0) {
            state.drop(id);
        }
    }
}
