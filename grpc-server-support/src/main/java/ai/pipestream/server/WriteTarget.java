package ai.pipestream.server;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteReceipt;

import java.io.InputStream;

/** The writer of one connection: what a {@link WriteStream} runs each write against. */
public interface WriteTarget {

    /**
     * The largest content a write of this connection may carry.
     *
     * @return the limit in bytes; 0 = none
     */
    long maxContentBytes();

    /**
     * Makes one write.
     *
     * @param header the write
     * @param createdParent the entity an earlier write of the stream created, for a CREATE
     *        with {@code parent_write_id}; null otherwise
     * @param content the write's content bytes as they arrive; null for a write without content
     * @return the receipt
     * @throws Exception when the write fails; {@link WriteRefused} carries its own status
     */
    WriteReceipt run(WriteHeader header, EntityRef createdParent, InputStream content) throws Exception;
}
