package ai.pipestream.output.s3;

import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Writes objects to an S3 bucket under a key prefix. An object of up to one
 * part is one PutObject; a larger one is a multipart upload whose parts are
 * sent as they fill, one part held in memory at a time, completed once the
 * whole content is sent and aborted when it fails.
 */
public final class S3OutputStore implements OutputStore {

    /** Part size that takes objects of up to 156 GiB. */
    public static final int DEFAULT_PART_BYTES = 16 * 1024 * 1024;
    /** S3's smallest part size. */
    public static final int MIN_PART_BYTES = 5 * 1024 * 1024;

    /** S3's longest object key. */
    private static final int MAX_KEY_BYTES = 1024;

    private final S3Client client;
    private final String bucket;
    private final String prefix;
    private final int partBytes;

    /**
     * Creates a store that writes through {@code client} and closes it on {@link #close()}.
     *
     * @param client the S3 client
     * @param bucket bucket
     * @param prefix key prefix, or blank
     * @param partBytes bytes per part of a multipart upload, at least {@link #MIN_PART_BYTES}
     * @throws IllegalArgumentException when the part size is smaller than S3 allows
     */
    public S3OutputStore(S3Client client, String bucket, String prefix, int partBytes) {
        this.client = Objects.requireNonNull(client, "client");
        this.bucket = Objects.requireNonNull(bucket, "bucket");
        this.prefix = prefix == null ? "" : prefix;
        if (partBytes < MIN_PART_BYTES) {
            throw new IllegalArgumentException("S3 takes parts of at least " + MIN_PART_BYTES + " bytes, not "
                    + partBytes);
        }
        this.partBytes = partBytes;
    }

    @Override
    public void requireKey(String key) {
        objectKey(key);
    }

    @Override
    public void put(OutputObject object) throws IOException {
        try (S3Upload upload = new S3Upload(client, bucket, objectKey(object.key()), object.mediaType(),
                partBytes)) {
            object.content().writeTo(upload);
            upload.complete();
        }
    }

    @Override
    public void delete(String key) {
        String object = objectKey(key);
        client.deleteObject(request -> request.bucket(bucket).key(object));
    }

    private String objectKey(String key) {
        String object = ObjectKeys.under(prefix, ObjectKeys.require(key));
        if (object.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            throw new IllegalArgumentException("output key " + object + " is longer than S3's " + MAX_KEY_BYTES
                    + " bytes");
        }
        return object;
    }

    @Override
    public void close() {
        client.close();
    }

    /**
     * The bucket written to.
     *
     * @return bucket
     */
    public String bucket() {
        return bucket;
    }

    /**
     * The bytes per part of a multipart upload.
     *
     * @return the part size
     */
    public int partBytes() {
        return partBytes;
    }
}
