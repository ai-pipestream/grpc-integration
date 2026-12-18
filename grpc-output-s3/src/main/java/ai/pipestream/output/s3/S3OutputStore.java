package ai.pipestream.output.s3;

import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.util.Objects;

/** Writes objects to an S3 bucket under a key prefix. */
public final class S3OutputStore implements OutputStore {

    private final S3ObjectPutter putter;
    private final S3Client ownedClient;
    private final String bucket;
    private final String prefix;

    /**
     * Creates a store that writes through a putter.
     *
     * @param putter destination
     * @param bucket bucket
     * @param prefix key prefix, or blank
     */
    public S3OutputStore(S3ObjectPutter putter, String bucket, String prefix) {
        this(putter, null, bucket, prefix);
    }

    /**
     * Creates a store that writes through {@code client} and closes it on {@link #close()}.
     *
     * @param client the S3 client
     * @param bucket bucket
     * @param prefix key prefix, or blank
     */
    public S3OutputStore(S3Client client, String bucket, String prefix) {
        this(putter(client), client, bucket, prefix);
    }

    private S3OutputStore(S3ObjectPutter putter, S3Client ownedClient, String bucket, String prefix) {
        this.putter = Objects.requireNonNull(putter, "putter");
        this.ownedClient = ownedClient;
        this.bucket = Objects.requireNonNull(bucket, "bucket");
        this.prefix = prefix == null ? "" : prefix;
    }

    private static S3ObjectPutter putter(S3Client client) {
        Objects.requireNonNull(client, "client");
        return (bkt, key, body, contentType) -> client.putObject(
                PutObjectRequest.builder()
                        .bucket(bkt)
                        .key(key)
                        .contentType(contentType)
                        .build(),
                RequestBody.fromBytes(body));
    }

    @Override
    public void put(OutputObject object) throws IOException {
        putter.put(bucket, ObjectKeys.under(prefix, object.key()), object.content(), object.mediaType());
    }

    @Override
    public void close() {
        if (ownedClient != null) {
            ownedClient.close();
        }
    }

    /**
     * The bucket written to.
     *
     * @return bucket
     */
    public String bucket() {
        return bucket;
    }
}
