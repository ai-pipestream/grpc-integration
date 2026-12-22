package ai.pipestream.output.s3;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * One object written to S3 as a stream. The object exists once
 * {@link #complete()} returns; closing the stream before that aborts the
 * multipart upload it started, if any.
 */
final class S3Upload extends OutputStream {

    /** S3's most parts of one upload. */
    static final int MAX_PARTS = 10_000;

    private static final int FIRST_BUFFER_BYTES = 64 * 1024;

    private final S3Client client;
    private final String bucket;
    private final String key;
    private final String mediaType;
    private final int partBytes;
    private final List<CompletedPart> parts = new ArrayList<>();
    private byte[] buffer = new byte[FIRST_BUFFER_BYTES];
    private int buffered;
    private String uploadId;

    /**
     * Starts an object; nothing is sent until a part is full or the object is complete.
     *
     * @param client the S3 client
     * @param bucket bucket
     * @param key object key
     * @param mediaType MIME type
     * @param partBytes bytes per part
     */
    S3Upload(S3Client client, String bucket, String key, String mediaType, int partBytes) {
        this.client = client;
        this.bucket = bucket;
        this.key = key;
        this.mediaType = mediaType;
        this.partBytes = partBytes;
    }

    @Override
    public void write(int b) throws IOException {
        write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        int from = offset;
        int left = length;
        while (left > 0) {
            if (buffered == partBytes) {
                sendPart();
            }
            int taken = Math.min(left, partBytes - buffered);
            if (buffered + taken > buffer.length) {
                long doubled = Math.max(2L * buffer.length, buffered + (long) taken);
                buffer = Arrays.copyOf(buffer, (int) Math.min(partBytes, doubled));
            }
            System.arraycopy(bytes, from, buffer, buffered, taken);
            buffered += taken;
            from += taken;
            left -= taken;
        }
    }

    private void sendPart() throws IOException {
        if (parts.size() == MAX_PARTS) {
            throw new IOException("s3 object " + key + " needs more than " + MAX_PARTS + " parts of " + partBytes
                    + " bytes; a larger part size takes it");
        }
        if (uploadId == null) {
            uploadId = client.createMultipartUpload(request -> request.bucket(bucket).key(key)
                    .contentType(mediaType)).uploadId();
        }
        int number = parts.size() + 1;
        UploadPartResponse sent = client.uploadPart(request -> request.bucket(bucket).key(key).uploadId(uploadId)
                .partNumber(number), body());
        parts.add(CompletedPart.builder().partNumber(number).eTag(sent.eTag())
                .checksumCRC32(sent.checksumCRC32()).checksumCRC32C(sent.checksumCRC32C())
                .checksumCRC64NVME(sent.checksumCRC64NVME()).checksumSHA1(sent.checksumSHA1())
                .checksumSHA256(sent.checksumSHA256()).build());
        buffered = 0;
    }

    /** What is buffered, read again from the start on each retry of the SDK. */
    private RequestBody body() {
        int length = buffered;
        return RequestBody.fromContentProvider(() -> new ByteArrayInputStream(buffer, 0, length), length, mediaType);
    }

    /**
     * Sends what is left and makes the object visible.
     *
     * @throws IOException when the object has too many parts
     */
    void complete() throws IOException {
        if (uploadId == null) {
            client.putObject(request -> request.bucket(bucket).key(key).contentType(mediaType), body());
            return;
        }
        if (buffered > 0) {
            sendPart();
        }
        client.completeMultipartUpload(request -> request.bucket(bucket).key(key).uploadId(uploadId)
                .multipartUpload(upload -> upload.parts(parts)));
        uploadId = null;
    }

    /** Aborts an upload that did not complete, also on an interrupted thread. */
    @Override
    public void close() {
        if (uploadId == null) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            client.abortMultipartUpload(request -> request.bucket(bucket).key(key).uploadId(uploadId));
        } finally {
            uploadId = null;
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
