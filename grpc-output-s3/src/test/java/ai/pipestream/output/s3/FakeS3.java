package ai.pipestream.output.s3;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * The S3 operations the store uses. It keeps the first bytes and the length
 * of each object, refuses parts S3 would refuse and shows an object only
 * once its upload is complete.
 */
final class FakeS3 implements S3Client {

    /** One visible object. */
    record Stored(long size, byte[] head, String contentType, int parts) {
    }

    private record Part(int number, long size, byte[] head) {
    }

    private record Open(String key, String contentType, List<Part> parts) {
    }

    private static final int HEAD_BYTES = 64;

    final Map<String, Stored> objects = new TreeMap<>();
    final List<String> calls = new ArrayList<>();
    private final Map<String, Open> open = new TreeMap<>();
    long largestBody;
    int failPart;
    boolean closed;

    /** Multipart uploads neither completed nor aborted. */
    int openUploads() {
        return open.size();
    }

    private Part read(int number, RequestBody body) {
        try (InputStream in = body.contentStreamProvider().newStream()) {
            byte[] head = in.readNBytes(HEAD_BYTES);
            long size = head.length + in.skip(Long.MAX_VALUE);
            if (size != body.optionalContentLength().orElseThrow()) {
                throw new IllegalStateException("declared " + body.optionalContentLength().orElseThrow() + " bytes and sent " + size);
            }
            largestBody = Math.max(largestBody, size);
            return new Part(number, size, head);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
        calls.add("put");
        Part whole = read(1, body);
        objects.put(request.bucket() + "/" + request.key(),
                new Stored(whole.size(), whole.head(), request.contentType(), 0));
        return PutObjectResponse.builder().build();
    }

    @Override
    public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest request) {
        calls.add("create");
        String id = "upload-" + (open.size() + 1);
        open.put(id, new Open(request.bucket() + "/" + request.key(), request.contentType(), new ArrayList<>()));
        return CreateMultipartUploadResponse.builder().uploadId(id).build();
    }

    @Override
    public UploadPartResponse uploadPart(UploadPartRequest request, RequestBody body) {
        calls.add("part");
        if (request.partNumber() == failPart) {
            throw S3Exception.builder().statusCode(503).message("slow down").build();
        }
        open.get(request.uploadId()).parts().add(read(request.partNumber(), body));
        return UploadPartResponse.builder().eTag("etag-" + request.partNumber())
                .checksumCRC32("crc-" + request.partNumber()).build();
    }

    @Override
    public CompleteMultipartUploadResponse completeMultipartUpload(CompleteMultipartUploadRequest request) {
        calls.add("complete");
        Open upload = open.remove(request.uploadId());
        List<CompletedPart> named = request.multipartUpload().parts();
        long size = 0;
        for (int i = 0; i < upload.parts().size(); i++) {
            Part part = upload.parts().get(i);
            CompletedPart completed = named.get(i);
            if (part.number() != i + 1 || completed.partNumber() != i + 1
                    || !completed.eTag().equals("etag-" + (i + 1))
                    || !completed.checksumCRC32().equals("crc-" + (i + 1))) {
                throw new IllegalStateException("part " + (i + 1) + " is " + completed);
            }
            if (i < upload.parts().size() - 1 && part.size() < S3OutputStore.MIN_PART_BYTES) {
                throw new IllegalStateException("part " + (i + 1) + " is too small: " + part.size());
            }
            size += part.size();
        }
        objects.put(upload.key(), new Stored(size, upload.parts().getFirst().head(), upload.contentType(),
                upload.parts().size()));
        return CompleteMultipartUploadResponse.builder().build();
    }

    @Override
    public AbortMultipartUploadResponse abortMultipartUpload(AbortMultipartUploadRequest request) {
        calls.add("abort");
        if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("the SDK sends nothing on an interrupted thread");
        }
        open.remove(request.uploadId());
        return AbortMultipartUploadResponse.builder().build();
    }

    @Override
    public DeleteObjectResponse deleteObject(DeleteObjectRequest request) {
        calls.add("delete");
        objects.remove(request.bucket() + "/" + request.key());
        return DeleteObjectResponse.builder().build();
    }

    @Override
    public String serviceName() {
        return S3Client.SERVICE_NAME;
    }

    @Override
    public void close() {
        closed = true;
    }
}
