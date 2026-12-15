package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.ByteString;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The framing, dependencies, content checks and idempotency of {@link WriteStream}. */
class WriteStreamTest {

    private static final ConnectionContext CONNECTION = ConnectionContext.newBuilder().setConnectionId("c1").build();

    /** Answers each write with a receipt naming what it read; fails a write whose patch is unset on UPDATE. */
    private static final class Target implements WriteTarget {
        private final AtomicInteger runs = new AtomicInteger();
        private final Map<String, String> read = new ConcurrentHashMap<>();
        private final Map<String, EntityRef> parents = new ConcurrentHashMap<>();
        private final long limit;

        Target(long limit) {
            this.limit = limit;
        }

        @Override
        public long maxContentBytes() {
            return limit;
        }

        @Override
        public WriteReceipt run(WriteHeader header, EntityRef createdParent, InputStream content) throws Exception {
            runs.incrementAndGet();
            if (createdParent != null) {
                parents.put(header.getWriteId(), createdParent);
            }
            if (content != null) {
                read.put(header.getWriteId(), new String(content.readAllBytes(), StandardCharsets.UTF_8));
            }
            if (header.getOperation() == WriteOperation.WRITE_OPERATION_DELETE) {
                throw new IllegalStateException("upstream refused the delete");
            }
            return WriteReceipt.newBuilder().setRevisionId("r-" + header.getWriteId())
                    .setEntity(EntityRef.newBuilder().setNativeId("new-" + header.getWriteId())).build();
        }
    }

    /** Collects the responses of one call. */
    private static final class Responses implements StreamObserver<WriteResponse> {
        private final List<WriteResponse> responses = new CopyOnWriteArrayList<>();
        private final CountDownLatch done = new CountDownLatch(1);
        private volatile Throwable error;

        @Override
        public void onNext(WriteResponse value) {
            responses.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
            done.countDown();
        }

        @Override
        public void onCompleted() {
            done.countDown();
        }

        Map<String, WriteResponse> await() throws InterruptedException {
            assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
            Map<String, WriteResponse> byId = new ConcurrentHashMap<>();
            responses.forEach(response -> byId.put(response.getWriteId(), response));
            return byId;
        }
    }

    private final WriteDedupe<WriteReceipt> dedupe = new WriteDedupe<>(WriteDedupe.DEFAULT_CAPACITY,
            receipt -> receipt.toBuilder().setReplayed(true).build());

    private static com.google.rpc.Status internal(Throwable t, WriteOperation operation) {
        return WriteRefused.status(Status.Code.INTERNAL, "UPSTREAM_" + operation.name(), String.valueOf(t.getMessage()));
    }

    private WriteStream stream(Target target, Responses responses) {
        return new WriteStream(responses, connection -> target, WriteStreamTest::internal, dedupe, 4);
    }

    private static WriteRequest header(WriteHeader.Builder header) {
        return WriteRequest.newBuilder().setHeader(header.setConnection(CONNECTION)).build();
    }

    private static WriteRequest chunk(String id, String text) {
        return WriteRequest.newBuilder().setChunk(WriteContentChunk.newBuilder().setWriteId(id)
                .setData(ByteString.copyFromUtf8(text))).build();
    }

    private static WriteRequest end(String id, String sha256) {
        return WriteRequest.newBuilder().setEnd(WriteContentEnd.newBuilder().setWriteId(id).setSha256(sha256)).build();
    }

    private static String sha256(String text) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static String reason(com.google.rpc.Status status) throws Exception {
        return status.getDetailsCount() == 0 ? "" : status.getDetails(0).unpack(ErrorInfo.class).getReason();
    }

    @Test
    void eachWriteIsAnsweredWithItsReceiptAndContentArrivesAsAStream() throws Exception {
        Target target = new Target(0);
        Responses responses = new Responses();
        WriteStream stream = stream(target, responses);

        stream.onNext(header(WriteHeader.newBuilder().setWriteId("a")));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("b")
                .setContent(Content.newBuilder().setSizeBytes(11))));
        stream.onNext(chunk("b", "hello "));
        stream.onNext(chunk("b", "world"));
        stream.onNext(end("b", sha256("hello world")));
        stream.onCompleted();

        Map<String, WriteResponse> answered = responses.await();
        assertThat(answered.get("a").getAck().getRevisionId()).isEqualTo("r-a");
        assertThat(answered.get("b").getAck().getRevisionId()).isEqualTo("r-b");
        assertThat(target.read).containsEntry("b", "hello world");
    }

    @Test
    void contentThatBreaksItsSizeDigestOrTheLimitFailsOnlyItsWrite() throws Exception {
        Target target = new Target(8);
        Responses responses = new Responses();
        WriteStream stream = stream(target, responses);

        stream.onNext(header(WriteHeader.newBuilder().setWriteId("digest")
                .setContent(Content.newBuilder().setSha256(sha256("other")))));
        stream.onNext(chunk("digest", "text"));
        stream.onNext(end("digest", ""));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("size")
                .setContent(Content.newBuilder().setSizeBytes(3))));
        stream.onNext(chunk("size", "four"));
        stream.onNext(end("size", ""));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("limit")
                .setContent(Content.newBuilder().setSizeBytes(9))));
        stream.onNext(chunk("limit", "nine char"));
        stream.onNext(end("limit", ""));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("fine")));
        stream.onCompleted();

        Map<String, WriteResponse> answered = responses.await();
        for (String id : List.of("digest", "size", "limit")) {
            assertThat(answered.get(id).getError().getCode()).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT.value());
        }
        assertThat(answered.get("limit").getError().getMessage()).contains("content limit of 8 bytes");
        assertThat(answered.get("fine").hasAck()).isTrue();
        assertThat(responses.error).isNull();
    }

    @Test
    void aFailedDependencyStopsTheWritesThatWaitForIt() throws Exception {
        Target target = new Target(0);
        Responses responses = new Responses();
        WriteStream stream = stream(target, responses);

        stream.onNext(header(WriteHeader.newBuilder().setWriteId("del")
                .setOperation(WriteOperation.WRITE_OPERATION_DELETE)));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("after").addDependsOn("del")));
        stream.onCompleted();

        Map<String, WriteResponse> answered = responses.await();
        assertThat(answered.get("del").getError().getCode()).isEqualTo(Status.Code.INTERNAL.value());
        assertThat(reason(answered.get("del").getError())).isEqualTo("UPSTREAM_WRITE_OPERATION_DELETE");
        assertThat(answered.get("after").getError().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION.value());
        assertThat(reason(answered.get("after").getError())).isEqualTo(WriteRefused.WRITE_DEPENDENCY_FAILED);
        assertThat(target.runs).hasValue(1);
    }

    @Test
    void aCreateUnderAnEarlierCreateGetsTheEntityItMade() throws Exception {
        Target target = new Target(0);
        Responses responses = new Responses();
        WriteStream stream = stream(target, responses);

        stream.onNext(header(WriteHeader.newBuilder().setWriteId("folder")
                .setOperation(WriteOperation.WRITE_OPERATION_CREATE)));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("file")
                .setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParentWriteId("folder")));
        stream.onNext(header(WriteHeader.newBuilder().setWriteId("update").setParentWriteId("folder")));
        stream.onCompleted();

        Map<String, WriteResponse> answered = responses.await();
        assertThat(target.parents.get("file").getNativeId()).isEqualTo("new-folder");
        assertThat(answered.get("update").getError().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT.value());
    }

    @Test
    void anIdempotencyKeyRunsItsWriteOnceAndRefusesAnotherWrite() throws Exception {
        Target target = new Target(0);
        Responses first = new Responses();
        WriteStream one = stream(target, first);
        one.onNext(header(WriteHeader.newBuilder().setWriteId("a").setIdempotencyKey("k").setRunId("run-1")));
        one.onCompleted();
        assertThat(first.await().get("a").getAck().getReplayed()).isFalse();

        Responses second = new Responses();
        WriteStream two = stream(target, second);
        two.onNext(header(WriteHeader.newBuilder().setWriteId("again").setIdempotencyKey("k").setRunId("run-2")));
        two.onNext(header(WriteHeader.newBuilder().setWriteId("other").setIdempotencyKey("k")
                .setExpectedRevisionId("r-9")));
        two.onCompleted();

        Map<String, WriteResponse> answered = second.await();
        assertThat(answered.get("again").getAck().getReplayed()).isTrue();
        assertThat(answered.get("again").getAck().getRevisionId()).isEqualTo("r-a");
        assertThat(answered.get("other").getError().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT.value());
        assertThat(target.runs).hasValue(1);
    }

    @Test
    void aFrameThatBreaksTheFramingEndsTheCall() throws Exception {
        Target target = new Target(0);
        Responses responses = new Responses();
        WriteStream stream = stream(target, responses);

        stream.onNext(chunk("nobody", "x"));

        responses.await();
        assertThat(responses.error).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void aConnectionTheTargetsRefuseFailsOnlyThatWrite() throws Exception {
        Responses responses = new Responses();
        WriteStream stream = new WriteStream(responses, connection -> {
            throw Status.INVALID_ARGUMENT.withDescription("connection.settings is required").asRuntimeException();
        }, WriteStreamTest::internal, dedupe, 4);

        stream.onNext(header(WriteHeader.newBuilder().setWriteId("a")));
        stream.onCompleted();

        WriteResponse answer = responses.await().get("a");
        assertThat(answer.getError().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT.value());
        assertThat(answer.getError().getMessage()).isEqualTo("connection.settings is required");
    }
}
