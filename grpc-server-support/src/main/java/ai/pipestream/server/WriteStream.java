package ai.pipestream.server;

import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * One call of the connector platform's Write: takes the frames of its
 * writes, runs each write once its dependencies are answered, several at a
 * time, and answers each with one receipt or one error. A frame that breaks
 * the framing ends the call.
 */
public final class WriteStream implements StreamObserver<WriteRequest> {

    /**
     * How one write ended.
     *
     * @param receipt the receipt; null when the write failed
     * @param error the failure; null when the write was made
     */
    private record Outcome(WriteReceipt receipt, com.google.rpc.Status error) {
    }

    /** One write of the call. */
    private static final class Pending {
        private final WriteHeader header;
        private final CompletableFuture<Outcome> outcome = new CompletableFuture<>();
        /** The content hand-off; null for a write without content. */
        private final ChunkPipe pipe;
        private final MessageDigest digest = sha256();
        private long received;
        private boolean ended;
        /** The connection's content limit, known once the write's connection is resolved; 0 = none. */
        private volatile long limit;
        /** Why the call ended the content before the write took all of it. */
        private volatile WriteRefused aborted;

        Pending(WriteHeader header) {
            this.header = header;
            this.pipe = header.hasContent() ? new ChunkPipe() : null;
        }

        /** Whether the write still waits for frames of its content. */
        boolean open() {
            return pipe != null && !ended && !outcome.isDone();
        }

        void abort(WriteRefused reason) {
            if (aborted == null) {
                aborted = reason;
            }
            pipe.fail(new IOException(reason.getMessage()));
        }
    }

    private final StreamObserver<WriteResponse> observer;
    private final Function<ConnectionContext, WriteTarget> targets;
    private final BiFunction<Throwable, WriteOperation, com.google.rpc.Status> errors;
    private final WriteDedupe<WriteReceipt> dedupe;
    private final int concurrency;
    private final Semaphore slots;
    private final Map<String, Pending> writes = new LinkedHashMap<>();
    private boolean closed;

    /**
     * Creates the handler of one call.
     *
     * @param observer the call's responses
     * @param targets the writer of the connection a header names; throws a
     *        {@code StatusRuntimeException} for a connection it cannot write through
     * @param errors the status of a write that failed with an exception, by its operation
     * @param dedupe the receipts kept by idempotency key
     * @param concurrency the most writes the call runs at a time
     */
    public WriteStream(StreamObserver<WriteResponse> observer, Function<ConnectionContext, WriteTarget> targets,
            BiFunction<Throwable, WriteOperation, com.google.rpc.Status> errors, WriteDedupe<WriteReceipt> dedupe,
            int concurrency) {
        this.observer = observer;
        this.targets = targets;
        this.errors = errors;
        this.dedupe = dedupe;
        this.concurrency = concurrency;
        this.slots = new Semaphore(concurrency);
    }

    @Override
    public void onNext(WriteRequest frame) {
        synchronized (this) {
            if (closed) {
                return;
            }
        }
        try {
            switch (frame.getFrameCase()) {
                case HEADER -> start(frame.getHeader());
                case CHUNK -> chunk(frame.getChunk());
                case END -> end(frame.getEnd());
                case FRAME_NOT_SET -> throw framing("frame is required");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(Status.CANCELLED.withDescription("interrupted").asRuntimeException());
        } catch (RuntimeException e) {
            fail(e);
        }
    }

    private void start(WriteHeader header) throws InterruptedException {
        String id = header.getWriteId();
        if (id.isEmpty()) {
            throw framing("write_id is required");
        }
        Pending write = new Pending(header);
        synchronized (this) {
            if (writes.putIfAbsent(id, write) != null) {
                throw framing("write_id " + id + " was already used on this stream");
            }
        }
        List<Pending> dependencies = new ArrayList<>();
        Pending parent = null;
        try {
            for (String earlier : header.getDependsOnList()) {
                dependencies.add(dependency(id, earlier, "depends_on"));
            }
            if (!header.getParentWriteId().isEmpty()) {
                if (header.getOperation() != WriteOperation.WRITE_OPERATION_CREATE || header.hasParent()) {
                    throw invalid("parent_write_id is for a CREATE that names no parent");
                }
                parent = dependency(id, header.getParentWriteId(), "parent_write_id");
                dependencies.add(parent);
            }
            if (!slots.tryAcquire()) {
                long open;
                synchronized (this) {
                    open = writes.values().stream().filter(Pending::open).count() - (write.open() ? 1 : 0);
                }
                if (open >= concurrency) {
                    throw new WriteRefused(Status.Code.RESOURCE_EXHAUSTED, "", open
                            + " writes of this stream wait for their content; end one before starting another");
                }
                slots.acquire();
            }
        } catch (WriteRefused e) {
            answer(write, new Outcome(null, e.status()));
            return;
        }
        Pending under = parent;
        Thread.startVirtualThread(() -> {
            try {
                answer(write, run(write, dependencies, under));
            } finally {
                slots.release();
            }
        });
    }

    /** An earlier write of the call that a write waits for; its frames must all be in. */
    private Pending dependency(String id, String earlier, String field) {
        Pending dependency;
        synchronized (this) {
            dependency = writes.get(earlier);
        }
        if (dependency == null || earlier.equals(id)) {
            throw invalid(field + " names write " + earlier + ", which was not sent earlier on this stream");
        }
        if (dependency.open()) {
            throw invalid(field + " names write " + earlier + ", whose content has not ended");
        }
        return dependency;
    }

    private Outcome run(Pending write, List<Pending> dependencies, Pending parent) {
        WriteHeader header = write.header;
        try {
            for (Pending dependency : dependencies) {
                Outcome earlier = dependency.outcome.join();
                if (earlier.error() != null) {
                    throw new WriteRefused(Status.Code.FAILED_PRECONDITION,
                            WriteRefused.WRITE_DEPENDENCY_FAILED, "write " + dependency.header.getWriteId()
                                    + " failed, so this write was not attempted: " + earlier.error().getMessage());
                }
            }
            EntityRef createdParent = null;
            if (parent != null) {
                WriteReceipt created = parent.outcome.join().receipt();
                if (parent.header.getOperation() != WriteOperation.WRITE_OPERATION_CREATE || !created.hasEntity()) {
                    throw invalid("parent_write_id names write " + parent.header.getWriteId()
                            + ", which created nothing");
                }
                createdParent = created.getEntity();
            }
            WriteTarget writer;
            try {
                writer = targets.apply(header.getConnection());
            } catch (StatusRuntimeException e) {
                throw new WriteRefused(e.getStatus().getCode(), "",
                        String.valueOf(e.getStatus().getDescription()));
            }
            write.limit = writer.maxContentBytes();
            long declared = header.getContent().getSizeBytes();
            if (write.pipe != null && write.limit > 0 && declared > write.limit) {
                throw invalid("the content is " + declared + " bytes, above the connection's content limit of "
                        + write.limit + " bytes");
            }
            EntityRef under = createdParent;
            WriteReceipt receipt = header.getIdempotencyKey().isEmpty() || header.getDryRun()
                    ? writer.run(header, under, write.pipe)
                    : dedupe.run(header.getConnection().getConnectionId(), header.getIdempotencyKey(),
                            digest(header), () -> writer.run(header, under, write.pipe));
            return new Outcome(receipt, null);
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            WriteRefused aborted = write.aborted;
            return new Outcome(null, aborted != null ? aborted.status()
                    : t instanceof WriteRefused refused ? refused.status() : errors.apply(t, header.getOperation()));
        }
    }

    private void chunk(WriteContentChunk chunk) throws InterruptedException {
        Pending write = content(chunk.getWriteId(), "chunk");
        ByteString data = chunk.getData();
        if (write.outcome.isDone() || write.aborted != null) {
            return;
        }
        write.received += data.size();
        long declared = write.header.getContent().getSizeBytes();
        if (write.limit > 0 && write.received > write.limit) {
            write.abort(invalid("the content is larger than the connection's content limit of " + write.limit
                    + " bytes"));
            return;
        }
        if (declared > 0 && write.received > declared) {
            write.abort(invalid("the content is longer than the " + declared + " bytes content.size_bytes names"));
            return;
        }
        data.asReadOnlyByteBufferList().forEach(write.digest::update);
        try {
            write.pipe.write(data, write.outcome);
        } catch (IOException e) {
            // The write was answered without taking the rest of its content.
        }
    }

    private void end(WriteContentEnd end) throws InterruptedException {
        Pending write = content(end.getWriteId(), "end");
        write.ended = true;
        if (write.outcome.isDone() || write.aborted != null) {
            return;
        }
        long declared = write.header.getContent().getSizeBytes();
        String digest = HexFormat.of().formatHex(write.digest.digest());
        if (declared > 0 && write.received != declared) {
            write.abort(invalid("the content is " + write.received + " bytes, not the " + declared
                    + " bytes content.size_bytes names"));
            return;
        }
        if (write.limit > 0 && write.received > write.limit) {
            write.abort(invalid("the content is larger than the connection's content limit of " + write.limit
                    + " bytes"));
            return;
        }
        for (String expected : List.of(end.getSha256(), write.header.getContent().getSha256())) {
            if (!expected.isEmpty() && !expected.equalsIgnoreCase(digest)) {
                write.abort(invalid("the content's SHA-256 is " + digest + ", not the expected " + expected));
                return;
            }
        }
        try {
            write.pipe.finish(write.outcome);
        } catch (IOException e) {
            // The write was answered without taking the rest of its content.
        }
    }

    /** The write a content frame belongs to. */
    private Pending content(String id, String frame) {
        Pending write;
        synchronized (this) {
            write = writes.get(id);
        }
        if (write == null) {
            throw framing(frame + " names write " + id + ", which has no header on this stream");
        }
        if (write.pipe == null) {
            throw framing(frame + " names write " + id + ", whose header describes no content");
        }
        if (write.ended) {
            throw framing(frame + " names write " + id + ", whose content has ended");
        }
        return write;
    }

    private void answer(Pending write, Outcome outcome) {
        WriteResponse.Builder response = WriteResponse.newBuilder().setWriteId(write.header.getWriteId());
        if (outcome.error() != null) {
            response.setError(outcome.error());
        } else {
            response.setAck(outcome.receipt());
        }
        synchronized (this) {
            if (!closed) {
                try {
                    observer.onNext(response.build());
                } catch (RuntimeException e) {
                    closed = true;
                }
            }
        }
        write.outcome.complete(outcome);
    }

    @Override
    public void onError(Throwable t) {
        List<Pending> open;
        synchronized (this) {
            closed = true;
            open = writes.values().stream().filter(Pending::open).toList();
        }
        open.forEach(write -> write.abort(new WriteRefused(Status.Code.CANCELLED, "",
                "the caller cancelled the stream")));
    }

    @Override
    public void onCompleted() {
        List<Pending> all;
        synchronized (this) {
            all = List.copyOf(writes.values());
        }
        for (Pending write : all) {
            if (write.open()) {
                write.abort(invalid("the stream ended before the content of write " + write.header.getWriteId()
                        + " did"));
            }
        }
        CompletableFuture.allOf(all.stream().map(write -> write.outcome).toArray(CompletableFuture[]::new))
                .whenComplete((done, failure) -> {
                    synchronized (this) {
                        if (!closed) {
                            closed = true;
                            observer.onCompleted();
                        }
                    }
                });
    }

    /** Ends the call on a frame that breaks the framing; the writes in flight end unanswered. */
    private void fail(RuntimeException failure) {
        List<Pending> open;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            open = writes.values().stream().filter(Pending::open).toList();
            observer.onError(failure instanceof WriteRefused refused
                    ? StatusProto.toStatusRuntimeException(refused.status())
                    : failure instanceof StatusRuntimeException status ? status
                    : StatusProto.toStatusRuntimeException(errors.apply(failure,
                            WriteOperation.WRITE_OPERATION_UNSPECIFIED)));
        }
        open.forEach(write -> write.abort(new WriteRefused(Status.Code.CANCELLED, "",
                "the stream ended on a frame it could not take")));
    }

    /** What a write asks for, without what names it on one stream and without its connection's secrets. */
    private static String digest(WriteHeader header) {
        WriteHeader asked = header.toBuilder().clearWriteId().clearRunId().clearDependsOn().clearParentWriteId()
                .clearConnection().build();
        ByteString.Output bytes = ByteString.newOutput();
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            asked.writeTo(out);
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return HexFormat.of().formatHex(sha256().digest(bytes.toByteString().toByteArray()));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static WriteRefused invalid(String message) {
        return new WriteRefused(Status.Code.INVALID_ARGUMENT, "", message);
    }

    /** A frame the framing of the stream does not allow. */
    private static StatusRuntimeException framing(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }
}
