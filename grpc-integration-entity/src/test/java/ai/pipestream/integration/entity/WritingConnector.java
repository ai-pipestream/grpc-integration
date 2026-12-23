package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.KindCapabilities;
import ai.pipestream.integration.v1.KindRole;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import ai.pipestream.server.WatchSource;
import ai.pipestream.server.WatchStream;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;

/**
 * A connector for the write and custom action tests. Kinds: {@code space}
 * (top level, read-only), {@code page} (scoped by its space, written with a
 * Duration patch, created under a space, deletable) and {@code group} (an
 * access control). Custom actions: {@code copy_page} on a page (Duration
 * request, Timestamp results; streams a result, the receipt of page P2 and
 * its change, of the receipt's revision unless the request is 3 seconds) and
 * {@code refresh} on the connection (streams a page with no scope). A write
 * answers a receipt with revision {@code w<seconds>}; a patch of 13 seconds
 * is refused with WRITE_CONFLICT. Extract streams {@link #extractFrames};
 * WatchChanges plays {@link #watchScripts} and keeps the acks, or runs a
 * {@link WatchStream} over {@link #watchSource} when that is set. Fetch answers
 * {@link #fetched}, or NOT_FOUND when it is unset, unless {@link #fetchFailure}
 * or {@link #fetchSilent} is set.
 */
final class WritingConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

    /** The descriptor set every payload, patch and request type is in. */
    static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    /** When every entity was read. */
    static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();

    /** Every request the connector received, in order. */
    final List<Object> calls = new CopyOnWriteArrayList<>();
    /** The frames the next Extract streams; a null entry makes it wait there until the call is cancelled. */
    volatile List<ExtractEvent> extractFrames = List.of();
    /** When set, Extract fails with it after its frames. */
    volatile Status extractFailure;
    /** The scripts of the next WatchChanges streams, one per stream opened; with none left a stream waits. */
    final Queue<WatchScript> watchScripts = new ConcurrentLinkedQueue<>();
    /** When set, a WatchChanges stream is a {@link WatchStream} over this source, as a Java connector serves it. */
    volatile WatchSource watchSource;
    /** The clock of those streams. */
    volatile InstantSource watchClock = InstantSource.system();
    /** Every WatchChanges ack received, in order. */
    final List<Long> acks = new CopyOnWriteArrayList<>();
    /** What Fetch answers; unset = NOT_FOUND. */
    volatile Entity fetched;
    /** When set, Fetch fails with it. */
    volatile StatusRuntimeException fetchFailure;
    /** While true, a Fetch is received and never answered. */
    volatile boolean fetchSilent;
    /** The deadline of every Fetch received, in order; empty for one without. */
    final List<Optional<Deadline>> fetchDeadlines = new CopyOnWriteArrayList<>();

    /**
     * One WatchChanges stream: its frames, numbered from 1 (a null entry waits there until the
     * call is cancelled), then the failure it ends with, or waiting when there is none.
     */
    record WatchScript(List<ExtractEvent> frames, StatusRuntimeException failure) {
    }

    static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId(CoreFixture.CONNECTION).setKind(kind)
                .setNativeId(nativeId).build();
    }

    /** A page in space S1 as the connector reads it, with a Timestamp payload of {@code seconds}. */
    static Entity page(String nativeId, String revisionId, long seconds) {
        return Entity.newBuilder().setRef(ref("page", nativeId)).setRevisionId(revisionId)
                .setTitle("Page " + nativeId).setObservedAt(READ_AT).setScope(ref("space", "S1"))
                .addParents(ref("space", "S1"))
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(seconds).build())).build();
    }

    /** An upsert of an entity as the connector emits it. */
    static Change upsert(String changeId, Entity entity) {
        return Change.newBuilder().setChangeId(changeId).setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(entity).setSource(ChangeSource.CHANGE_SOURCE_EVENT).setOccurredAt(READ_AT)
                .setCursor("c-" + changeId).build();
    }

    @Override
    public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
        observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                .setTypes(TYPES)
                .addKinds(EntityKind.newBuilder().setKind("space").setPayloadType("google.protobuf.Timestamp")
                        .setTopLevel(true).addActions(ActionSupport.newBuilder().setAction(Action.ACTION_DISCOVER))
                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT)))
                .addKinds(EntityKind.newBuilder().setKind("page").setPayloadType("google.protobuf.Timestamp")
                        .addParentKinds("space").setScoped(true)
                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT)
                                .setOptionsType("google.protobuf.Duration"))
                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH))
                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WRITE))
                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WATCH))
                        .setCapabilities(KindCapabilities.newBuilder().setWriteType("google.protobuf.Duration")
                                .setCreateType("google.protobuf.Duration").setSupportsCreate(true)
                                .setSupportsDelete(true)))
                .addKinds(EntityKind.newBuilder().setKind("group").setPayloadType("google.protobuf.Timestamp")
                        .setRole(KindRole.KIND_ROLE_ACCESS_CONTROL))
                .addCustomActions(CustomAction.newBuilder().setCustomActionId("copy_page").setDisplayName("Copy")
                        .setDescription("Copies a page").addKinds("page").setRequestType("google.protobuf.Duration")
                        .setResponseType("google.protobuf.Timestamp").setMutating(true))
                .addCustomActions(CustomAction.newBuilder().setCustomActionId("refresh").setDisplayName("Refresh")
                        .setDescription("Reads a page again")))
                .build());
        observer.onCompleted();
    }

    @Override
    public void invokeAction(InvokeActionRequest request, StreamObserver<InvokeActionResponse> observer) {
        calls.add(request);
        if (request.getCustomActionId().equals("copy_page")) {
            observer.onNext(InvokeActionResponse.newBuilder()
                    .setResult(Any.pack(Timestamp.newBuilder().setSeconds(1).build())).build());
            observer.onNext(InvokeActionResponse.newBuilder().setReceipt(WriteReceipt.newBuilder()
                    .setEntity(ref("page", "P2")).setRevisionId("r1")
                    .setIdempotencyKey(request.getIdempotencyKey())).build());
            long seconds;
            try {
                seconds = request.getRequest().unpack(Duration.class).getSeconds();
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException(e);
            }
            observer.onNext(InvokeActionResponse.newBuilder().setChange(upsert("x1", page("P2",
                    seconds == 3 ? "r3" : "r1", 5))).build());
        } else {
            observer.onNext(InvokeActionResponse.newBuilder().setChange(upsert("x2", page("P3", "r1", 5)
                    .toBuilder().clearScope().build())).build());
        }
        observer.onCompleted();
    }

    @Override
    public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
        fetchDeadlines.add(Optional.ofNullable(Context.current().getDeadline()));
        calls.add(request);
        if (fetchSilent) {
            return;
        }
        if (fetchFailure != null) {
            observer.onError(fetchFailure);
            return;
        }
        Entity entity = fetched;
        if (entity == null) {
            observer.onError(Status.NOT_FOUND.withDescription("no such entity").asRuntimeException());
            return;
        }
        observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder().setEntity(entity)).build());
        observer.onCompleted();
    }

    @Override
    public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
        calls.add(request);
        for (ExtractEvent event : extractFrames) {
            if (event == null) {
                ServerCallStreamObserver<ExtractResponse> call = (ServerCallStreamObserver<ExtractResponse>) observer;
                while (!call.isCancelled()) {
                    LockSupport.parkNanos(10_000_000L);
                }
                return;
            }
            observer.onNext(ExtractResponse.newBuilder().setEvent(event).build());
        }
        if (extractFailure != null) {
            observer.onError(extractFailure.asRuntimeException());
            return;
        }
        observer.onCompleted();
    }

    @Override
    public StreamObserver<WatchChangesRequest> watchChanges(StreamObserver<WatchChangesResponse> observer) {
        ServerCallStreamObserver<WatchChangesResponse> call = (ServerCallStreamObserver<WatchChangesResponse>) observer;
        WatchSource source = watchSource;
        if (source != null) {
            return watchStream(observer, source);
        }
        return new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesRequest request) {
                if (request.hasAck()) {
                    acks.add(request.getAck().getThroughSequence());
                    return;
                }
                calls.add(request.getOpen());
                WatchScript script = watchScripts.poll();
                Thread.startVirtualThread(() -> play(call, script));
            }

            @Override
            public void onError(Throwable failure) {
                // the caller cancelled; play() sees the cancelled call and returns
            }

            @Override
            public void onCompleted() {
                // the caller sends no more acks
            }
        };
    }

    /** A {@link WatchStream} over the source, which keeps each open as it arrived. */
    private StreamObserver<WatchChangesRequest> watchStream(StreamObserver<WatchChangesResponse> observer,
            WatchSource source) {
        WatchStream stream = new WatchStream(observer, open -> source, failure -> failure
                instanceof StatusRuntimeException status ? status
                : Status.INTERNAL.withCause(failure).asRuntimeException(), java.time.Duration.ofMinutes(15),
                watchClock);
        return new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesRequest request) {
                if (request.hasOpen()) {
                    calls.add(request.getOpen());
                }
                stream.onNext(request);
            }

            @Override
            public void onError(Throwable failure) {
                stream.onError(failure);
            }

            @Override
            public void onCompleted() {
                stream.onCompleted();
            }
        };
    }

    private static void play(ServerCallStreamObserver<WatchChangesResponse> call, WatchScript script) {
        long sequence = 0;
        boolean waits = script == null;
        for (ExtractEvent event : waits ? List.<ExtractEvent>of() : script.frames()) {
            if (event == null) {
                waits = true;
                break;
            }
            call.onNext(WatchChangesResponse.newBuilder().setEvent(event).setSequence(++sequence).build());
        }
        if (!waits && script.failure() != null) {
            call.onError(script.failure());
            return;
        }
        while (!call.isCancelled()) {
            LockSupport.parkNanos(10_000_000L);
        }
    }

    @Override
    public StreamObserver<WriteRequest> write(StreamObserver<WriteResponse> observer) {
        return new StreamObserver<>() {
            @Override
            public void onNext(WriteRequest request) {
                calls.add(request);
                observer.onNext(answer(request.getHeader()));
            }

            @Override
            public void onError(Throwable failure) {
                observer.onError(failure);
            }

            @Override
            public void onCompleted() {
                observer.onCompleted();
            }
        };
    }

    private static WriteResponse answer(WriteHeader header) {
        WriteResponse.Builder response = WriteResponse.newBuilder().setWriteId(header.getWriteId());
        if (header.getOperation() == WriteOperation.WRITE_OPERATION_DELETE) {
            return response.setAck(WriteReceipt.newBuilder().setEntity(header.getTarget())).build();
        }
        long seconds;
        try {
            seconds = header.getPatch().unpack(Duration.class).getSeconds();
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
        if (seconds == 13) {
            return response.setError(com.google.rpc.Status.newBuilder().setCode(Code.FAILED_PRECONDITION_VALUE)
                    .setMessage("stale").addDetails(Any.pack(ErrorInfo.newBuilder().setReason("WRITE_CONFLICT")
                            .setDomain("integration.pipestream.ai").build()))).build();
        }
        EntityRef written = header.getOperation() == WriteOperation.WRITE_OPERATION_CREATE
                ? ref("page", "P9") : header.getTarget();
        return response.setAck(WriteReceipt.newBuilder().setEntity(written).setRevisionId("w" + seconds)
                .setIdempotencyKey(header.getIdempotencyKey())).build();
    }
}
