package ai.pipestream.server;

import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchChangesResponse;
import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Keeps an entity that is too large for the caller from ending an
 * {@code Extract} or {@code WatchChanges} stream of a
 * {@code ConnectorService}. A change whose frame is over the limit is sent
 * as an {@code entity_error} with reason {@value #ENTITY_TOO_LARGE}. The
 * {@code scope_completed} of the scope its entity names, or the
 * connection-level one when it names none, no longer counts it as an entity,
 * and the {@code pass_completed} that follows counts it as an error and not
 * as an entity. The limit is the smaller of the caller's
 * {@link GrpcTransport#MAX_MESSAGE_BYTES} header and the process's own
 * setting. Other rpcs and frames pass through unchanged.
 */
public final class EntitySizeGuard implements ServerInterceptor {

    /** Reason of an entity larger than one message may be; metadata {@code size_bytes} and {@code limit_bytes}. */
    public static final String ENTITY_TOO_LARGE = "ENTITY_TOO_LARGE";

    private static final Set<String> GUARDED = Set.of(ConnectorServiceGrpc.getExtractMethod().getFullMethodName(),
            ConnectorServiceGrpc.getWatchChangesMethod().getFullMethodName());

    private final int ownLimit;

    /**
     * Creates the guard.
     *
     * @param transport the process's transport; its limit applies when the caller names none or a larger one
     */
    public EntitySizeGuard(GrpcTransport transport) {
        this.ownLimit = transport.maxMessageBytes();
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
            ServerCallHandler<Q, R> next) {
        MethodDescriptor<Q, R> method = call.getMethodDescriptor();
        if (!GUARDED.contains(method.getFullMethodName())) {
            return next.startCall(call, headers);
        }
        Class<R> type = ((MethodDescriptor.ReflectableMarshaller<R>) method.getResponseMarshaller())
                .getMessageClass();
        Stream stream = new Stream(limit(headers));
        return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void sendMessage(R message) {
                super.sendMessage(type.cast(message instanceof WatchChangesResponse frame ? stream.guarded(frame)
                        : stream.guarded((ExtractResponse) message)));
            }
        }, headers);
    }

    /** The caller's limit when it names a smaller one than the process's own, else the process's own. */
    private long limit(Metadata headers) {
        String value = headers.get(GrpcTransport.MAX_MESSAGE_BYTES);
        if (value == null) {
            return ownLimit;
        }
        try {
            long callers = Long.parseLong(value.strip());
            return callers < 1 ? ownLimit : Math.min(callers, ownLimit);
        } catch (NumberFormatException e) {
            return ownLimit;
        }
    }

    /** One guarded stream and what it replaced since its last {@code pass_completed}. */
    private static final class Stream {

        private final long limit;
        /** How many entities of each kind the pass had replaced. */
        private final Map<String, Integer> replaced = new HashMap<>();
        /** The same per scope, until its marker; the default instance is the scope of an entity that names none. */
        private final Map<EntityRef, Map<String, Integer>> replacedInScope = new HashMap<>();

        private Stream(long limit) {
            this.limit = limit;
        }

        private ExtractResponse guarded(ExtractResponse frame) {
            ExtractEvent event = guarded(frame.getEvent(), frame.getSerializedSize(), true);
            return event == frame.getEvent() ? frame : frame.toBuilder().setEvent(event).build();
        }

        private WatchChangesResponse guarded(WatchChangesResponse frame) {
            // What an upstream event resolves to is sent between passes and is in no pass's counts.
            boolean inPass = frame.getEvent().getChange().getSource() != ChangeSource.CHANGE_SOURCE_EVENT;
            ExtractEvent event = guarded(frame.getEvent(), frame.getSerializedSize(), inPass);
            return event == frame.getEvent() ? frame : frame.toBuilder().setEvent(event).build();
        }

        private ExtractEvent guarded(ExtractEvent event, int frameSize, boolean inPass) {
            if (event.hasPassCompleted()) {
                return replaced.isEmpty() ? event
                        : event.toBuilder().setPassCompleted(corrected(event.getPassCompleted())).build();
            }
            if (event.hasScopeCompleted()) {
                ScopeCompleted completed = event.getScopeCompleted();
                Map<String, Integer> inScope = replacedInScope.remove(completed.getScope());
                return inScope == null ? event : event.toBuilder().setScopeCompleted(completed.toBuilder()
                        .putAllEntityCounts(lowered(completed.getEntityCountsMap(), inScope))).build();
            }
            // protobuf's int size of a message over 2 GiB wraps around; read unsigned it is still the size.
            long size = Integer.toUnsignedLong(frameSize);
            if (!event.hasChange() || size <= limit) {
                return event;
            }
            Entity entity = event.getChange().getEntity();
            if (inPass) {
                String kind = entity.getRef().getKind();
                replaced.merge(kind, 1, Integer::sum);
                replacedInScope.computeIfAbsent(entity.getScope(), scope -> new HashMap<>())
                        .merge(kind, 1, Integer::sum);
            }
            return ExtractEvent.newBuilder().setEntityError(tooLarge(entity.getRef(), size)).build();
        }

        /** The marker of a pass with what was replaced counted as errors. */
        private PassCompleted corrected(PassCompleted completed) {
            PassCompleted corrected = completed.toBuilder()
                    .setErrors(completed.getErrors() + replaced.values().stream().mapToInt(Integer::intValue).sum())
                    .putAllEntityCounts(lowered(completed.getEntityCountsMap(), replaced)).build();
            replaced.clear();
            replacedInScope.clear();
            return corrected;
        }

        /** The counts of the kinds that had entities replaced, without those entities. */
        private static Map<String, Long> lowered(Map<String, Long> counts, Map<String, Integer> replaced) {
            Map<String, Long> lowered = new HashMap<>();
            replaced.forEach((kind, count) -> {
                if (counts.containsKey(kind)) {
                    lowered.put(kind, Math.max(0, counts.get(kind) - count));
                }
            });
            return lowered;
        }

        private EntityError tooLarge(EntityRef ref, long size) {
            return EntityError.newBuilder().setRef(ref).setStatus(com.google.rpc.Status.newBuilder()
                    .setCode(Status.Code.RESOURCE_EXHAUSTED.value())
                    .setMessage(ref.getKind() + " " + ref.getNativeId() + " takes a message of " + size
                            + " bytes, over the limit of " + limit + " bytes")
                    .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(ENTITY_TOO_LARGE)
                            .setDomain(WriteRefused.DOMAIN)
                            .putMetadata("size_bytes", Long.toString(size))
                            .putMetadata("limit_bytes", Long.toString(limit)).build()))).build();
        }
    }
}
