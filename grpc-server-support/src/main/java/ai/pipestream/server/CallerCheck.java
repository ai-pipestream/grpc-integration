package ai.pipestream.server;

import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;

/**
 * Ends a call whose {@code authorization} header holds none of the accepted
 * bearer tokens with UNAUTHENTICATED and the reason
 * {@link GrpcTransport#CALLER_UNAUTHENTICATED}, before its handler starts. The
 * health service is called without one.
 */
final class CallerCheck implements ServerInterceptor {

    /** Request header holding the caller's token. */
    static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private static final String HEALTH = "grpc.health.v1.Health";

    private final BearerTokens accepted;

    CallerCheck(BearerTokens accepted) {
        this.accepted = accepted;
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
            ServerCallHandler<Q, R> next) {
        MethodDescriptor<Q, R> method = call.getMethodDescriptor();
        if (HEALTH.equals(method.getServiceName()) || accepted.accepts(headers.get(AUTHORIZATION))) {
            return next.startCall(call, headers);
        }
        StatusRuntimeException refused = StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Status.Code.UNAUTHENTICATED.value())
                .setMessage(method.getFullMethodName() + " needs a bearer token this server accepts")
                .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(GrpcTransport.CALLER_UNAUTHENTICATED)
                        .setDomain(WriteRefused.DOMAIN).build())).build());
        call.close(refused.getStatus(), refused.getTrailers());
        return new ServerCall.Listener<>() {
        };
    }
}
