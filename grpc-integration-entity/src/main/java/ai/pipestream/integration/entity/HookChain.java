package ai.pipestream.integration.entity;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.Map;

/**
 * Reads the chain token a hook forwards on its calls back to the core
 * ({@code x-integration-hook-chain}), so an action a hook calls is refused
 * with {@code HOOK_REENTRANT}.
 */
public final class HookChain implements ServerInterceptor {

    /** The metadata a hook forwards its invocation's chain token in. */
    public static final Metadata.Key<String> HEADER =
            Metadata.Key.of("x-integration-hook-chain", Metadata.ASCII_STRING_MARSHALLER);

    private static final Context.Key<String> TOKEN = Context.key("x-integration-hook-chain");

    /** Creates the interceptor. */
    public HookChain() {
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
            ServerCallHandler<Q, R> next) {
        String token = headers.get(HEADER);
        if (token == null) {
            return next.startCall(call, headers);
        }
        return Contexts.interceptCall(Context.current().withValue(TOKEN, token), call, headers, next);
    }

    /**
     * Refuses an action that a hook called.
     *
     * @param action the rpc, for the message
     * @throws io.grpc.StatusRuntimeException FAILED_PRECONDITION / HOOK_REENTRANT when the call carries a chain token
     */
    static void refuseReentry(String action) {
        if (TOKEN.get() != null) {
            throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, EntityErrors.HOOK_REENTRANT,
                    "a hook called " + action + "; a hook may only read (ReadContent, GetLineage, the ledger)",
                    Map.of());
        }
    }
}
