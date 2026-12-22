package ai.pipestream.server;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.MetadataUtils;
import java.util.Map;

/**
 * Builds every gRPC server and channel of a process, so they share one
 * transport configuration. A server or channel accepts messages of up to
 * {@value #ENV_MAX_MESSAGE_BYTES} bytes, and a channel tells the server it
 * calls that limit in the request header {@link #MAX_MESSAGE_BYTES}.
 */
public final class GrpcTransport {

    /**
     * The largest message, in bytes, a server or channel of the process
     * accepts; unset = {@link Integer#MAX_VALUE}, the largest gRPC carries.
     */
    public static final String ENV_MAX_MESSAGE_BYTES = "GRPC_MAX_MESSAGE_BYTES";

    /** Request header holding the largest message the caller accepts, in bytes, as a decimal number. */
    public static final Metadata.Key<String> MAX_MESSAGE_BYTES =
            Metadata.Key.of("pipestream-max-message-bytes", Metadata.ASCII_STRING_MARSHALLER);

    /** How grpc-java describes a message over a receiver's limit; its status has no other marker. */
    private static final String TOO_LARGE = "gRPC message exceeds maximum size";

    private final int maxMessageBytes;

    private GrpcTransport(int maxMessageBytes) {
        this.maxMessageBytes = maxMessageBytes;
    }

    /**
     * Reads the configuration from environment variables.
     *
     * @param env the environment
     * @return the transport
     * @throws IllegalArgumentException when {@value #ENV_MAX_MESSAGE_BYTES} is
     *     not a whole number from 1 to {@link Integer#MAX_VALUE}
     */
    public static GrpcTransport from(Map<String, String> env) {
        String value = env.get(ENV_MAX_MESSAGE_BYTES);
        if (value == null || value.isBlank()) {
            return new GrpcTransport(Integer.MAX_VALUE);
        }
        try {
            int bytes = Integer.parseInt(value.strip());
            if (bytes >= 1) {
                return new GrpcTransport(bytes);
            }
        } catch (NumberFormatException e) {
            throw refused(value, e);
        }
        throw refused(value, null);
    }

    private static IllegalArgumentException refused(String value, NumberFormatException cause) {
        return new IllegalArgumentException(ENV_MAX_MESSAGE_BYTES + " must be a whole number from 1 to "
                + Integer.MAX_VALUE + ", not \"" + value + "\"", cause);
    }

    /**
     * The largest message a server or channel accepts.
     *
     * @return the limit in bytes
     */
    public int maxMessageBytes() {
        return maxMessageBytes;
    }

    /**
     * Starts the configuration of a server.
     *
     * @param port the listen port; {@code 0} picks a free one
     * @return a builder with the transport's limit set
     */
    public ServerBuilder<?> server(int port) {
        return Grpc.newServerBuilderForPort(port, InsecureServerCredentials.create())
                .maxInboundMessageSize(maxMessageBytes);
    }

    /**
     * Starts the configuration of a channel.
     *
     * @param target a gRPC target, such as {@code host:port}
     * @return a builder with the transport's limit set and sent on every call
     */
    public ManagedChannelBuilder<?> channel(String target) {
        Metadata headers = new Metadata();
        headers.put(MAX_MESSAGE_BYTES, Integer.toString(maxMessageBytes));
        return Grpc.newChannelBuilder(target, InsecureChannelCredentials.create())
                .maxInboundMessageSize(maxMessageBytes)
                .intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    /**
     * True when a call failed because a message was larger than its receiver
     * accepts. Sending the same message again fails the same way.
     *
     * @param status the status the call ended with
     * @return whether it is grpc-java's status for a message over the limit
     */
    public static boolean messageTooLarge(Status status) {
        return status.getCode() == Status.Code.RESOURCE_EXHAUSTED && status.getDescription() != null
                && status.getDescription().startsWith(TOO_LARGE);
    }
}
