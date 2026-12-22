package ai.pipestream.integration.entity;

import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.RetryInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.time.Duration;
import java.util.Optional;

/**
 * The core's retry rule for calls it makes: UNAVAILABLE and
 * RESOURCE_EXHAUSTED are retried with backoff, except a message over its
 * receiver's limit, which fails the same way every time.
 */
final class Retries {

    /** The first wait. */
    static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);

    /** The longest wait. */
    static final Duration MAX_BACKOFF = Duration.ofMinutes(1);

    private Retries() {
    }

    /**
     * True when a status is retried.
     *
     * @param status the status
     * @return whether it is UNAVAILABLE, or RESOURCE_EXHAUSTED for another reason than a message that is too large
     */
    static boolean retryable(Status status) {
        return status.getCode() == Status.Code.UNAVAILABLE || status.getCode() == Status.Code.RESOURCE_EXHAUSTED
                && !GrpcTransport.messageTooLarge(status);
    }

    /**
     * The wait after a given one: twice as long, at most {@link #MAX_BACKOFF}.
     *
     * @param backoff the last wait
     * @return the next wait
     */
    static Duration next(Duration backoff) {
        Duration doubled = backoff.multipliedBy(2);
        return doubled.compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : doubled;
    }

    /**
     * The delay a RetryInfo detail of a failure asks for.
     *
     * @param failure the failure
     * @return the delay, or empty when the failure carries none
     */
    static Optional<Duration> delay(StatusRuntimeException failure) {
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null) {
            return Optional.empty();
        }
        for (Any detail : status.getDetailsList()) {
            if (detail.is(RetryInfo.class)) {
                try {
                    RetryInfo retry = detail.unpack(RetryInfo.class);
                    if (retry.hasRetryDelay()) {
                        return Optional.of(Duration.ofSeconds(retry.getRetryDelay().getSeconds(),
                                retry.getRetryDelay().getNanos()));
                    }
                } catch (InvalidProtocolBufferException e) {
                    return Optional.empty();
                }
            }
        }
        return Optional.empty();
    }
}
