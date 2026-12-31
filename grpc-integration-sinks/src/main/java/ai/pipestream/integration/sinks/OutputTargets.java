package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.SinkDescriptor;
import com.google.protobuf.Any;
import io.grpc.Status;

/** The store of an {@link OutputSink}: how a binding's target is opened and its failures answered. */
interface OutputTargets {

    /**
     * The sink's self-description.
     *
     * @return the descriptor
     */
    SinkDescriptor descriptor();

    /**
     * Opens the target of a binding.
     *
     * @param settings the binding's settings
     * @param secrets the binding's secrets, possibly the default instance
     * @return the target
     * @throws SinkFailure when the settings or secrets cannot be used
     */
    OutputTarget open(Any settings, Any secrets) throws SinkFailure;

    /**
     * The status a failed write is answered with.
     *
     * @param failure what the store threw
     * @return another code than UNAVAILABLE only when the store refuses the object itself, which the core then does
     *     not send again
     */
    Status status(Exception failure);
}
