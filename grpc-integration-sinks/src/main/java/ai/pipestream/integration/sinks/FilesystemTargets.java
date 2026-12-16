package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.output.filesystem.FilesystemOutputStore;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Map;

/** The filesystem sink's store: a directory on the sink's host. */
final class FilesystemTargets implements OutputTargets {

    /** The sink id. */
    static final String SINK_ID = "filesystem";

    @Override
    public SinkDescriptor descriptor() {
        return SinkDescriptors.of(SINK_ID, "Filesystem", FilesystemSinkSettings.getDescriptor(), null);
    }

    @Override
    public OutputTarget open(Any settings, Any secrets) throws SinkFailure {
        FilesystemSinkSettings config;
        try {
            config = settings.unpack(FilesystemSinkSettings.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("settings are not a " + FilesystemSinkSettings.getDescriptor().getFullName());
        }
        if (config.getDirectory().isBlank()) {
            throw SinkFailure.invalid("settings.directory is required");
        }
        FilesystemOutputStore store;
        try {
            store = new FilesystemOutputStore(Path.of(config.getDirectory()));
            store.open(Map.of());
        } catch (InvalidPathException e) {
            throw SinkFailure.invalid("settings.directory is not a path: " + e.getMessage());
        } catch (IOException e) {
            throw new SinkFailure(status(e));
        }
        return new OutputTarget(store, config.getPrefix());
    }

    @Override
    public Status status(Exception failure) {
        if (failure instanceof AccessDeniedException) {
            return Status.PERMISSION_DENIED.withDescription(failure.toString()).withCause(failure);
        }
        return Status.UNAVAILABLE.withDescription(failure.toString()).withCause(failure);
    }
}
