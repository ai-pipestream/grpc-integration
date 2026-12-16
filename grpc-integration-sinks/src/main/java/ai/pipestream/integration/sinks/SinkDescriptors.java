package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.SinkDescriptor;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.util.LinkedHashSet;
import java.util.Set;

/** Builds the self-description of a sink. */
final class SinkDescriptors {

    private SinkDescriptors() {
    }

    /**
     * A descriptor whose types hold the settings and secrets types and their imports.
     *
     * @param sinkId the sink id
     * @param displayName the human name
     * @param settings the settings type
     * @param secrets the secrets type, or {@code null} when the sink takes none
     * @return the descriptor
     */
    static SinkDescriptor of(String sinkId, String displayName, Descriptor settings, Descriptor secrets) {
        Set<FileDescriptor> files = new LinkedHashSet<>();
        add(settings.getFile(), files);
        SinkDescriptor.Builder descriptor = SinkDescriptor.newBuilder().setSinkId(sinkId)
                .setDisplayName(displayName).setSettingsType(settings.getFullName());
        String version = SinkDescriptors.class.getPackage().getImplementationVersion();
        if (version != null) {
            descriptor.setVersion(version);
        }
        if (secrets != null) {
            add(secrets.getFile(), files);
            descriptor.setSecretsType(secrets.getFullName());
        }
        FileDescriptorSet.Builder types = FileDescriptorSet.newBuilder();
        files.forEach(file -> types.addFile(file.toProto()));
        return descriptor.setTypes(types).build();
    }

    /** Adds a file after its imports, so every file follows what it imports. */
    private static void add(FileDescriptor file, Set<FileDescriptor> files) {
        if (files.contains(file)) {
            return;
        }
        for (FileDescriptor dependency : file.getDependencies()) {
            add(dependency, files);
        }
        files.add(file);
    }
}
