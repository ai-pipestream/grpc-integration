package ai.pipestream.okf;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.okf.v1.OkfEntry;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Payload types of OKF rules, built from a descriptor set. A file the core
 * already has (the integration contract, the well-known types) resolves to
 * the core's own descriptor, so no type is defined twice.
 */
public final class OkfTypes {

    private final Map<String, FileDescriptor> files;

    private OkfTypes(Map<String, FileDescriptor> files) {
        this.files = Map.copyOf(files);
    }

    /**
     * Builds the types of a descriptor set.
     *
     * @param set the payload files and their imports
     * @return the types
     * @throws OkfRuleException when a file does not build
     */
    public static OkfTypes of(FileDescriptorSet set) {
        Map<String, FileDescriptor> known = new HashMap<>();
        collect(Entity.getDescriptor().getFile(), known);
        collect(OkfEntry.getDescriptor().getFile(), known);
        Map<String, FileDescriptorProto> protos = new HashMap<>();
        set.getFileList().forEach(file -> protos.put(file.getName(), file));
        Map<String, FileDescriptor> built = new HashMap<>(known);
        for (FileDescriptorProto file : set.getFileList()) {
            build(file.getName(), protos, built, new ArrayList<>());
        }
        return new OkfTypes(built);
    }

    private static void collect(FileDescriptor file, Map<String, FileDescriptor> into) {
        if (into.putIfAbsent(file.getName(), file) == null) {
            file.getDependencies().forEach(dependency -> collect(dependency, into));
        }
    }

    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos,
            Map<String, FileDescriptor> built, List<String> path) {
        FileDescriptor done = built.get(name);
        if (done != null) {
            return done;
        }
        FileDescriptorProto proto = protos.get(name);
        if (proto == null) {
            throw new OkfRuleException("the OKF descriptor set lacks " + name + ", imported by " + path);
        }
        if (path.contains(name)) {
            throw new OkfRuleException("the OKF descriptor set has an import cycle through " + name);
        }
        path.add(name);
        List<FileDescriptor> dependencies = new ArrayList<>();
        for (String dependency : proto.getDependencyList()) {
            dependencies.add(build(dependency, protos, built, path));
        }
        path.remove(name);
        try {
            FileDescriptor file = FileDescriptor.buildFrom(proto, dependencies.toArray(FileDescriptor[]::new));
            built.put(name, file);
            return file;
        } catch (DescriptorValidationException e) {
            throw new OkfRuleException("the OKF descriptor set file " + name + " does not build: "
                    + e.getMessage(), e);
        }
    }

    /**
     * A message type by full name.
     *
     * @param fullName the type's full name
     * @return the descriptor
     * @throws OkfRuleException when no file defines it
     */
    public Descriptor message(String fullName) {
        for (FileDescriptor file : files.values()) {
            String prefix = file.getPackage().isEmpty() ? "" : file.getPackage() + ".";
            if (fullName.startsWith(prefix)) {
                Descriptor found = file.findMessageTypeByName(fullName.substring(prefix.length()));
                if (found != null) {
                    return found;
                }
            }
        }
        throw new OkfRuleException("no OKF payload type " + fullName + " in the descriptor set");
    }
}
