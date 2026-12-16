package ai.pipestream.okf;

import ai.pipestream.okf.v1.OkfKindMapping;
import ai.pipestream.okf.v1.OkfMapping;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Writes a connector's OKF plugin files: its mapping, as given, and the
 * descriptor set of the payload types it names, found among the files a
 * root message's file imports. Both are checked by compiling the rules.
 */
public final class OkfPluginWriter {

    private OkfPluginWriter() {
    }

    /**
     * Writes the plugin files.
     *
     * @param args the mapping file, the descriptor of a message whose file imports every payload type
     *     (the generated class name), and the output directory
     * @throws Exception when the files cannot be read or written, or the rules do not compile
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: OkfPluginWriter <mapping.okf.txtpb> <root message class> <dir>");
        }
        Class<?> root = Class.forName(args[1]);
        Descriptor descriptor = (Descriptor) root.getMethod("getDescriptor").invoke(null);
        write(Path.of(args[0]), descriptor.getFile(), Path.of(args[2]));
    }

    /**
     * Writes the plugin files and compiles them.
     *
     * @param mappingFile the {@code <connector>.okf.txtpb} file
     * @param root a file that imports every payload type the mapping names
     * @param directory where both files are written
     * @return the compiled rules
     * @throws IOException when a file cannot be read or written
     * @throws OkfRuleException when the mapping names a type outside {@code root}'s imports or a rule does
     *     not compile
     */
    public static OkfRules write(Path mappingFile, FileDescriptor root, Path directory) throws IOException {
        String name = mappingFile.getFileName().toString();
        if (!name.endsWith(OkfRuleFiles.MAPPING_SUFFIX)) {
            throw new OkfRuleException(mappingFile + " is not a " + OkfRuleFiles.MAPPING_SUFFIX + " file");
        }
        String connector = name.substring(0, name.length() - OkfRuleFiles.MAPPING_SUFFIX.length());
        OkfMapping mapping = OkfRuleFiles.mapping(mappingFile);
        Set<FileDescriptor> files = new LinkedHashSet<>();
        for (OkfKindMapping kind : mapping.getKindsList()) {
            FileDescriptor file = find(root, kind.getPayloadType(), new LinkedHashSet<>());
            if (file == null) {
                throw new OkfRuleException("payload type " + kind.getPayloadType() + " of kind " + kind.getKind()
                        + " is not in " + root.getName() + " or its imports");
            }
            closure(file, files);
        }
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        files.forEach(file -> set.addFile(file.toProto()));
        Files.createDirectories(directory);
        Path mappingOut = directory.resolve(name);
        Path descriptorsOut = directory.resolve(connector + OkfRuleFiles.DESCRIPTORS_SUFFIX);
        Files.writeString(mappingOut, Files.readString(mappingFile, StandardCharsets.UTF_8), StandardCharsets.UTF_8);
        Files.write(descriptorsOut, set.build().toByteArray());
        return OkfRuleFiles.load(mappingOut, descriptorsOut);
    }

    private static FileDescriptor find(FileDescriptor file, String fullName, Set<FileDescriptor> seen) {
        if (!seen.add(file)) {
            return null;
        }
        String prefix = file.getPackage().isEmpty() ? "" : file.getPackage() + ".";
        if (fullName.startsWith(prefix) && file.findMessageTypeByName(fullName.substring(prefix.length())) != null) {
            return file;
        }
        for (FileDescriptor dependency : file.getDependencies()) {
            FileDescriptor found = find(dependency, fullName, seen);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static void closure(FileDescriptor file, Set<FileDescriptor> into) {
        file.getDependencies().forEach(dependency -> closure(dependency, into));
        into.add(file);
    }
}
