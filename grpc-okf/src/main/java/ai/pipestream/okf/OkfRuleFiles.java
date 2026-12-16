package ai.pipestream.okf;

import ai.pipestream.okf.v1.OkfMapping;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.TextFormat;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Reads OKF rule files: per connector, {@code <connector>.okf.txtpb} (an
 * {@link OkfMapping} in text format) beside {@code <connector>.okf.binpb}
 * (a {@code FileDescriptorSet} of its payload types and their imports).
 */
public final class OkfRuleFiles {

    /** Suffix of a mapping file. */
    public static final String MAPPING_SUFFIX = ".okf.txtpb";
    /** Suffix of a descriptor set file. */
    public static final String DESCRIPTORS_SUFFIX = ".okf.binpb";

    private OkfRuleFiles() {
    }

    /**
     * Compiles every mapping in a directory.
     *
     * @param directory the directory
     * @return the rules, one per mapping file, in file name order
     * @throws IOException when the directory or a file cannot be read
     * @throws OkfRuleException when a file does not parse, a descriptor set is missing, a mapping
     *     names another connector than its file, or a rule does not compile
     */
    public static List<OkfRules> load(Path directory) throws IOException {
        List<Path> mappings;
        try (Stream<Path> files = Files.list(directory)) {
            mappings = files.filter(file -> file.getFileName().toString().endsWith(MAPPING_SUFFIX)).sorted().toList();
        }
        List<OkfRules> rules = new ArrayList<>();
        for (Path mapping : mappings) {
            rules.add(load(mapping, descriptors(mapping)));
        }
        return rules;
    }

    /**
     * Compiles one mapping file against its descriptor set file.
     *
     * @param mappingFile the {@code .okf.txtpb} file
     * @param descriptorFile the {@code .okf.binpb} file
     * @return the rules
     * @throws IOException when a file cannot be read
     * @throws OkfRuleException when a file does not parse, the mapping names another connector than
     *     its file, or a rule does not compile
     */
    public static OkfRules load(Path mappingFile, Path descriptorFile) throws IOException {
        String name = mappingFile.getFileName().toString();
        if (!name.endsWith(MAPPING_SUFFIX)) {
            throw new OkfRuleException(mappingFile + " is not a " + MAPPING_SUFFIX + " file");
        }
        OkfMapping mapping = mapping(mappingFile);
        String connector = name.substring(0, name.length() - MAPPING_SUFFIX.length());
        if (!mapping.getConnectorId().equals(connector)) {
            throw new OkfRuleException(mappingFile + " maps connector " + mapping.getConnectorId() + ", not "
                    + connector);
        }
        try {
            return OkfRules.compile(mapping, OkfTypes.of(FileDescriptorSet.parseFrom(
                    Files.readAllBytes(descriptorFile))));
        } catch (InvalidProtocolBufferException e) {
            throw new OkfRuleException(descriptorFile + " is not a FileDescriptorSet", e);
        }
    }

    private static Path descriptors(Path mappingFile) {
        String name = mappingFile.getFileName().toString();
        Path descriptors = mappingFile.resolveSibling(
                name.substring(0, name.length() - MAPPING_SUFFIX.length()) + DESCRIPTORS_SUFFIX);
        if (!Files.isRegularFile(descriptors)) {
            throw new OkfRuleException(mappingFile + " has no " + descriptors.getFileName() + " beside it");
        }
        return descriptors;
    }

    /**
     * Reads a mapping file.
     *
     * @param file the {@code .okf.txtpb} file
     * @return the mapping
     * @throws IOException when the file cannot be read
     * @throws OkfRuleException when it does not parse
     */
    static OkfMapping mapping(Path file) throws IOException {
        OkfMapping.Builder mapping = OkfMapping.newBuilder();
        try {
            TextFormat.merge(Files.readString(file, StandardCharsets.UTF_8), mapping);
        } catch (TextFormat.ParseException e) {
            throw new OkfRuleException(file + " does not parse as an OkfMapping: " + e.getMessage(), e);
        }
        return mapping.build();
    }
}
