package ai.pipestream.integration.catalog;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.MessageLite;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Fingerprints descriptor sets, resolves their types and compares two sets. */
final class Schemas {

    /** The types of one descriptor set by full name. */
    record Types(Map<String, Descriptor> messages, Map<String, EnumDescriptor> enums) {

        /** A set with no types. */
        static final Types NONE = new Types(Map.of(), Map.of());

        /**
         * Looks up a message type.
         *
         * @param name the full name
         * @return the type, or null when the set holds none of that name
         */
        Descriptor message(String name) {
            return messages.get(name);
        }
    }

    private Schemas() {
    }

    /**
     * Computes the fingerprint of a descriptor set: the SHA-256 of its files
     * in name order, so the order they were sent in does not matter.
     *
     * @param set the descriptor set
     * @return 64 lowercase hex characters
     */
    static String fingerprint(FileDescriptorSet set) {
        MessageDigest digest = sha256();
        List<FileDescriptorProto> files = new ArrayList<>(set.getFileList());
        files.sort(Comparator.comparing(FileDescriptorProto::getName, CatalogStore.ORDER));
        for (FileDescriptorProto file : files) {
            byte[] bytes = deterministic(file);
            digest.update(Integer.toString(bytes.length).getBytes(StandardCharsets.US_ASCII));
            digest.update((byte) '\n');
            digest.update(bytes);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * Computes the SHA-256 of a message in deterministic serialization.
     *
     * @param label a tag hashed ahead of the message
     * @param message the message
     * @return 64 lowercase hex characters
     */
    static String fingerprint(String label, MessageLite message) {
        MessageDigest digest = sha256();
        digest.update(label.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
        digest.update(deterministic(message));
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * Builds the types of a descriptor set.
     *
     * @param set a set that holds every file its files import
     * @return its message and enum types
     * @throws IllegalArgumentException when a file is named twice, an import
     *     is missing, files import each other in a circle or a file does not
     *     build
     */
    static Types types(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> protos = new HashMap<>();
        for (FileDescriptorProto file : set.getFileList()) {
            if (protos.put(file.getName(), file) != null) {
                throw new IllegalArgumentException("file " + file.getName() + " is in the descriptor set twice");
            }
        }
        Map<String, FileDescriptor> built = new HashMap<>();
        Map<String, Descriptor> messages = new TreeMap<>();
        Map<String, EnumDescriptor> enums = new TreeMap<>();
        for (FileDescriptorProto file : set.getFileList()) {
            FileDescriptor descriptor = build(file.getName(), protos, built, new HashSet<>());
            for (Descriptor message : descriptor.getMessageTypes()) {
                collect(message, messages, enums);
            }
            for (EnumDescriptor type : descriptor.getEnumTypes()) {
                enums.put(type.getFullName(), type);
            }
        }
        return new Types(messages, enums);
    }

    /**
     * Lists what a new descriptor set breaks for data written under a stored
     * one: a message, enum, field or enum value that is gone (a reserved
     * number counts as kept), and a field whose name, type, cardinality or
     * oneof changed.
     *
     * @param stored the types data was written under
     * @param next the types that would replace them
     * @return one line per break; empty when the new set is compatible
     */
    static List<String> breaks(Types stored, Types next) {
        List<String> breaks = new ArrayList<>();
        stored.messages().forEach((name, before) -> {
            Descriptor after = next.messages().get(name);
            if (after == null) {
                breaks.add("message " + name + " is gone");
                return;
            }
            for (FieldDescriptor field : before.getFields()) {
                compare(field, after, breaks);
            }
        });
        stored.enums().forEach((name, before) -> {
            EnumDescriptor after = next.enums().get(name);
            if (after == null) {
                breaks.add("enum " + name + " is gone");
                return;
            }
            for (EnumValueDescriptor value : before.getValues()) {
                if (after.findValueByNumber(value.getNumber()) == null && !reserved(after.toProto(), value)) {
                    breaks.add("enum value " + name + "." + value.getName() + " = " + value.getNumber() + " is gone");
                }
            }
        });
        return breaks;
    }

    private static void compare(FieldDescriptor before, Descriptor message, List<String> breaks) {
        String label = "field " + before.getFullName() + " = " + before.getNumber();
        FieldDescriptor after = message.findFieldByNumber(before.getNumber());
        if (after == null) {
            if (!reserved(message.toProto(), before.getNumber())) {
                breaks.add(label + " is gone");
            }
            return;
        }
        if (!after.getName().equals(before.getName())) {
            breaks.add(label + " was renamed to " + after.getName());
        }
        if (after.getType() != before.getType() || !typeName(after).equals(typeName(before))) {
            breaks.add(label + " changed its type");
        }
        if (after.isRepeated() != before.isRepeated() || after.isMapField() != before.isMapField()) {
            breaks.add(label + " changed between single, repeated and map");
        }
        if (!oneof(after).equals(oneof(before))) {
            breaks.add(label + " moved into or out of a oneof");
        }
    }

    private static String typeName(FieldDescriptor field) {
        return switch (field.getJavaType()) {
            case MESSAGE -> field.getMessageType().getFullName();
            case ENUM -> field.getEnumType().getFullName();
            default -> "";
        };
    }

    private static String oneof(FieldDescriptor field) {
        return field.getRealContainingOneof() == null ? "" : field.getRealContainingOneof().getName();
    }

    private static boolean reserved(DescriptorProto message, int number) {
        return message.getReservedRangeList().stream()
                .anyMatch(range -> number >= range.getStart() && number < range.getEnd());
    }

    private static boolean reserved(EnumDescriptorProto type, EnumValueDescriptor value) {
        return type.getReservedRangeList().stream()
                .anyMatch(range -> value.getNumber() >= range.getStart() && value.getNumber() <= range.getEnd());
    }

    private static void collect(Descriptor message, Map<String, Descriptor> messages,
            Map<String, EnumDescriptor> enums) {
        messages.put(message.getFullName(), message);
        for (EnumDescriptor type : message.getEnumTypes()) {
            enums.put(type.getFullName(), type);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            collect(nested, messages, enums);
        }
    }

    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos,
            Map<String, FileDescriptor> built, Set<String> building) {
        FileDescriptor done = built.get(name);
        if (done != null) {
            return done;
        }
        FileDescriptorProto proto = protos.get(name);
        if (!building.add(name)) {
            throw new IllegalArgumentException("file " + name + " imports itself through other files");
        }
        List<FileDescriptor> imports = new ArrayList<>();
        for (String dependency : proto.getDependencyList()) {
            if (!protos.containsKey(dependency)) {
                throw new IllegalArgumentException(
                        "file " + name + " imports " + dependency + ", which is not in the descriptor set");
            }
            imports.add(build(dependency, protos, built, building));
        }
        building.remove(name);
        try {
            FileDescriptor descriptor = FileDescriptor.buildFrom(proto, imports.toArray(FileDescriptor[]::new));
            built.put(name, descriptor);
            return descriptor;
        } catch (DescriptorValidationException e) {
            throw new IllegalArgumentException("file " + name + " does not build: " + e.getMessage(), e);
        }
    }

    private static byte[] deterministic(MessageLite message) {
        byte[] bytes = new byte[message.getSerializedSize()];
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            message.writeTo(out);
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes;
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing from this Java runtime", e);
        }
    }
}
