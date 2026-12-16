package ai.pipestream.mcp;

import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.Empty;
import com.google.protobuf.FieldMask;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.TypeRegistry;
import com.google.protobuf.WrappersProto;
import com.google.rpc.ErrorInfo;
import com.google.rpc.RetryInfo;
import io.grpc.ServiceDescriptor;
import io.grpc.protobuf.ProtoFileDescriptorSupplier;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The integration contract's descriptors: the generated file descriptors,
 * the comments of every service, rpc, message, field and enum value (read
 * from the descriptor set the api jar ships with source info), and type
 * registries that add the descriptor sets connectors, hooks and sinks
 * register.
 */
final class ContractDescriptors {

    /** Where the api jar keeps the contract's descriptor set. */
    static final String RESOURCE = "/ai/pipestream/integration/v1/integration.desc";

    /** The contract services the MCP tools call. */
    static final List<ServiceDescriptor> SERVICES = List.of(CatalogServiceGrpc.getServiceDescriptor(),
            EntityServiceGrpc.getServiceDescriptor(), LedgerServiceGrpc.getServiceDescriptor());

    private final Map<String, FileDescriptor> files;
    private final Map<String, String> comments;

    private ContractDescriptors(Map<String, FileDescriptor> files, Map<String, String> comments) {
        this.files = files;
        this.comments = comments;
    }

    /**
     * Loads the contract's descriptors and comments.
     *
     * @return the descriptors
     * @throws IllegalStateException when the api jar holds no descriptor set
     */
    static ContractDescriptors load() {
        Map<String, FileDescriptor> files = new LinkedHashMap<>();
        for (FileDescriptor known : List.of(Any.getDescriptor().getFile(), Timestamp.getDescriptor().getFile(),
                Duration.getDescriptor().getFile(), Empty.getDescriptor().getFile(),
                FieldMask.getDescriptor().getFile(), Struct.getDescriptor().getFile(), WrappersProto.getDescriptor(),
                ErrorInfo.getDescriptor().getFile(), RetryInfo.getDescriptor().getFile())) {
            collect(known, files);
        }
        for (ServiceDescriptor service : SERVICES) {
            collect(((ProtoFileDescriptorSupplier) service.getSchemaDescriptor()).getFileDescriptor(), files);
        }
        Map<String, String> comments = new HashMap<>();
        try (InputStream in = ContractDescriptors.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("the api jar holds no descriptor set at " + RESOURCE);
            }
            for (FileDescriptorProto file : FileDescriptorSet.parseFrom(in).getFileList()) {
                comments(file, comments);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("reading " + RESOURCE + " failed", e);
        }
        return new ContractDescriptors(Map.copyOf(files), Map.copyOf(comments));
    }

    /**
     * The leading comment of a service, rpc, message, field, enum or enum value.
     *
     * @param fullName its full name; a field or enum value is the full name
     *     of its message or enum, a dot and its name
     * @return the comment, or empty when it has none
     */
    String comment(String fullName) {
        return comments.getOrDefault(fullName, "");
    }

    /**
     * A type registry of the contract's types and of every message of the given sets.
     *
     * @param sets descriptor sets registered by connectors, hooks and sinks
     * @return the registry
     * @throws IllegalArgumentException when a set does not build (an import missing or invalid)
     */
    TypeRegistry registry(Collection<FileDescriptorSet> sets) {
        TypeRegistry.Builder registry = TypeRegistry.newBuilder();
        files.values().forEach(file -> file.getMessageTypes().forEach(registry::add));
        for (FileDescriptorSet set : sets) {
            Map<String, FileDescriptorProto> protos = new HashMap<>();
            set.getFileList().forEach(file -> protos.put(file.getName(), file));
            Map<String, FileDescriptor> built = new HashMap<>(files);
            for (String name : protos.keySet()) {
                build(name, protos, built, new HashSet<>()).getMessageTypes().forEach(registry::add);
            }
        }
        return registry.build();
    }

    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos,
            Map<String, FileDescriptor> built, Set<String> visiting) {
        FileDescriptor done = built.get(name);
        if (done != null) {
            return done;
        }
        FileDescriptorProto proto = protos.get(name);
        if (proto == null) {
            throw new IllegalArgumentException("a registered descriptor set lacks the import " + name);
        }
        if (!visiting.add(name)) {
            throw new IllegalArgumentException("a registered descriptor set imports " + name + " in a cycle");
        }
        FileDescriptor[] dependencies = proto.getDependencyList().stream()
                .map(dependency -> build(dependency, protos, built, visiting)).toArray(FileDescriptor[]::new);
        try {
            FileDescriptor file = FileDescriptor.buildFrom(proto, dependencies);
            built.put(name, file);
            return file;
        } catch (DescriptorValidationException e) {
            throw new IllegalArgumentException("a registered descriptor set does not build: " + e.getMessage(), e);
        }
    }

    private static void collect(FileDescriptor file, Map<String, FileDescriptor> files) {
        Deque<FileDescriptor> pending = new ArrayDeque<>(List.of(file));
        while (!pending.isEmpty()) {
            FileDescriptor next = pending.pop();
            if (files.putIfAbsent(next.getName(), next) == null) {
                pending.addAll(next.getDependencies());
            }
        }
    }

    /** Indexes the leading comments of one file by full name. */
    private static void comments(FileDescriptorProto file, Map<String, String> comments) {
        Map<List<Integer>, String> byPath = new HashMap<>();
        for (SourceCodeInfo.Location location : file.getSourceCodeInfo().getLocationList()) {
            String text = location.getLeadingComments().strip();
            if (!text.isEmpty()) {
                byPath.put(location.getPathList(), text.lines().map(String::strip).collect(Collectors.joining(" ")));
            }
        }
        String prefix = file.getPackage().isEmpty() ? "" : file.getPackage() + ".";
        for (int s = 0; s < file.getServiceCount(); s++) {
            ServiceDescriptorProto service = file.getService(s);
            put(comments, prefix + service.getName(), byPath.get(List.of(6, s)));
            for (int m = 0; m < service.getMethodCount(); m++) {
                put(comments, prefix + service.getName() + "." + service.getMethod(m).getName(),
                        byPath.get(List.of(6, s, 2, m)));
            }
        }
        for (int i = 0; i < file.getMessageTypeCount(); i++) {
            message(file.getMessageType(i), prefix, List.of(4, i), byPath, comments);
        }
        for (int i = 0; i < file.getEnumTypeCount(); i++) {
            enumeration(file.getEnumType(i), prefix, List.of(5, i), byPath, comments);
        }
    }

    private static void message(DescriptorProto message, String prefix, List<Integer> path,
            Map<List<Integer>, String> byPath, Map<String, String> comments) {
        String name = prefix + message.getName();
        put(comments, name, byPath.get(path));
        for (int f = 0; f < message.getFieldCount(); f++) {
            put(comments, name + "." + message.getField(f).getName(), byPath.get(append(path, 2, f)));
        }
        for (int n = 0; n < message.getNestedTypeCount(); n++) {
            message(message.getNestedType(n), name + ".", append(path, 3, n), byPath, comments);
        }
        for (int e = 0; e < message.getEnumTypeCount(); e++) {
            enumeration(message.getEnumType(e), name + ".", append(path, 4, e), byPath, comments);
        }
    }

    private static void enumeration(EnumDescriptorProto type, String prefix, List<Integer> path,
            Map<List<Integer>, String> byPath, Map<String, String> comments) {
        String name = prefix + type.getName();
        put(comments, name, byPath.get(path));
        for (int v = 0; v < type.getValueCount(); v++) {
            put(comments, name + "." + type.getValue(v).getName(), byPath.get(append(path, 2, v)));
        }
    }

    private static List<Integer> append(List<Integer> path, int field, int index) {
        Integer[] next = path.toArray(new Integer[path.size() + 2]);
        next[path.size()] = field;
        next[path.size() + 1] = index;
        return List.of(next);
    }

    private static void put(Map<String, String> comments, String name, String comment) {
        if (comment != null) {
            comments.put(name, comment);
        }
    }
}
