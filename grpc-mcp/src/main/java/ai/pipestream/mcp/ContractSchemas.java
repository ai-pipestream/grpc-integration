package ai.pipestream.mcp;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * JSON schemas of contract messages in their proto3 JSON form (the form
 * {@code JsonFormat} reads), with the proto comments as descriptions.
 */
final class ContractSchemas {

    /** Nesting below which a message is described by name only. */
    private static final int MAX_DEPTH = 5;

    private final ContractDescriptors descriptors;

    ContractSchemas(ContractDescriptors descriptors) {
        this.descriptors = descriptors;
    }

    /**
     * The schema of a request message, with extra top-level properties.
     *
     * @param message the message type
     * @param extra properties the tool reads besides the message's fields
     * @return a JSON schema object
     * @throws IllegalStateException when an extra property has the name of a field
     */
    Map<String, Object> of(Descriptor message, Map<String, Object> extra) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        describe(schema, descriptors.comment(message.getFullName()), message.getFullName());
        Set<String> open = new HashSet<>(Set.of(message.getFullName()));
        Map<String, Object> properties = properties(message, 0, open);
        for (Map.Entry<String, Object> property : extra.entrySet()) {
            if (properties.putIfAbsent(property.getKey(), property.getValue()) != null) {
                throw new IllegalStateException(message.getFullName() + " has a field named " + property.getKey());
            }
        }
        schema.put("properties", properties);
        schema.put("additionalProperties", false);
        return schema;
    }

    private Map<String, Object> message(Descriptor message, int depth, Set<String> open) {
        Map<String, Object> wellKnown = wellKnown(message);
        if (wellKnown != null) {
            return wellKnown;
        }
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        describe(schema, descriptors.comment(message.getFullName()), message.getFullName());
        if (depth >= MAX_DEPTH || !open.add(message.getFullName())) {
            return schema;
        }
        schema.put("properties", properties(message, depth, open));
        schema.put("additionalProperties", false);
        open.remove(message.getFullName());
        return schema;
    }

    private Map<String, Object> properties(Descriptor message, int depth, Set<String> open) {
        Map<String, Object> properties = new LinkedHashMap<>();
        for (FieldDescriptor field : message.getFields()) {
            Map<String, Object> property = field.isMapField() ? map(field, depth, open)
                    : field.isRepeated() ? array(field, depth, open) : single(field, depth, open);
            String comment = descriptors.comment(message.getFullName() + "." + field.getName());
            if (field.getRealContainingOneof() != null) {
                comment = (comment + " One of " + field.getRealContainingOneof().getName() + ".").strip();
            }
            if (!comment.isEmpty()) {
                property.put("description", comment);
            }
            properties.put(field.getJsonName(), property);
        }
        return properties;
    }

    private Map<String, Object> map(FieldDescriptor field, int depth, Set<String> open) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        schema.put("additionalProperties", single(field.getMessageType().findFieldByName("value"), depth, open));
        return schema;
    }

    private Map<String, Object> array(FieldDescriptor field, int depth, Set<String> open) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "array");
        schema.put("items", single(field, depth, open));
        return schema;
    }

    private Map<String, Object> single(FieldDescriptor field, int depth, Set<String> open) {
        Map<String, Object> schema = new LinkedHashMap<>();
        switch (field.getJavaType()) {
            case INT -> schema.put("type", "integer");
            case LONG -> {
                schema.put("type", List.of("string", "integer"));
                schema.put("format", "int64");
            }
            case FLOAT, DOUBLE -> schema.put("type", "number");
            case BOOLEAN -> schema.put("type", "boolean");
            case STRING -> schema.put("type", "string");
            case BYTE_STRING -> {
                schema.put("type", "string");
                schema.put("contentEncoding", "base64");
            }
            case ENUM -> {
                List<String> names = new ArrayList<>();
                for (EnumValueDescriptor value : field.getEnumType().getValues()) {
                    names.add(value.getName());
                }
                schema.put("type", "string");
                schema.put("enum", names);
            }
            case MESSAGE -> {
                return message(field.getMessageType(), depth + 1, open);
            }
        }
        return schema;
    }

    /** The JSON form of the well-known types the contract uses; null for any other message. */
    private static Map<String, Object> wellKnown(Descriptor message) {
        Map<String, Object> schema = new LinkedHashMap<>();
        switch (message.getFullName()) {
            case "google.protobuf.Any" -> {
                schema.put("type", "object");
                schema.put("description", "A message of a registered type: \"@type\": "
                        + "\"type.googleapis.com/<full type name>\" and the fields of that type.");
                schema.put("properties", Map.of("@type", Map.of("type", "string")));
                schema.put("required", List.of("@type"));
            }
            case "google.protobuf.Timestamp" -> {
                schema.put("type", "string");
                schema.put("format", "date-time");
            }
            case "google.protobuf.Duration" -> {
                schema.put("type", "string");
                schema.put("description", "Seconds with an \"s\" suffix, for example \"1.5s\".");
            }
            case "google.protobuf.FieldMask" -> {
                schema.put("type", "string");
                schema.put("description", "Comma-separated field paths in camelCase.");
            }
            case "google.protobuf.Struct" -> schema.put("type", "object");
            default -> {
                return null;
            }
        }
        return schema;
    }

    private static void describe(Map<String, Object> schema, String comment, String fullName) {
        schema.put("description", comment.isEmpty() ? fullName : fullName + ": " + comment);
    }
}
