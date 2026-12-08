package ai.pipestream.integration.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.util.List;

/** Reads and builds the typed settings and secrets messages carried as {@code Any}. */
final class Typed {

    private static final String URL_PREFIX = "type.googleapis.com/";

    private Typed() {
    }

    /**
     * Gives the message type an {@code Any} names.
     *
     * @param any the packed message
     * @return the full name after the last '/' of its type URL
     */
    static String name(Any any) {
        return any.getTypeUrl().substring(any.getTypeUrl().lastIndexOf('/') + 1);
    }

    /**
     * Unpacks a message a caller sent.
     *
     * @param any the packed message
     * @param type the type it must be of
     * @param field the request field that carries it
     * @return the message
     * @throws IllegalArgumentException when it is of another type, does not
     *     parse, or sets a field the type does not have
     */
    static DynamicMessage parse(Any any, Descriptor type, String field) {
        if (!name(any).equals(type.getFullName())) {
            throw new IllegalArgumentException(
                    field + " must be a " + type.getFullName() + ", not " + any.getTypeUrl());
        }
        DynamicMessage message;
        try {
            message = DynamicMessage.parseFrom(type, any.getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(field + " does not parse as " + type.getFullName(), e);
        }
        String unknown = unknown(message, "");
        if (unknown != null) {
            throw new IllegalArgumentException(field + " sets a field " + type.getFullName()
                    + " does not have, in " + (unknown.isEmpty() ? "the message itself" : unknown));
        }
        return message;
    }

    /**
     * Reads a message the catalog stored.
     *
     * @param any the stored message
     * @param type its type
     * @return a builder holding it
     */
    static DynamicMessage.Builder stored(Any any, Descriptor type) {
        try {
            return DynamicMessage.newBuilder(type).mergeFrom(any.getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("a stored " + type.getFullName() + " does not parse", e);
        }
    }

    /**
     * Packs a message.
     *
     * @param message the message
     * @return the message as {@code Any}
     */
    static Any pack(Message message) {
        return Any.newBuilder()
                .setTypeUrl(URL_PREFIX + message.getDescriptorForType().getFullName())
                .setValue(message.toByteString())
                .build();
    }

    /**
     * Lists the fields of a message that hold a value.
     *
     * @param message the message
     * @return their names, in field number order
     */
    static List<String> set(Message message) {
        return message.getAllFields().keySet().stream().map(FieldDescriptor::getName).toList();
    }

    private static String unknown(Message message, String path) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            return path;
        }
        for (var entry : message.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            String here = path.isEmpty() ? field.getName() : path + "." + field.getName();
            List<?> values = field.isRepeated() ? (List<?>) entry.getValue() : List.of(entry.getValue());
            for (Object value : values) {
                String found = unknown((Message) value, here);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }
}
