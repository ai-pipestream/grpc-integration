package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.List;
import java.util.function.Function;

/** A Map or Project definition compiled against its source and output types. */
interface CompiledTransform {

    /**
     * One derived entity a transform built.
     *
     * @param nativeId its native_id
     * @param payload its payload, of the output kind's payload type
     */
    record Output(String nativeId, DynamicMessage payload) {
    }

    /**
     * The payload type the transform accepts.
     *
     * @return the source type
     */
    Descriptor sourceType();

    /**
     * The payload type of what the transform builds.
     *
     * @return the output kind's payload type
     */
    Descriptor outputType();

    /**
     * The kind of what the transform builds.
     *
     * @return the output kind
     */
    EntityKind outputKind();

    /**
     * Applies the transform to one envelope.
     *
     * @param envelope the source entity, its payload of the source type
     * @return the outputs, in the order they were built
     * @throws TransformFailure when the payload does not parse, an expression or a rule fails, or an
     *     output gets no native_id or one another output has
     */
    List<Output> apply(Entity envelope);

    /**
     * Finds a type a definition names.
     *
     * @param types gives a message type by full name; null when there is none
     * @param name the full name
     * @param field the field of the definition that names it
     * @return the type
     * @throws IllegalArgumentException when there is no such type
     */
    static Descriptor type(Function<String, Descriptor> types, String name, String field) {
        Descriptor type = types.apply(name);
        if (type == null) {
            throw new IllegalArgumentException(field + " " + name + " is not a known message type");
        }
        return type;
    }

    /**
     * Unpacks the payload of an envelope.
     *
     * @param envelope the envelope
     * @param type the payload's type
     * @return the payload
     * @throws TransformFailure when the bytes do not parse as the type
     */
    static DynamicMessage payload(Entity envelope, Descriptor type) {
        try {
            return DynamicMessage.parseFrom(type, envelope.getPayload().getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new TransformFailure("the payload does not parse as " + type.getFullName(), e);
        }
    }
}
