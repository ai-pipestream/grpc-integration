package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.Projection;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.projection.ProjectionException;
import com.google.protobuf.Descriptors.Descriptor;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * A {@code Projection} compiled with protomolt's {@link MessageProjection}:
 * the output payload type declares its sources and where each field comes
 * from in its own projection options, and one output is built per input,
 * under the input's native_id.
 */
final class CompiledProjection implements CompiledTransform {

    private final EntityKind outputKind;
    private final Descriptor source;
    private final MessageProjection projection;

    private CompiledProjection(EntityKind outputKind, Descriptor source, MessageProjection projection) {
        this.outputKind = outputKind;
        this.source = source;
        this.projection = projection;
    }

    /**
     * Compiles a projection.
     *
     * @param projection the definition
     * @param types gives a message type by full name; null when there is none
     * @return the compiled projection
     * @throws IllegalArgumentException when the output type carries no projection options, does not
     *     project from the source type, or one of its rules does not compile
     */
    static CompiledProjection compile(Projection projection, Function<String, Descriptor> types) {
        Descriptor source = CompiledTransform.type(types, projection.getSourceType(), "source_type");
        Descriptor output = CompiledTransform.type(types, projection.getOutputKind().getPayloadType(),
                "output_kind.payload_type");
        try {
            MessageProjection compiled = MessageProjection.forTarget(output,
                    name -> Optional.ofNullable(types.apply(name)))
                    .orElseThrow(() -> new IllegalArgumentException("output_kind.payload_type "
                            + output.getFullName() + " carries no (ai.protomolt.proto.projection.v1.sources)"
                            + " option"));
            if (!compiled.supports(source)) {
                throw new IllegalArgumentException("output_kind.payload_type " + output.getFullName()
                        + " projects from " + String.join(", ", compiled.declaredSources()) + ", not from"
                        + " source_type " + source.getFullName());
            }
            compiled.fieldPolicies(source);
            return new CompiledProjection(projection.getOutputKind(), source, compiled);
        } catch (ProjectionException e) {
            throw new IllegalArgumentException(TransformFailure.detail(e), e);
        }
    }

    @Override
    public Descriptor sourceType() {
        return source;
    }

    @Override
    public Descriptor outputType() {
        return projection.targetType();
    }

    @Override
    public EntityKind outputKind() {
        return outputKind;
    }

    @Override
    public List<Output> apply(Entity envelope) {
        try {
            return List.of(new Output(envelope.getRef().getNativeId(),
                    projection.project(CompiledTransform.payload(envelope, source))));
        } catch (TransformFailure e) {
            throw e;
        } catch (RuntimeException e) {
            throw new TransformFailure("the projection failed: " + TransformFailure.detail(e), e);
        }
    }
}
