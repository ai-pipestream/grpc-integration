package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.TransformCompiler;
import ai.pipestream.integration.v1.Transform;
import com.google.protobuf.Descriptors.Descriptor;
import java.util.function.Function;

/**
 * Compiles the transforms of the catalog over protomolt: a {@code Mapping}
 * with its CEL mapper, a {@code Projection} with its descriptor-driven
 * projection. {@code EntityService} applies what this compiles in
 * {@code MapEntity} and {@code ProjectEntity}.
 */
public final class CelTransformCompiler implements TransformCompiler {

    /** Creates the compiler. */
    public CelTransformCompiler() {
    }

    @Override
    public void compile(Transform transform, Function<String, Descriptor> types) {
        compiled(transform, types);
    }

    /**
     * Compiles a transform into what applies it.
     *
     * @param transform a transform that holds a definition
     * @param types gives a message type by full name; null when there is none
     * @return the compiled transform
     * @throws IllegalArgumentException when the definition does not compile, with what is wrong
     */
    CompiledTransform compiled(Transform transform, Function<String, Descriptor> types) {
        return switch (transform.getDefinitionCase()) {
            case MAPPING -> CompiledMapping.compile(transform.getMapping(), types);
            case PROJECTION -> CompiledProjection.compile(transform.getProjection(), types);
            case DEFINITION_NOT_SET -> throw new IllegalArgumentException(
                    "a transform needs a mapping or a projection");
        };
    }
}
