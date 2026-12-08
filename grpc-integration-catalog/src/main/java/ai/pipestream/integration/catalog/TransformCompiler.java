package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.Transform;
import com.google.protobuf.Descriptors.Descriptor;
import java.util.function.Function;

/** Compiles a Map or Project definition before the catalog stores it. */
public interface TransformCompiler {

    /**
     * Compiles a transform.
     *
     * @param transform the transform, without its catalog-assigned fields
     * @param types gives a message type by full name: one of the
     *     definition's own descriptor set, else one a registered connector,
     *     hook or transform holds; null when there is none
     * @throws IllegalArgumentException when the definition does not compile,
     *     with what is wrong
     */
    void compile(Transform transform, Function<String, Descriptor> types);
}
