package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.DeleteTransformRequest;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.ListTransformsRequest;
import ai.pipestream.integration.v1.ListTransformsResponse;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.MappingRule;
import ai.pipestream.integration.v1.Projection;
import ai.pipestream.integration.v1.PutTransformRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.Transform;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static ai.pipestream.integration.catalog.CatalogFixtures.PAGE;
import static ai.pipestream.integration.catalog.CatalogFixtures.TEXT;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.failure;
import static ai.pipestream.integration.catalog.CatalogFixtures.hook;
import static ai.pipestream.integration.catalog.CatalogFixtures.kind;
import static ai.pipestream.integration.catalog.CatalogFixtures.parseTypes;
import static org.assertj.core.api.Assertions.assertThat;

/** PutTransform, GetTransform, ListTransforms and DeleteTransform. */
class CatalogTransformTest extends CatalogTestBase {

    @BeforeEach
    void registerConfluence() throws Exception {
        register("confluence", confluence());
    }

    /** A mapping of a page into a text whose rule writes the given selector. */
    private static Transform.Builder mapping(String id, String selector) {
        return Transform.newBuilder().setTransformId(id).setMapping(Mapping.newBuilder()
                .setSourceType(PAGE)
                .setOutputKind(kind("text", TEXT))
                .setId("source.title")
                .addRules(MappingRule.newBuilder().setSelector(selector).setTargetPath("text"))
                .setTypes(parseTypes()));
    }

    private Transform put(Transform.Builder transform) {
        return catalog.putTransform(PutTransformRequest.newBuilder().setTransform(transform).build()).getTransform();
    }

    private Status.Code putCode(Transform.Builder transform) {
        return code(() -> put(transform));
    }

    private Transform get(String id, String fingerprint) {
        return catalog.getTransform(GetTransformRequest.newBuilder().setTransformId(id)
                .setFingerprint(fingerprint).build()).getTransform();
    }

    private List<String> ids(String sourceType) {
        return catalog.listTransforms(ListTransformsRequest.newBuilder().setSourceType(sourceType).build())
                .getTransformsList().stream().map(Transform::getTransformId).toList();
    }

    // ---- PutTransform -------------------------------------------------------------

    @Test
    void aStoredTransformGetsItsVersionFingerprintTimeAndSchemaFingerprint() {
        Transform stored = put(mapping("page-to-text", "source.body").setDisplayName("Page text")
                .setVersion(40).setFingerprint("made-up").setSchemaFingerprint("made-up")
                .setUpdatedAt(Timestamp.newBuilder().setSeconds(1)));

        assertThat(stored.getVersion()).isEqualTo(1);
        assertThat(stored.getFingerprint()).hasSize(64).isNotEqualTo("made-up");
        assertThat(stored.getUpdatedAt().getSeconds()).isEqualTo(clock.instant().getEpochSecond());
        assertThat(stored.getSchemaFingerprint()).isEqualTo(Schemas.fingerprint(parseTypes()));
        assertThat(stored.getMapping()).isEqualTo(mapping("page-to-text", "source.body").getMapping());
        assertThat(stored.getDisplayName()).isEqualTo("Page text");
        assertThat(get("page-to-text", "")).isEqualTo(stored);
        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(stored.getSchemaFingerprint()).build()).getTypes()).isEqualTo(parseTypes());
        assertThat(compiler.compiled).hasSize(1);
        assertThat(compiler.compiled.get(0).getVersion()).isZero();
        assertThat(compiler.compiled.get(0).getFingerprint()).isEmpty();
        assertThat(compiler.resolved).containsExactly(PAGE);
    }

    @Test
    void theSameDefinitionKeepsItsVersionAndAChangedOneGetsTheNext() {
        Transform first = put(mapping("t", "source.body"));
        clock.tick();

        Transform again = put(mapping("t", "source.body").setDisplayName("Renamed"));
        assertThat(again).isEqualTo(first.toBuilder().setDisplayName("Renamed").build());

        Transform changed = put(mapping("t", "source.title"));
        assertThat(changed.getVersion()).isEqualTo(2);
        assertThat(changed.getFingerprint()).isNotEqualTo(first.getFingerprint());
        assertThat(changed.getUpdatedAt().getSeconds()).isEqualTo(clock.instant().getEpochSecond());

        Transform back = put(mapping("t", "source.body"));
        assertThat(back.getVersion()).isEqualTo(3);
        assertThat(back.getFingerprint()).isEqualTo(first.getFingerprint());
    }

    @Test
    void everyVersionStaysReadableByItsFingerprintAfterAChangeAndAfterADelete() {
        Transform first = put(mapping("t", "source.body"));
        Transform second = put(mapping("t", "source.title"));

        assertThat(get("t", first.getFingerprint())).isEqualTo(first);
        assertThat(get("t", second.getFingerprint())).isEqualTo(second);
        assertThat(get("t", "")).isEqualTo(second);

        catalog.deleteTransform(DeleteTransformRequest.newBuilder().setTransformId("t").build());

        assertThat(code(() -> get("t", ""))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(get("t", first.getFingerprint())).isEqualTo(first);
        assertThat(get("t", second.getFingerprint())).isEqualTo(second);
        assertThat(code(() -> get("t", "0".repeat(64)))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> get("", ""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(put(mapping("t", "source.body + '!'")).getVersion()).isEqualTo(3);
    }

    @Test
    void aTransformNeedsAnIdADefinitionAndItsRequiredFields() {
        assertThat(putCode(mapping("", "source.body"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(mapping("a:b", "source.body"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(Transform.newBuilder().setTransformId("t"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        Transform.Builder noId = mapping("t", "source.body");
        noId.getMappingBuilder().clearId();
        assertThat(putCode(noId)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        Transform.Builder noSource = mapping("t", "source.body");
        noSource.getMappingBuilder().clearSourceType();
        assertThat(putCode(noSource)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        Transform.Builder noKind = mapping("t", "source.body");
        noKind.getMappingBuilder().setOutputKind(kind("", TEXT));
        assertThat(putCode(noKind)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        Transform.Builder noPayload = mapping("t", "source.body");
        noPayload.getMappingBuilder().setOutputKind(kind("text", ""));
        assertThat(putCode(noPayload)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ids("")).isEmpty();
        assertThat(compiler.compiled).isEmpty();
    }

    @Test
    void theSourceAndOutputTypesMustBeRegisteredOrInTheDefinitionsTypes() {
        Transform.Builder unknownSource = mapping("t", "source.body");
        unknownSource.getMappingBuilder().setSourceType("fixtures.unknown.Thing");
        Transform.Builder unknownOutput = mapping("t", "source.body");
        unknownOutput.getMappingBuilder().clearTypes();

        assertThat(putCode(unknownSource)).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(putCode(unknownOutput)).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ids("")).isEmpty();

        catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("parse").addEmits(kind("text", TEXT)).setTypes(parseTypes())).build());
        Transform stored = put(unknownOutput);
        assertThat(stored.getSchemaFingerprint()).isEmpty();
    }

    @Test
    void aTransformMayReadWhatAnotherTransformOrAHookEmits() {
        put(mapping("page-to-text", "source.body"));

        Transform chained = put(Transform.newBuilder().setTransformId("text-to-page").setProjection(
                Projection.newBuilder().setSourceType(TEXT).setOutputKind(kind("page-copy", PAGE))));

        assertThat(chained.getVersion()).isEqualTo(1);
        assertThat(chained.getSchemaFingerprint()).isEmpty();
        assertThat(compiler.resolved).containsExactly(PAGE, TEXT);
        assertThat(ids(TEXT)).containsExactly("text-to-page");
        assertThat(ids(PAGE)).containsExactly("page-to-text");
    }

    @Test
    void aDefinitionTheCompilerRefusesIsInvalidAndNothingIsStored() {
        compiler.refusal = "rule 1: undeclared reference to 'sorce'";

        StatusRuntimeException refused = failure(() -> put(mapping("t", "sorce.body")));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(refused.getStatus().getDescription()).contains("undeclared reference to 'sorce'");
        assertThat(ids("")).isEmpty();
        compiler.refusal = "";
        assertThat(code(() -> register("other", confluence().setConnectorId("t")))).isEqualTo(Status.Code.OK);
    }

    @Test
    void aDefinitionCompilesAgainstItsOwnAndTheRegisteredTypesWithoutBeingStored() {
        List<String> resolved = new ArrayList<>();

        String answer = catalog.compileTransform(mapping("", "source.body").build(), (transform, types) -> {
            resolved.add(types.apply(PAGE).getFullName());
            resolved.add(types.apply(TEXT).getFullName());
            resolved.add(String.valueOf(types.apply("fixtures.unknown.Thing")));
            return transform.getMapping().getId();
        });

        assertThat(answer).isEqualTo("source.title");
        assertThat(resolved).containsExactly(PAGE, TEXT, "null");
        assertThat(ids("")).isEmpty();
        assertThat(compiler.compiled).as("the caller's compiler ran, not the catalog's").isEmpty();
        StatusRuntimeException refused = failure(() -> catalog.compileTransform(
                mapping("", "sorce.body").build(), (transform, types) -> {
                    throw new IllegalArgumentException("undeclared reference to 'sorce'");
                }));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(refused.getStatus().getDescription()).contains("undeclared reference to 'sorce'");
        Transform.Builder unknownOutput = mapping("", "source.body");
        unknownOutput.getMappingBuilder().clearTypes();
        assertThat(code(() -> catalog.compileTransform(unknownOutput.build(), (transform, types) -> transform)))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        Transform.Builder noSource = mapping("", "source.body");
        noSource.getMappingBuilder().clearSourceType();
        assertThat(code(() -> catalog.compileTransform(noSource.build(), (transform, types) -> transform)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> catalog.compileTransform(Transform.getDefaultInstance(),
                (transform, types) -> transform))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aDefinitionHasTheFingerprintAPutAssignsAndTheSchemaOfTheSetThatHoldsItsOutputType() {
        Transform.Builder bare = mapping("", "source.body");
        bare.getMappingBuilder().clearTypes();
        assertThat(catalog.outputSchemaFingerprint(bare.build())).as("nobody holds the output type").isEmpty();

        Transform stored = put(mapping("page-to-text", "source.body"));

        assertThat(Catalog.transformFingerprint(mapping("", "source.body").setDisplayName("Other").build()))
                .isEqualTo(stored.getFingerprint());
        assertThat(Catalog.transformFingerprint(mapping("", "source.title").build()))
                .isNotEqualTo(stored.getFingerprint());
        assertThat(catalog.outputSchemaFingerprint(stored)).isEqualTo(stored.getSchemaFingerprint());
        assertThat(catalog.outputSchemaFingerprint(bare.build())).as("the stored transform holds it")
                .isEqualTo(stored.getSchemaFingerprint());
        assertThat(catalog.outputSchemaFingerprint(Transform.newBuilder().setProjection(Projection.newBuilder()
                .setSourceType(TEXT).setOutputKind(kind("page-copy", PAGE))).build()))
                .as("the connector holds it")
                .isEqualTo(catalog.listConnectors().getConnectors(0).getSchemaFingerprint());
    }

    @Test
    void aTransformCannotTakeTheIdOfAConnectorAndAConnectorCannotTakeATransforms() throws Exception {
        put(mapping("page-to-text", "source.body"));

        assertThat(putCode(mapping("confluence", "source.body"))).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(code(() -> register("other", confluence().setConnectorId("page-to-text"))))
                .isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(code(() -> catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook("page-to-text"))
                .build()))).isEqualTo(Status.Code.ALREADY_EXISTS);
    }

    // ---- ListTransforms, DeleteTransform -------------------------------------------

    @Test
    void transformsAreListedByIdAndPaged() {
        for (String id : List.of("c", "a", "e", "b", "d")) {
            put(mapping(id, "source.body"));
        }

        List<String> seen = new ArrayList<>();
        String token = "";
        do {
            ListTransformsResponse page = catalog.listTransforms(ListTransformsRequest.newBuilder()
                    .setPageSize(2).setPageToken(token).build());
            page.getTransformsList().forEach(transform -> seen.add(transform.getTransformId()));
            token = page.getNextPageToken();
        } while (!token.isEmpty());

        assertThat(seen).containsExactly("a", "b", "c", "d", "e");
        assertThat(ids("fixtures.unknown.Thing")).isEmpty();
    }

    @Test
    void deletingATransformFreesItsId() throws Exception {
        put(mapping("t", "source.body"));

        String removed = catalog.deleteTransform(DeleteTransformRequest.newBuilder().setTransformId("t").build())
                .getTransformId();

        assertThat(removed).isEqualTo("t");
        assertThat(ids("")).isEmpty();
        assertThat(code(() -> catalog.deleteTransform(DeleteTransformRequest.newBuilder().setTransformId("t")
                .build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> register("other", confluence().setConnectorId("t")))).isEqualTo(Status.Code.OK);
    }
}
