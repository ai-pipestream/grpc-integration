package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.TransformFixtures.PAGE;
import static ai.pipestream.integration.entity.TransformFixtures.SUMMARY;
import static ai.pipestream.integration.entity.TransformFixtures.chunks;
import static ai.pipestream.integration.entity.TransformFixtures.field;
import static ai.pipestream.integration.entity.TransformFixtures.page;
import static ai.pipestream.integration.entity.TransformFixtures.ref;
import static ai.pipestream.integration.entity.TransformFixtures.section;
import static ai.pipestream.integration.entity.TransformFixtures.summary;
import static ai.pipestream.integration.entity.TransformFixtures.wikiPage;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.LineageEdge;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.ProjectEntityRequest;
import ai.pipestream.integration.v1.ProjectEntityResponse;
import ai.pipestream.integration.v1.Projection;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.TransformCompleted;
import ai.pipestream.integration.v1.TransformInput;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** ProjectEntity over a real ledger and catalog, with protomolt's descriptor-driven projection. */
class ProjectEntityTest extends TransformTestBase {

    /** What one ProjectEntity call streamed. */
    private record Projected(List<Change> changes, List<String> hooks, TransformCompleted completed) {
    }

    private Projected project(ProjectEntityRequest.Builder request) {
        return project(core.stub, request);
    }

    private static Projected project(EntityServiceGrpc.EntityServiceBlockingStub stub,
            ProjectEntityRequest.Builder request) {
        List<Change> changes = new ArrayList<>();
        List<String> hooks = new ArrayList<>();
        List<TransformCompleted> completed = new ArrayList<>();
        List<ProjectEntityResponse> frames = new ArrayList<>();
        stub.projectEntity(request.build()).forEachRemaining(frames::add);
        for (ProjectEntityResponse frame : frames) {
            switch (frame.getEventCase()) {
                case CHANGE -> changes.add(frame.getChange());
                case HOOK -> hooks.add(frame.getHook().getHookId() + " " + frame.getHook().getResult());
                case COMPLETED -> completed.add(frame.getCompleted());
                default -> throw new AssertionError(frame);
            }
        }
        assertThat(completed).as("one terminal frame").hasSize(1);
        assertThat(frames.getLast().hasCompleted()).as("the terminal frame is the last").isTrue();
        return new Projected(changes, hooks, completed.getFirst());
    }

    private static ProjectEntityRequest.Builder stored(String transformId, String nativeId, String revisionId) {
        return ProjectEntityRequest.newBuilder().setInput(recorded(nativeId, revisionId))
                .setTransformId(transformId).setRecord(true);
    }

    private static Projection.Builder into(String type) {
        return summary().setOutputKind(EntityKind.newBuilder().setKind("summary").setPayloadType(type));
    }

    private static final TransformCompleted ONE = TransformCompleted.newBuilder().setInputs(1).setOutputs(1).build();

    @Test
    void aPageIsProjectedIntoOneSummaryUnderItsNativeIdAndRecordedWithItsLineage() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4, section("a", "A", "One"),
                section("b", "B", "Two"))));
        Transform transform = put("page-summary", summary());

        Projected projected = project(stored("page-summary", "P1", "r1"));

        assertThat(projected.completed()).isEqualTo(ONE);
        assertThat(projected.changes()).hasSize(1);
        Change change = projected.changes().getFirst();
        Entity summary = change.getEntity();
        assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
        assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(change.getRowVersion()).isPositive();
        assertThat(summary.getRef()).isEqualTo(derived("page-summary", "summary", "P1"));
        assertThat(summary.getPayload().getTypeUrl()).isEqualTo("type.googleapis.com/" + SUMMARY);
        assertThat(field(summary.getPayload(), "title")).as("a path").isEqualTo("Home");
        assertThat(field(summary.getPayload(), "text")).as("a CEL rule").isEqualTo("WELCOME HOME");
        assertThat(field(summary.getPayload(), "sections")).isEqualTo(2L);
        assertThat(field(summary.getPayload(), "origin")).as("the default of a path the source lacks")
                .isEqualTo("wiki");
        assertThat(field(summary.getPayload(), "ratio")).isEqualTo(25L);
        Lineage lineage = summary.getLineage();
        assertThat(lineage.toBuilder().clearProducedAt().build()).isEqualTo(Lineage.newBuilder()
                .addDerivedFrom(revision(ref("page", "P1"), "r1")).setProducedBy(Action.ACTION_PROJECT)
                .setProducerKind(ProducerKind.PRODUCER_KIND_PROJECTION).setProducerId("page-summary")
                .setProducerVersion(transform.getFingerprint()).setDepth(1).build());
        assertThat(summary.getSchemaFingerprint()).isEqualTo(transform.getSchemaFingerprint());

        Asset row = row(summary.getRef());
        assertThat(row.getRevisionId()).isEqualTo(summary.getRevisionId());
        assertThat(row.getLineage()).isEqualTo(lineage);
        assertThat(row.getRunId()).startsWith("project-");
        assertThat(core.payloads.get(row.getAssetId())).contains(summary);
        EntityRevision derived = revision(summary.getRef(), summary.getRevisionId());
        LineageEdge edge = LineageEdge.newBuilder().setDerived(derived)
                .setSource(revision(ref("page", "P1"), "r1")).setVia(lineage).build();
        assertThat(core.stub.getLineage(GetLineageRequest.newBuilder().setRevision(derived)
                .setDirection(LineageDirection.LINEAGE_DIRECTION_UPSTREAM).build()).getEdgesList())
                .containsExactly(edge);
        assertThat(core.stub.getLineage(GetLineageRequest.newBuilder()
                .setRevision(revision(ref("page", "P1"), "r1"))
                .setDirection(LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM).build()).getEdgesList())
                .containsExactly(edge);
    }

    @Test
    void projectingAgainIsAReplayAndTheNextRevisionReplacesTheSummary() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4)));
        put("page-summary", summary());
        Entity first = project(stored("page-summary", "P1", "r1")).changes().getFirst().getEntity();

        Projected again = project(stored("page-summary", "P1", "r1"));

        assertThat(again.completed()).isEqualTo(ONE);
        assertThat(again.changes().getFirst().getEntity().getRevisionId()).isEqualTo(first.getRevisionId());
        assertThat(again.changes().getFirst().getRowVersion()).as("a replay writes no row version").isZero();

        extract(page("P1", "r2", wikiPage("Home again", "Welcome back", 5)));
        Projected next = project(stored("page-summary", "P1", "r2"));

        assertThat(next.completed()).as("the same native id: nothing to supersede").isEqualTo(ONE);
        assertThat(next.changes()).hasSize(1);
        Entity second = next.changes().getFirst().getEntity();
        assertThat(second.getRef()).isEqualTo(first.getRef());
        assertThat(second.getRevisionId()).isNotEqualTo(first.getRevisionId());
        assertThat(field(second.getPayload(), "title")).isEqualTo("Home again");
        assertThat(row(first.getRef()).getRevisionId()).isEqualTo(second.getRevisionId());
        assertThat(row(first.getRef()).hasDeletedAt()).isFalse();
    }

    @Test
    void aDryRunAnswersTheSummaryAndStoresNothing() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4)));
        Transform transform = put("page-summary", summary());

        Projected stored = project(stored("page-summary", "P1", "r1").setRecord(false));

        assertThat(stored.completed()).isEqualTo(ONE);
        assertThat(stored.changes().getFirst().getRowVersion()).isZero();
        assertThat(stored.changes().getFirst().getEntity().getRef())
                .isEqualTo(derived("page-summary", "summary", "P1"));
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-summary", "summary", "P1")));

        Projected inline = project(ProjectEntityRequest.newBuilder().setInline(summary())
                .setInput(TransformInput.newBuilder().setEntity(page("P7", "v3", wikiPage("Draft", "soon", 1)))));

        assertThat(inline.completed()).isEqualTo(ONE);
        Entity summary = inline.changes().getFirst().getEntity();
        assertThat(summary.getRef()).isEqualTo(derived("", "summary", "P7"));
        assertThat(field(summary.getPayload(), "text")).isEqualTo("SOON");
        assertThat(summary.getLineage().getProducerId()).isEmpty();
        assertThat(summary.getLineage().getProducerVersion()).isEqualTo(transform.getFingerprint());
        assertThat(summary.getLineage().getDerivedFrom(0)).isEqualTo(revision(ref("page", "P7"), "v3"));
        refused(Status.Code.NOT_FOUND, () -> row(ref("page", "P7")));
    }

    @Test
    void recordingNeedsARecordedInputAndAStoredTransformAndAMappingIsNoProjection() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4)));
        put("page-summary", summary());
        put("page-chunks", chunks());
        Entity inline = page("P1", "r1", wikiPage("Home", "Welcome home", 4));

        refused(Status.Code.INVALID_ARGUMENT, () -> project(ProjectEntityRequest.newBuilder().setRecord(true)
                .setTransformId("page-summary").setInput(TransformInput.newBuilder().setEntity(inline))));
        refused(Status.Code.INVALID_ARGUMENT, () -> project(ProjectEntityRequest.newBuilder().setRecord(true)
                .setInline(summary()).setInput(recorded("P1", "r1"))));
        refused(Status.Code.INVALID_ARGUMENT, () -> project(ProjectEntityRequest.newBuilder()
                .setTransformId("page-summary")));
        refused(Status.Code.INVALID_ARGUMENT, () -> project(ProjectEntityRequest.newBuilder()
                .setInput(recorded("P1", "r1"))));
        assertThat(refused(Status.Code.INVALID_ARGUMENT, () -> project(stored("page-chunks", "P1", "r1")))
                .getStatus().getDescription()).contains("holds a mapping");
        refused(Status.Code.NOT_FOUND, () -> project(stored("nothing", "P1", "r1")));
        refused(Status.Code.NOT_FOUND, () -> project(stored("page-summary", "P1", "r9")));
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-summary", "summary", "P1")));
    }

    @Test
    void aProjectionThatDoesNotCompileIsRefusedWhenItIsPutAndWhenItIsSentInline() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4)));
        record Bad(String what, Projection.Builder projection, Status.Code code, String message) {
        }
        List<Bad> bad = List.of(
                new Bad("an output type without projection options", into("fixtures.search.Bare"),
                        Status.Code.INVALID_ARGUMENT, "carries no (ai.protomolt.proto.projection.v1.sources)"),
                new Bad("a CEL rule that compiles against no source", into("fixtures.search.Broken"),
                        Status.Code.INVALID_ARGUMENT, "fixtures.search.Broken.title"),
                new Bad("an output type that projects from another type", into("fixtures.search.Foreign"),
                        Status.Code.INVALID_ARGUMENT, "not from source_type " + PAGE),
                new Bad("a source type nobody holds", summary().setSourceType("fixtures.wiki.Blog"),
                        Status.Code.FAILED_PRECONDITION, "fixtures.wiki.Blog"),
                new Bad("an output type nobody holds", summary().clearTypes(), Status.Code.FAILED_PRECONDITION,
                        SUMMARY));
        for (Bad one : bad) {
            assertThat(refused(one.code(), () -> put("bad", one.projection())).getStatus().getDescription())
                    .as(one.what()).contains(one.message());
            assertThat(refused(one.code(), () -> project(ProjectEntityRequest.newBuilder()
                    .setInline(one.projection()).setInput(recorded("P1", "r1")))).getStatus().getDescription())
                    .as(one.what()).contains(one.message());
        }
        refused(Status.Code.NOT_FOUND, () -> core.catalog.getTransform(GetTransformRequest.newBuilder()
                .setTransformId("bad").build()));
    }

    @Test
    void aProjectionThatFailsOnItsInputRecordsNothing() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 0)));
        put("page-summary", summary());

        StatusRuntimeException failed = refused(Status.Code.FAILED_PRECONDITION,
                () -> project(stored("page-summary", "P1", "r1")));

        assertThat(failed.getStatus().getDescription()).contains("transform page-summary failed on page P1")
                .contains("fixtures.search.Summary.ratio");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-summary", "summary", "P1")));
    }

    @Test
    void thePreHooksOfProjectRunFirstAndAProjectIsRefusedToAHook() {
        extract(page("P1", "r1", wikiPage("Home", "Welcome home", 4)), page("P2", "r1", wikiPage("Two", "b", 1)));
        put("page-summary", summary());
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("audit").setVersion("1").setAction(Action.ACTION_PROJECT)
                .setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId("fake").setEndpoint(endpoint)).build());
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");
        EntityServiceGrpc.EntityServiceBlockingStub fromHook =
                core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain));

        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> project(fromHook, stored("page-summary", "P1", "r1"))))).isEqualTo("HOOK_REENTRANT");
        assertThat(hooks.calls).isEmpty();

        Projected projected = project(stored("page-summary", "P1", "r1"));

        assertThat(projected.hooks()).containsExactly("audit " + HookResult.HOOK_RESULT_COMPLETED);
        assertThat(hooks.calls.getFirst().getAction()).isEqualTo(Action.ACTION_PROJECT);
        assertThat(projected.completed()).isEqualTo(ONE);

        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("veto").setVersion("1").setAction(Action.ACTION_PROJECT)
                .setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId("fake").setEndpoint(endpoint)).build());
        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> project(stored("page-summary", "P2", "r1"))))).isEqualTo("HOOK_VETOED");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-summary", "summary", "P2")));
    }
}
