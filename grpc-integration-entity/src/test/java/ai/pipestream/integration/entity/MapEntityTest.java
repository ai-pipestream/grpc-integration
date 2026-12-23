package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.TransformFixtures.CHUNK;
import static ai.pipestream.integration.entity.TransformFixtures.PAGE;
import static ai.pipestream.integration.entity.TransformFixtures.chunks;
import static ai.pipestream.integration.entity.TransformFixtures.field;
import static ai.pipestream.integration.entity.TransformFixtures.page;
import static ai.pipestream.integration.entity.TransformFixtures.ref;
import static ai.pipestream.integration.entity.TransformFixtures.section;
import static ai.pipestream.integration.entity.TransformFixtures.unpack;
import static ai.pipestream.integration.entity.TransformFixtures.whole;
import static ai.pipestream.integration.entity.TransformFixtures.wikiPage;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionDescriptor;
import ai.pipestream.integration.v1.ActionScope;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.KindRef;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.LineageEdge;
import ai.pipestream.integration.v1.ListActionsRequest;
import ai.pipestream.integration.v1.MapEntityRequest;
import ai.pipestream.integration.v1.MapEntityResponse;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.MappingRule;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.TransformCompleted;
import ai.pipestream.integration.v1.TransformInput;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Timestamp;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** MapEntity over a real ledger and catalog, with mappings compiled by protomolt's CEL mapper. */
class MapEntityTest extends TransformTestBase {

    /** What one MapEntity call streamed. */
    private record Mapped(List<Change> changes, List<String> hooks, TransformCompleted completed) {

        Change change(String nativeId) {
            return changes.stream().filter(change -> change.getEntity().getRef().getNativeId().equals(nativeId))
                    .findFirst().orElseThrow();
        }
    }

    private Mapped map(MapEntityRequest.Builder request) {
        return map(core.stub, request);
    }

    private static Mapped map(EntityServiceGrpc.EntityServiceBlockingStub stub, MapEntityRequest.Builder request) {
        List<Change> changes = new ArrayList<>();
        List<String> hooks = new ArrayList<>();
        List<TransformCompleted> completed = new ArrayList<>();
        List<MapEntityResponse> frames = new ArrayList<>();
        stub.mapEntity(request.build()).forEachRemaining(frames::add);
        for (MapEntityResponse frame : frames) {
            switch (frame.getEventCase()) {
                case CHANGE -> changes.add(frame.getChange());
                case HOOK -> hooks.add(frame.getHook().getHookId() + " " + frame.getHook().getResult());
                case COMPLETED -> completed.add(frame.getCompleted());
                default -> throw new AssertionError(frame);
            }
        }
        assertThat(completed).as("one terminal frame").hasSize(1);
        assertThat(frames.getLast().hasCompleted()).as("the terminal frame is the last").isTrue();
        return new Mapped(changes, hooks, completed.getFirst());
    }

    private static MapEntityRequest.Builder stored(String transformId, String nativeId, String revisionId) {
        return MapEntityRequest.newBuilder().setInput(recorded(nativeId, revisionId)).setTransformId(transformId)
                .setRecord(true);
    }

    private static DynamicMessage home(DynamicMessage... sections) {
        return wikiPage("Home", "Welcome home", 2, sections);
    }

    private static TransformCompleted completed(int outputs, int superseded) {
        return TransformCompleted.newBuilder().setInputs(1).setOutputs(outputs).setSuperseded(superseded).build();
    }

    private List<LineageEdge> lineage(EntityRevision start, LineageDirection direction) {
        return core.stub.getLineage(GetLineageRequest.newBuilder().setRevision(start).setDirection(direction)
                .build()).getEdgesList();
    }

    private void hook(String id, Consumer<HookRegistration.Builder> settings) {
        HookRegistration.Builder hook = HookRegistration.newBuilder().setHookId(id).setVersion("1")
                .setAction(Action.ACTION_MAP).setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId("fake")
                .setEndpoint(endpoint);
        settings.accept(hook);
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook).build());
    }

    @Test
    void aPageIsMappedIntoOneChunkPerSectionAndEachIsRecordedWithItsLineage() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"), section("draft", "Draft", "To do"))));
        Transform transform = put("page-chunks", chunks());

        Mapped mapped = map(stored("page-chunks", "P1", "r1"));

        assertThat(mapped.completed()).isEqualTo(completed(2, 0));
        assertThat(mapped.hooks()).isEmpty();
        assertThat(upserted(mapped.changes())).containsExactly("P1#intro", "P1#draft");
        Change intro = mapped.change("P1#intro");
        Entity chunk = intro.getEntity();
        assertThat(intro.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
        assertThat(intro.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(chunk.getRef()).isEqualTo(derived("page-chunks", "chunk", "P1#intro"));
        assertThat(chunk.getPayload().getTypeUrl()).isEqualTo("type.googleapis.com/" + CHUNK);
        assertThat(field(chunk.getPayload(), "page_title")).isEqualTo("Home");
        assertThat(field(chunk.getPayload(), "heading")).isEqualTo("Intro");
        assertThat(field(chunk.getPayload(), "text")).as("a rule sees what the rules before it wrote")
                .isEqualTo("Intro: Hello");
        assertThat(field(chunk.getPayload(), "length")).isEqualTo(5L);
        assertThat(field(chunk.getPayload(), "labels")).isEqualTo(List.of("public", "draft"));
        DynamicMessage origin = (DynamicMessage) field(chunk.getPayload(), "origin");
        assertThat(origin.getField(origin.getDescriptorForType().findFieldByName("page_id"))).isEqualTo("P1");
        assertThat(origin.getField(origin.getDescriptorForType().findFieldByName("revision"))).isEqualTo("r1");
        DynamicMessage edited = (DynamicMessage) field(chunk.getPayload(), "edited");
        assertThat(edited.getField(Timestamp.getDescriptor().findFieldByName("seconds"))).isEqualTo(77L);
        DynamicMessage draft = unpack(mapped.change("P1#draft").getEntity().getPayload());
        assertThat(draft.hasField(draft.getDescriptorForType().findFieldByName("edited")))
                .as("a rule whose filter is false is skipped").isFalse();

        Lineage lineage = chunk.getLineage();
        assertThat(lineage.toBuilder().clearProducedAt().build()).isEqualTo(Lineage.newBuilder()
                .addDerivedFrom(revision(ref("page", "P1"), "r1")).setProducedBy(Action.ACTION_MAP)
                .setProducerKind(ProducerKind.PRODUCER_KIND_MAPPING).setProducerId("page-chunks")
                .setProducerVersion(transform.getFingerprint()).setDepth(1).build());
        assertThat(lineage.hasProducedAt()).isTrue();
        assertThat(chunk.getObservedAt()).isEqualTo(lineage.getProducedAt());
        assertThat(chunk.getSchemaFingerprint()).isEqualTo(transform.getSchemaFingerprint());
        assertThat(chunk.getRevisionId()).hasSize(64);
        assertThat(chunk.getFingerprint()).hasSize(64);
        assertThat(chunk.hasAccess()).as("the page's security was not read").isFalse();
        assertThat(intro.getRowVersion()).isPositive();

        Asset row = row(derived("page-chunks", "chunk", "P1#intro"));
        assertThat(row.getRevisionId()).isEqualTo(chunk.getRevisionId());
        assertThat(row.getFingerprint()).isEqualTo(chunk.getFingerprint());
        assertThat(row.getLineage()).isEqualTo(lineage);
        assertThat(row.getRunId()).startsWith("map-");
        assertThat(core.payloads.get(row.getAssetId())).contains(chunk);
        EntityRevision derived = revision(chunk.getRef(), chunk.getRevisionId());
        assertThat(lineage(derived, LineageDirection.LINEAGE_DIRECTION_UPSTREAM)).containsExactly(LineageEdge
                .newBuilder().setDerived(derived).setSource(revision(ref("page", "P1"), "r1")).setVia(lineage)
                .build());
        assertThat(lineage(revision(ref("page", "P1"), "r1"), LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM))
                .extracting(edge -> edge.getDerived().getRef().getNativeId())
                .containsExactlyInAnyOrder("P1#intro", "P1#draft");
    }

    @Test
    void mappingARevisionAgainGivesTheSameIdsAndRevisionsAndWritesNothing() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"), section("more", "More", "World"))));
        put("page-chunks", chunks());
        Mapped first = map(stored("page-chunks", "P1", "r1"));
        Asset before = row(derived("page-chunks", "chunk", "P1#intro"));

        Mapped again = map(stored("page-chunks", "P1", "r1"));

        assertThat(again.completed()).isEqualTo(completed(2, 0));
        assertThat(upserted(again.changes())).containsExactly("P1#intro", "P1#more");
        assertThat(deleted(again.changes())).isEmpty();
        for (String id : List.of("P1#intro", "P1#more")) {
            assertThat(again.change(id).getEntity().getRevisionId())
                    .isEqualTo(first.change(id).getEntity().getRevisionId());
            assertThat(again.change(id).getEntity().getFingerprint())
                    .isEqualTo(first.change(id).getEntity().getFingerprint());
            assertThat(again.change(id).getRowVersion()).as("a replay writes no row version").isZero();
        }
        Asset after = row(derived("page-chunks", "chunk", "P1#intro"));
        assertThat(after.getRowVersion()).isEqualTo(before.getRowVersion());
        assertThat(after.getRevisionId()).isEqualTo(before.getRevisionId());
    }

    @Test
    void aChunkTheNextRevisionNoLongerEmitsIsSupersededDownToNone() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"), section("draft", "Draft", "To do"))),
                page("P2", "r1", home(section("intro", "Intro", "Other"))));
        put("page-chunks", chunks());
        Mapped first = map(stored("page-chunks", "P1", "r1"));
        map(stored("page-chunks", "P2", "r1"));

        extract(page("P1", "r2", home(section("intro", "Intro", "Hello again"), section("more", "More", "New"))));
        Mapped second = map(stored("page-chunks", "P1", "r2"));

        assertThat(second.completed()).isEqualTo(completed(2, 1));
        assertThat(upserted(second.changes())).containsExactly("P1#intro", "P1#more");
        assertThat(deleted(second.changes())).containsExactly("P1#draft");
        assertThat(second.changes().getLast().getOperation()).as("the tombstones follow the outputs")
                .isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
        Change tombstone = second.change("P1#draft");
        assertThat(tombstone.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(tombstone.getEntity().getLineage().getDerivedFrom(0)).isEqualTo(revision(ref("page", "P1"), "r2"));
        assertThat(tombstone.getEntity().getLineage().getProducerId()).isEqualTo("page-chunks");
        assertThat(tombstone.getRowVersion()).isPositive();
        Asset draft = row(derived("page-chunks", "chunk", "P1#draft"));
        assertThat(draft.hasDeletedAt()).isTrue();
        assertThat(core.payloads.get(draft.getAssetId())).isEmpty();
        Asset intro = row(derived("page-chunks", "chunk", "P1#intro"));
        assertThat(intro.getRevisionId()).isNotEqualTo(first.change("P1#intro").getEntity().getRevisionId())
                .isEqualTo(second.change("P1#intro").getEntity().getRevisionId());
        assertThat(field(core.payloads.get(intro.getAssetId()).orElseThrow().getPayload(), "text"))
                .isEqualTo("Intro: Hello again");
        assertThat(row(derived("page-chunks", "chunk", "P2#intro")).hasDeletedAt())
                .as("the chunks of another page stay").isFalse();

        extract(page("P1", "r3", home()));
        Mapped third = map(stored("page-chunks", "P1", "r3"));

        assertThat(third.completed()).isEqualTo(completed(0, 2));
        assertThat(upserted(third.changes())).isEmpty();
        assertThat(deleted(third.changes())).containsExactlyInAnyOrder("P1#intro", "P1#more");
        assertThat(row(derived("page-chunks", "chunk", "P1#intro")).hasDeletedAt()).isTrue();
        assertThat(row(derived("page-chunks", "chunk", "P1#more")).hasDeletedAt()).isTrue();
        assertThat(row(derived("page-chunks", "chunk", "P2#intro")).hasDeletedAt()).isFalse();
    }

    @Test
    void aMappingWithoutFanOutGivesExactlyOneOutputAndTheAccessOfItsSource() {
        EntityAccess access = EntityAccess.newBuilder().setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)
                .build();
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))).toBuilder().setAccess(access).build());
        put("page-whole", whole());

        Mapped mapped = map(stored("page-whole", "P1", "r1"));

        assertThat(mapped.completed()).isEqualTo(completed(1, 0));
        Entity one = mapped.changes().getFirst().getEntity();
        assertThat(one.getRef()).isEqualTo(derived("page-whole", "whole", "P1"));
        assertThat(field(one.getPayload(), "page_title")).isEqualTo("Home");
        assertThat(field(one.getPayload(), "text")).isEqualTo("Welcome home");
        assertThat(one.getAccess()).isEqualTo(EntityAccess.newBuilder().addAllOf(access).build());
        assertThat(row(one.getRef()).getAccess()).isEqualTo(one.getAccess());
    }

    @Test
    void aChunkIsMappedAgainByATransformThatKnowsItsTypeFromTheFirst() {
        EntityAccess access = EntityAccess.newBuilder().setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)
                .build();
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))).toBuilder().setAccess(access).build());
        put("page-chunks", chunks());
        Transform second = put("chunk-titles", Mapping.newBuilder().setSourceType(CHUNK)
                .setOutputKind(EntityKind.newBuilder().setKind("title").setPayloadType(CHUNK))
                .setId("envelope.ref.native_id + '/title'")
                .addRules(MappingRule.newBuilder().setSelector("source.heading.upperAscii()")
                        .setTargetPath("heading")));
        Entity chunk = map(stored("page-chunks", "P1", "r1")).change("P1#intro").getEntity();

        Mapped mapped = map(MapEntityRequest.newBuilder().setTransformId("chunk-titles").setRecord(true)
                .setInput(TransformInput.newBuilder().setRevision(revision(chunk.getRef(), chunk.getRevisionId()))));

        assertThat(mapped.completed()).isEqualTo(completed(1, 0));
        Entity title = mapped.changes().getFirst().getEntity();
        assertThat(title.getRef()).isEqualTo(derived("chunk-titles", "title", "P1#intro/title"));
        assertThat(field(title.getPayload(), "heading")).isEqualTo("INTRO");
        assertThat(title.getLineage().getDepth()).isEqualTo(2);
        assertThat(title.getLineage().getDerivedFrom(0)).isEqualTo(revision(chunk.getRef(), chunk.getRevisionId()));
        assertThat(title.getLineage().getProducerVersion()).isEqualTo(second.getFingerprint());
        assertThat(title.getAccess()).as("the access of the depth-0 ancestor, not nested again")
                .isEqualTo(EntityAccess.newBuilder().addAllOf(access).build());
        assertThat(title.getSchemaFingerprint()).as("the set of the transform that holds the type")
                .isEqualTo(chunk.getSchemaFingerprint());
        assertThat(lineage(revision(ref("page", "P1"), "r1"), LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM))
                .extracting(edge -> edge.getDerived().getRef().getNativeId())
                .containsExactly("P1#intro", "P1#intro/title");

        extract(page("P1", "r2", home()).toBuilder().setAccess(access).build());
        Mapped emptied = map(stored("page-chunks", "P1", "r2"));

        assertThat(emptied.completed()).as("the title went with its chunk, and only the chunk is the mapping's")
                .isEqualTo(completed(0, 1));
        assertThat(deleted(emptied.changes())).containsExactly("P1#intro", "P1#intro/title");
        assertThat(row(title.getRef()).hasDeletedAt()).isTrue();
    }

    @Test
    void aDryRunAnswersTheOutputsAndStoresNothing() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        Transform transform = put("page-chunks", chunks());

        Mapped stored = map(stored("page-chunks", "P1", "r1").setRecord(false));

        assertThat(stored.completed()).isEqualTo(completed(1, 0));
        Entity chunk = stored.changes().getFirst().getEntity();
        assertThat(chunk.getRef()).isEqualTo(derived("page-chunks", "chunk", "P1#intro"));
        assertThat(field(chunk.getPayload(), "text")).isEqualTo("Intro: Hello");
        assertThat(chunk.getLineage().getProducerVersion()).isEqualTo(transform.getFingerprint());
        assertThat(stored.changes().getFirst().getRowVersion()).isZero();
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P1#intro")));

        Entity draft = page("P7", "", home(section("a", "A", "One"), section("b", "B", "Two")));
        Mapped inline = map(MapEntityRequest.newBuilder().setInline(chunks())
                .setInput(TransformInput.newBuilder().setEntity(draft)));

        assertThat(inline.completed()).isEqualTo(completed(2, 0));
        assertThat(upserted(inline.changes())).containsExactly("P7#a", "P7#b");
        Entity first = inline.changes().getFirst().getEntity();
        assertThat(first.getRef()).as("an inline mapping has no transform id")
                .isEqualTo(derived("", "chunk", "P7#a"));
        assertThat(first.getLineage().getProducerId()).isEmpty();
        assertThat(first.getLineage().getProducerVersion()).as("the fingerprint a put would assign")
                .isEqualTo(transform.getFingerprint());
        assertThat(first.getLineage().getDerivedFrom(0).getRevisionId())
                .as("an input without a revision takes its fingerprint").hasSize(64);
        refused(Status.Code.NOT_FOUND, () -> row(ref("page", "P7")));
    }

    @Test
    void recordingNeedsARecordedInputAndAStoredTransform() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        Entity inline = page("P1", "r1", home());

        assertThat(refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder().setRecord(true)
                .setTransformId("page-chunks").setInput(TransformInput.newBuilder().setEntity(inline))))
                .getStatus().getDescription()).contains("record needs a recorded input");
        refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder().setRecord(true)
                .setInline(chunks()).setInput(recorded("P1", "r1"))));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder()
                .setTransformId("page-chunks")));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder()
                .setInput(recorded("P1", "r1"))));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder().setTransformId("page-chunks")
                .setInput(TransformInput.newBuilder().setEntity(inline.toBuilder().clearPayload()))));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder().setTransformId("page-chunks")
                .setInput(TransformInput.newBuilder().setEntity(inline.toBuilder().clearRef()))));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(stored("page-chunks", "P1", "")));
        refused(Status.Code.INVALID_ARGUMENT, () -> map(stored("page-chunks", "", "r1")));
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P1#intro")));
    }

    @Test
    void anUnknownTransformEntityOrRevisionIsNotFoundAndAProjectionIsNoMapping() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        put("page-summary", TransformFixtures.summary());

        refused(Status.Code.NOT_FOUND, () -> map(stored("nothing", "P1", "r1")));
        refused(Status.Code.NOT_FOUND, () -> map(stored("page-chunks", "P9", "r1")));
        refused(Status.Code.NOT_FOUND, () -> map(stored("page-chunks", "P1", "r9")));
        refused(Status.Code.NOT_FOUND, () -> map(MapEntityRequest.newBuilder().setTransformId("page-chunks")
                .setRecord(true).setInput(TransformInput.newBuilder().setRevision(revision(ref("page", "P1")
                        .toBuilder().setConnectionId("conn-9").build(), "r1")))));
        assertThat(refused(Status.Code.INVALID_ARGUMENT, () -> map(stored("page-summary", "P1", "r1")))
                .getStatus().getDescription()).contains("holds a projection");
    }

    @Test
    void aMappingThatDoesNotCompileIsRefusedWhenItIsPutAndWhenItIsSentInline() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        record Bad(String what, Mapping.Builder mapping, Status.Code code, String message) {
        }
        List<Bad> bad = List.of(
                new Bad("a selector that reads no field", chunks().setRules(1, MappingRule.newBuilder()
                        .setSelector("item.headline").setTargetPath("heading")), Status.Code.INVALID_ARGUMENT,
                        "rule 2 selector does not compile"),
                new Bad("a filter that is no boolean", chunks().setRules(7, MappingRule.newBuilder()
                        .setFilter("item.heading").setSelector("source.edited").setTargetPath("edited")),
                        Status.Code.INVALID_ARGUMENT, "rule 8 filter must be a bool expression"),
                new Bad("a target path the output type lacks", chunks().setRules(1, MappingRule.newBuilder()
                        .setSelector("item.heading").setTargetPath("headline")), Status.Code.INVALID_ARGUMENT,
                        "fixtures.search.Chunk has no field headline"),
                new Bad("a path through a field that is no message", chunks().setRules(1, MappingRule.newBuilder()
                        .setSelector("item.heading").setTargetPath("heading.text")), Status.Code.INVALID_ARGUMENT,
                        "is not a singular message field"),
                new Bad("a selector with no target", chunks().setRules(1, MappingRule.newBuilder()
                        .setSelector("item.heading")), Status.Code.INVALID_ARGUMENT, "no target_path"),
                new Bad("a rule that does nothing", chunks().setRules(1, MappingRule.newBuilder()
                        .setFilter("true")), Status.Code.INVALID_ARGUMENT, "neither a selector nor text_rules"),
                new Bad("a text rule out of the grammar", chunks().setRules(0, MappingRule.newBuilder()
                        .addTextRules("page_title title")), Status.Code.INVALID_ARGUMENT, "rule 1"),
                new Bad("a text rule to a field the output lacks", chunks().setRules(0, MappingRule.newBuilder()
                        .addTextRules("headline = title")), Status.Code.INVALID_ARGUMENT, "has no field headline"),
                new Bad("an id that is no string", chunks().setId("size(source.sections)"),
                        Status.Code.INVALID_ARGUMENT, "id must be a string expression"),
                new Bad("an id that does not compile", chunks().setId("item.anchor +"),
                        Status.Code.INVALID_ARGUMENT, "id does not compile"),
                new Bad("a fan_out that is no list", chunks().setFanOut("source.title"),
                        Status.Code.INVALID_ARGUMENT, "fan_out must be a list expression"),
                new Bad("item without a fan_out", chunks().clearFanOut(), Status.Code.INVALID_ARGUMENT,
                        "id does not compile"),
                new Bad("a source type nobody holds", chunks().setSourceType("fixtures.wiki.Blog"),
                        Status.Code.FAILED_PRECONDITION, "fixtures.wiki.Blog"),
                new Bad("an output type nobody holds", chunks().clearTypes(), Status.Code.FAILED_PRECONDITION,
                        CHUNK));
        for (Bad one : bad) {
            assertThat(refused(one.code(), () -> put("bad", one.mapping())).getStatus().getDescription())
                    .as(one.what()).contains(one.message());
            assertThat(refused(one.code(), () -> map(MapEntityRequest.newBuilder().setInline(one.mapping())
                    .setInput(recorded("P1", "r1")))).getStatus().getDescription()).as(one.what())
                    .contains(one.message());
        }
        refused(Status.Code.NOT_FOUND, () -> core.catalog.getTransform(GetTransformRequest.newBuilder()
                .setTransformId("bad").build()));
    }

    @Test
    void anInputOfAnotherTypeThanTheMappingAcceptsIsRefused() {
        extract(Entity.newBuilder().setRef(ref("note", "N1")).setRevisionId("r1")
                .setObservedAt(TransformFixtures.READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(5).build())).build());
        put("page-chunks", chunks());

        assertThat(refused(Status.Code.INVALID_ARGUMENT, () -> map(MapEntityRequest.newBuilder().setRecord(true)
                .setTransformId("page-chunks").setInput(TransformInput.newBuilder()
                        .setRevision(revision(ref("note", "N1"), "r1"))))).getStatus().getDescription())
                .contains("carries a google.protobuf.Timestamp").contains(PAGE);
    }

    @Test
    void aMappingThatFailsOnOneOutputRecordsNoneOfThem() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"), section("more", "More", "No"))),
                page("P2", "r1", home(section("same", "A", "One"), section("same", "B", "Two"))),
                page("P3", "r1", home(section("", "A", "One"))));
        put("ratios", chunks().addRules(MappingRule.newBuilder().setSelector("10 / (size(item.text) - 2)")
                .setTargetPath("length")));
        put("mistyped", chunks().addRules(MappingRule.newBuilder().setSelector("item.heading")
                .setTargetPath("length")));
        put("anchors", chunks().setId("item.anchor"));
        put("page-chunks", chunks());

        StatusRuntimeException failed = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("ratios", "P1", "r1")));

        assertThat(failed.getStatus().getDescription()).contains("transform ratios failed on page P1")
                .contains("output 2").contains("rule 9 (length)");
        refused(Status.Code.NOT_FOUND, () -> row(derived("ratios", "chunk", "P1#intro")));
        assertThat(refused(Status.Code.FAILED_PRECONDITION, () -> map(stored("mistyped", "P1", "r1")))
                .getStatus().getDescription()).as("a value of another type than its target field")
                .contains("output 1").contains("rule 9 (length)");
        refused(Status.Code.NOT_FOUND, () -> row(derived("mistyped", "chunk", "P1#intro")));
        assertThat(refused(Status.Code.FAILED_PRECONDITION, () -> map(stored("page-chunks", "P2", "r1")))
                .getStatus().getDescription()).contains("native_id P2#same").contains("earlier output");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P2#same")));
        assertThat(refused(Status.Code.FAILED_PRECONDITION, () -> map(stored("anchors", "P3", "r1")))
                .getStatus().getDescription()).contains("id must give a string that is not empty");
        assertThat(refused(Status.Code.FAILED_PRECONDITION, () -> map(MapEntityRequest.newBuilder()
                .setInline(chunks().setId("item.anchor")).setInput(recorded("P3", "r1")))).getStatus()
                .getDescription()).contains("the inline definition failed on page P3");
    }

    @Test
    void anOutputIdThatALiveOutputOfAnotherInputHoldsIsALineageConflict() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))),
                page("P2", "r1", home(section("intro", "Intro", "Other"))));
        put("anchors", chunks().setId("item.anchor"));
        Entity first = map(stored("anchors", "P1", "r1")).change("intro").getEntity();

        StatusRuntimeException conflict = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("anchors", "P2", "r1")));

        assertThat(reason(conflict)).isEqualTo("LINEAGE_CONFLICT");
        assertThat(conflict.getStatus().getDescription()).contains("fake:conn-1:page:P1");
        Asset kept = row(first.getRef());
        assertThat(kept.getRevisionId()).isEqualTo(first.getRevisionId());
        assertThat(kept.getLineage().getDerivedFromList()).containsExactly(revision(ref("page", "P1"), "r1"));
        assertThat(lineage(revision(ref("page", "P1"), "r1"), LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM))
                .extracting(edge -> edge.getDerived().getRef()).containsExactly(first.getRef());
        assertThat(lineage(revision(ref("page", "P2"), "r1"), LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM))
                .isEmpty();
    }

    @Test
    void aRevisionThatMapsToAnotherPayloadThanItsRecordedOutputIsARevisionConflict() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        Entity recorded = map(stored("page-chunks", "P1", "r1")).change("P1#intro").getEntity();
        String pageId = row(ref("page", "P1")).getAssetId();
        core.payloads.put(pageId, core.payloads.get(pageId).orElseThrow().toBuilder().setPayload(
                page("P1", "r1", home(section("intro", "Intro", "Changed"))).getPayload()).build());

        StatusRuntimeException conflict = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("page-chunks", "P1", "r1")));

        assertThat(reason(conflict)).isEqualTo("REVISION_CONFLICT");
        assertThat(row(recorded.getRef()).getFingerprint()).isEqualTo(recorded.getFingerprint());
        assertThat(field(core.payloads.get(row(recorded.getRef()).getAssetId()).orElseThrow().getPayload(),
                "text")).isEqualTo("Intro: Hello");
    }

    @Test
    void aRevisionTheStoreDoesNotHoldIsReadThroughFetchOrIsUnavailable() {
        Entity first = page("P1", "r1", home(section("intro", "Intro", "Hello")));
        extract(first);
        put("page-chunks", chunks());
        core.payloads.remove(row(ref("page", "P1")).getAssetId());
        connector.fetched = first.toBuilder().setRef(first.getRef().toBuilder().clearConnectionId()).build();

        Mapped mapped = map(stored("page-chunks", "P1", "r1"));

        assertThat(mapped.completed()).isEqualTo(completed(1, 0));
        assertThat(connector.fetches).hasSize(1);
        assertThat(connector.fetches.getFirst().getRef()).isEqualTo(ref("page", "P1"));
        assertThat(connector.fetches.getFirst().getRevisionId()).as("the kind fetches no past revision").isEmpty();
        assertThat(mapped.changes().getFirst().getEntity().getLineage().getDerivedFrom(0))
                .isEqualTo(revision(ref("page", "P1"), "r1"));
        assertThat(core.payloads.get(row(ref("page", "P1")).getAssetId())).as("what Fetch answered is not kept")
                .isEmpty();

        connector.fetched = page("P1", "r2", home());
        StatusRuntimeException moved = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("page-chunks", "P1", "r1")));
        assertThat(reason(moved)).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(moved.getStatus().getDescription()).contains("now holds revision r2");
        connector.fetched = null;
        refused(Status.Code.NOT_FOUND, () -> map(stored("page-chunks", "P1", "r1")));

        extract(page("P1", "r2", home()));
        int fetches = connector.fetches.size();
        StatusRuntimeException past = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("page-chunks", "P1", "r1")));
        assertThat(reason(past)).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(past.getStatus().getDescription()).contains("cannot fetch a past revision");
        assertThat(connector.fetches).hasSize(fetches);
        assertThat(row(derived("page-chunks", "chunk", "P1#intro")).hasDeletedAt())
                .as("a refused map supersedes nothing").isFalse();
    }

    @Test
    void aRevisionKnownOnlyAsAPartialEnvelopeIsReadThroughFetch() {
        Entity full = page("P1", "r1", home(section("intro", "Intro", "Hello")));
        extract(full.toBuilder().setPartial(true).setPayload(page("P1", "r1", home()).getPayload()).build());
        put("page-chunks", chunks());
        assertThat(core.payloads.get(row(ref("page", "P1")).getAssetId()).orElseThrow().getPartial()).isTrue();
        connector.fetched = full;

        Mapped mapped = map(stored("page-chunks", "P1", "r1"));

        assertThat(connector.fetches).hasSize(1);
        assertThat(mapped.completed()).as("the sections come from the full envelope").isEqualTo(completed(1, 0));
        assertThat(upserted(mapped.changes())).containsExactly("P1#intro");
    }

    @Test
    void aChunkWhoseEnvelopeIsNotStoredCannotBeMapped() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        put("chunk-titles", Mapping.newBuilder().setSourceType(CHUNK)
                .setOutputKind(EntityKind.newBuilder().setKind("title").setPayloadType(CHUNK))
                .setId("envelope.ref.native_id").addRules(MappingRule.newBuilder().addTextRules("heading = heading")));
        Entity chunk = map(stored("page-chunks", "P1", "r1")).change("P1#intro").getEntity();
        core.payloads.remove(row(chunk.getRef()).getAssetId());

        StatusRuntimeException lost = refused(Status.Code.FAILED_PRECONDITION, () -> map(MapEntityRequest
                .newBuilder().setTransformId("chunk-titles").setRecord(true).setInput(TransformInput.newBuilder()
                        .setRevision(revision(chunk.getRef(), chunk.getRevisionId())))));

        assertThat(reason(lost)).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(connector.fetches).as("no connector holds a derived entity").isEmpty();
    }

    @Test
    void aStoredMappingThatNoLongerCompilesAgainstTheRegisteredTypesIsRefused() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        connector.renamed = true;
        core.catalog.registerConnector(RegisterConnectorRequest.newBuilder().setAllowBreaking(true)
                .setEndpoint(core.catalog.listConnectors().getConnectors(0).getEndpoint()).build());

        StatusRuntimeException stale = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("page-chunks", "P1", "r1")));

        assertThat(stale.getStatus().getDescription())
                .contains("transform page-chunks no longer compiles against the registered types")
                .contains("fan_out does not compile");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P1#intro")));
    }

    @Test
    void thePreHooksOfMapRunFirstAndAVetoRecordsNothing() throws Exception {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        hook("audit", hook -> hook.setOrder(1).addKinds("page"));
        hook("notes-only", hook -> hook.setOrder(2).addKinds("note"));

        Mapped mapped = map(stored("page-chunks", "P1", "r1"));

        assertThat(mapped.hooks()).containsExactly("audit " + HookResult.HOOK_RESULT_COMPLETED);
        assertThat(mapped.completed()).isEqualTo(completed(1, 0));
        InvokeRequest call = hooks.calls.getFirst();
        assertThat(call.getAction()).isEqualTo(Action.ACTION_MAP);
        assertThat(call.getPhase()).isEqualTo(HookPhase.HOOK_PHASE_PRE);
        assertThat(call.getConnectorId()).isEqualTo("fake");
        assertThat(call.getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(call.getActionRequest().unpack(MapEntityRequest.class))
                .isEqualTo(stored("page-chunks", "P1", "r1").build());
        assertThat(map(stored("page-chunks", "P1", "r1").setRecord(false)).hooks())
                .as("a dry run is the action too").containsExactly("audit " + HookResult.HOOK_RESULT_COMPLETED);

        extract(page("P2", "r1", home(section("intro", "Intro", "Hello"))));
        hook("veto", hook -> hook.setOrder(3));
        StatusRuntimeException vetoed = refused(Status.Code.FAILED_PRECONDITION,
                () -> map(stored("page-chunks", "P2", "r1")));

        assertThat(reason(vetoed)).isEqualTo("HOOK_VETOED");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P2#intro")));
    }

    @Test
    void aMapIsRefusedToAHookAndRunsNoPostHookOnItsOutputs() {
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"))));
        put("page-chunks", chunks());
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("after").setVersion("1").setAction(Action.ACTION_MAP).setPhase(HookPhase.HOOK_PHASE_POST)
                .setConnectorId("fake").setEndpoint(endpoint)
                .addEmits(EntityKind.newBuilder().setKind("echo").setPayloadType("google.protobuf.Duration")))
                .build());
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");
        EntityServiceGrpc.EntityServiceBlockingStub fromHook =
                core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain));

        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> map(fromHook, stored("page-chunks", "P1", "r1"))))).isEqualTo("HOOK_REENTRANT");
        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> map(fromHook, stored("page-chunks", "P1", "r1").setRecord(false)))))
                .isEqualTo("HOOK_REENTRANT");
        refused(Status.Code.NOT_FOUND, () -> row(derived("page-chunks", "chunk", "P1#intro")));

        Mapped mapped = map(stored("page-chunks", "P1", "r1"));

        assertThat(mapped.completed()).isEqualTo(completed(1, 0));
        assertThat(mapped.hooks()).isEmpty();
        assertThat(hooks.calls).as("a derived output runs no POST hook").isEmpty();
    }

    @Test
    void mapAndProjectAreListedForEveryKindWithTheHooksRegisteredOnThem() {
        hook("audit", hook -> hook.addKinds("page"));

        List<ActionDescriptor> page = core.stub.listActions(ListActionsRequest.newBuilder()
                .setKind(KindRef.newBuilder().setConnectorId("fake").setKind("page")).build()).getActionsList();
        List<ActionDescriptor> note = core.stub.listActions(ListActionsRequest.newBuilder()
                .setKind(KindRef.newBuilder().setConnectorId("fake").setKind("note")).build()).getActionsList();

        assertThat(page).extracting(ActionDescriptor::getAction).containsExactly(Action.ACTION_PROBE,
                Action.ACTION_EXTRACT, Action.ACTION_FETCH, Action.ACTION_RECONCILE, Action.ACTION_MAP,
                Action.ACTION_PROJECT);
        assertThat(page.get(4)).isEqualTo(ActionDescriptor.newBuilder().setAction(Action.ACTION_MAP)
                .setScope(ActionScope.ACTION_SCOPE_ENTITY)
                .setRpc("ai.pipestream.integration.v1.EntityService.MapEntity").setCore(true).setHookable(true)
                .addHookIds("audit").build());
        assertThat(page.get(5)).isEqualTo(ActionDescriptor.newBuilder().setAction(Action.ACTION_PROJECT)
                .setScope(ActionScope.ACTION_SCOPE_ENTITY)
                .setRpc("ai.pipestream.integration.v1.EntityService.ProjectEntity").setCore(true).setHookable(true)
                .build());
        assertThat(note).extracting(ActionDescriptor::getAction).containsExactly(Action.ACTION_PROBE,
                Action.ACTION_EXTRACT, Action.ACTION_RECONCILE, Action.ACTION_MAP, Action.ACTION_PROJECT);
        assertThat(note.get(3).getHookIdsList()).isEmpty();
    }

    @Test
    void theRecordedChunksAndTheirTombstonesAreDeliveredToTheBoundSink() {
        core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("b1").setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(7).build()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(9).build()))).build());
        extract(page("P1", "r1", home(section("intro", "Intro", "Hello"), section("draft", "Draft", "To do"))));
        put("page-chunks", chunks());
        Mapped mapped = map(stored("page-chunks", "P1", "r1"));
        map(stored("page-chunks", "P1", "r1").setRecord(false));

        core.service.deliveries().deliverDue();

        List<DeliverRequest> chunks = sink.received.stream().filter(request -> request.getChange().getEntity()
                .getRef().getKind().equals("chunk")).toList();
        assertThat(chunks).extracting(request -> request.getChange().getEntity().getRef().getNativeId())
                .containsExactlyInAnyOrder("P1#intro", "P1#draft");
        DeliverRequest intro = chunks.stream().filter(request -> request.getChange().getEntity().getRef()
                .getNativeId().equals("P1#intro")).findFirst().orElseThrow();
        assertThat(intro.getChange().getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(intro.getChange().getEntity().getPayload())
                .isEqualTo(mapped.change("P1#intro").getEntity().getPayload());
        assertThat(intro.getChange().getEntity().getLineage())
                .isEqualTo(mapped.change("P1#intro").getEntity().getLineage());

        extract(page("P1", "r2", home(section("intro", "Intro", "Hello"))));
        map(stored("page-chunks", "P1", "r2"));
        sink.received.clear();
        core.service.deliveries().deliverDue();

        assertThat(sink.received.stream().filter(request -> request.getChange().getEntity().getRef().getKind()
                .equals("chunk")).map(request -> request.getChange().getOperation() + " "
                        + request.getChange().getEntity().getRef().getNativeId()))
                .containsExactlyInAnyOrder(ChangeOperation.CHANGE_OPERATION_UPSERT + " P1#intro",
                        ChangeOperation.CHANGE_OPERATION_DELETE + " P1#draft");
    }

    /** A connector whose pages can be fetched at a past revision. */
    static class WithRevisionFetch extends TransformTestBase {

        @Override
        boolean revisionFetch() {
            return true;
        }

        @Test
        void aPastRevisionIsFetchedAndItsChunksGoToTheHistoryOnly() {
            Entity first = page("P1", "r1", wikiPage("Home", "Welcome home", 2,
                    section("intro", "Intro", "Hello"), section("old", "Old", "Gone")));
            extract(first);
            put("page-chunks", chunks());
            MapEntityRequest.Builder past = stored("page-chunks", "P1", "r1");
            map(core.stub, past);
            extract(page("P1", "r2", wikiPage("Home", "Welcome home", 2, section("intro", "Intro", "Hello"))));
            Mapped current = map(core.stub, stored("page-chunks", "P1", "r2"));
            connector.fetched = first;

            Mapped again = map(core.stub, past);

            assertThat(connector.fetches).hasSize(1);
            assertThat(connector.fetches.getFirst().getRevisionId()).isEqualTo("r1");
            assertThat(again.completed()).isEqualTo(TransformCompleted.newBuilder().setInputs(1).setOutputs(2)
                    .build());
            assertThat(upserted(again.changes())).containsExactly("P1#intro", "P1#old");
            assertThat(deleted(again.changes())).isEmpty();
            assertThat(again.changes()).allSatisfy(change -> assertThat(change.getRowVersion()).isZero());
            assertThat(row(derived("page-chunks", "chunk", "P1#intro")).getRevisionId())
                    .as("the chunk of the current revision stays").isEqualTo(current.change("P1#intro")
                            .getEntity().getRevisionId());
            assertThat(row(derived("page-chunks", "chunk", "P1#old")).hasDeletedAt())
                    .as("the chunk the current revision superseded stays deleted").isTrue();
        }
    }
}
