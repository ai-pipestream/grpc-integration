package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.test.v1.TestLabel;
import ai.pipestream.okf.test.v1.TestPage;
import ai.pipestream.okf.test.v1.TestState;
import ai.pipestream.okf.v1.OkfAttribute;
import ai.pipestream.okf.v1.OkfContent;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.okf.v1.OkfFact;
import ai.pipestream.okf.v1.OkfMapping;
import ai.pipestream.okf.v1.OkfStatus;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.TextFormat;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class OkfRulesTest {

    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();
    private static final Timestamp UPDATED = Timestamp.newBuilder().setSeconds(1_600_000_000L).setNanos(5_000_000)
            .build();

    private static final String MAPPING = """
            connector_id: "test"
            actor: "test-connector"
            bundle { title: "Test" }
            kinds {
              kind: "page"
              payload_type: "ai.pipestream.okf.test.v1.TestPage"
              rules { target: "path" selector: "'pages/' + okf.segment(payload.title) + '.md'" }
              rules { target: "kind" selector: "entity.ref.kind" }
              rules { target: "concept.type" selector: "okf.titleCase(entity.ref.kind)" }
              rules { filter: "payload.title.trim() != ''" target: "concept.title" selector: "payload.title" }
              rules {
                filter: "entry.concept.title != ''"
                target: "target_uri"
                selector: "'https://example.invalid/' + payload.id"
              }
              rules {
                target: "concept.status"
                selector: "payload.state == ai.pipestream.okf.test.v1.TestState.TEST_STATE_ARCHIVED ? OkfStatus.OKF_STATUS_DEPRECATED : OkfStatus.OKF_STATUS_STABLE"
              }
              rules { target: "concept.tags" selector: "payload.labels.map(l, l.name)" }
              rules {
                target: "concept.body.facts"
                selector: "payload.labels.map(l, OkfFact{label: l.name, value: l.owner})"
              }
              rules { filter: "size(payload.body) > 0" target: "resource_body" selector: "payload.body" }
              rules { target: "media_type" selector: "'text/markdown'" }
              rules {
                filter: "has(payload.updated)"
                target: "concept.sources"
                selector: "[OkfSource{id: payload.id, last_modified: payload.updated}]"
              }
              rules {
                target: "concept.attributes"
                selector: "cel.bind(digest, okf.sha256Hex(payload.body), [OkfAttribute{key: 'state', value: okf.enumName(payload, 'state')}, OkfAttribute{key: 'sha256', value: digest}, OkfAttribute{key: 'score', value: okf.double(payload.score)}])"
              }
              rules { filter: "has(payload.updated)" target: "concept.description" selector: "okf.iso(payload.updated)" }
            }
            fallback_kinds: "attachment"
            fallback { target: "path" selector: "'other/' + okf.segment(entity.ref.native_id) + '.md'" }
            fallback { target: "concept.title" selector: "entity.title" }
            fallback { target: "kind" selector: "entity.ref.kind" }
            common { target: "concept.generated.by" selector: "actor" }
            common { target: "concept.generated.at" selector: "has(entity.modified_at) ? entity.modified_at : now" }
            """;

    @Test
    void mapsAPayloadThroughTheKindRules() throws Exception {
        TestPage page = TestPage.newBuilder().setId("42").setTitle("Hello world").setState(TestState.TEST_STATE_ARCHIVED)
                .setBody(ByteString.copyFrom("body", StandardCharsets.UTF_8)).setUpdated(UPDATED)
                .addLabels(TestLabel.newBuilder().setName("a").setOwner("ann"))
                .addLabels(TestLabel.newBuilder().setName("b").setOwner("bob")).setScore(2.5).build();

        OkfEntry entry = rules().entry(entity("page", "42", Any.pack(page)), NOW).orElseThrow();

        assertThat(entry.getPath()).isEqualTo("pages/Hello_world.md");
        assertThat(entry.getKind()).isEqualTo("page");
        assertThat(entry.getTargetUri()).isEqualTo("https://example.invalid/42");
        assertThat(entry.getMediaType()).isEqualTo("text/markdown");
        assertThat(entry.getResourceBody().toStringUtf8()).isEqualTo("body");
        assertThat(entry.getConcept().getType()).isEqualTo("Page");
        assertThat(entry.getConcept().getTitle()).isEqualTo("Hello world");
        assertThat(entry.getConcept().getStatus()).isEqualTo(OkfStatus.OKF_STATUS_DEPRECATED);
        assertThat(entry.getConcept().getTagsList()).containsExactly("a", "b");
        assertThat(entry.getConcept().getBody().getFactsList()).containsExactly(
                OkfFact.newBuilder().setLabel("a").setValue("ann").build(),
                OkfFact.newBuilder().setLabel("b").setValue("bob").build());
        assertThat(entry.getConcept().getSourcesList()).singleElement().satisfies(source -> {
            assertThat(source.getId()).isEqualTo("42");
            assertThat(source.getLastModified()).isEqualTo(UPDATED);
        });
        assertThat(attributes(entry)).containsExactly(Map.entry("state", "TEST_STATE_ARCHIVED"),
                Map.entry("sha256", "230d8358dc8e8890b4c58deeb62912ee2f20357ae92a5cc861b98e68fe31acb5"),
                Map.entry("score", "2.5"));
        assertThat(entry.getConcept().getDescription()).isEqualTo(OkfYaml.iso(java.time.Instant.ofEpochSecond(
                UPDATED.getSeconds(), UPDATED.getNanos())));
        assertThat(entry.getConcept().getGenerated().getBy()).isEqualTo("test-connector");
        assertThat(entry.getConcept().getGenerated().getAt()).isEqualTo(NOW);
    }

    @Test
    void skipsFilteredRulesOnAnEmptyPayload() throws Exception {
        OkfEntry entry = rules().entry(entity("page", "7", Any.pack(TestPage.getDefaultInstance())), NOW)
                .orElseThrow();

        assertThat(entry.hasResourceBody()).isFalse();
        assertThat(entry.getTargetUri()).isEmpty();
        assertThat(entry.getConcept().getSourcesList()).isEmpty();
        assertThat(entry.getConcept().getStatus()).isEqualTo(OkfStatus.OKF_STATUS_STABLE);
        assertThat(attributes(entry)).containsEntry("state", "TEST_STATE_UNSPECIFIED")
                .containsEntry("sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    }

    @Test
    void mapsFallbackKindsWithoutAPayload() throws Exception {
        Timestamp modified = Timestamp.newBuilder().setSeconds(1_650_000_000L).build();
        Entity entity = entity("attachment", "file 1", Any.getDefaultInstance()).toBuilder().setTitle("File one")
                .setModifiedAt(modified).build();

        OkfEntry entry = rules().entry(entity, NOW).orElseThrow();

        assertThat(entry.getPath()).isEqualTo("other/file_1.md");
        assertThat(entry.getConcept().getTitle()).isEqualTo("File one");
        assertThat(entry.getConcept().getGenerated().getAt()).isEqualTo(modified);
    }

    @Test
    void writesNoEntryForAnUnlistedKind() throws Exception {
        assertThat(rules().entry(entity("space", "s", Any.getDefaultInstance()), NOW)).isEqualTo(Optional.empty());
        assertThat(rules().kinds()).containsExactlyInAnyOrder("page", "attachment");
        assertThat(rules().connectorId()).isEqualTo("test");
    }

    @Test
    void bindsContentForKindsThatReadIt() throws Exception {
        OkfMapping mapping = mapping("""
                connector_id: "test"
                kinds {
                  kind: "page"
                  payload_type: "ai.pipestream.okf.test.v1.TestPage"
                  reads_content: true
                  rules { target: "path" selector: "'p.md'" }
                  rules { filter: "content.size_bytes > 0" target: "resource_content" selector: "content" }
                  rules { target: "concept.description" selector: "content.sha256" }
                }
                fallback_kinds: "attachment"
                fallback { target: "path" selector: "'a.md'" }
                """);
        OkfRules rules = OkfRules.compile(mapping, types());
        Entity page = entity("page", "1", Any.pack(TestPage.getDefaultInstance()));
        OkfContent content = OkfContent.newBuilder().setSizeBytes(5_000_000_000L).setSha256("abc").build();

        OkfEntry read = rules.entry(page, content, NOW).orElseThrow();
        OkfEntry unread = rules.entry(page, NOW).orElseThrow();

        assertThat(rules.readsContent("page")).isTrue();
        assertThat(rules.readsContent("attachment")).isFalse();
        assertThat(rules.readsContent("space")).isFalse();
        assertThat(read.getResourceContent()).isEqualTo(content);
        assertThat(read.getConcept().getDescription()).isEqualTo("abc");
        assertThat(unread.hasResourceContent()).isFalse();
        assertThat(unread.getConcept().getDescription()).isEmpty();
    }

    @Test
    void refusesAResourceContentThatIsNotTheEntitys() throws Exception {
        OkfRules rules = OkfRules.compile(mapping("""
                connector_id: "test"
                kinds {
                  kind: "page"
                  payload_type: "ai.pipestream.okf.test.v1.TestPage"
                  reads_content: true
                  rules { target: "path" selector: "'p.md'" }
                  rules { target: "resource_content.size_bytes" selector: "content.size_bytes + 1" }
                }
                """), types());

        assertThatThrownBy(() -> rules.entry(entity("page", "1", Any.pack(TestPage.getDefaultInstance())),
                OkfContent.newBuilder().setSizeBytes(3).build(), NOW)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("resource_content");
    }

    @Test
    void refusesAPayloadOfAnotherType() {
        Entity entity = entity("page", "1", Any.pack(TestLabel.getDefaultInstance()));

        assertThatThrownBy(() -> rules().entry(entity, NOW)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("ai.pipestream.okf.test.v1.TestLabel");
    }

    @Test
    void reportsARuleThatFailsAtRunTime() throws Exception {
        OkfMapping mapping = mapping("""
                connector_id: "test"
                kinds {
                  kind: "page"
                  payload_type: "ai.pipestream.okf.test.v1.TestPage"
                  rules { target: "path" selector: "payload.labels[3].name" }
                }
                """);
        OkfRules rules = OkfRules.compile(mapping, types());

        assertThatThrownBy(() -> rules.entry(entity("page", "9", Any.pack(TestPage.getDefaultInstance())), NOW))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("page 9");
    }

    @Test
    void refusesBadMappings() {
        assertThatThrownBy(() -> compile("kinds { kind: \"page\" payload_type: \"x.Y\" }"))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("no connector");
        assertThatThrownBy(() -> compile("connector_id: \"c\" kinds { kind: \"page\" payload_type: \"x.Y\" }"))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("x.Y");
        assertThatThrownBy(() -> compile("""
                connector_id: "c"
                kinds {
                  kind: "page"
                  payload_type: "ai.pipestream.okf.test.v1.TestPage"
                  rules { target: "path" selector: "payload.nope" }
                }
                """)).isInstanceOf(OkfRuleException.class).hasMessageContaining("does not compile");
        assertThatThrownBy(() -> compile("""
                connector_id: "c"
                kinds { kind: "page" payload_type: "ai.pipestream.okf.test.v1.TestPage" rules { target: "path" } }
                """)).isInstanceOf(OkfRuleException.class).hasMessageContaining("needs a target and a selector");
        assertThatThrownBy(() -> compile("""
                connector_id: "c"
                kinds { kind: "page" payload_type: "ai.pipestream.okf.test.v1.TestPage" }
                fallback_kinds: "page"
                """)).isInstanceOf(OkfRuleException.class).hasMessageContaining("twice");
    }

    @Test
    void refusesADescriptorSetMissingAnImport() {
        FileDescriptorSet set = FileDescriptorSet.newBuilder()
                .addFile(TestPage.getDescriptor().getFile().toProto().toBuilder().clearDependency()
                        .addDependency("missing.proto"))
                .build();

        assertThatThrownBy(() -> OkfTypes.of(set)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("missing.proto");
    }

    private static OkfRules rules() throws Exception {
        return OkfRules.compile(mapping(MAPPING), types());
    }

    private static OkfRules compile(String text) throws Exception {
        return OkfRules.compile(mapping(text), types());
    }

    private static OkfMapping mapping(String text) throws TextFormat.ParseException {
        OkfMapping.Builder mapping = OkfMapping.newBuilder();
        TextFormat.merge(text, mapping);
        return mapping.build();
    }

    static OkfTypes types() {
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        add(TestPage.getDescriptor().getFile(), set);
        return OkfTypes.of(set.build());
    }

    private static void add(FileDescriptor file, FileDescriptorSet.Builder set) {
        file.getDependencies().forEach(dependency -> add(dependency, set));
        set.addFile(file.toProto());
    }

    private static Entity entity(String kind, String nativeId, Any payload) {
        return Entity.newBuilder()
                .setRef(EntityRef.newBuilder().setConnectorId("test").setConnectionId("conn").setKind(kind)
                        .setNativeId(nativeId))
                .setPayload(payload).build();
    }

    private static Map<String, String> attributes(OkfEntry entry) {
        Map<String, String> out = new LinkedHashMap<>();
        for (OkfAttribute attribute : entry.getConcept().getAttributesList()) {
            out.put(attribute.getKey(), attribute.getValue());
        }
        return out;
    }
}
