package ai.pipestream.integration.sinks;

import ai.pipestream.okf.OkfRuleFiles;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.okf.OkfTypes;
import ai.pipestream.okf.v1.OkfMapping;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.TextFormat;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * OKF rules for the fake connector the sink tests deliver. A page's path comes from its id, a space's from its
 * key, a doc's from its title and a raw entity's is its id as it stands; other kinds stay out.
 */
final class OkfTestRules {

    /** The fake connector's mapping, in text format. */
    static final String FAKE = """
            connector_id: "fake"
            actor: "process:okf-sink-test"
            bundle { title: "Fake crawl" description: "Pages of the fake connector." software: "okf-sink-test" }
            kinds {
              kind: "page"
              payload_type: "google.protobuf.Timestamp"
              rules { target: "path" selector: "'pages/' + okf.segment(entity.ref.native_id) + '.md'" }
              rules { target: "kind" selector: "entity.ref.kind" }
              rules { target: "concept.type" selector: "'page'" }
              rules { target: "concept.title" selector: "'Page ' + entity.ref.native_id" }
              rules { target: "concept.description" selector: "'Seen at ' + okf.iso(payload)" }
              rules { target: "target_uri" selector: "'https://example.invalid/' + entity.ref.native_id" }
              rules { target: "media_type" selector: "'text/html'" }
            }
            kinds {
              kind: "file"
              payload_type: "google.protobuf.Timestamp"
              reads_content: true
              rules { target: "path" selector: "'files/' + okf.segment(entity.ref.native_id) + '.md'" }
              rules { target: "kind" selector: "entity.ref.kind" }
              rules { target: "concept.type" selector: "'file'" }
              rules { target: "concept.title" selector: "'File ' + entity.ref.native_id" }
              rules { target: "target_uri" selector: "'https://example.invalid/' + entity.ref.native_id" }
              rules { target: "media_type" selector: "'text/plain'" }
              rules { filter: "content.size_bytes > 0" target: "resource_content" selector: "content" }
              rules { target: "concept.description" selector: "content.sha256" }
            }
            kinds {
              kind: "space"
              payload_type: "google.protobuf.Timestamp"
              rules { target: "path" selector: "'spaces/' + okf.segment(entity.ref.native_id) + '.md'" }
              rules { target: "kind" selector: "entity.ref.kind" }
              rules { target: "concept.type" selector: "'space'" }
              rules { target: "target_uri" selector: "'https://example.invalid/' + entity.ref.native_id" }
              rules { target: "media_type" selector: "'text/plain'" }
              rules { target: "resource_body" selector: "bytes('space ' + entity.ref.native_id)" }
            }
            kinds {
              kind: "doc"
              payload_type: "google.protobuf.Timestamp"
              rules { target: "path" selector: "'docs-' + entity.title + '/doc.md'" }
              rules { target: "kind" selector: "entity.ref.kind" }
              rules { target: "concept.type" selector: "'doc'" }
              rules { target: "concept.title" selector: "'Doc ' + entity.ref.native_id" }
              rules { target: "target_uri" selector: "'https://example.invalid/' + entity.ref.native_id" }
              rules { target: "media_type" selector: "'text/plain'" }
            }
            kinds {
              kind: "raw"
              payload_type: "google.protobuf.Timestamp"
              rules { target: "path" selector: "entity.ref.native_id" }
              rules { target: "concept.type" selector: "'raw'" }
              rules { target: "target_uri" selector: "'https://example.invalid/raw'" }
            }
            kinds {
              kind: "untyped"
              payload_type: "google.protobuf.Timestamp"
              rules { target: "path" selector: "'untyped/' + entity.ref.native_id + '.md'" }
              rules { target: "target_uri" selector: "'https://example.invalid/' + entity.ref.native_id" }
            }
            """;

    private OkfTestRules() {
    }

    /** The fake connector's rules, compiled. */
    static OkfRules fake() throws TextFormat.ParseException {
        OkfMapping.Builder mapping = OkfMapping.newBuilder();
        TextFormat.merge(FAKE, mapping);
        return OkfRules.compile(mapping.build(), OkfTypes.of(FileDescriptorSet.getDefaultInstance()));
    }

    /** Writes the fake connector's rule files into a plugin directory. */
    static void write(Path directory) throws IOException {
        Files.writeString(directory.resolve("fake" + OkfRuleFiles.MAPPING_SUFFIX), FAKE, StandardCharsets.UTF_8);
        Files.write(directory.resolve("fake" + OkfRuleFiles.DESCRIPTORS_SUFFIX),
                FileDescriptorSet.newBuilder().addFile(Timestamp.getDescriptor().getFile().toProto()).build()
                        .toByteArray());
    }
}
