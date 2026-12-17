package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.okf.test.v1.TestPage;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OkfRuleFilesTest {

    private static final String MAPPING = """
            connector_id: "%s"
            kinds {
              kind: "page"
              payload_type: "ai.pipestream.okf.test.v1.TestPage"
              rules { target: "path" selector: "payload.title" }
            }
            """;

    @TempDir
    Path plugins;

    @Test
    void loadsEachMappingWithTheDescriptorSetBesideIt() throws Exception {
        write("beta", "beta");
        write("alpha", "alpha");
        Files.writeString(plugins.resolve("notes.txt"), "not a mapping", StandardCharsets.UTF_8);

        assertThat(OkfRuleFiles.load(plugins)).extracting(OkfRules::connectorId).containsExactly("alpha", "beta");
    }

    @Test
    void refusesAMappingForAnotherConnectorOrWithoutDescriptors() throws Exception {
        write("alpha", "beta");
        assertThatThrownBy(() -> OkfRuleFiles.load(plugins)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("maps connector beta, not alpha");

        Files.writeString(plugins.resolve("alpha.okf.txtpb"), MAPPING.formatted("alpha"), StandardCharsets.UTF_8);
        Files.delete(plugins.resolve("alpha.okf.binpb"));
        assertThatThrownBy(() -> OkfRuleFiles.load(plugins)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("alpha.okf.binpb");

        Files.write(plugins.resolve("alpha.okf.binpb"), new byte[] {1, 2, 3});
        assertThatThrownBy(() -> OkfRuleFiles.load(plugins)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("not a FileDescriptorSet");

        Files.writeString(plugins.resolve("alpha.okf.txtpb"), "connector_id: ", StandardCharsets.UTF_8);
        assertThatThrownBy(() -> OkfRuleFiles.load(plugins)).isInstanceOf(OkfRuleException.class)
                .hasMessageContaining("does not parse as an OkfMapping");
    }

    @Test
    void writesThePluginFilesOfAMappingFromARootFile(@TempDir Path source) throws Exception {
        Path mapping = source.resolve("alpha.okf.txtpb");
        Files.writeString(mapping, MAPPING.formatted("alpha"), StandardCharsets.UTF_8);

        OkfRules rules = OkfPluginWriter.write(mapping, TestPage.getDescriptor().getFile(), plugins);

        assertThat(rules.connectorId()).isEqualTo("alpha");
        assertThat(OkfRuleFiles.load(plugins)).extracting(OkfRules::connectorId).containsExactly("alpha");
        assertThat(FileDescriptorSet.parseFrom(Files.readAllBytes(plugins.resolve("alpha.okf.binpb"))).getFileList())
                .extracting(file -> file.getName()).containsExactly("google/protobuf/timestamp.proto",
                        TestPage.getDescriptor().getFile().getName());
        Files.writeString(mapping, MAPPING.formatted("alpha").replace("TestPage", "Nope"), StandardCharsets.UTF_8);
        assertThatThrownBy(() -> OkfPluginWriter.write(mapping, TestPage.getDescriptor().getFile(), plugins))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("ai.pipestream.okf.test.v1.Nope");
    }

    private void write(String file, String connector) throws Exception {
        Files.writeString(plugins.resolve(file + OkfRuleFiles.MAPPING_SUFFIX), MAPPING.formatted(connector),
                StandardCharsets.UTF_8);
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        add(TestPage.getDescriptor().getFile(), set);
        Files.write(plugins.resolve(file + OkfRuleFiles.DESCRIPTORS_SUFFIX), set.build().toByteArray());
    }

    private static void add(FileDescriptor file, FileDescriptorSet.Builder set) {
        file.getDependencies().forEach(dependency -> add(dependency, set));
        set.addFile(file.toProto());
    }
}
