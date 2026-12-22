package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OkfPathsTest {

    @Test
    void segmentKeepsSafeCharsAndReplacesTheRest() {
        assertThat(OkfPaths.segment("Page-200_v1.md")).isEqualTo("Page-200_v1.md");
        assertThat(OkfPaths.segment("a/b c")).isEqualTo("a_b_c");
        assertThat(OkfPaths.segment(null)).isEqualTo("_");
        assertThat(OkfPaths.segment("")).isEqualTo("_");
        assertThat(OkfPaths.segment("   ")).isEqualTo("_");
    }

    @Test
    void joinSkipsBlanksAndStripsSlashes() {
        assertThat(OkfPaths.join("pages", "200.md")).isEqualTo("pages/200.md");
        assertThat(OkfPaths.join("/pages/", null, "", "200.md")).isEqualTo("pages/200.md");
        assertThat(OkfPaths.join("a\\b", "c")).isEqualTo("a/b/c");
    }

    @Test
    void conceptIdAndHref() {
        assertThat(OkfPaths.conceptId("pages/200.md")).isEqualTo("pages/200");
        assertThat(OkfPaths.conceptId("pages/200.MD")).isEqualTo("pages/200");
        assertThat(OkfPaths.href("pages/200.md")).isEqualTo("/pages/200.md");
        assertThat(OkfPaths.href("/pages/200.md")).isEqualTo("/pages/200.md");
    }

    @Test
    void aConceptFileMayBeAtAnyDepth() {
        for (String path : List.of("a.md", "pages/200.md", "items/drive-1/file-1.md", "pages/a..b.md", "index/x.md",
                "pages/INDEX.md", "references/skills/other.md", "pages/.hidden.md", "pages/collection.html/a.md")) {
            assertThatCode(() -> OkfPaths.requireConcept(path)).as(path).doesNotThrowAnyException();
        }
    }

    @Test
    void refusesPathsNoConceptFileCanHave() {
        Map<String, String> refused = new LinkedHashMap<>();
        refused.put("", "has the segment \"\"");
        refused.put("/pages/200.md", "has the segment \"\"");
        refused.put("pages//200.md", "has the segment \"\"");
        refused.put("pages/ /200.md", "has the segment \" \"");
        refused.put("pages/", "has the segment \"\"");
        refused.put("./200.md", "has the segment \".\"");
        refused.put("pages/../200.md", "has the segment \"..\"");
        refused.put("pages/..", "has the segment \"..\"");
        refused.put("pages\\200.md", "a backslash or a control character");
        refused.put("pages/2\n00.md", "a backslash or a control character");
        refused.put("pages/200", "does not name a .md file");
        refused.put("pages/.md", "does not name a .md file");
        refused.put("spaces/index.md", "has the file name index.md, which OKF reserves in every directory");
        refused.put("index.md", "has the file name index.md");
        refused.put("spaces/log.md", "has the file name log.md");
        refused.put("pages/200.md/1.md", "a directory named like a file");
        refused.put("collection.html/1.md", "a directory named like a file");
        refused.put(OkfSkills.COMPUTATION_PATH, "is one the bundle writes itself");
        refused.put(OkfSkills.EXECUTOR_PATH, "is one the bundle writes itself");
        refused.put(OkfSkills.ATTESTER_PATH, "is one the bundle writes itself");

        refused.forEach((path, reason) -> assertThatThrownBy(() -> OkfPaths.requireConcept(path)).as(path)
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(reason));
    }

    @Test
    void directoryIsTheFirstSegment() {
        assertThat(OkfPaths.directory("items/drive-1/file-1.md")).isEqualTo("items");
        assertThat(OkfPaths.directory("top.md")).isEmpty();
    }

    @Test
    void reservedNames() {
        assertThat(OkfPaths.reserved("index.md")).isTrue();
        assertThat(OkfPaths.reserved("log.md")).isTrue();
        assertThat(OkfPaths.reserved("page.md")).isFalse();
        assertThat(OkfPaths.reserved("pages/index.md")).isFalse();
        assertThat(OkfPaths.reserved("INDEX.md")).isFalse();
    }
}
