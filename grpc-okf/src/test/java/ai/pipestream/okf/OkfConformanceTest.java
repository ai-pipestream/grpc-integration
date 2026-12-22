package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class OkfConformanceTest {

    @Test
    void aConceptNeedsFrontmatterWithAType() {
        assertThat(OkfConformance.check("pages/200.md", "no frontmatter\n")).singleElement().asString()
                .contains("missing YAML frontmatter");
        assertThat(OkfConformance.check("pages/200.md", "---\ntype: \"\"\n---\n\nbody\n")).singleElement().asString()
                .contains("type is required");
        assertThat(OkfConformance.check("pages/200.md", "---\n{not: [valid\n---\n")).singleElement().asString()
                .contains("unparseable YAML");
        assertThat(OkfConformance.check("pages/200.md", "---\r\ntype: Page\r\n---\r\n\r\nbody\n")).isEmpty();
    }

    @Test
    void anIndexNeedsAHeadingAndOnlyTheRootHasFrontmatter() {
        assertThat(OkfConformance.check("pages/index.md", "---\nokf_version: \"0.2\"\n---\n# Pages\n"))
                .singleElement().asString().contains("nested index.md must not carry frontmatter");
        assertThat(OkfConformance.check("index.md", "---\nokf_version: \"0.1\"\n---\n# Crawl\n"))
                .singleElement().asString().contains("okf_version should be \"0.2\"");
        assertThat(OkfConformance.check("index.md", "---\nokf_version: \"0.2\"\n---\nplain text\n"))
                .singleElement().asString().contains("at least one markdown heading");
        assertThat(OkfConformance.check("index.md", "---\nokf_version: \"0.2\"\n---\n# Crawl\n")).isEmpty();
    }

    @Test
    void aLogNeedsDateHeadings() {
        assertThat(OkfConformance.check("log.md", "# Log\nwithout a date heading\n")).singleElement().asString()
                .contains("log.md should contain ISO date headings");
        assertThat(OkfConformance.check("log.md", "# Log\n\n## 2026-08-23\n* ran\n")).isEmpty();
    }

    @Test
    void anotherFileIsConformant() {
        assertThat(OkfConformance.check("collection.html", "<html>")).isEmpty();
    }
}
