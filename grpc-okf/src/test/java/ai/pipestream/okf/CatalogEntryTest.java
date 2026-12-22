package ai.pipestream.okf;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogEntryTest {

    @Test
    void takesItsTitleFromTheConceptAndRejectsBlankTargetUri() {
        CatalogEntry entry = new CatalogEntry(
                "pages/200.md",
                OkfConcept.of("Page").title("Doc").build(),
                "https://wiki.example/pages/200",
                "text/plain",
                MeasuredContent.of(new byte[] {1, 2, 3}),
                "page");
        assertThat(entry.resourceBody().size()).isEqualTo(3);
        assertThat(entry.title()).isEqualTo("Doc");
        assertThatThrownBy(() -> new CatalogEntry(
                "pages/200.md",
                OkfConcept.of("Page").build(),
                "  ",
                "text/plain",
                MeasuredContent.EMPTY,
                "page"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("targetUri");
    }

    @Test
    void anEntryBuiltFromBytesIsCaptured() {
        CatalogEntry entry = new CatalogEntry("pages/200.md", OkfConcept.of("Page").build(),
                "https://wiki.example/pages/200", "text/html", MeasuredContent.of(new byte[] {1}), "page");

        assertThat(entry.capture()).isEqualTo(CatalogEntry.Capture.CAPTURED);
        assertThat(entry.captured()).isTrue();
    }

    @Test
    void aNotFetchedEntryKeepsTheMediaTypeAndHasNoBody() {
        CatalogEntry entry = CatalogEntry.notFetched("attachments/9.md",
                OkfConcept.of("Attachment").title("report.pdf").build(),
                "https://wiki.example/download/report.pdf", "application/pdf", "attachment");

        assertThat(entry.capture()).isEqualTo(CatalogEntry.Capture.NOT_FETCHED);
        assertThat(entry.captured()).isFalse();
        assertThat(entry.mediaType()).isEqualTo("application/pdf");
        assertThat(entry.resourceBody().size()).isZero();
        // The markdown says so as well, and keeps the rest of the concept.
        assertThat(entry.concept().extra()).containsEntry(CatalogEntry.CAPTURE_KEY, "not_fetched");
        assertThat(entry.concept().title()).contains("report.pdf");
        assertThat(OkfYaml.render(entry.concept())).contains("capture: not_fetched");
    }

    @Test
    void aCapturedEntryHasNoCaptureKey() {
        CatalogEntry entry = new CatalogEntry("pages/200.md",
                OkfConcept.of("Page").title("Doc").build(), "https://wiki.example/pages/200",
                "text/html", MeasuredContent.EMPTY, "page");

        assertThat(entry.concept().extra()).doesNotContainKey(CatalogEntry.CAPTURE_KEY);
    }

    @Test
    void aNotFetchedEntryCannotCarryABody() {
        assertThatThrownBy(() -> new CatalogEntry("attachments/9.md",
                OkfConcept.of("Attachment").build(), "https://wiki.example/download/report.pdf",
                "application/pdf", MeasuredContent.of(new byte[] {1}),
                "attachment", CatalogEntry.Capture.NOT_FETCHED))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not fetched");
    }

    @Test
    void refusesALineBreakInWhatWarcWritesAsAHeader() {
        assertThatThrownBy(() -> new CatalogEntry("pages/200.md", OkfConcept.of("Page").build(),
                "https://wiki.example/\r\nWARC-Type: warcinfo", "text/html", MeasuredContent.EMPTY, "page"))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("targetUri has a line break");
        assertThatThrownBy(() -> new CatalogEntry("pages/200.md", OkfConcept.of("Page").build(),
                "https://wiki.example/", "text/html\n", MeasuredContent.EMPTY, "page"))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("mediaType has a line break");
    }
}
