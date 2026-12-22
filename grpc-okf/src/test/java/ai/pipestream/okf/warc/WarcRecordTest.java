package ai.pipestream.okf.warc;

import ai.pipestream.okf.MeasuredContent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WarcRecordTest {

    private static final Instant AT = Instant.parse("2026-08-23T12:00:00Z");

    @Test
    void warcinfoRejectsTargetUri() {
        assertThatThrownBy(() -> new WarcRecord(WarcRecord.TYPE_WARCINFO, WarcRecord.newRecordId(),
                AT, "https://example/", null, "application/warc-fields", MeasuredContent.EMPTY, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("warcinfo must not carry WARC-Target-URI");
    }

    @Test
    void resourceRequiresTargetUri() {
        assertThatThrownBy(() -> new WarcRecord(WarcRecord.TYPE_RESOURCE, WarcRecord.newRecordId(),
                AT, null, null, "text/html", MeasuredContent.EMPTY, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires WARC-Target-URI");
        assertThatThrownBy(() -> new WarcRecord(WarcRecord.TYPE_CONVERSION, WarcRecord.newRecordId(),
                AT, "  ", null, "text/markdown", MeasuredContent.EMPTY, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void recordIdIsBracketedUuid() {
        String id = WarcRecord.newRecordId();
        assertThat(id).startsWith("<urn:uuid:").endsWith(">");
        String uuid = id.substring("<urn:uuid:".length(), id.length() - 1);
        assertThat(uuid).hasSize(36);
        assertThat(UUID.fromString(uuid).toString()).isEqualTo(uuid.toLowerCase(Locale.ROOT));
    }

    @Test
    void extraHeadersAreCopied() {
        java.util.Map<String, String> extra = new java.util.LinkedHashMap<>();
        extra.put("WARC-Identified-Payload-Type", "text/markdown");
        WarcRecord record = new WarcRecord(WarcRecord.TYPE_CONVERSION, WarcRecord.newRecordId(),
                AT, "urn:okf:0.2:pages/200.md", "<urn:uuid:1>", "text/markdown", MeasuredContent.EMPTY, extra);
        extra.put("X-Mutate", "no");
        assertThat(record.extra()).containsEntry("WARC-Identified-Payload-Type", "text/markdown");
        assertThat(record.extra()).doesNotContainKey("X-Mutate");
        assertThat(record.refersTo()).isEqualTo("<urn:uuid:1>");
    }
}
