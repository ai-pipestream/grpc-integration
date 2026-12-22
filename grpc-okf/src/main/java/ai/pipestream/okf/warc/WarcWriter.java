package ai.pipestream.okf.warc;

import ai.pipestream.okf.MeasuredContent;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * WARC 1.1 serializer: CRLF headers, {@code Content-Length}, a blank line,
 * the block, then CRLF CRLF. {@code WARC-Block-Digest} is {@code sha1:} plus
 * RFC 4648 base32 (Internet Archive convention).
 */
public final class WarcWriter {

    /** WARC version line. */
    public static final String VERSION = "WARC/1.1";

    private static final byte[] CRLF = {'\r', '\n'};
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    private WarcWriter() {
    }

    /**
     * A {@code warcinfo} record describing this producer. No
     * {@code WARC-Target-URI}.
     *
     * @param date record date
     * @param software software token
     * @return the record
     */
    public static WarcRecord warcinfo(Instant date, String software) {
        String fields = "software: " + software + "\r\n"
                + "format: WARC File Format 1.1\r\n"
                + "conformsTo: https://iipc.github.io/warc-specifications/specifications/warc-format/warc-1.1/\r\n"
                + "okf-version: 0.2\r\n";
        return new WarcRecord(
                WarcRecord.TYPE_WARCINFO,
                WarcRecord.newRecordId(),
                date,
                null,
                null,
                "application/warc-fields",
                MeasuredContent.of(fields.getBytes(StandardCharsets.UTF_8)),
                Map.of());
    }

    /**
     * Writes one record, streaming its block.
     *
     * @param out destination, uncompressed; not closed
     * @param record the record
     * @throws IOException when the block cannot be read or the record written
     */
    public static void write(OutputStream out, WarcRecord record) throws IOException {
        List<String> headers = new ArrayList<>();
        headers.add(VERSION);
        headers.add("WARC-Type: " + record.type());
        headers.add("WARC-Date: " + DATE.format(record.date()));
        headers.add("WARC-Record-ID: " + record.recordId());
        if (record.targetUri() != null) {
            headers.add("WARC-Target-URI: " + record.targetUri());
        }
        if (record.refersTo() != null && !record.refersTo().isBlank()) {
            headers.add("WARC-Refers-To: " + record.refersTo());
        }
        headers.add("Content-Type: " + record.contentType());
        headers.add("Content-Length: " + record.block().size());
        headers.add("WARC-Block-Digest: " + record.block().sha1());
        headers.add("WARC-Payload-Digest: " + record.block().sha1());
        for (Map.Entry<String, String> extra : record.extra().entrySet()) {
            headers.add(extra.getKey() + ": " + extra.getValue());
        }
        for (String header : headers) {
            out.write(header.getBytes(StandardCharsets.UTF_8));
            out.write(CRLF);
        }
        out.write(CRLF);
        record.block().writeTo(out);
        out.write(CRLF);
        out.write(CRLF);
    }
}
