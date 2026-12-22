package ai.pipestream.okf.warc;

import ai.pipestream.okf.BundleEntries;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.OkfVersion;
import ai.pipestream.okf.OkfYaml;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

/**
 * Writes the WARC 1.1 archive of a bundle's entries: {@code warcinfo}, one
 * {@code resource} per live URI whose bytes were captured, one
 * {@code conversion} per OKF markdown (WARC-Refers-To the resource), and
 * the HTML collection page as its own {@code resource}. The OKF zip is not
 * a record.
 *
 * <p>An entry whose resource was not fetched
 * ({@link ai.pipestream.okf.CatalogEntry.Capture#NOT_FETCHED}) gets no
 * {@code resource} record: the archive holds no bytes for its URI. Its OKF
 * markdown is still written as a {@code conversion} record, without
 * WARC-Refers-To, and it is still linked from the collection page.
 */
public final class WarcArchive {

    /** Collection-page WARC-Target-URI. */
    public static final String COLLECTION_URI = "urn:okf:" + OkfVersion.VALUE + ":collection";

    private static final String MARKDOWN = "text/markdown";

    private WarcArchive() {
    }

    /**
     * Conversion-record URI for a bundle-relative markdown path.
     *
     * @param path markdown path
     * @return {@code urn:okf:0.2:…}
     */
    public static String conversionUri(String path) {
        return "urn:okf:" + OkfVersion.VALUE + ":" + path;
    }

    /**
     * Writes the archive, uncompressed, one record at a time.
     *
     * @param out destination; not closed
     * @param date WARC-Date of every record
     * @param software warcinfo software token
     * @param entries the entries
     * @param collection the collection page (its hrefs are live URIs)
     * @throws IOException when a record cannot be read or written
     */
    public static void write(OutputStream out, Instant date, String software, BundleEntries entries,
            MeasuredContent collection) throws IOException {
        WarcWriter.write(out, WarcWriter.warcinfo(date, software));
        entries.entries(entry -> {
            String resourceId = null;
            if (entry.captured()) {
                resourceId = WarcRecord.newRecordId();
                WarcWriter.write(out, new WarcRecord(WarcRecord.TYPE_RESOURCE, resourceId, date, entry.targetUri(),
                        null, entry.mediaType(), entry.resourceBody(), Map.of()));
            }
            WarcWriter.write(out, new WarcRecord(WarcRecord.TYPE_CONVERSION, WarcRecord.newRecordId(), date,
                    conversionUri(entry.path()), resourceId, MARKDOWN, MeasuredContent.of(
                            OkfYaml.render(entry.concept()).getBytes(StandardCharsets.UTF_8)),
                    Map.of("WARC-Identified-Payload-Type", MARKDOWN)));
        });
        WarcWriter.write(out, new WarcRecord(WarcRecord.TYPE_RESOURCE, WarcRecord.newRecordId(), date,
                COLLECTION_URI, null, "text/html", collection, Map.of()));
    }
}
