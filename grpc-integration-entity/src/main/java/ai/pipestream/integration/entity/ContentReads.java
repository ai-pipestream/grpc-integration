package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;

/**
 * Serves {@code EntityService.ReadContent}: the content bytes of one
 * recorded revision, as a header and chunks. Bytes recorded inline come from
 * the payload store, which holds them for the row's current revision. Any
 * other content is streamed from the connector's
 * Fetch through the saved connection, one frame at a time, so the caller's
 * reading pace is the connector's sending pace. The bytes are served only
 * when the connector's envelope is the revision asked for, or holds the same
 * content; a revision that is no longer the current one is fetched only for
 * a kind with supports_revision_fetch, and is otherwise read as the current
 * one when both were recorded with the same content (content_revision_id or
 * SHA-256). The core stores no fetched bytes: a
 * claim check ({@link ClaimChecks}) names a revision and is read as that
 * revision. A derived entity whose content is the claim check of its source
 * is read as the source.
 */
final class ContentReads {

    /** The revision's bytes cannot be read: it is not stored and the connector cannot fetch it. */
    static final String CONTENT_UNAVAILABLE = "CONTENT_UNAVAILABLE";

    /** The most bytes a chunk of a read carries, whatever size the bytes were stored or fetched in. */
    private static final int CHUNK_BYTES = 64 * 1024;

    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final PayloadStore payloads;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LineageWalk history;

    /**
     * Creates the reader.
     *
     * @param connectors resolves the saved connections
     * @param recorder computes the revision of a fetched envelope and settles the payload store
     * @param payloads holds the recorded envelopes
     * @param ledger reads the rows
     * @param history finds a revision that is no longer the row's current one
     */
    ContentReads(Connectors connectors, EntityRecorder recorder, PayloadStore payloads,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, LineageWalk history) {
        this.connectors = connectors;
        this.recorder = recorder;
        this.payloads = payloads;
        this.ledger = ledger;
        this.history = history;
    }

    /**
     * Streams the header and the chunks of a read; the caller completes the call.
     *
     * @param request what to read
     * @param observer the call
     * @throws StatusRuntimeException INVALID_ARGUMENT for a request that names no source or a negative
     *     range, or whose reference is not a claim check of this core; NOT_FOUND for an unknown
     *     connection or an unrecorded entity;
     *     FAILED_PRECONDITION / CONTENT_UNAVAILABLE when the bytes of the revision cannot be read;
     *     OUT_OF_RANGE when the offset is past the end; DATA_LOSS when the connector's bytes
     *     are not the ones it declared; the connector's status when its Fetch fails
     */
    void read(ReadContentRequest request, StreamObserver<ReadContentResponse> observer) {
        if (request.getOffset() < 0 || request.getLength() < 0) {
            throw EntityErrors.invalid("offset and length must not be negative");
        }
        switch (request.getSourceCase()) {
            case REVISION -> revision(request.getRevision(), "revision.ref", request.getOffset(),
                    request.getLength(), observer);
            case REFERENCE -> revision(ClaimChecks.parse(request.getReference()).orElseThrow(() ->
                    EntityErrors.invalid("reference is not a claim check of this core")), "reference",
                    request.getOffset(), request.getLength(), observer);
            default -> throw EntityErrors.invalid("set reference or revision");
        }
    }

    /** Reads one revision; {@code field} is the request field that named its entity, for the messages. */
    private void revision(EntityRevision revision, String field, long offset, long length,
            StreamObserver<ReadContentResponse> observer) {
        EntityRef ref = revision.getRef();
        if (!revision.hasRef() || ref.getNativeId().isEmpty()) {
            throw EntityErrors.invalid(field + " with a native_id is required");
        }
        if (revision.getRevisionId().isEmpty()) {
            throw EntityErrors.invalid("revision.revision_id is required");
        }
        Connectors.Resolved connection = connectors.saved(ref.getConnectionId());
        Asset row = row(ref, connection, field);
        boolean current = !row.hasDeletedAt() && row.getRevisionId().equals(revision.getRevisionId());
        if (current) {
            Optional<Content> inline = recorder.settled(ref, () -> payloads.get(row.getAssetId()))
                    .filter(envelope -> envelope.getRevisionId().equals(row.getRevisionId()))
                    .map(Entity::getContent).filter(Content::hasInline);
            if (inline.isPresent()) {
                inline(inline.get(), offset, length, observer);
                return;
            }
        }
        if (row.hasLineage()) {
            Optional<EntityRevision> source = current ? contentSource(row) : currentOfTheSameContent(row, revision);
            revision(source.orElseThrow(() -> unavailable("derived entity " + row.getAssetId()
                    + " holds no content of revision " + revision.getRevisionId(), row)), field, offset, length,
                    observer);
            return;
        }
        EntityKind kind = connection.registration().getConnector().getKindsList().stream()
                .filter(declared -> declared.getKind().equals(ref.getKind())).findFirst()
                .orElseThrow(() -> EntityErrors.notFound("kind " + ref.getKind() + " of connector "
                        + connection.connectorId()));
        boolean exact = kind.getCapabilities().getSupportsRevisionFetch();
        if (!current && !exact) {
            revision(currentOfTheSameContent(row, revision).orElseThrow(() -> unavailable("revision "
                    + revision.getRevisionId() + " of " + row.getAssetId() + " is not the current one, its content"
                    + " is not that of the current one, and kind " + ref.getKind()
                    + " cannot fetch a past revision", row)), field, offset, length, observer);
            return;
        }
        fetch(new Fetched(connection, row, current, exact, revision.getRevisionId()), offset, length, observer);
    }

    /**
     * Reads the row of an entity. A connector's entity names the connector of
     * its connection; a derived one names its producer.
     */
    private Asset row(EntityRef ref, Connectors.Resolved connection, String field) {
        Asset row;
        try {
            row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                EntityGrpcService.sameConnection(ref, connection, field);
            }
            throw e;
        }
        if (!row.hasLineage()) {
            EntityGrpcService.sameConnection(ref, connection, field);
        }
        return row;
    }

    /**
     * The current revision of a live row, when the revision asked for was
     * recorded with the same content revision or the same digest; else empty.
     */
    private Optional<EntityRevision> currentOfTheSameContent(Asset row, EntityRevision revision) {
        if (row.hasDeletedAt()) {
            return Optional.empty();
        }
        return history.recorded(revision)
                .filter(past -> sameContent(row, past.getContentRevisionId(), past.getContent().getSha256()))
                .map(past -> revision.toBuilder().setRevisionId(row.getRevisionId()).build());
    }

    /** The source revision whose claim check a derived row holds as its content; empty when it holds none. */
    private static Optional<EntityRevision> contentSource(Asset derived) {
        String reference = derived.getContent().getReference();
        return derived.getLineage().getDerivedFromList().stream()
                .filter(source -> ClaimChecks.mint(source.getRef(), source.getRevisionId()).equals(reference))
                .findFirst();
    }

    /** Serves bytes the payload store holds. */
    private static void inline(Content content, long offset, long length,
            StreamObserver<ReadContentResponse> observer) {
        ByteString bytes = content.getInline();
        if (offset > bytes.size()) {
            throw pastTheEnd(offset, bytes.size());
        }
        Content.Builder header = content.toBuilder().clearLocation();
        if (header.getSizeBytes() == 0) {
            header.setSizeBytes(bytes.size());
        }
        observer.onNext(ReadContentResponse.newBuilder().setHeader(header).build());
        int from = (int) offset;
        int end = from + (int) Math.min(bytes.size() - offset, length == 0 ? Long.MAX_VALUE : length);
        while (from < end) {
            int to = Math.min(end, from + CHUNK_BYTES);
            observer.onNext(ReadContentResponse.newBuilder().setChunk(bytes.substring(from, to)).build());
            from = to;
        }
    }

    /**
     * One read through the connector.
     *
     * @param connection the saved connection
     * @param row the ledger row
     * @param current true when the revision asked for is the row's current one
     * @param exact true when the kind fetches a revision by id
     * @param revisionId the revision asked for
     */
    private record Fetched(Connectors.Resolved connection, Asset row, boolean current, boolean exact,
            String revisionId) {
    }

    /** Streams the connector's Fetch; the connector call ends with this method, however it returns. */
    private void fetch(Fetched read, long offset, long length, StreamObserver<ReadContentResponse> observer) {
        String connectorId = read.connection().connectorId();
        FetchRequest request = FetchRequest.newBuilder().setConnection(read.connection().context())
                .setRef(read.row().getRef()).setRevisionId(read.exact() ? read.revisionId() : "")
                .setIncludeContent(true).build();
        Context.CancellableContext call = Context.current().withCancellation();
        Context previous = call.attach();
        try {
            Iterator<FetchResponse> frames = read.connection().connector().fetch(request);
            if (!frames.hasNext()) {
                throw Status.INTERNAL.withDescription("connector " + connectorId + " answered Fetch with no frame")
                        .asRuntimeException();
            }
            FetchFrame first = frames.next().getFrame();
            if (!first.hasEntity()) {
                throw Status.INTERNAL.withDescription("connector " + connectorId
                        + " answered Fetch with no entity first").asRuntimeException();
            }
            Content header = header(read, first.getEntity());
            observer.onNext(ReadContentResponse.newBuilder().setHeader(header).build());
            Relay relay = new Relay(offset, length, observer);
            while (!relay.served()) {
                if (!frames.hasNext()) {
                    throw Status.DATA_LOSS.withDescription("connector " + connectorId
                            + " ended the Fetch stream without its completed frame").asRuntimeException();
                }
                FetchFrame frame = frames.next().getFrame();
                switch (frame.getFrameCase()) {
                    case CONTENT_CHUNK -> relay.chunk(frame.getContentChunk());
                    case COMPLETED -> {
                        relay.completed(frame.getCompleted(), header, connectorId);
                        return;
                    }
                    default -> throw Status.INTERNAL.withDescription("connector " + connectorId
                            + " sent a Fetch frame that is neither a chunk nor completed").asRuntimeException();
                }
            }
        } finally {
            call.detach(previous);
            call.cancel(null);
        }
    }

    /**
     * Checks that the connector's envelope is the revision asked for, or holds its content.
     *
     * @return the header: the connector's content facts, completed from the row's when it is the same revision
     */
    private Content header(Fetched read, Entity fetched) {
        String fetchedRevision = fetched.getRevisionId();
        if (fetchedRevision.isEmpty() && !fetched.getPartial() && !(read.current() && read.row().getPartial())) {
            try {
                fetchedRevision = recorder.revision(read.connection().registration(), fetched);
            } catch (IllegalArgumentException e) {
                throw Status.INTERNAL.withDescription("connector " + read.connection().connectorId()
                        + " answered Fetch with an envelope the core cannot fingerprint: " + e.getMessage())
                        .withCause(e).asRuntimeException();
            }
        }
        if (!fetchedRevision.equals(read.revisionId()) && !(read.current() && sameContent(read.row(), fetched))) {
            throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, CONTENT_UNAVAILABLE,
                    "the source no longer holds revision " + read.revisionId() + " of " + read.row().getAssetId()
                            + " as its current one, and its bytes are not stored",
                    fetchedRevision.isEmpty() ? Map.of() : Map.of("current_revision_id", fetchedRevision));
        }
        Content.Builder header = fetched.getContent().toBuilder().clearLocation();
        if (read.current()) {
            Content recorded = read.row().getContent();
            if (header.getMediaType().isEmpty()) {
                header.setMediaType(recorded.getMediaType());
            }
            if (header.getSizeBytes() == 0) {
                header.setSizeBytes(recorded.getSizeBytes());
            }
            if (header.getSha256().isEmpty()) {
                header.setSha256(recorded.getSha256());
            }
        }
        return header.build();
    }

    /** True when the row and the fetched envelope name the same content revision or the same digest. */
    private static boolean sameContent(Asset row, Entity fetched) {
        return sameContent(row, fetched.getContentRevisionId(), fetched.getContent().getSha256());
    }

    /** True when the row names that content revision or that digest. */
    private static boolean sameContent(Asset row, String contentRevisionId, String sha256) {
        return (!row.getContentRevisionId().isEmpty() && row.getContentRevisionId().equals(contentRevisionId))
                || (!row.getContent().getSha256().isEmpty() && row.getContent().getSha256().equalsIgnoreCase(sha256));
    }

    private static StatusRuntimeException unavailable(String message, Asset row) {
        return EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, CONTENT_UNAVAILABLE, message,
                row.hasDeletedAt() || row.getRevisionId().isEmpty() ? Map.of()
                        : Map.of("current_revision_id", row.getRevisionId()));
    }

    private static StatusRuntimeException pastTheEnd(long offset, long size) {
        return Status.OUT_OF_RANGE.withDescription("offset " + offset + " is past the end of the content ("
                + size + " bytes)").asRuntimeException();
    }

    /**
     * Passes on the asked range of the connector's chunks, cut to {@link #CHUNK_BYTES}, and checks the whole
     * against what the connector declared.
     */
    private static final class Relay {

        private final StreamObserver<ReadContentResponse> observer;
        private final long offset;
        private final boolean bounded;
        private final MessageDigest digest;
        private long skip;
        private long remaining;
        private long streamed;

        Relay(long offset, long length, StreamObserver<ReadContentResponse> observer) {
            this.observer = observer;
            this.offset = offset;
            this.skip = offset;
            this.bounded = length > 0;
            this.remaining = bounded ? length : Long.MAX_VALUE;
            try {
                this.digest = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 is missing from this Java runtime", e);
            }
        }

        /** True once every byte of a bounded range was sent. */
        boolean served() {
            return bounded && remaining == 0;
        }

        void chunk(ByteString bytes) {
            streamed += bytes.size();
            bytes.asReadOnlyByteBufferList().forEach(digest::update);
            if (skip >= bytes.size()) {
                skip -= bytes.size();
                return;
            }
            int from = (int) skip;
            int to = from + (int) Math.min(bytes.size() - skip, remaining);
            skip = 0;
            remaining -= to - from;
            for (int at = from; at < to; at += CHUNK_BYTES) {
                observer.onNext(ReadContentResponse.newBuilder()
                        .setChunk(bytes.substring(at, Math.min(to, at + CHUNK_BYTES))).build());
            }
        }

        /** Checks the count and the digests once the connector streamed the whole object. */
        void completed(FetchCompleted completed, Content header, String connectorId) {
            if (completed.getContentBytes() != streamed) {
                throw Status.DATA_LOSS.withDescription("connector " + connectorId + " declared "
                        + completed.getContentBytes() + " content bytes and streamed " + streamed)
                        .asRuntimeException();
            }
            String sha256 = HexFormat.of().formatHex(digest.digest());
            for (String declared : new String[] {completed.getSha256(), header.getSha256()}) {
                if (!declared.isEmpty() && !declared.equalsIgnoreCase(sha256)) {
                    throw Status.DATA_LOSS.withDescription("connector " + connectorId
                            + " streamed bytes with SHA-256 " + sha256 + ", not " + declared).asRuntimeException();
                }
            }
            if (skip > 0) {
                throw pastTheEnd(offset, streamed);
            }
        }
    }
}
