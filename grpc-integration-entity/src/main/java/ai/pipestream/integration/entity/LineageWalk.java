package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetLineageResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.LineageEdge;
import ai.pipestream.integration.v1.ListAssetRevisionsRequest;
import ai.pipestream.integration.v1.ListAssetRevisionsResponse;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Walks the {@code derived_from} edges of the revisions the ledger recorded,
 * breadth first. Upstream, a revision's edges are those of the lineage it was
 * recorded with. Downstream, they are the revisions written with a lineage
 * that names it, of every row, live or deleted, whose current lineage names
 * its entity; rows go in asset_id order, the revisions of a row newest first.
 * The ledger writes a live derived row only from an entity it is derived
 * from, so a row leaves the walk of its source only when it was deleted and
 * another source derived it again.
 * Each page walks from the start again and continues after the edge its token
 * names.
 */
final class LineageWalk {

    /** The most hops a request may ask for, and the hops followed when it names none. */
    static final int MAX_DEPTH = 100;
    /** Page size of a request that names none. */
    static final int DEFAULT_PAGE_SIZE = 100;

    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;

    /**
     * Creates the walker.
     *
     * @param ledger reads the rows and their revisions
     */
    LineageWalk(LedgerServiceGrpc.LedgerServiceBlockingStub ledger) {
        this.ledger = ledger;
    }

    /**
     * Answers one page of the edges reachable from a revision.
     *
     * @param request the start, the direction, the depth and the page
     * @return the edges and, when more remain, the token of the next page
     * @throws StatusRuntimeException NOT_FOUND when the ledger recorded no
     *     such revision; INVALID_ARGUMENT for a depth above {@link #MAX_DEPTH}
     */
    GetLineageResponse walk(GetLineageRequest request) {
        EntityRevision start = request.getRevision();
        if (start.getRevisionId().isEmpty()) {
            throw EntityErrors.invalid("revision with a ref and a revision_id is required");
        }
        if (request.getDirection() == LineageDirection.UNRECOGNIZED) {
            throw EntityErrors.invalid("direction is not one this service knows");
        }
        if (request.getDepth() < 0 || request.getDepth() > MAX_DEPTH) {
            throw EntityErrors.invalid("depth must be between 0 and " + MAX_DEPTH);
        }
        if (request.getPageSize() < 0) {
            throw EntityErrors.invalid("page_size must not be negative");
        }
        Page page = new Page(request.getPageSize() == 0 ? DEFAULT_PAGE_SIZE : request.getPageSize(),
                request.getPageToken());
        if (recorded(start).isEmpty()) {
            throw EntityErrors.notFound("revision " + start.getRevisionId() + " of " + start.getRef().getKind() + " "
                    + start.getRef().getNativeId());
        }
        boolean downstream = request.getDirection() == LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM;
        int depth = request.getDepth() == 0 ? MAX_DEPTH : request.getDepth();
        Set<EntityRevision> reached = new HashSet<>(Set.of(start));
        List<EntityRevision> hop = List.of(start);
        for (int hops = 0; hops < depth && !hop.isEmpty() && !page.complete(); hops++) {
            List<EntityRevision> next = new ArrayList<>();
            Predicate<LineageEdge> follow = edge -> {
                EntityRevision end = downstream ? edge.getDerived() : edge.getSource();
                if (reached.add(end)) {
                    next.add(end);
                }
                page.offer(edge);
                return page.complete();
            };
            for (EntityRevision revision : hop) {
                if (downstream ? derivatives(revision, follow) : sources(revision, follow)) {
                    break;
                }
            }
            hop = next;
        }
        return page.response();
    }

    /** Offers the edges to what a revision was derived from; true when the walk is to stop. */
    private boolean sources(EntityRevision derived, Predicate<LineageEdge> stop) {
        Lineage via = recorded(derived).map(Asset::getLineage).orElse(Lineage.getDefaultInstance());
        for (EntityRevision source : new LinkedHashSet<>(via.getDerivedFromList())) {
            if (stop.test(edge(derived, source, via))) {
                return true;
            }
        }
        return false;
    }

    /** Offers the edges from what was derived from a revision; true when the walk is to stop. */
    private boolean derivatives(EntityRevision source, Predicate<LineageEdge> stop) {
        String token = "";
        do {
            ListAssetsResponse rows = ledger.listAssets(ListAssetsRequest.newBuilder()
                    .setDerivedFrom(source.getRef()).setPageToken(token).build());
            for (Asset row : rows.getAssetsList()) {
                Set<String> revisions = new HashSet<>();
                if (history(row.getRef(), entry -> entry.getRowVersion() > 0
                        && entry.getLineage().getDerivedFromList().contains(source)
                        && revisions.add(entry.getRevisionId())
                        && stop.test(edge(EntityRevision.newBuilder().setRef(entry.getRef())
                                .setRevisionId(entry.getRevisionId()).build(), source, entry.getLineage())))) {
                    return true;
                }
            }
            token = rows.getNextPageToken();
        } while (!token.isEmpty());
        return false;
    }

    /**
     * The newest entry of the ledger's history that wrote a revision, or else that only offered it.
     *
     * @param revision the revision
     * @return the entry, or empty when the ledger recorded no such revision
     */
    Optional<Asset> recorded(EntityRevision revision) {
        List<Asset> found = new ArrayList<>();
        history(revision.getRef(), entry -> {
            boolean written = entry.getRowVersion() > 0;
            if (entry.getRevisionId().equals(revision.getRevisionId()) && (written || found.isEmpty())) {
                found.add(entry);
                return written;
            }
            return false;
        });
        return found.isEmpty() ? Optional.empty() : Optional.of(found.getLast());
    }

    /** Reads an entity's history, newest first, until an entry passes the test; true when one did. */
    private boolean history(EntityRef ref, Predicate<Asset> stop) {
        String token = "";
        do {
            ListAssetRevisionsResponse entries = ledger.listAssetRevisions(ListAssetRevisionsRequest.newBuilder()
                    .setRef(ref).setPageToken(token).build());
            for (Asset entry : entries.getRevisionsList()) {
                if (stop.test(entry)) {
                    return true;
                }
            }
            token = entries.getNextPageToken();
        } while (!token.isEmpty());
        return false;
    }

    private static LineageEdge edge(EntityRevision derived, EntityRevision source, Lineage via) {
        return LineageEdge.newBuilder().setDerived(derived).setSource(source).setVia(via).build();
    }

    /** One page of the walk: the edges after the one its token names. */
    private static final class Page {

        private final int size;
        private final List<LineageEdge> edges = new ArrayList<>();
        private LineageEdge after;
        private boolean more;

        private Page(int size, String token) {
            this.size = size;
            this.after = token.isEmpty() ? null : decode(token);
        }

        /** Takes the next edge of the walk. */
        private void offer(LineageEdge edge) {
            if (after != null) {
                if (ends(edge).equals(after)) {
                    after = null;
                }
            } else if (edges.size() < size) {
                edges.add(edge);
            } else {
                more = true;
            }
        }

        /** True once the page is full and another edge is known to follow it. */
        private boolean complete() {
            return more;
        }

        private GetLineageResponse response() {
            if (after != null) {
                throw EntityErrors.invalid("page_token names no edge of this walk");
            }
            GetLineageResponse.Builder response = GetLineageResponse.newBuilder().addAllEdges(edges);
            if (more) {
                response.setNextPageToken(Base64.getUrlEncoder().withoutPadding()
                        .encodeToString(ends(edges.getLast()).toByteArray()));
            }
            return response.build();
        }

        /** The two revisions of an edge, which name it within a walk. */
        private static LineageEdge ends(LineageEdge edge) {
            return edge.toBuilder().clearVia().build();
        }

        private static LineageEdge decode(String token) {
            try {
                return LineageEdge.parseFrom(Base64.getUrlDecoder().decode(token));
            } catch (IllegalArgumentException | InvalidProtocolBufferException e) {
                throw EntityErrors.invalid("page_token is not one GetLineage answered");
            }
        }
    }
}
