package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetAssetResponse;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetCheckpointResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListAssetRevisionsRequest;
import ai.pipestream.integration.v1.ListAssetRevisionsResponse;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ListUndeliveredResponse;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/** Serves {@code LedgerService}, the public reads, over a {@link Ledger}. */
public final class LedgerGrpcService extends LedgerServiceGrpc.LedgerServiceImplBase {

    /** Mutations held for one watcher when the constructor names no bound. */
    public static final int DEFAULT_WATCH_BACKLOG = 65_536;

    /** Rows a watch reads from the ledger at a time for its snapshot. */
    private static final int SNAPSHOT_PAGE_SIZE = 500;

    private final Ledger ledger;
    private final int watchBacklog;
    private final int snapshotPageSize;

    /**
     * Creates the service with {@link #DEFAULT_WATCH_BACKLOG}.
     *
     * @param ledger the ledger to read
     */
    public LedgerGrpcService(Ledger ledger) {
        this(ledger, DEFAULT_WATCH_BACKLOG);
    }

    /**
     * Creates the service.
     *
     * @param ledger the ledger to read
     * @param watchBacklog mutations held for a watcher that reads slower than
     *        the ledger changes; one more ends its stream with RESOURCE_EXHAUSTED
     */
    public LedgerGrpcService(Ledger ledger, int watchBacklog) {
        this(ledger, watchBacklog, SNAPSHOT_PAGE_SIZE);
    }

    LedgerGrpcService(Ledger ledger, int watchBacklog, int snapshotPageSize) {
        this.ledger = Objects.requireNonNull(ledger, "ledger");
        if (watchBacklog < 1) {
            throw new IllegalArgumentException("watchBacklog must be positive");
        }
        if (snapshotPageSize < 1) {
            throw new IllegalArgumentException("snapshotPageSize must be positive");
        }
        this.watchBacklog = watchBacklog;
        this.snapshotPageSize = snapshotPageSize;
    }

    @Override
    public void getAsset(GetAssetRequest request, StreamObserver<GetAssetResponse> observer) {
        try {
            Asset row = ledger.get(request.getRef())
                    .orElseThrow(() -> LedgerErrors.notFound(AssetIds.of(request.getRef())));
            observer.onNext(GetAssetResponse.newBuilder().setAsset(row).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void listAssets(ListAssetsRequest request, StreamObserver<ListAssetsResponse> observer) {
        try {
            Ledger.Page page = ledger.list(request);
            observer.onNext(ListAssetsResponse.newBuilder()
                    .addAllAssets(page.assets()).setNextPageToken(page.nextPageToken()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void listUndelivered(ListUndeliveredRequest request,
            StreamObserver<ListUndeliveredResponse> observer) {
        try {
            Ledger.Page page = ledger.undelivered(request.getConnectionId(), request.getBindingId(),
                    request.getKindsList(), request.getAfterPosition(), request.getResolveAccess(),
                    request.getPageSize(), request.getPageToken());
            observer.onNext(ListUndeliveredResponse.newBuilder()
                    .addAllAssets(page.assets()).setNextPageToken(page.nextPageToken()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void listAssetRevisions(ListAssetRevisionsRequest request,
            StreamObserver<ListAssetRevisionsResponse> observer) {
        try {
            Ledger.Page page = ledger.revisions(request.getRef(), request.getPageSize(),
                    request.getPageToken());
            observer.onNext(ListAssetRevisionsResponse.newBuilder()
                    .addAllRevisions(page.assets()).setNextPageToken(page.nextPageToken()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void watch(WatchRequest request, StreamObserver<WatchResponse> observer) {
        try {
            new WatchStream((ServerCallStreamObserver<WatchResponse>) observer, request).start();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void getCheckpoint(GetCheckpointRequest request,
            StreamObserver<GetCheckpointResponse> observer) {
        try {
            if (request.getConnectionId().isEmpty()) {
                throw LedgerErrors.invalid("connection_id is required");
            }
            observer.onNext(GetCheckpointResponse.newBuilder()
                    .setCheckpoint(ledger.checkpoint(request.getConnectionId())).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    /**
     * One Watch call: the snapshot a page at a time and every mutation in
     * order, sent as the client takes them. While the snapshot runs, a
     * mutation of a row it has not reached is left to the snapshot, and one
     * of a row it has passed is sent after that row.
     */
    private final class WatchStream implements Consumer<Asset> {

        private final ServerCallStreamObserver<WatchResponse> call;
        private final ListAssetsRequest filter;
        private final ReentrantLock lock = new ReentrantLock();
        private final ArrayDeque<Asset> page = new ArrayDeque<>();
        private final ArrayDeque<Asset> pending = new ArrayDeque<>();
        private Runnable cancel = () -> { };
        private String reached = "";
        private boolean snapshotDone;
        private boolean fetching;
        private boolean closed;

        WatchStream(ServerCallStreamObserver<WatchResponse> call, WatchRequest request) {
            this.call = call;
            this.filter = ListAssetsRequest.newBuilder()
                    .setConnectorId(request.getConnectorId())
                    .setConnectionId(request.getConnectionId())
                    .build();
            this.snapshotDone = !request.getIncludeSnapshot();
        }

        void start() {
            call.setOnCancelHandler(this::close);
            call.setOnReadyHandler(this::drain);
            Runnable registered = ledger.watch(this);
            lock.lock();
            try {
                cancel = registered;
                if (closed) {
                    registered.run();
                }
            } finally {
                lock.unlock();
            }
            drain();
        }

        @Override
        public void accept(Asset row) {
            if (!wanted(row)) {
                return;
            }
            lock.lock();
            try {
                if (closed || (!snapshotDone
                        && AssetIds.ORDER.compare(row.getAssetId(), reached) > 0)) {
                    return;
                }
                if (pending.size() == watchBacklog) {
                    closed = true;
                    cancel.run();
                    call.onError(Status.RESOURCE_EXHAUSTED
                            .withDescription("the watcher fell " + watchBacklog
                                    + " mutations behind; watch again with include_snapshot")
                            .asRuntimeException());
                    return;
                }
                pending.add(row);
            } finally {
                lock.unlock();
            }
            drain();
        }

        private boolean wanted(Asset row) {
            return (filter.getConnectorId().isEmpty()
                    || filter.getConnectorId().equals(row.getRef().getConnectorId()))
                    && (filter.getConnectionId().isEmpty()
                    || filter.getConnectionId().equals(row.getRef().getConnectionId()));
        }

        /** Sends what is held while the client is ready, reading the next snapshot page as needed. */
        private void drain() {
            while (true) {
                String after;
                lock.lock();
                try {
                    while (!closed && call.isReady()) {
                        Asset next = page.isEmpty() ? pending.poll() : page.poll();
                        if (next == null) {
                            break;
                        }
                        call.onNext(WatchResponse.newBuilder().setAsset(next).build());
                    }
                    if (closed || snapshotDone || fetching || !page.isEmpty() || !call.isReady()) {
                        return;
                    }
                    fetching = true;
                    after = reached;
                } finally {
                    lock.unlock();
                }
                try {
                    ledger.snapshot(after, filter, snapshotPageSize, this::take);
                } catch (RuntimeException | Error failure) {
                    fail(failure);
                    return;
                }
            }
        }

        private void take(Ledger.SnapshotPage part) {
            lock.lock();
            try {
                page.addAll(part.rows());
                reached = part.reached();
                snapshotDone = part.last();
                fetching = false;
            } finally {
                lock.unlock();
            }
        }

        private void fail(Throwable failure) {
            lock.lock();
            try {
                if (!closed) {
                    closed = true;
                    cancel.run();
                    LedgerErrors.fail(call, failure);
                }
            } finally {
                lock.unlock();
            }
        }

        private void close() {
            lock.lock();
            try {
                closed = true;
                page.clear();
                pending.clear();
                cancel.run();
            } finally {
                lock.unlock();
            }
        }
    }
}
