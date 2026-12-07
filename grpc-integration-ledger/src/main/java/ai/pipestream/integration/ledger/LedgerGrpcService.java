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
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/** Serves {@code LedgerService}, the public reads, over a {@link Ledger}. */
public final class LedgerGrpcService extends LedgerServiceGrpc.LedgerServiceImplBase {

    /** Mutations held for one watcher when the constructor names no bound. */
    public static final int DEFAULT_WATCH_BACKLOG = 65_536;

    private final Ledger ledger;
    private final int watchBacklog;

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
        this.ledger = Objects.requireNonNull(ledger, "ledger");
        if (watchBacklog < 1) {
            throw new IllegalArgumentException("watchBacklog must be positive");
        }
        this.watchBacklog = watchBacklog;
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
            WatchStream stream = new WatchStream(
                    (ServerCallStreamObserver<WatchResponse>) observer, request, watchBacklog);
            stream.start(ledger);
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
     * One Watch call: the snapshot, then every later mutation in order, sent
     * as the client takes them.
     */
    private static final class WatchStream implements Consumer<Asset> {

        private final ServerCallStreamObserver<WatchResponse> call;
        private final WatchRequest request;
        private final int backlog;
        private final ReentrantLock lock = new ReentrantLock();
        private final ArrayDeque<Asset> pending = new ArrayDeque<>();
        private Iterator<Asset> snapshot;
        private Runnable cancel = () -> { };
        private boolean closed;

        WatchStream(ServerCallStreamObserver<WatchResponse> call, WatchRequest request, int backlog) {
            this.call = call;
            this.request = request;
            this.backlog = backlog;
        }

        void start(Ledger ledger) {
            call.setOnCancelHandler(this::close);
            call.setOnReadyHandler(this::drain);
            lock.lock();
            try {
                Ledger.Watching watching = ledger.watch(this, request.getIncludeSnapshot());
                cancel = watching.cancel();
                snapshot = watching.snapshot().stream().filter(this::wanted).iterator();
                if (closed) {
                    cancel.run();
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
                if (closed) {
                    return;
                }
                if (pending.size() == backlog) {
                    closed = true;
                    cancel.run();
                    call.onError(Status.RESOURCE_EXHAUSTED
                            .withDescription("the watcher fell " + backlog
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
            return (request.getConnectorId().isEmpty()
                    || request.getConnectorId().equals(row.getRef().getConnectorId()))
                    && (request.getConnectionId().isEmpty()
                    || request.getConnectionId().equals(row.getRef().getConnectionId()));
        }

        private void drain() {
            lock.lock();
            try {
                while (!closed && snapshot != null && call.isReady()) {
                    Asset next = snapshot.hasNext() ? snapshot.next() : pending.poll();
                    if (next == null) {
                        return;
                    }
                    call.onNext(WatchResponse.newBuilder().setAsset(next).build());
                }
            } finally {
                lock.unlock();
            }
        }

        private void close() {
            lock.lock();
            try {
                closed = true;
                pending.clear();
                cancel.run();
            } finally {
                lock.unlock();
            }
        }
    }
}
