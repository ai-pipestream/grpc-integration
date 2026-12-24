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
import ai.pipestream.integration.v1.ListHookDueRequest;
import ai.pipestream.integration.v1.ListHookDueResponse;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ListUndeliveredResponse;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.Objects;
import java.util.concurrent.Semaphore;

/** Serves {@code LedgerService}, the public reads, over a {@link Ledger}. */
public final class LedgerGrpcService extends LedgerServiceGrpc.LedgerServiceImplBase {

    private final Ledger ledger;

    /**
     * Creates the service.
     *
     * @param ledger the ledger to read
     */
    public LedgerGrpcService(Ledger ledger) {
        this.ledger = Objects.requireNonNull(ledger, "ledger");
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
    public void listHookDue(ListHookDueRequest request, StreamObserver<ListHookDueResponse> observer) {
        try {
            Ledger.Page page = ledger.hookDue(request);
            observer.onNext(ListHookDueResponse.newBuilder()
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
            Ledger.CheckpointPage page = ledger.checkpoint(request.getConnectionId(), request.getScopesList(),
                    request.getPageSize(), request.getPageToken());
            observer.onNext(GetCheckpointResponse.newBuilder().setCheckpoint(page.checkpoint())
                    .setNextPageToken(page.nextPageToken()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    /**
     * One Watch call. Its thread reads the rows written after the position
     * the stream has reached, a batch at a time, sends them as the client
     * takes them, and waits for the next write once it has read them all.
     */
    private final class WatchStream {

        private final ServerCallStreamObserver<WatchResponse> call;
        private final WatchRequest request;
        private final Semaphore wake = new Semaphore(0);
        private volatile boolean written;
        private long reached;

        WatchStream(ServerCallStreamObserver<WatchResponse> call, WatchRequest request) {
            this.call = call;
            this.request = request;
        }

        void start() {
            if (request.getAfterPosition() < 0) {
                throw LedgerErrors.invalid("after_position is negative");
            }
            call.setOnCancelHandler(wake::release);
            call.setOnReadyHandler(wake::release);
            reached = request.getLiveOnly() ? ledger.takePosition() : request.getAfterPosition();
            Runnable unwatch = ledger.watch(() -> {
                written = true;
                wake.release();
            });
            Thread.ofVirtual().name("ledger-watch").start(() -> {
                try {
                    send();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (RuntimeException e) {
                    if (!call.isCancelled()) {
                        LedgerErrors.fail(call, e);
                    }
                } finally {
                    unwatch.run();
                }
            });
        }

        private void send() throws InterruptedException {
            while (!call.isCancelled()) {
                written = false;
                Ledger.Written next = ledger.written(request.getConnectorId(), request.getConnectionId(), reached);
                for (Asset row : next.rows()) {
                    while (!call.isReady()) {
                        if (call.isCancelled()) {
                            return;
                        }
                        wake.acquire();
                    }
                    call.onNext(WatchResponse.newBuilder().setAsset(row).build());
                }
                reached = next.reached();
                while (next.last() && !written && !call.isCancelled()) {
                    wake.acquire();
                }
            }
        }
    }
}
