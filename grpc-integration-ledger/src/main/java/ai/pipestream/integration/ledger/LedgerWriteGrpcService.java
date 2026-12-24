package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.BeginPassResponse;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.DeleteAssetResponse;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.MarkAssetSeenResponse;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.PutSweepProgressRequest;
import ai.pipestream.integration.v1.PutSweepProgressResponse;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileResponse;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.ReconcileScopeResponse;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RecordAssetResponse;
import ai.pipestream.integration.v1.RecordDeliveryRequest;
import ai.pipestream.integration.v1.RecordDeliveryResponse;
import ai.pipestream.integration.v1.RecordHookRunRequest;
import ai.pipestream.integration.v1.RecordHookRunResponse;
import ai.pipestream.integration.v1.RecordWriteReceiptRequest;
import ai.pipestream.integration.v1.RecordWriteReceiptResponse;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.RefreshAccessResponse;
import ai.pipestream.integration.v1.TakePositionRequest;
import ai.pipestream.integration.v1.TakePositionResponse;
import io.grpc.stub.StreamObserver;

import java.util.Objects;
import java.util.Optional;

/** Serves {@code LedgerWriteService}, the core-internal writes, over a {@link Ledger}. */
public final class LedgerWriteGrpcService extends LedgerWriteServiceGrpc.LedgerWriteServiceImplBase {

    private final Ledger ledger;

    /**
     * Creates the service.
     *
     * @param ledger the ledger to write
     */
    public LedgerWriteGrpcService(Ledger ledger) {
        this.ledger = Objects.requireNonNull(ledger, "ledger");
    }

    @Override
    public void beginPass(BeginPassRequest request, StreamObserver<BeginPassResponse> observer) {
        try {
            observer.onNext(BeginPassResponse.newBuilder().setPosition(ledger.takePosition()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void takePosition(TakePositionRequest request,
            StreamObserver<TakePositionResponse> observer) {
        try {
            observer.onNext(TakePositionResponse.newBuilder()
                    .setPosition(ledger.takePosition()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void recordAsset(RecordAssetRequest request, StreamObserver<RecordAssetResponse> observer) {
        try {
            if (!request.hasAsset()) {
                throw LedgerErrors.invalid("asset is required");
            }
            Ledger.Recorded recorded = ledger.record(request.getAsset(),
                    request.hasSourceGuard() ? Optional.of(request.getSourceGuard()) : Optional.empty());
            observer.onNext(RecordAssetResponse.newBuilder()
                    .setAsset(recorded.asset())
                    .setWritten(recorded.written())
                    .setAccessWritten(recorded.accessWritten())
                    .setLate(recorded.late())
                    .setStaleSource(recorded.staleSource())
                    .build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void markAssetSeen(MarkAssetSeenRequest request,
            StreamObserver<MarkAssetSeenResponse> observer) {
        try {
            observer.onNext(MarkAssetSeenResponse.newBuilder()
                    .setFound(ledger.markSeen(request.getRef(), request.getRunId())).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void refreshAccess(RefreshAccessRequest request,
            StreamObserver<RefreshAccessResponse> observer) {
        try {
            Ledger.Refreshed refreshed = ledger.refreshAccess(
                    request.hasControl() ? Optional.of(request.getControl()) : Optional.empty(),
                    request.getConnectionId(), request.getPageSize(), request.getPageToken());
            observer.onNext(RefreshAccessResponse.newBuilder()
                    .addAllAssets(refreshed.assets()).setNextPageToken(refreshed.nextPageToken()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void deleteAsset(DeleteAssetRequest request, StreamObserver<DeleteAssetResponse> observer) {
        Paced.send(observer, marked -> ledger.delete(request.getRef(), request.getRunId(), request.getCursor(),
                request.hasObservedAt() ? Optional.of(request.getObservedAt()) : Optional.empty(),
                row -> marked.accept(DeleteAssetResponse.newBuilder()
                        .setAsset(row.asset()).setCascaded(row.cascaded()).build())));
    }

    @Override
    public void reconcile(ReconcileRequest request, StreamObserver<ReconcileResponse> observer) {
        Paced.send(observer, marked -> ledger.reconcile(request.getConnectionId(), request.getRunId(),
                request.getKindsList(), Optional.empty(), request.getBeginPosition(),
                request.hasObservedAt() ? Optional.of(request.getObservedAt()) : Optional.empty(),
                row -> marked.accept(ReconcileResponse.newBuilder()
                        .setAsset(row.asset()).setCascaded(row.cascaded()).build())));
    }

    @Override
    public void reconcileScope(ReconcileScopeRequest request,
            StreamObserver<ReconcileScopeResponse> observer) {
        Paced.send(observer, marked -> {
            if (!request.hasScope()) {
                throw LedgerErrors.invalid("scope is required");
            }
            ledger.reconcile(request.getConnectionId(), request.getRunId(), request.getKindsList(),
                    Optional.of(request.getScope()), request.getBeginPosition(),
                    request.hasObservedAt() ? Optional.of(request.getObservedAt()) : Optional.empty(),
                    row -> marked.accept(ReconcileScopeResponse.newBuilder()
                            .setAsset(row.asset()).setCascaded(row.cascaded()).build()));
        });
    }

    @Override
    public void putCheckpoint(PutCheckpointRequest request,
            StreamObserver<PutCheckpointResponse> observer) {
        try {
            Ledger.Merged merged = ledger.putCheckpoint(request.getCheckpoint(),
                    request.getBeginPosition());
            observer.onNext(PutCheckpointResponse.newBuilder()
                    .setCheckpoint(merged.checkpoint())
                    .addAllSkippedScopes(merged.skippedScopes())
                    .build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void putSweepProgress(PutSweepProgressRequest request,
            StreamObserver<PutSweepProgressResponse> observer) {
        try {
            Ledger.Progress put = ledger.putSweepProgress(request.getConnectionId(), request.getRunId(),
                    request.hasScope() ? Optional.of(request.getScope()) : Optional.empty(),
                    request.getCursor(), request.getBeginPosition());
            PutSweepProgressResponse.Builder response = PutSweepProgressResponse.newBuilder()
                    .setSkipped(put.skipped());
            if (put.entry() != null) {
                response.setEntry(put.entry());
            }
            observer.onNext(response.build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void recordDelivery(RecordDeliveryRequest request,
            StreamObserver<RecordDeliveryResponse> observer) {
        try {
            if (request.getOutcomeCase() == RecordDeliveryRequest.OutcomeCase.OUTCOME_NOT_SET) {
                throw LedgerErrors.invalid("an ack or an error_message is required");
            }
            observer.onNext(RecordDeliveryResponse.newBuilder()
                    .setAsset(ledger.recordDelivery(request.getRef(), request.getBindingId(),
                            request.getRowVersion(),
                            request.hasAck() ? Optional.of(request.getAck()) : Optional.empty(),
                            request.getErrorMessage()))
                    .build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void recordWriteReceipt(RecordWriteReceiptRequest request,
            StreamObserver<RecordWriteReceiptResponse> observer) {
        try {
            observer.onNext(RecordWriteReceiptResponse.newBuilder()
                    .setAsset(ledger.recordWriteReceipt(request.getReceipt(), request.getBindingId())).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }

    @Override
    public void recordHookRun(RecordHookRunRequest request,
            StreamObserver<RecordHookRunResponse> observer) {
        try {
            Ledger.HookRecorded recorded = ledger.recordHookRun(request.getRef(),
                    request.getHookRun(), request.getDeletedPosition());
            observer.onNext(RecordHookRunResponse.newBuilder()
                    .setAsset(recorded.asset()).setRecorded(recorded.recorded()).build());
            observer.onCompleted();
        } catch (Throwable t) {
            LedgerErrors.fail(observer, t);
        }
    }
}
