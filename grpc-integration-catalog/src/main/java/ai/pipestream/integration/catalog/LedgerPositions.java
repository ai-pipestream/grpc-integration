package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.TakePositionRequest;
import io.grpc.Channel;

/** What the catalog asks of the ledger when a sink binding is first put or a POST hook registered. */
public interface LedgerPositions {

    /**
     * Takes a ledger position.
     *
     * @return a position larger than every one handed out before
     */
    long take();

    /**
     * Refreshes the stale access of every row of a connection.
     *
     * @param connectionId the connection
     */
    void refreshAccess(String connectionId);

    /**
     * Reaches the ledger through {@code LedgerWriteService}.
     *
     * @param channel a channel to the ledger
     * @return the ledger's positions
     */
    static LedgerPositions over(Channel channel) {
        LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger = LedgerWriteServiceGrpc.newBlockingStub(channel);
        return new LedgerPositions() {
            @Override
            public long take() {
                return ledger.takePosition(TakePositionRequest.getDefaultInstance()).getPosition();
            }

            @Override
            public void refreshAccess(String connectionId) {
                String token = "";
                do {
                    token = ledger.refreshAccess(RefreshAccessRequest.newBuilder().setConnectionId(connectionId)
                            .setPageToken(token).build()).getNextPageToken();
                } while (!token.isEmpty());
            }
        };
    }
}
