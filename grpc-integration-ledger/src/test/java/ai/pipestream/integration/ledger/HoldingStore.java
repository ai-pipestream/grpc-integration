package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.ListAssetsRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * A store that counts what the ledger reads and writes in each hold of its
 * lock, makes other threads wait for the lock during a chosen hold, and
 * fails a chosen write.
 */
final class HoldingStore extends ForwardingStore {

    /**
     * One hold of the lock.
     *
     * @param thread the thread that had the lock
     * @param rows the entries the store answered and the rows it stored
     * @param steps what the step counter counted
     */
    record Hold(Thread thread, int rows, int steps) {
    }

    private final IntSupplier counter;
    private final List<Hold> holds = new ArrayList<>();
    private final List<Throwable> failures = new CopyOnWriteArrayList<>();
    private final List<Thread> started = new ArrayList<>();
    private int rows;
    private final Map<Integer, List<Thread>> queued = new HashMap<>();
    private int putsUntilFailure = Integer.MAX_VALUE;

    HoldingStore(LedgerStore store) {
        this(store, () -> 0);
    }

    /** Counts steps with a counter of the store's own. */
    HoldingStore(LedgerStore store, IntSupplier counter) {
        super(store);
        this.counter = counter;
    }

    /** Forgets the holds counted so far. */
    void reset() {
        holds.clear();
    }

    /** The holds since the last reset, in order. */
    List<Hold> holds() {
        return holds;
    }

    /** Makes the store fail one put, after a number of them that work. */
    void failAfter(int puts) {
        putsUntilFailure = puts;
    }

    /** Lets every put work again. */
    void repair() {
        putsUntilFailure = Integer.MAX_VALUE;
    }

    /**
     * Runs a call on a thread of its own that waits for the lock from within
     * a hold, so it is the next to have it. Calls queued in one hold have it
     * in the order they were queued.
     *
     * @param hold how many holds from now the hold is; 0 is the next
     * @param call the call
     */
    void queueDuring(int hold, Runnable call) {
        queued.computeIfAbsent(holds.size() + hold, key -> new ArrayList<>()).add(new Thread(() -> {
            try {
                call.run();
            } catch (Throwable t) {
                failures.add(t);
            }
        }));
    }

    /** Waits for the calls that were queued; fails when one was not, or when it failed. */
    void joinQueued() throws InterruptedException {
        for (Thread thread : started) {
            thread.join();
        }
        if (!failures.isEmpty()) {
            throw new AssertionError("a queued call failed", failures.get(0));
        }
        if (!queued.isEmpty()) {
            throw new AssertionError("the holds " + queued.keySet() + " to queue a call in never came");
        }
    }

    /** The holds the queued calls had, by their place among all holds. */
    List<Integer> holdsOfQueued() {
        return IntStream.range(0, holds.size()).filter(hold -> started.contains(holds.get(hold).thread()))
                .boxed().toList();
    }

    @Override
    public <T> T atomic(Supplier<T> work) {
        rows = 0;
        int before = counter.getAsInt();
        List<Thread> waiting = queued.remove(holds.size());
        for (Thread thread : waiting == null ? List.<Thread>of() : waiting) {
            started.add(thread);
            thread.start();
            while (LockSupport.getBlocker(thread) == null && thread.isAlive()) {
                Thread.onSpinWait();
            }
        }
        try {
            return super.atomic(work);
        } finally {
            holds.add(new Hold(Thread.currentThread(), rows, counter.getAsInt() - before));
        }
    }

    private <T> List<T> counted(List<T> read) {
        rows += read.size();
        return read;
    }

    @Override
    public void put(Asset row) {
        if (putsUntilFailure-- == 0) {
            throw new IllegalStateException("the disk is full");
        }
        rows++;
        super.put(row);
    }

    @Override
    public List<Asset> history(String assetId, int offset, int limit) {
        return counted(super.history(assetId, offset, limit));
    }

    @Override
    public List<Listed> after(String assetId, ListAssetsRequest filter, int limit) {
        return counted(super.after(assetId, filter, limit));
    }

    @Override
    public List<String> dependents(String parentId, String assetId, int limit) {
        return counted(super.dependents(parentId, assetId, limit));
    }

    @Override
    public List<Seen> unseen(String connectionId, String scopeId, String kind, long seenPosition,
            long beginPosition, int limit) {
        return counted(super.unseen(connectionId, scopeId, kind, seenPosition, beginPosition, limit));
    }

    @Override
    public List<Asset> guarded(String controlId, String connectionId, long position, int limit) {
        return counted(super.guarded(controlId, connectionId, position, limit));
    }

    @Override
    public List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        return counted(super.versions(connectionId, rowVersion, kinds, limit));
    }
}
