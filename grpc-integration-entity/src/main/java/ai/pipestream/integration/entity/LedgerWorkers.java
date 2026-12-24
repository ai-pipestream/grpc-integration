package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Workers that do what the ledger says is due, one for each sink binding or
 * hook of the catalog, so one that is slow delays no other. The assignments
 * are read again and the workers woken on every row the ledger writes, and
 * at least once per poll interval. A round that fails pauses its worker for
 * the RetryInfo delay of the failure, or for a backoff that doubles with
 * each failure in a row. How a worker stands is kept in memory, for as long
 * as the worker lives.
 *
 * @param <A> what a worker is assigned; a round ends early when it changes
 */
abstract class LedgerWorkers<A> implements AutoCloseable {

    /** Longest time between two readings of the assignments. */
    static final Duration DEFAULT_POLL = Duration.ofSeconds(30);

    /**
     * A streak of failed tries: when the first failed, how many have, how the last one ended, when the worker tries
     * again, and the wait after that.
     */
    record Pause(Instant since, int tries, com.google.rpc.Status failure, Instant until, Duration next) {
    }

    /** How a worker stands: the pause it is in and when it last did a piece of its work, each null for none. */
    record Standing(Pause pause, Instant doneAt) {
    }

    /** A sink, hook or connector that did not answer in time. */
    static final class Overdue extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Overdue(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final System.Logger log = System.getLogger(getClass().getName());
    private final String name;
    private final LedgerServiceGrpc.LedgerServiceStub ledgerWatch;
    private final Duration poll;
    private final Map<String, Worker> workers = new ConcurrentHashMap<>();
    private final Semaphore wake = new Semaphore(0);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Context.CancellableContext context = Context.ROOT.withCancellation();
    private volatile boolean started;
    private volatile boolean closed;

    /**
     * Creates the workers; nothing is done until {@link #start}.
     *
     * @param name what a worker works for, as the log names it
     * @param ledgerWatch the ledger's async stub, watched for the rows written
     * @param poll the longest time between two readings of the assignments
     */
    LedgerWorkers(String name, LedgerServiceGrpc.LedgerServiceStub ledgerWatch, Duration poll) {
        this.name = name;
        this.ledgerWatch = ledgerWatch;
        this.poll = poll;
    }

    /**
     * Reads what the workers are assigned now.
     *
     * @return the assignments by the id of their worker; a worker without one stops
     */
    abstract Map<String, A> assignments();

    /**
     * Does what is due for one worker. An exception pauses the worker.
     *
     * @param worker the worker, told of each piece of work done and asked whether to go on
     * @param assignment what it is assigned
     */
    abstract void round(Worker worker, A assignment);

    /** Runs once after {@link #start}, before the first round. */
    void prepare() {
    }

    /** Prepares, then works until closed. */
    void start() {
        started = true;
        executor.execute(() -> {
            prepare();
            watchLedger();
            loop();
        });
    }

    /** Stops the workers; what one was doing is done again later. */
    @Override
    public void close() {
        closed = true;
        context.cancel(null);
        wake.release();
        workers.values().forEach(Worker::wake);
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.log(System.Logger.Level.WARNING, "the {0} workers did not stop in 10 seconds", name);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * True once the workers are closed: a call that failed since says nothing about the work.
     *
     * @return whether {@link #close} was called
     */
    boolean closed() {
        return closed;
    }

    /**
     * The context the workers' calls run in, cancelled when they are closed.
     *
     * @return a context of one call, for the caller to cancel
     */
    Context.CancellableContext call() {
        return context.withCancellation();
    }

    /** Reads the assignments and wakes the workers on every row the ledger writes and once per poll interval. */
    private void loop() {
        while (!closed) {
            wake.drainPermits();
            if (assign()) {
                workers.values().forEach(Worker::wake);
            }
            try {
                boolean woken = wake.tryAcquire(poll.toMillis(), TimeUnit.MILLISECONDS);
                log.log(System.Logger.Level.TRACE, "next {0} round, woken: {1}", name, woken);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Wakes the loop on every row the ledger writes, and once a second after
     * the watch opens for the rows written while the call was on its way;
     * opens the watch again a second after it fails.
     */
    private void watchLedger() {
        if (closed) {
            return;
        }
        executor.execute(() -> {
            try {
                Thread.sleep(Retries.FIRST_BACKOFF.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            wake.release();
        });
        context.run(() -> ledgerWatch.watch(WatchRequest.newBuilder().setLiveOnly(true).build(),
                new StreamObserver<WatchResponse>() {
            @Override
            public void onNext(WatchResponse written) {
                wake.release();
            }

            @Override
            public void onError(Throwable failure) {
                reopen();
            }

            @Override
            public void onCompleted() {
                reopen();
            }
        }));
    }

    private void reopen() {
        if (closed) {
            return;
        }
        wake.release();
        executor.execute(() -> {
            try {
                Thread.sleep(Retries.FIRST_BACKOFF.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            watchLedger();
        });
    }

    /** One round of every worker that is not paused, on the calling thread. */
    void runDue() {
        if (assign()) {
            workers.values().stream().sorted(Comparator.comparing((Worker worker) -> worker.id))
                    .forEach(Worker::attempt);
        }
    }

    /**
     * The wait after the next failure of a paused worker.
     *
     * @param id the worker
     * @return the next wait, or empty when the worker is not paused
     */
    Optional<Duration> backoff(String id) {
        return standing(id).map(Standing::pause).map(Pause::next);
    }

    /**
     * How a worker stands.
     *
     * @param id the worker
     * @return its standing, or empty when there is no such worker
     */
    Optional<Standing> standing(String id) {
        Worker worker = workers.get(id);
        return worker == null ? Optional.empty() : Optional.of(worker.standing);
    }

    /**
     * Reads the assignments, gives each its worker, and stops the workers
     * that have none.
     *
     * @return false when the assignments could not be read
     */
    private synchronized boolean assign() {
        Map<String, A> assignments;
        try {
            assignments = assignments();
        } catch (RuntimeException e) {
            log.log(System.Logger.Level.WARNING, "reading what each {0} does failed: {1}", name, e.toString());
            return false;
        }
        assignments.forEach((id, assignment) -> {
            Worker worker = workers.computeIfAbsent(id, Worker::new);
            if (!assignment.equals(worker.assignment)) {
                worker.assignment = assignment;
            }
            if (started && !closed && !worker.running) {
                worker.running = true;
                executor.execute(worker::run);
            }
        });
        workers.values().removeIf(worker -> {
            if (assignments.containsKey(worker.id)) {
                return false;
            }
            worker.stopped = true;
            worker.wake();
            return true;
        });
        return true;
    }

    /**
     * True when a failed call says nothing about the row it was made for: the row stays due and the worker pauses.
     *
     * @param failure the failure
     * @return whether the call is made again without limit
     */
    static boolean waits(StatusRuntimeException failure) {
        return Retries.retryable(failure.getStatus()) || GrpcTransport.callerRefused(failure);
    }

    /**
     * A time as the contract holds it.
     *
     * @param at the time
     * @return the same time
     */
    static Timestamp timestamp(Instant at) {
        return Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build();
    }

    /** The code and message of what ended a round, without its details and its cause. */
    private static com.google.rpc.Status status(RuntimeException failure) {
        Status status = switch (failure) {
            case StatusRuntimeException answered -> answered.getStatus();
            case Overdue overdue -> Status.DEADLINE_EXCEEDED.withDescription(overdue.getMessage());
            default -> Status.INTERNAL.withDescription(failure.getMessage() == null
                    ? failure.getClass().getSimpleName() : failure.getMessage());
        };
        String message = status.getDescription();
        return com.google.rpc.Status.newBuilder().setCode(status.getCode().value())
                .setMessage(message == null ? "" : message).build();
    }

    /** Works for one id: rounds on its own thread once started, never two at a time. */
    final class Worker {

        private final String id;
        private final Semaphore due = new Semaphore(0);
        private final ReentrantLock round = new ReentrantLock();
        private volatile A assignment;
        /** Written by the round in progress alone. */
        private volatile Standing standing = new Standing(null, null);
        private volatile boolean stopped;
        private boolean running;

        private Worker(String id) {
            this.id = id;
        }

        /** Asks for a round once the one in progress has ended. */
        void wake() {
            due.release();
        }

        /** Runs a round whenever the worker is woken, and when a pause ends. */
        private void run() {
            while (!halted()) {
                due.drainPermits();
                attempt();
                try {
                    Pause paused = standing.pause();
                    if (paused == null) {
                        due.acquire();
                    } else {
                        long left = Duration.between(Instant.now(), paused.until()).toMillis();
                        if (left > 0) {
                            due.tryAcquire(left, TimeUnit.MILLISECONDS);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }

        /** One round, unless the worker is paused; a failure of the round pauses it. */
        private void attempt() {
            round.lock();
            try {
                Pause paused = standing.pause();
                A current = assignment;
                if (halted() || current == null
                        || (paused != null && Instant.now().isBefore(paused.until()))) {
                    return;
                }
                try {
                    LedgerWorkers.this.round(this, current);
                    lift();
                } catch (RuntimeException e) {
                    pause(paused, e);
                }
            } finally {
                round.unlock();
            }
        }

        /** True once the workers are closed or this one has no assignment. */
        private boolean halted() {
            return closed || stopped;
        }

        /**
         * True when a round must end: the worker is halted, or what it is assigned changed.
         *
         * @param current what the round was given
         * @return whether to end it
         */
        boolean superseded(A current) {
            return halted() || assignment != current;
        }

        /** Ends the streak of failed tries, if there is one. */
        void lift() {
            standing = new Standing(null, standing.doneAt());
        }

        /** Keeps the time of a piece of work done, and ends the streak of failed tries. */
        void done() {
            standing = new Standing(null, Instant.now());
        }

        /**
         * Pauses the worker after a failure of its round.
         *
         * @param last the pause the round began in, which the wait goes on from; null for none
         * @param failure what ended the round
         */
        private void pause(Pause last, RuntimeException failure) {
            if (halted()) {
                return;
            }
            Duration backoff = last == null ? Retries.FIRST_BACKOFF : last.next();
            Duration wait = failure instanceof StatusRuntimeException status ? Retries.delay(status).orElse(backoff)
                    : backoff;
            log.log(System.Logger.Level.WARNING, name + " {0} is paused for {1} after {2}", id, wait,
                    failure instanceof StatusRuntimeException ? failure.getMessage()
                            : failure.getClass().getSimpleName() + ": " + failure.getMessage());
            Instant now = Instant.now();
            // None when the round had done a piece of work before it failed.
            Pause streak = standing.pause();
            standing = new Standing(new Pause(streak == null ? now : streak.since(),
                    streak == null ? 1 : streak.tries() + 1, status(failure), now.plus(wait), Retries.next(backoff)),
                    standing.doneAt());
        }
    }
}
