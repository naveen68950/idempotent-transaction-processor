package com.mphasis.fde.txprocessor.worker;

import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.service.TransactionProcessingService;
import com.mphasis.fde.txprocessor.store.IdempotencyStore;
import com.mphasis.fde.txprocessor.validation.ValidationResult;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class BackgroundTransactionWorker {

    private static final Logger log = LoggerFactory.getLogger(BackgroundTransactionWorker.class);

    private record WorkItem(TransactionRequest request, ValidationResult validationFailure) {

        static WorkItem process(TransactionRequest request) {
            return new WorkItem(request, null);
        }

        static WorkItem validationFailure(TransactionRequest request, ValidationResult validationFailure) {
            return new WorkItem(request, validationFailure);
        }
    }

    private final TransactionProcessingService processingService;
    private final IdempotencyStore idempotencyStore;
    private final BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
    private final ExecutorService executorService;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Object idleLock = new Object();
    private int pendingWorkCount = 0;

    public BackgroundTransactionWorker(
            TransactionProcessingService processingService,
            IdempotencyStore idempotencyStore
    ) {
        this.processingService = processingService;
        this.idempotencyStore = idempotencyStore;
        this.executorService = Executors.newSingleThreadExecutor(runnable -> {
            Thread workerThread = new Thread(runnable, "tx-processor-worker");
            workerThread.setDaemon(true);
            return workerThread;
        });
    }

    @PostConstruct
    public void start() {
        if (running.compareAndSet(false, true)) {
            executorService.submit(this::consumeLoop);
            log.info("event=WORKER_STARTED thread=tx-processor-worker");
        }
    }

    public void enqueue(TransactionRequest request) {
        if (request != null && processingService.validateRequest(request).valid()) {
            idempotencyStore.recordReceivedIfAbsent(request);
        }
        synchronized (idleLock) {
            pendingWorkCount++;
        }
        queue.offer(WorkItem.process(request));
    }

    public void enqueueValidationFailure(TransactionRequest request, ValidationResult validation) {
        synchronized (idleLock) {
            pendingWorkCount++;
        }
        queue.offer(WorkItem.validationFailure(request, validation));
    }

    public int enqueueBatch(List<TransactionRequest> requests) {
        if (requests == null || requests.isEmpty()) {
            return 0;
        }
        for (TransactionRequest request : requests) {
            enqueue(request);
        }
        return requests.size();
    }

    public boolean awaitIdle(long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        synchronized (idleLock) {
            while (pendingWorkCount > 0) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    return false;
                }
                try {
                    idleLock.wait(remaining);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }
    }

    public void clearPendingAndAwaitIdle(long timeoutMs) {
        List<WorkItem> drained = new ArrayList<>();
        queue.drainTo(drained);
        synchronized (idleLock) {
            pendingWorkCount = Math.max(0, pendingWorkCount - drained.size());
            if (pendingWorkCount == 0) {
                idleLock.notifyAll();
            }
        }
        awaitIdle(timeoutMs);
    }

    public int getQueueSize() {
        return queue.size();
    }

    private void consumeLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                WorkItem item = queue.take();
                try {
                    if (item.validationFailure() != null) {
                        processingService.recordSingleValidationFailure(item.request(), item.validationFailure());
                    } else {
                        processingService.process(item.request());
                    }
                } catch (Exception ex) {
                    String txnId = item.request() != null ? item.request().transactionId() : "NULL";
                    log.error(
                            "event=WORKER_PROCESSING_ERROR transactionId={} message={}",
                            txnId,
                            ex.getMessage(),
                            ex
                    );
                } finally {
                    markWorkItemComplete();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        log.info("event=WORKER_STOPPED thread=tx-processor-worker");
    }

    private void markWorkItemComplete() {
        synchronized (idleLock) {
            if (pendingWorkCount > 0) {
                pendingWorkCount--;
            }
            if (pendingWorkCount == 0) {
                idleLock.notifyAll();
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        executorService.shutdownNow();
        try {
            if (!executorService.awaitTermination(3, TimeUnit.SECONDS)) {
                log.warn("event=WORKER_SHUTDOWN_TIMEOUT thread=tx-processor-worker");
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}