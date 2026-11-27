package com.mphasis.fde.txprocessor.observability;

import com.mphasis.fde.txprocessor.domain.FailedTransactionDetail;
import com.mphasis.fde.txprocessor.domain.ProcessingSummary;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class ProcessingMetricsCollector {

    private final AtomicInteger totalReceived = new AtomicInteger(0);
    private final AtomicInteger totalRetries = new AtomicInteger(0);
    private final AtomicLong duplicateCount = new AtomicLong(0);
    private final AtomicInteger anonymousFailureCounter = new AtomicInteger(0);
    private final ConcurrentHashMap<String, TransactionStatus> transactionStatuses = new ConcurrentHashMap<>();
    private final Object failureLock = new Object();
    private final Map<String, FailedTransactionDetail> failedRecordsByKey = new LinkedHashMap<>();

    public void recordReceived(TransactionRequest request) {
        totalReceived.incrementAndGet();
        if (request != null && !isBlank(request.transactionId())) {
            transactionStatuses.putIfAbsent(request.transactionId(), TransactionStatus.RECEIVED);
        }
    }

    public void updateTransactionStatus(String transactionId, TransactionStatus status) {
        if (!isBlank(transactionId)) {
            transactionStatuses.put(transactionId, status);
        }
    }

    public void recordDuplicate(TransactionRequest request) {
        duplicateCount.incrementAndGet();
    }

    public void incrementRetries() {
        totalRetries.incrementAndGet();
    }

    public void recordFailure(TransactionRequest request, String reason) {
        synchronized (failureLock) {
            if (request == null || isBlank(request.transactionId())) {
                String syntheticKey = "INVALID-" + anonymousFailureCounter.incrementAndGet();
                transactionStatuses.put(syntheticKey, TransactionStatus.FAILED);
                failedRecordsByKey.put(syntheticKey, new FailedTransactionDetail(
                        request != null ? request.transactionId() : "UNKNOWN",
                        request != null ? request.requestId() : "UNKNOWN",
                        request != null ? request.sequenceNumber() : null,
                        reason
                ));
                return;
            }

            String txnId = request.transactionId();
            TransactionStatus current = transactionStatuses.get(txnId);
            if (current == TransactionStatus.PROCESSED || current == TransactionStatus.PENDING) {
                // Preserve PROCESSED/PENDING status if a malformed request shares the same transactionId
                String syntheticKey = txnId + "-INVALID";
                transactionStatuses.put(syntheticKey, TransactionStatus.FAILED);
                failedRecordsByKey.putIfAbsent(syntheticKey, new FailedTransactionDetail(
                        txnId,
                        request.requestId(),
                        request.sequenceNumber(),
                        reason
                ));
                return;
            }

            transactionStatuses.put(txnId, TransactionStatus.FAILED);
            failedRecordsByKey.putIfAbsent(txnId, new FailedTransactionDetail(
                    txnId,
                    request.requestId(),
                    request.sequenceNumber(),
                    reason
            ));
        }
    }

    public int getTotalRetriesPerformed() {
        return totalRetries.get();
    }

    public ProcessingSummary buildSummary(
            int nextExpectedSequence,
            List<Integer> missingSequences,
            List<String> pendingBufferedTransactionIds,
            Map<String, BigDecimal> finalBalances
    ) {
        Map<TransactionStatus, Long> counts = new LinkedHashMap<>();
        counts.put(TransactionStatus.PROCESSED, 0L);
        counts.put(TransactionStatus.PENDING, 0L);
        counts.put(TransactionStatus.DUPLICATE, duplicateCount.get());
        counts.put(TransactionStatus.RETRY_PENDING, 0L);
        counts.put(TransactionStatus.FAILED, 0L);

        for (TransactionStatus status : transactionStatuses.values()) {
            counts.merge(status, 1L, Long::sum);
        }

        List<FailedTransactionDetail> failedSnapshot;
        synchronized (failureLock) {
            failedSnapshot = List.copyOf(failedRecordsByKey.values());
        }

        return new ProcessingSummary(
                totalReceived.get(),
                Collections.unmodifiableMap(counts),
                totalRetries.get(),
                nextExpectedSequence,
                List.copyOf(missingSequences),
                List.copyOf(pendingBufferedTransactionIds),
                failedSnapshot,
                Map.copyOf(finalBalances)
        );
    }

    public void reset() {
        totalReceived.set(0);
        totalRetries.set(0);
        duplicateCount.set(0);
        anonymousFailureCounter.set(0);
        transactionStatuses.clear();
        synchronized (failureLock) {
            failedRecordsByKey.clear();
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}