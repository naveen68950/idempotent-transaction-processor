package com.mphasis.fde.txprocessor.store;

import com.mphasis.fde.txprocessor.domain.TransactionAuditRecord;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Repository
public class InMemoryIdempotencyStore implements IdempotencyStore {

    private final ConcurrentHashMap<String, TransactionAuditRecord> records = new ConcurrentHashMap<>();

    @Override
    public void recordReceivedIfAbsent(TransactionRequest request) {
        if (request == null || isBlank(request.transactionId())) {
            return;
        }
        records.putIfAbsent(
                request.transactionId(),
                TransactionAuditRecord.fromRequest(request, TransactionStatus.RECEIVED, "Enqueued for background processing")
        );
    }

    @Override
    public boolean tryClaimForProcessing(TransactionRequest request) {
        if (request == null || isBlank(request.transactionId())) {
            return false;
        }
        AtomicBoolean claimed = new AtomicBoolean(false);
        records.compute(request.transactionId(), (id, existing) -> {
            if (existing == null) {
                claimed.set(true);
                return TransactionAuditRecord.fromRequest(
                        request,
                        TransactionStatus.PROCESSING,
                        "Claimed for processing"
                );
            }
            if (existing.status() == TransactionStatus.RECEIVED) {
                claimed.set(true);
                return existing.withStatus(
                        TransactionStatus.PROCESSING,
                        "Claimed for processing",
                        existing.attemptCount()
                );
            }
            // Already PROCESSING, PENDING, RETRY_PENDING, PROCESSED, or FAILED — preserve untouched
            return existing;
        });
        return claimed.get();
    }

    @Override
    public void recordValidationFailure(TransactionRequest request, String statusReason) {
        if (request == null || isBlank(request.transactionId())) {
            return;
        }
        records.putIfAbsent(
                request.transactionId(),
                TransactionAuditRecord.fromRequest(request, TransactionStatus.FAILED, statusReason)
        );
    }

    @Override
    public void updateStatus(String transactionId, TransactionStatus status, String statusReason, int attemptCount) {
        if (isBlank(transactionId)) {
            return;
        }
        records.computeIfPresent(transactionId, (id, existing) ->
                existing.withStatus(status, statusReason, attemptCount)
        );
    }

    @Override
    public Optional<TransactionAuditRecord> findByTransactionId(String transactionId) {
        if (isBlank(transactionId)) {
            return Optional.empty();
        }
        return Optional.ofNullable(records.get(transactionId));
    }

    @Override
    public Collection<TransactionAuditRecord> findAll() {
        return List.copyOf(records.values());
    }

    @Override
    public void clear() {
        records.clear();
    }

    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}