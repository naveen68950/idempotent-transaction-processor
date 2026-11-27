package com.mphasis.fde.txprocessor.store;

import com.mphasis.fde.txprocessor.domain.TransactionAuditRecord;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;

import java.util.Collection;
import java.util.Optional;

public interface IdempotencyStore {

    /**
     * Records initial RECEIVED state when a valid request is enqueued, only if the
     * transactionId is not already present in the store.
     */
    void recordReceivedIfAbsent(TransactionRequest request);

    /**
     * Atomically claims a transactionId for execution.
     * Succeeds only if the transactionId is absent or currently in RECEIVED state.
     * Never overwrites PROCESSING, PENDING, RETRY_PENDING, PROCESSED, or FAILED records.
     */
    boolean tryClaimForProcessing(TransactionRequest request);

    /**
     * Records a validation failure for a transactionId only if it is absent from the store.
     * Preserves already queued (RECEIVED), in-flight (PROCESSING/PENDING/RETRY_PENDING),
     * PROCESSED, or previously FAILED records if a malformed request shares the same transactionId.
     */
    void recordValidationFailure(TransactionRequest request, String statusReason);

    void updateStatus(String transactionId, TransactionStatus status, String statusReason, int attemptCount);

    Optional<TransactionAuditRecord> findByTransactionId(String transactionId);

    Collection<TransactionAuditRecord> findAll();

    void clear();
}