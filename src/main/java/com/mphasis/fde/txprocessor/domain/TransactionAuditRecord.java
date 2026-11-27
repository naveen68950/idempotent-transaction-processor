package com.mphasis.fde.txprocessor.domain;

import java.math.BigDecimal;
import java.time.Instant;

public record TransactionAuditRecord(
        String transactionId,
        String requestId,
        String accountId,
        TransactionType transactionType,
        BigDecimal amount,
        String currency,
        Integer sequenceNumber,
        TransactionStatus status,
        String statusReason,
        int attemptCount,
        Instant createdAt,
        Instant updatedAt
) {

    public static TransactionAuditRecord fromRequest(
            TransactionRequest request,
            TransactionStatus initialStatus,
            String statusReason
    ) {
        Instant now = Instant.now();
        return new TransactionAuditRecord(
                request.transactionId(),
                request.requestId(),
                request.accountId(),
                request.transactionType(),
                request.amount(),
                request.currency(),
                request.sequenceNumber(),
                initialStatus,
                statusReason,
                0,
                now,
                now
        );
    }

    public TransactionAuditRecord withStatus(
            TransactionStatus newStatus,
            String newStatusReason,
            int newAttemptCount
    ) {
        return new TransactionAuditRecord(
                this.transactionId,
                this.requestId,
                this.accountId,
                this.transactionType,
                this.amount,
                this.currency,
                this.sequenceNumber,
                newStatus,
                newStatusReason,
                newAttemptCount,
                this.createdAt,
                Instant.now()
        );
    }
}