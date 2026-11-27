package com.mphasis.fde.txprocessor.domain;

import java.math.BigDecimal;
import java.time.Instant;

public record TransactionRequest(
        String transactionId,
        String requestId,
        Integer sequenceNumber,
        String accountId,
        TransactionType transactionType,
        BigDecimal amount,
        String currency,
        Instant eventTime
) {
}