package com.mphasis.fde.txprocessor.domain;

import java.math.BigDecimal;
import java.time.Instant;

public record LedgerEntry(
        String transactionId,
        String accountId,
        TransactionType transactionType,
        BigDecimal amount,
        String currency,
        BigDecimal balanceAfter,
        Instant processedAt
) {
}