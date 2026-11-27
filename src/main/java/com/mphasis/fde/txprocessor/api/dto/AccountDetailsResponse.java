package com.mphasis.fde.txprocessor.api.dto;

import com.mphasis.fde.txprocessor.domain.LedgerEntry;

import java.math.BigDecimal;
import java.util.List;

public record AccountDetailsResponse(
        String accountId,
        BigDecimal currentBalance,
        int transactionCount,
        List<LedgerEntry> transactions
) {
}