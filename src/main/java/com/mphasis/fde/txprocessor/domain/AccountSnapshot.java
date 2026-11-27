package com.mphasis.fde.txprocessor.domain;

import java.math.BigDecimal;
import java.util.List;

public record AccountSnapshot(
        String accountId,
        BigDecimal currentBalance,
        List<LedgerEntry> ledgerEntries
) {

    public AccountSnapshot {
        ledgerEntries = ledgerEntries == null ? List.of() : List.copyOf(ledgerEntries);
    }
}