package com.mphasis.fde.txprocessor.domain;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

public record ProcessingSummary(
        int totalReceived,
        Map<TransactionStatus, Long> countsByStatus,
        int totalRetriesPerformed,
        int nextExpectedSequence,
        List<Integer> missingSequences,
        List<String> pendingBufferedTransactionIds,
        List<FailedTransactionDetail> failedRecords,
        Map<String, BigDecimal> finalAccountBalances
) {
}