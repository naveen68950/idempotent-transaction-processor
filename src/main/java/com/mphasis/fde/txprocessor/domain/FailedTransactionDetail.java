package com.mphasis.fde.txprocessor.domain;

public record FailedTransactionDetail(
        String transactionId,
        String requestId,
        Integer sequenceNumber,
        String reason
) {
}