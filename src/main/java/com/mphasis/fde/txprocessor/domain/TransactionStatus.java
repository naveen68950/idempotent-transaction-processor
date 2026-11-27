package com.mphasis.fde.txprocessor.domain;

public enum TransactionStatus {
    RECEIVED,
    PROCESSING,
    PENDING,
    RETRY_PENDING,
    PROCESSED,
    DUPLICATE,
    FAILED
}