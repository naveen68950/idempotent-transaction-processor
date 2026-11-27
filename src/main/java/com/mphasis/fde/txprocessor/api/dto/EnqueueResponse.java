package com.mphasis.fde.txprocessor.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record EnqueueResponse(
        String status,
        String message,
        int enqueuedCount,
        String transactionId,
        Instant timestamp
) {

    public static EnqueueResponse single(String transactionId) {
        return new EnqueueResponse(
                "RECEIVED",
                "Transaction enqueued for asynchronous background processing",
                1,
                transactionId,
                Instant.now()
        );
    }

    public static EnqueueResponse batch(int count) {
        return new EnqueueResponse(
                "RECEIVED",
                "Batch enqueued for asynchronous background processing",
                count,
                null,
                Instant.now()
        );
    }
}