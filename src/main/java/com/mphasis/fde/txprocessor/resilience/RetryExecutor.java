package com.mphasis.fde.txprocessor.resilience;

import com.mphasis.fde.txprocessor.config.ProcessorProperties;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import com.mphasis.fde.txprocessor.observability.LogMaskingUtil;
import com.mphasis.fde.txprocessor.observability.ProcessingMetricsCollector;
import com.mphasis.fde.txprocessor.store.IdempotencyStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class RetryExecutor {

    private static final Logger log = LoggerFactory.getLogger(RetryExecutor.class);

    private final DownstreamProcessingGateway gateway;
    private final IdempotencyStore idempotencyStore;
    private final ProcessingMetricsCollector metricsCollector;
    private final ProcessorProperties properties;

    public RetryExecutor(
            DownstreamProcessingGateway gateway,
            IdempotencyStore idempotencyStore,
            ProcessingMetricsCollector metricsCollector,
            ProcessorProperties properties
    ) {
        this.gateway = gateway;
        this.idempotencyStore = idempotencyStore;
        this.metricsCollector = metricsCollector;
        this.properties = properties;
    }

    public int executeWithRetry(TransactionRequest request) {
        int maxRetries = Math.max(1, properties.getMaxRetries());
        long baseDelayMs = Math.max(0L, properties.getRetryDelayMs());
        int attempt = 0;

        while (true) {
            attempt++;
            try {
                gateway.execute(request);
                return attempt;
            } catch (TransientProcessingException ex) {
                if (attempt >= maxRetries) {
                    throw new RetryExhaustedException(
                            "Exhausted " + maxRetries + " attempts for " + request.transactionId() + ": " + ex.getMessage(),
                            attempt,
                            ex
                    );
                }

                metricsCollector.incrementRetries();
                String retryReason = "Transient failure on attempt " + attempt + "; retrying (" + ex.getMessage() + ")";
                idempotencyStore.updateStatus(
                        request.transactionId(),
                        TransactionStatus.RETRY_PENDING,
                        retryReason,
                        attempt
                );
                metricsCollector.updateTransactionStatus(request.transactionId(), TransactionStatus.RETRY_PENDING);

                log.warn(
                        "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} attempt={} reason={}",
                        request.transactionId(),
                        request.requestId(),
                        LogMaskingUtil.maskAccountId(request.accountId()),
                        request.sequenceNumber(),
                        TransactionStatus.RETRY_PENDING,
                        attempt,
                        ex.getMessage()
                );
                sleepBackoff(baseDelayMs * attempt);
            }
        }
    }

    private void sleepBackoff(long delayMs) {
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Retry backoff interrupted", ie);
        }
    }
}