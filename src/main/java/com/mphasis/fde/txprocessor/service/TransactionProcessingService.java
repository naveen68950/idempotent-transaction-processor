package com.mphasis.fde.txprocessor.service;

import com.mphasis.fde.txprocessor.domain.LedgerEntry;
import com.mphasis.fde.txprocessor.domain.ProcessingSummary;
import com.mphasis.fde.txprocessor.domain.TransactionAuditRecord;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import com.mphasis.fde.txprocessor.observability.LogMaskingUtil;
import com.mphasis.fde.txprocessor.observability.ProcessingMetricsCollector;
import com.mphasis.fde.txprocessor.ordering.SequenceOrderingManager;
import com.mphasis.fde.txprocessor.ordering.SequenceOrderingManager.OrderingDecision;
import com.mphasis.fde.txprocessor.ordering.SequenceOrderingManager.SequenceSnapshot;
import com.mphasis.fde.txprocessor.resilience.RetryExecutor;
import com.mphasis.fde.txprocessor.resilience.RetryExhaustedException;
import com.mphasis.fde.txprocessor.store.AccountLedgerStore;
import com.mphasis.fde.txprocessor.store.IdempotencyStore;
import com.mphasis.fde.txprocessor.validation.TransactionValidator;
import com.mphasis.fde.txprocessor.validation.ValidationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

@Service
public class TransactionProcessingService {

    private static final Logger log = LoggerFactory.getLogger(TransactionProcessingService.class);

    private final TransactionValidator validator;
    private final IdempotencyStore idempotencyStore;
    private final AccountLedgerStore ledgerStore;
    private final SequenceOrderingManager orderingManager;
    private final RetryExecutor retryExecutor;
    private final ProcessingMetricsCollector metricsCollector;

    public TransactionProcessingService(
            TransactionValidator validator,
            IdempotencyStore idempotencyStore,
            AccountLedgerStore ledgerStore,
            SequenceOrderingManager orderingManager,
            RetryExecutor retryExecutor,
            ProcessingMetricsCollector metricsCollector
    ) {
        this.validator = validator;
        this.idempotencyStore = idempotencyStore;
        this.ledgerStore = ledgerStore;
        this.orderingManager = orderingManager;
        this.retryExecutor = retryExecutor;
        this.metricsCollector = metricsCollector;
    }

    public ValidationResult validateRequest(TransactionRequest request) {
        return validator.validate(request);
    }

    /**
     * Executed asynchronously on tx-processor-worker after single-transaction synchronous
     * HTTP validation rejects an invalid payload (400 Bad Request), ensuring audit recording
     * and sequence watermark unblocking remain serialized on the background worker thread.
     */
    public void recordSingleValidationFailure(TransactionRequest request, ValidationResult validation) {
        metricsCollector.recordReceived(request);
        handleValidationFailure(request, validation);
    }

    public ProcessingSummary processBatch(List<TransactionRequest> requests) {
        if (requests != null) {
            for (TransactionRequest request : requests) {
                process(request);
            }
        }
        return generateSummary();
    }

    public TransactionStatus process(TransactionRequest request) {
        metricsCollector.recordReceived(request);

        String txnId = request != null ? request.transactionId() : "NULL";
        String reqId = request != null ? request.requestId() : "NULL";
        String maskedAccount = request != null ? LogMaskingUtil.maskAccountId(request.accountId()) : "****";
        Integer seq = request != null ? request.sequenceNumber() : null;

        log.info(
                "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={}",
                txnId, reqId, maskedAccount, seq, TransactionStatus.RECEIVED
        );

        // 1. Validate mandatory fields and domain bounds
        ValidationResult validation = validator.validate(request);
        if (!validation.valid()) {
            handleValidationFailure(request, validation);
            return TransactionStatus.FAILED;
        }

        // 2. Atomic idempotency claim by business transactionId (preserves existing PROCESSED/PENDING state)
        boolean claimed = idempotencyStore.tryClaimForProcessing(request);
        if (!claimed) {
            metricsCollector.recordDuplicate(request);
            log.info(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} reason=DuplicateTransactionId",
                    request.transactionId(), request.requestId(), maskedAccount, request.sequenceNumber(), TransactionStatus.DUPLICATE
            );
            return TransactionStatus.DUPLICATE;
        }

        // 3. Out-of-order check (Option A: Global Sequence Tracker)
        OrderingDecision decision = orderingManager.shouldProcessNowOrBuffer(request);
        if (decision == OrderingDecision.BUFFERED) {
            int waitingFor = orderingManager.getExpectedSequence();
            String pendingReason = "Waiting for sequence " + waitingFor + " (received sequence " + request.sequenceNumber() + ")";
            idempotencyStore.updateStatus(request.transactionId(), TransactionStatus.PENDING, pendingReason, 0);
            metricsCollector.updateTransactionStatus(request.transactionId(), TransactionStatus.PENDING);
            log.info(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} expectedSequence={} status={} reason={}",
                    request.transactionId(), request.requestId(), maskedAccount,
                    request.sequenceNumber(), waitingFor, TransactionStatus.PENDING, pendingReason
            );
            return TransactionStatus.PENDING;
        }

        if (decision == OrderingDecision.SEQUENCE_CONFLICT) {
            String conflictReason = "Sequence conflict: another valid transaction is already buffered at sequence "
                    + request.sequenceNumber();
            idempotencyStore.updateStatus(request.transactionId(), TransactionStatus.FAILED, conflictReason, 0);
            metricsCollector.recordFailure(request, conflictReason);
            log.warn(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} reason={}",
                    request.transactionId(), request.requestId(), maskedAccount,
                    request.sequenceNumber(), TransactionStatus.FAILED, conflictReason
            );
            return TransactionStatus.FAILED;
        }

        // 4. Execute in-order request and cascade-drain any buffered successors
        TransactionStatus outcome = executeSingleTransaction(request);
        TransactionRequest nextReady = orderingManager.markResolvedAndPopNextReady(request.sequenceNumber());
        drainReadySequence(nextReady);
        return outcome;
    }

    private void handleValidationFailure(TransactionRequest request, ValidationResult validation) {
        String reason = validation.formattedReason();
        idempotencyStore.recordValidationFailure(request, reason);
        metricsCollector.recordFailure(request, reason);

        String txnId = request != null ? request.transactionId() : "NULL";
        String reqId = request != null ? request.requestId() : "NULL";
        String maskedAccount = request != null ? LogMaskingUtil.maskAccountId(request.accountId()) : "****";
        Integer seq = request != null ? request.sequenceNumber() : null;

        log.warn(
                "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} reason={}",
                txnId, reqId, maskedAccount, seq, TransactionStatus.FAILED, reason
        );

        // Poison-pill protection: safely advance watermark past invalid sequence without stranding buffered valid items
        if (request != null && request.sequenceNumber() != null && request.sequenceNumber() >= 1) {
            TransactionRequest nextReady = orderingManager.markValidationFailureResolvedAndPopNextReady(request.sequenceNumber());
            drainReadySequence(nextReady);
        }
    }

    private void drainReadySequence(TransactionRequest nextReady) {
        TransactionRequest current = nextReady;
        while (current != null) {
            executeSingleTransaction(current);
            current = orderingManager.markResolvedAndPopNextReady(current.sequenceNumber());
        }
    }

    private TransactionStatus executeSingleTransaction(TransactionRequest request) {
        String maskedAccount = LogMaskingUtil.maskAccountId(request.accountId());

        // Defensive double-check to guarantee no duplicate ledger mutation on retry/replay
        Optional<TransactionAuditRecord> existing = idempotencyStore.findByTransactionId(request.transactionId());
        if (existing.isPresent() && existing.get().status() == TransactionStatus.PROCESSED) {
            metricsCollector.recordDuplicate(request);
            return TransactionStatus.DUPLICATE;
        }

        idempotencyStore.updateStatus(request.transactionId(), TransactionStatus.PROCESSING, "Processing transaction", 0);
        metricsCollector.updateTransactionStatus(request.transactionId(), TransactionStatus.PROCESSING);
        log.info(
                "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={}",
                request.transactionId(), request.requestId(), maskedAccount, request.sequenceNumber(), TransactionStatus.PROCESSING
        );

        int attemptsUsed = 1;
        try {
            attemptsUsed = retryExecutor.executeWithRetry(request);
            LedgerEntry entry = ledgerStore.applyTransaction(request);

            String processedReason = attemptsUsed > 1
                    ? "Processed successfully after " + (attemptsUsed - 1) + " retry(s)"
                    : "Processed successfully";

            idempotencyStore.updateStatus(
                    request.transactionId(),
                    TransactionStatus.PROCESSED,
                    processedReason,
                    attemptsUsed
            );
            metricsCollector.updateTransactionStatus(request.transactionId(), TransactionStatus.PROCESSED);

            log.info(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} attempt={} balanceAfter={}",
                    request.transactionId(), request.requestId(), maskedAccount,
                    request.sequenceNumber(), TransactionStatus.PROCESSED, attemptsUsed, entry.balanceAfter()
            );
            return TransactionStatus.PROCESSED;

        } catch (RetryExhaustedException ex) {
            idempotencyStore.updateStatus(
                    request.transactionId(),
                    TransactionStatus.FAILED,
                    ex.getMessage(),
                    ex.getAttemptsMade()
            );
            metricsCollector.recordFailure(request, ex.getMessage());

            log.error(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} attempts={} reason={}",
                    request.transactionId(), request.requestId(), maskedAccount,
                    request.sequenceNumber(), TransactionStatus.FAILED, ex.getAttemptsMade(), ex.getMessage()
            );
            return TransactionStatus.FAILED;

        } catch (RuntimeException ex) {
            String reason = "Non-retryable processing failure: "
                    + (ex.getMessage() != null && !ex.getMessage().isBlank()
                    ? ex.getMessage()
                    : ex.getClass().getSimpleName());

            idempotencyStore.updateStatus(
                    request.transactionId(),
                    TransactionStatus.FAILED,
                    reason,
                    attemptsUsed
            );
            metricsCollector.recordFailure(request, reason);

            log.error(
                    "event=TXN_STATE_CHANGE transactionId={} requestId={} accountId={} sequence={} status={} attempts={} reason={}",
                    request.transactionId(), request.requestId(), maskedAccount,
                    request.sequenceNumber(), TransactionStatus.FAILED, attemptsUsed, reason, ex
            );
            return TransactionStatus.FAILED;
        }
    }

    public Optional<TransactionAuditRecord> findTransaction(String transactionId) {
        return idempotencyStore.findByTransactionId(transactionId);
    }

    public ProcessingSummary generateSummary() {
        SequenceSnapshot snapshot = orderingManager.getSnapshot();
        return metricsCollector.buildSummary(
                snapshot.expectedSequence(),
                snapshot.missingSequences(),
                snapshot.pendingBufferedTransactionIds(),
                ledgerStore.getAllBalances()
        );
    }

    public void resetAll() {
        idempotencyStore.clear();
        ledgerStore.clear();
        orderingManager.reset();
        metricsCollector.reset();
    }
}