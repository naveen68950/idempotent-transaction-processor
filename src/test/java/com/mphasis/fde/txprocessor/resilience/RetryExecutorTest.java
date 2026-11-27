package com.mphasis.fde.txprocessor.resilience;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mphasis.fde.txprocessor.config.ProcessorProperties;
import com.mphasis.fde.txprocessor.domain.LedgerEntry;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import com.mphasis.fde.txprocessor.observability.ProcessingMetricsCollector;
import com.mphasis.fde.txprocessor.ordering.SequenceOrderingManager;
import com.mphasis.fde.txprocessor.ordering.SequenceOrderingManager.OrderingDecision;
import com.mphasis.fde.txprocessor.service.TransactionProcessingService;
import com.mphasis.fde.txprocessor.store.AccountLedgerStore;
import com.mphasis.fde.txprocessor.store.IdempotencyStore;
import com.mphasis.fde.txprocessor.validation.TransactionValidator;
import com.mphasis.fde.txprocessor.validation.ValidationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RetryExecutorTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().findAndRegisterModules();

    @Mock
    private DownstreamProcessingGateway gateway;

    @Mock
    private TransactionValidator validator;

    @Mock
    private IdempotencyStore idempotencyStore;

    @Mock
    private AccountLedgerStore ledgerStore;

    @Mock
    private SequenceOrderingManager orderingManager;

    @Mock
    private ProcessingMetricsCollector metricsCollector;

    @Mock
    private ProcessorProperties properties;

    private RetryExecutor retryExecutor;
    private TransactionProcessingService processingService;

    @BeforeEach
    void setUp() {
        retryExecutor = new RetryExecutor(gateway, idempotencyStore, metricsCollector, properties);
        processingService = new TransactionProcessingService(
                validator,
                idempotencyStore,
                ledgerStore,
                orderingManager,
                retryExecutor,
                metricsCollector
        );
    }

    @Test
    void shouldRetryTransientFailureAndRecoverWithSingleLedgerMutation() throws Exception {
        configureRetryPolicy(3);
        TransactionRequest request = readRequest("TXN-UNIT-RETRY", "REQ-U1", "ACC-9001", "CREDIT", "500.00", 1);
        LedgerEntry ledgerEntry = readLedgerEntry("TXN-UNIT-RETRY", "ACC-9001", "CREDIT", "500.00", "500.00");

        ValidationResult validResult = mock(ValidationResult.class);
        when(validResult.valid()).thenReturn(true);
        when(validator.validate(request)).thenReturn(validResult);
        when(idempotencyStore.tryClaimForProcessing(request)).thenReturn(true);
        when(orderingManager.shouldProcessNowOrBuffer(request)).thenReturn(OrderingDecision.PROCESS_NOW);
        when(idempotencyStore.findByTransactionId("TXN-UNIT-RETRY")).thenReturn(Optional.empty());
        when(orderingManager.markResolvedAndPopNextReady(1)).thenReturn(null);
        when(ledgerStore.applyTransaction(request)).thenReturn(ledgerEntry);

        AtomicInteger gatewayAttempts = new AtomicInteger(0);
        doAnswer(invocation -> {
            if (gatewayAttempts.incrementAndGet() == 1) {
                throw new TransientProcessingException("Simulated transient timeout on attempt 1");
            }
            return null;
        }).when(gateway).execute(request);

        TransactionStatus outcome = processingService.process(request);

        assertEquals(TransactionStatus.PROCESSED, outcome);
        assertEquals(2, gatewayAttempts.get());

        InOrder order = inOrder(idempotencyStore, metricsCollector, ledgerStore);
        order.verify(idempotencyStore).updateStatus(eq("TXN-UNIT-RETRY"), eq(TransactionStatus.PROCESSING), anyString(), eq(0));
        order.verify(metricsCollector).incrementRetries();
        order.verify(idempotencyStore).updateStatus(eq("TXN-UNIT-RETRY"), eq(TransactionStatus.RETRY_PENDING), contains("attempt 1"), eq(1));
        order.verify(metricsCollector).updateTransactionStatus("TXN-UNIT-RETRY", TransactionStatus.RETRY_PENDING);
        order.verify(ledgerStore).applyTransaction(request);
        order.verify(idempotencyStore).updateStatus(eq("TXN-UNIT-RETRY"), eq(TransactionStatus.PROCESSED), contains("1 retry"), eq(2));
        order.verify(metricsCollector).updateTransactionStatus("TXN-UNIT-RETRY", TransactionStatus.PROCESSED);

        verify(ledgerStore, times(1)).applyTransaction(request);
        verify(metricsCollector, times(1)).incrementRetries();
    }

    @Test
    void shouldExhaustRetriesMarkFailedAndLeaveLedgerUntouched() throws Exception {
        configureRetryPolicy(3);
        TransactionRequest request = readRequest("TXN-UNIT-EXHAUST", "REQ-U2", "ACC-9002", "CREDIT", "250.00", 1);

        ValidationResult validResult = mock(ValidationResult.class);
        when(validResult.valid()).thenReturn(true);
        when(validator.validate(request)).thenReturn(validResult);
        when(idempotencyStore.tryClaimForProcessing(request)).thenReturn(true);
        when(orderingManager.shouldProcessNowOrBuffer(request)).thenReturn(OrderingDecision.PROCESS_NOW);
        when(idempotencyStore.findByTransactionId("TXN-UNIT-EXHAUST")).thenReturn(Optional.empty());
        when(orderingManager.markResolvedAndPopNextReady(1)).thenReturn(null);

        doThrow(new TransientProcessingException("Persistent downstream outage"))
                .when(gateway)
                .execute(request);

        TransactionStatus outcome = processingService.process(request);

        assertEquals(TransactionStatus.FAILED, outcome);
        verify(gateway, times(3)).execute(request);
        verify(metricsCollector, times(2)).incrementRetries();
        verify(idempotencyStore).updateStatus(eq("TXN-UNIT-EXHAUST"), eq(TransactionStatus.RETRY_PENDING), anyString(), eq(1));
        verify(idempotencyStore).updateStatus(eq("TXN-UNIT-EXHAUST"), eq(TransactionStatus.RETRY_PENDING), anyString(), eq(2));
        verify(idempotencyStore).updateStatus(eq("TXN-UNIT-EXHAUST"), eq(TransactionStatus.FAILED), contains("Exhausted 3 attempts"), eq(3));
        verify(metricsCollector).recordFailure(eq(request), contains("Exhausted 3 attempts"));
        verify(ledgerStore, never()).applyTransaction(any());
    }

    @Test
    void shouldThrowRetryExhaustedExceptionAtConfiguredMaxRetries() throws Exception {
        configureRetryPolicy(3);
        TransactionRequest request = readRequest("TXN-UNIT-DIRECT", "REQ-U3", "ACC-9003", "DEBIT", "40.00", 1);

        doThrow(new TransientProcessingException("Downstream timeout"))
                .when(gateway)
                .execute(request);

        RetryExhaustedException ex = assertThrows(
                RetryExhaustedException.class,
                () -> retryExecutor.executeWithRetry(request)
        );

        assertEquals(3, ex.getAttemptsMade());
        verify(gateway, times(3)).execute(request);
        verify(metricsCollector, times(2)).incrementRetries();
    }

    @Test
    void shouldFailImmediatelyWithZeroAttemptsOnPermanentValidationError() throws Exception {
        TransactionRequest invalidRequest = readRequest("TXN-UNIT-BAD", "REQ-U4", "ACC-9004", "DEBIT", "-10.00", 1);

        ValidationResult invalidResult = mock(ValidationResult.class);
        when(invalidResult.valid()).thenReturn(false);
        when(invalidResult.formattedReason()).thenReturn("amount must be strictly greater than 0 (received: -10.00)");
        when(validator.validate(invalidRequest)).thenReturn(invalidResult);
        when(orderingManager.markValidationFailureResolvedAndPopNextReady(1)).thenReturn(null);

        TransactionStatus outcome = processingService.process(invalidRequest);

        assertEquals(TransactionStatus.FAILED, outcome);
        verify(idempotencyStore).recordValidationFailure(
                invalidRequest,
                "amount must be strictly greater than 0 (received: -10.00)"
        );
        verify(metricsCollector).recordFailure(
                invalidRequest,
                "amount must be strictly greater than 0 (received: -10.00)"
        );
        verify(orderingManager).markValidationFailureResolvedAndPopNextReady(1);
        verify(gateway, never()).execute(any());
        verify(metricsCollector, never()).incrementRetries();
        verify(ledgerStore, never()).applyTransaction(any());
    }

    @Test
    void shouldNotRetryNonRetryableExceptionInRetryExecutor() throws Exception {
        configureRetryPolicy(3);
        TransactionRequest request = readRequest("TXN-UNIT-NONRETRY", "REQ-U5", "ACC-9005", "CREDIT", "10.00", 1);

        doThrow(new IllegalArgumentException("Permanent validation failure"))
                .when(gateway)
                .execute(request);

        assertThrows(IllegalArgumentException.class, () -> retryExecutor.executeWithRetry(request));

        verify(gateway, times(1)).execute(request);
        verify(metricsCollector, never()).incrementRetries();
        verify(idempotencyStore, never()).updateStatus(anyString(), any(), anyString(), anyInt());
    }

    @Test
    void shouldMarkFailedAndUnblockNextBufferedSequenceOnNonRetryableRuntimeException() throws Exception {
        configureRetryPolicy(3);
        TransactionRequest failingRequest = readRequest("TXN-UNIT-RT-FAIL", "REQ-U6", "ACC-9006", "CREDIT", "100.00", 1);
        TransactionRequest bufferedNext = readRequest("TXN-UNIT-NEXT", "REQ-U7", "ACC-9006", "CREDIT", "50.00", 2);
        LedgerEntry nextLedgerEntry = readLedgerEntry("TXN-UNIT-NEXT", "ACC-9006", "CREDIT", "50.00", "50.00");

        ValidationResult validResult = mock(ValidationResult.class);
        when(validResult.valid()).thenReturn(true);
        when(validator.validate(failingRequest)).thenReturn(validResult);
        when(idempotencyStore.tryClaimForProcessing(failingRequest)).thenReturn(true);
        when(orderingManager.shouldProcessNowOrBuffer(failingRequest)).thenReturn(OrderingDecision.PROCESS_NOW);
        when(idempotencyStore.findByTransactionId("TXN-UNIT-RT-FAIL")).thenReturn(Optional.empty());
        when(idempotencyStore.findByTransactionId("TXN-UNIT-NEXT")).thenReturn(Optional.empty());
        when(orderingManager.markResolvedAndPopNextReady(1)).thenReturn(bufferedNext);
        when(orderingManager.markResolvedAndPopNextReady(2)).thenReturn(null);
        when(ledgerStore.applyTransaction(bufferedNext)).thenReturn(nextLedgerEntry);

        doThrow(new IllegalStateException("Downstream schema mismatch"))
                .when(gateway)
                .execute(failingRequest);

        TransactionStatus outcome = processingService.process(failingRequest);

        assertEquals(TransactionStatus.FAILED, outcome);
        verify(gateway, times(1)).execute(failingRequest);
        verify(gateway, times(1)).execute(bufferedNext);
        verify(metricsCollector, never()).incrementRetries();
        verify(idempotencyStore).updateStatus(
                eq("TXN-UNIT-RT-FAIL"),
                eq(TransactionStatus.FAILED),
                contains("Downstream schema mismatch"),
                eq(1)
        );
        verify(metricsCollector).recordFailure(eq(failingRequest), contains("Downstream schema mismatch"));
        verify(ledgerStore, never()).applyTransaction(failingRequest);
        verify(ledgerStore, times(1)).applyTransaction(bufferedNext);
        verify(idempotencyStore).updateStatus(
                eq("TXN-UNIT-NEXT"),
                eq(TransactionStatus.PROCESSED),
                anyString(),
                eq(1)
        );
        verify(orderingManager).markResolvedAndPopNextReady(1);
        verify(orderingManager).markResolvedAndPopNextReady(2);
    }

    private void configureRetryPolicy(int maxRetries) {
        when(properties.getMaxRetries()).thenReturn(maxRetries);
        when(properties.getRetryDelayMs()).thenReturn(0L);
    }

    private TransactionRequest readRequest(
            String transactionId,
            String requestId,
            String accountId,
            String transactionType,
            String amount,
            int sequenceNumber
    ) throws Exception {
        String json = """
                {
                  "transactionId": "%s",
                  "requestId": "%s",
                  "accountId": "%s",
                  "transactionType": "%s",
                  "amount": %s,
                  "currency": "USD",
                  "sequenceNumber": %d,
                  "eventTime": "2026-01-15T10:00:00Z"
                }
                """.formatted(transactionId, requestId, accountId, transactionType, amount, sequenceNumber);
        return OBJECT_MAPPER.readValue(json, TransactionRequest.class);
    }

    private LedgerEntry readLedgerEntry(
            String transactionId,
            String accountId,
            String transactionType,
            String amount,
            String balanceAfter
    ) throws Exception {
        String json = """
                {
                  "transactionId": "%s",
                  "accountId": "%s",
                  "transactionType": "%s",
                  "amount": %s,
                  "currency": "USD",
                  "balanceAfter": %s,
                  "processedAt": "2026-01-15T10:00:01Z"
                }
                """.formatted(transactionId, accountId, transactionType, amount, balanceAfter);
        return OBJECT_MAPPER.readValue(json, LedgerEntry.class);
    }
}