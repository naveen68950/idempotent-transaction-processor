package com.mphasis.fde.txprocessor;

import com.jayway.jsonpath.JsonPath;
import com.mphasis.fde.txprocessor.resilience.SimulatedResilientGateway;
import com.mphasis.fde.txprocessor.service.TransactionProcessingService;
import com.mphasis.fde.txprocessor.worker.BackgroundTransactionWorker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultMatcher;

import java.math.BigDecimal;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "app.demo.run-on-startup=false",
        "processor.max-retries=3",
        "processor.retry-delay-ms=0",
        "processor.simulated-transient-failures[TXN-RETRY-RECOVER]=1",
        "processor.simulated-transient-failures[TXN-RETRY-EXHAUST]=5",
        "processor.simulated-transient-failures[TXN-2005]=1"
})
@AutoConfigureMockMvc
class TransactionRetryAndBatchIntegrationTest {

    private static final long WORKER_TIMEOUT_MS = 5_000L;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private BackgroundTransactionWorker worker;

    @Autowired
    private TransactionProcessingService processingService;

    @Autowired
    private SimulatedResilientGateway simulatedResilientGateway;

    @BeforeEach
    void setUp() {
        worker.clearPendingAndAwaitIdle(WORKER_TIMEOUT_MS);
        processingService.resetAll();
        simulatedResilientGateway.reset();
    }

    @Test
    void shouldRecoverFromTransientFailureOnRetryAndApplyLedgerOnce() throws Exception {
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-RETRY-RECOVER", "REQ-R1", "ACC-5001", "CREDIT", "500.00", "USD", 1)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.transactionId").value("TXN-RETRY-RECOVER"));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-RETRY-RECOVER"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"))
                .andExpect(jsonPath("$.attemptCount").value(2))
                .andExpect(jsonPath("$.statusReason", containsString("1 retry")));

        mockMvc.perform(get("/api/accounts/ACC-5001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "500.00"))
                .andExpect(jsonPath("$.transactionCount").value(1))
                .andExpect(jsonPath("$.transactions", hasSize(1)));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(1))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(1))
                .andExpect(jsonPath("$.countsByStatus.RETRY_PENDING").value(0))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(0))
                .andExpect(jsonPath("$.totalRetriesPerformed").value(1))
                .andExpect(jsonPath("$.nextExpectedSequence").value(2))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(decimalPath("$.finalAccountBalances.ACC-5001", "500.00"));
    }

    @Test
    void shouldExhaustRetriesMarkFailedAndUnblockBufferedNextSequence() throws Exception {
        // Buffer valid sequence 2 while sequence 1 is still missing
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-EXH-2", "REQ-E2", "ACC-5002", "CREDIT", "200.00", "USD", 2)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-EXH-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        // Submit sequence 1 configured to fail beyond max-retries (5 > 3)
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-RETRY-EXHAUST", "REQ-E1", "ACC-5003", "CREDIT", "999.00", "USD", 1)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-RETRY-EXHAUST"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.attemptCount").value(3))
                .andExpect(jsonPath("$.statusReason", containsString("Exhausted 3 attempts")));

        // Exhausted transaction must never mutate ACC-5003
        mockMvc.perform(get("/api/accounts/ACC-5003"))
                .andExpect(status().isNotFound());

        // Buffered sequence 2 must drain cleanly after sequence 1 exhausts retries
        mockMvc.perform(get("/api/transactions/TXN-EXH-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"))
                .andExpect(jsonPath("$.attemptCount").value(1));

        mockMvc.perform(get("/api/accounts/ACC-5002"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "200.00"))
                .andExpect(jsonPath("$.transactionCount").value(1));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(2))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(1))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.totalRetriesPerformed").value(2))
                .andExpect(jsonPath("$.nextExpectedSequence").value(3))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()))
                .andExpect(jsonPath("$.failedRecords", hasSize(1)))
                .andExpect(jsonPath("$.failedRecords[0].transactionId").value("TXN-RETRY-EXHAUST"))
                .andExpect(decimalPath("$.finalAccountBalances.ACC-5002", "200.00"))
                .andExpect(jsonPath("$.finalAccountBalances.ACC-5003").doesNotExist());
    }

    @Test
    void shouldIsolateInvalidRecordInBatchAndProcessValidRecordsWithoutBlocking() throws Exception {
        String mixedBatch = "["
                + txJson("TXN-BATCH-1", "REQ-B1", "ACC-6001", "CREDIT", "100.00", "USD", 1) + ","
                + txJson("TXN-BATCH-2-BAD", "REQ-B2", "ACC-6002", "DEBIT", "-50.00", "USD", 2) + ","
                + txJson("TXN-BATCH-3", "REQ-B3", "ACC-6001", "DEBIT", "25.00", "USD", 3)
                + "]";

        mockMvc.perform(post("/api/transactions/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mixedBatch))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.enqueuedCount").value(3));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-BATCH-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/transactions/TXN-BATCH-2-BAD"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.attemptCount").value(0));

        mockMvc.perform(get("/api/transactions/TXN-BATCH-3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-6001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "75.00"))
                .andExpect(jsonPath("$.transactionCount").value(2));

        mockMvc.perform(get("/api/accounts/ACC-6002"))
                .andExpect(status().isNotFound());

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(3))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(2))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.totalRetriesPerformed").value(0))
                .andExpect(jsonPath("$.nextExpectedSequence").value(4))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()))
                .andExpect(jsonPath("$.failedRecords", hasSize(1)))
                .andExpect(jsonPath("$.failedRecords[0].transactionId").value("TXN-BATCH-2-BAD"));
    }

    @Test
    void shouldRejectDuplicateSubmittedWhileTransactionIsBufferedPending() throws Exception {
        // Submit sequence 2 out of order so it buffers as PENDING
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-PEND-2", "REQ-P2", "ACC-7001", "DEBIT", "30.00", "USD", 2)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-PEND-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        // Replay same transactionId with a new requestId BEFORE sequence 1 arrives
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-PEND-2", "REQ-P2-DUP", "ACC-7001", "DEBIT", "30.00", "USD", 2)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-PEND-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(1))
                .andExpect(jsonPath("$.countsByStatus.DUPLICATE").value(1))
                .andExpect(jsonPath("$.missingSequences", contains(1)));

        // Supply missing sequence 1 to trigger cascade drain of TXN-PEND-2 exactly once
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-PEND-1", "REQ-P1", "ACC-7001", "CREDIT", "100.00", "USD", 1)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-PEND-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/transactions/TXN-PEND-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-7001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "70.00"))
                .andExpect(jsonPath("$.transactionCount").value(2));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(3))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(2))
                .andExpect(jsonPath("$.countsByStatus.DUPLICATE").value(1))
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.nextExpectedSequence").value(3))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()));
    }

    @Test
    void shouldProcessFullSection98SampleDatasetEndToEnd() throws Exception {
        String section98Dataset = "["
                + txJson("TXN-2002", "REQ-2", "ACC-201", "DEBIT", "40.00", "USD", 2) + ","
                + txJson("TXN-2001", "REQ-1", "ACC-201", "CREDIT", "100.00", "USD", 1) + ","
                + txJson("TXN-2002", "REQ-2-DUP", "ACC-201", "DEBIT", "40.00", "USD", 2) + ","
                + txJson("TXN-2003", "REQ-3", "ACC-201", "CREDIT", "25.00", "USD", 3) + ","
                + txJson("TXN-2004", "REQ-4", "ACC-202", "DEBIT", "-10.00", "USD", 4) + ","
                + txJson("TXN-2005", "REQ-5", "ACC-203", "CREDIT", "500.00", "USD", 5)
                + "]";

        mockMvc.perform(post("/api/transactions/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(section98Dataset))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.enqueuedCount").value(6));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/accounts/ACC-201"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "85.00"))
                .andExpect(jsonPath("$.transactionCount").value(3));

        mockMvc.perform(get("/api/accounts/ACC-203"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "500.00"))
                .andExpect(jsonPath("$.transactionCount").value(1));

        mockMvc.perform(get("/api/accounts/ACC-202"))
                .andExpect(status().isNotFound());

        mockMvc.perform(get("/api/transactions/TXN-2004"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.attemptCount").value(0));

        mockMvc.perform(get("/api/transactions/TXN-2005"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"))
                .andExpect(jsonPath("$.attemptCount").value(2));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(6))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(4))
                .andExpect(jsonPath("$.countsByStatus.DUPLICATE").value(1))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.countsByStatus.RETRY_PENDING").value(0))
                .andExpect(jsonPath("$.totalRetriesPerformed").value(1))
                .andExpect(jsonPath("$.nextExpectedSequence").value(6))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()))
                .andExpect(jsonPath("$.failedRecords", hasSize(1)))
                .andExpect(jsonPath("$.failedRecords[0].transactionId").value("TXN-2004"))
                .andExpect(jsonPath("$.failedRecords[0].sequenceNumber").value(4))
                .andExpect(decimalPath("$.finalAccountBalances.ACC-201", "85.00"))
                .andExpect(decimalPath("$.finalAccountBalances.ACC-203", "500.00"));
    }

    private String txJson(
            String transactionId,
            String requestId,
            String accountId,
            String transactionType,
            String amount,
            String currency,
            int sequenceNumber
    ) {
        return """
                {
                  "transactionId": "%s",
                  "requestId": "%s",
                  "accountId": "%s",
                  "transactionType": "%s",
                  "amount": %s,
                  "currency": "%s",
                  "sequenceNumber": %d,
                  "eventTime": "2026-01-15T10:00:00Z"
                }
                """.formatted(
                transactionId,
                requestId,
                accountId,
                transactionType,
                amount,
                currency,
                sequenceNumber
        );
    }

    private static ResultMatcher decimalPath(String expression, String expected) {
        return result -> {
            Object actual = JsonPath.read(result.getResponse().getContentAsString(), expression);
            assertEquals(
                    0,
                    new BigDecimal(expected).compareTo(new BigDecimal(actual.toString())),
                    "Expected decimal " + expected + " at " + expression + " but was " + actual
            );
        };
    }
}