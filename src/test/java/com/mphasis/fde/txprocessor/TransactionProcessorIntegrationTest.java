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
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "app.demo.run-on-startup=false"
})
@AutoConfigureMockMvc
class TransactionProcessorIntegrationTest {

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
    void shouldProcessInOrderTransactionsAndUpdateAccountLedger() throws Exception {
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-1", "REQ-1", "ACC-1001", "CREDIT", "500.00", "USD", 1)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.enqueuedCount").value(1))
                .andExpect(jsonPath("$.transactionId").value("TXN-1"));

        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-2", "REQ-2", "ACC-1001", "DEBIT", "150.50", "USD", 2)))
                .andExpect(status().isAccepted());

        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-3", "REQ-3", "ACC-1001", "REVERSAL", "50.50", "USD", 3)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionId").value("TXN-1"))
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-1001"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accountId").value("ACC-1001"))
                .andExpect(decimalPath("$.currentBalance", "400.00"))
                .andExpect(jsonPath("$.transactionCount").value(3))
                .andExpect(jsonPath("$.transactions", hasSize(3)));

        mockMvc.perform(get("/api/accounts"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.ACC-1001", "400.00"));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(3))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(3))
                .andExpect(jsonPath("$.nextExpectedSequence").value(4))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(decimalPath("$.finalAccountBalances.ACC-1001", "400.00"));
    }

    @Test
    void shouldEnforceIdempotencyAndPreventDuplicateLedgerMutation() throws Exception {
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-DUP-1", "REQ-10", "ACC-2001", "CREDIT", "250.00", "USD", 1)))
                .andExpect(status().isAccepted());

        // Same business transactionId replayed with a new requestId
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-DUP-1", "REQ-11", "ACC-2001", "CREDIT", "250.00", "USD", 1)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-DUP-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-2001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "250.00"))
                .andExpect(jsonPath("$.transactionCount").value(1));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(2))
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(1))
                .andExpect(jsonPath("$.countsByStatus.DUPLICATE").value(1));
    }

    @Test
    void shouldBufferOutOfOrderTransactionsAndDrainWhenMissingSequenceArrives() throws Exception {
        String batchPayload = "["
                + txJson("TXN-SEQ-1", "REQ-21", "ACC-3001", "CREDIT", "100.00", "USD", 1) + ","
                + txJson("TXN-SEQ-3", "REQ-23", "ACC-3001", "DEBIT", "30.00", "USD", 3)
                + "]";

        mockMvc.perform(post("/api/transactions/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(batchPayload))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.enqueuedCount").value(2));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-SEQ-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/transactions/TXN-SEQ-3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nextExpectedSequence").value(2))
                .andExpect(jsonPath("$.missingSequences", contains(2)))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", contains("TXN-SEQ-3")));

        // Supply the missing sequence 2 to trigger cascade drain of sequence 3
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-SEQ-2", "REQ-22", "ACC-3001", "CREDIT", "50.00", "USD", 2)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-SEQ-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/transactions/TXN-SEQ-3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-3001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "120.00"))
                .andExpect(jsonPath("$.transactionCount").value(3));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nextExpectedSequence").value(4))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()));
    }

    @Test
    void shouldRejectInvalidSingleTransactionAndUnblockSubsequentSequence() throws Exception {
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-V1", "REQ-31", "ACC-4001", "CREDIT", "100.00", "USD", 1)))
                .andExpect(status().isAccepted());

        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-V3", "REQ-33", "ACC-4001", "CREDIT", "50.00", "USD", 3)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        // Invalid sequence 2 (negative amount) returns 400 and asynchronously advances watermark on worker so TXN-V3 drains
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-V2-BAD", "REQ-32", "ACC-4001", "DEBIT", "-25.00", "USD", 2)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"))
                .andExpect(jsonPath("$.fieldErrors", not(empty())));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-V2-BAD"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"));

        mockMvc.perform(get("/api/transactions/TXN-V3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-4001"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "150.00"))
                .andExpect(jsonPath("$.transactionCount").value(2));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(2))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.nextExpectedSequence").value(4));
    }

    @Test
    void shouldNotStrandBufferedValidTransactionWhenInvalidPayloadSharesSameSequence() throws Exception {
        // Buffer a valid transaction at sequence 2 while expectedSequence is still 1
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-BUF-2", "REQ-42", "ACC-4501", "DEBIT", "30.00", "USD", 2)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-BUF-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        // Submit an invalid payload sharing sequence 2 — must fail validation without marking seq 2 resolved
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-BUF-2-BAD", "REQ-42-BAD", "ACC-4501", "DEBIT", "-10.00", "USD", 2)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.fieldErrors", not(empty())));

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-BUF-2-BAD"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"));

        mockMvc.perform(get("/api/transactions/TXN-BUF-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nextExpectedSequence").value(1))
                .andExpect(jsonPath("$.missingSequences", contains(1)))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", contains("TXN-BUF-2")));

        // Supply missing sequence 1 — must process seq 1 and cascade-drain buffered TXN-BUF-2 cleanly
        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txJson("TXN-BUF-1", "REQ-41", "ACC-4501", "CREDIT", "100.00", "USD", 1)))
                .andExpect(status().isAccepted());

        assertTrue(worker.awaitIdle(WORKER_TIMEOUT_MS), "Background worker did not settle in time");

        mockMvc.perform(get("/api/transactions/TXN-BUF-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/transactions/TXN-BUF-2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"));

        mockMvc.perform(get("/api/accounts/ACC-4501"))
                .andExpect(status().isOk())
                .andExpect(decimalPath("$.currentBalance", "70.00"))
                .andExpect(jsonPath("$.transactionCount").value(2));

        mockMvc.perform(get("/api/reports/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.countsByStatus.PROCESSED").value(2))
                .andExpect(jsonPath("$.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.nextExpectedSequence").value(3))
                .andExpect(jsonPath("$.missingSequences", empty()))
                .andExpect(jsonPath("$.pendingBufferedTransactionIds", empty()));
    }

    @Test
    void shouldReturnBadRequestForEmptyBatchAndMalformedJson() throws Exception {
        mockMvc.perform(post("/api/transactions/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[]"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.fieldErrors", not(empty())));

        mockMvc.perform(post("/api/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{ malformed-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"));
    }

    @Test
    void shouldReturnNotFoundForUnknownTransactionAndAccount() throws Exception {
        mockMvc.perform(get("/api/transactions/TXN-UNKNOWN"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"));

        mockMvc.perform(get("/api/accounts/ACC-UNKNOWN"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"));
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