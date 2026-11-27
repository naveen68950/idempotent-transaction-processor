package com.mphasis.fde.txprocessor.service;

import com.mphasis.fde.txprocessor.domain.FailedTransactionDetail;
import com.mphasis.fde.txprocessor.domain.ProcessingSummary;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionStatus;
import com.mphasis.fde.txprocessor.ingestion.TransactionInputSource;
import com.mphasis.fde.txprocessor.worker.BackgroundTransactionWorker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

@Component
@ConditionalOnProperty(name = "app.demo.run-on-startup", havingValue = "true", matchIfMissing = true)
public class BackgroundBatchRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(BackgroundBatchRunner.class);
    private static final long SETTLE_TIMEOUT_MS = 10_000L;

    private final TransactionInputSource inputSource;
    private final BackgroundTransactionWorker worker;
    private final TransactionProcessingService processingService;

    public BackgroundBatchRunner(
            TransactionInputSource inputSource,
            BackgroundTransactionWorker worker,
            TransactionProcessingService processingService
    ) {
        this.inputSource = inputSource;
        this.worker = worker;
        this.processingService = processingService;
    }

    @Override
    public void run(String... args) {
        log.info("event=STARTUP_DEMO_BEGIN message=Loading sample transactions into async background worker");

        List<TransactionRequest> transactions = inputSource.loadTransactions();
        int enqueued = worker.enqueueBatch(transactions);
        boolean settled = worker.awaitIdle(SETTLE_TIMEOUT_MS);

        if (!settled) {
            log.warn("event=STARTUP_DEMO_TIMEOUT enqueued={} remainingQueueSize={}", enqueued, worker.getQueueSize());
        }

        ProcessingSummary summary = processingService.generateSummary();
        log.info("event=STARTUP_DEMO_COMPLETE enqueued={}\n{}", enqueued, formatSummaryTable(summary));
    }

    private String formatSummaryTable(ProcessingSummary summary) {
        StringBuilder sb = new StringBuilder();
        String divider = "+---------------------------+------------------------------------------+%n";

        sb.append(String.format("%n"));
        sb.append(String.format(divider));
        sb.append(String.format("| %-68s |%n", "IDEMPOTENT TRANSACTION PROCESSOR - STARTUP SUMMARY"));
        sb.append(String.format(divider));
        sb.append(String.format("| %-25s | %-40s |%n", "Total Received", summary.totalReceived()));
        sb.append(String.format("| %-25s | %-40s |%n", "Retries Performed", summary.totalRetriesPerformed()));
        sb.append(String.format("| %-25s | %-40s |%n", "Next Expected Sequence", summary.nextExpectedSequence()));
        sb.append(String.format("| %-25s | %-40s |%n", "Missing Sequences", summary.missingSequences()));
        sb.append(String.format("| %-25s | %-40s |%n", "Pending Buffered Txns", summary.pendingBufferedTransactionIds()));
        sb.append(String.format(divider));

        sb.append(String.format("| %-25s | %-40s |%n", "STATUS COUNTS", "COUNT"));
        sb.append(String.format(divider));
        for (Map.Entry<TransactionStatus, Long> entry : summary.countsByStatus().entrySet()) {
            sb.append(String.format("| %-25s | %-40d |%n", entry.getKey(), entry.getValue()));
        }
        sb.append(String.format(divider));

        sb.append(String.format("| %-25s | %-40s |%n", "ACCOUNT BALANCES", "BALANCE"));
        sb.append(String.format(divider));
        if (summary.finalAccountBalances().isEmpty()) {
            sb.append(String.format("| %-25s | %-40s |%n", "(none)", "-"));
        } else {
            for (Map.Entry<String, BigDecimal> entry : summary.finalAccountBalances().entrySet()) {
                sb.append(String.format("| %-25s | %-40s |%n", entry.getKey(), entry.getValue().toPlainString()));
            }
        }
        sb.append(String.format(divider));

        if (!summary.failedRecords().isEmpty()) {
            sb.append(String.format("| %-68s |%n", "FAILED RECORDS"));
            sb.append(String.format(divider));
            for (FailedTransactionDetail failed : summary.failedRecords()) {
                String label = failed.transactionId() + " (seq " + failed.sequenceNumber() + ")";
                sb.append(String.format("| %-25s | %-40s |%n", label, truncate(failed.reason(), 40)));
            }
            sb.append(String.format(divider));
        }

        return sb.toString();
    }

    private String truncate(String text, int maxLen) {
        if (text == null) {
            return "";
        }
        return text.length() <= maxLen ? text : text.substring(0, maxLen - 3) + "...";
    }
}