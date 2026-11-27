package com.mphasis.fde.txprocessor.api;

import com.mphasis.fde.txprocessor.api.dto.EnqueueResponse;
import com.mphasis.fde.txprocessor.api.exception.ResourceNotFoundException;
import com.mphasis.fde.txprocessor.api.exception.TransactionValidationException;
import com.mphasis.fde.txprocessor.domain.TransactionAuditRecord;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.service.TransactionProcessingService;
import com.mphasis.fde.txprocessor.validation.ValidationResult;
import com.mphasis.fde.txprocessor.worker.BackgroundTransactionWorker;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.List;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

    private final TransactionProcessingService processingService;
    private final BackgroundTransactionWorker worker;

    public TransactionController(
            TransactionProcessingService processingService,
            BackgroundTransactionWorker worker
    ) {
        this.processingService = processingService;
        this.worker = worker;
    }

    @PostMapping
    public ResponseEntity<EnqueueResponse> enqueueTransaction(@RequestBody TransactionRequest request) {
        ValidationResult validation = processingService.validateRequest(request);
        if (!validation.valid()) {
            worker.enqueueValidationFailure(request, validation);
            List<String> fieldErrors = parseFieldErrors(validation.formattedReason());
            throw new TransactionValidationException("Transaction validation failed", fieldErrors);
        }

        worker.enqueue(request);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(EnqueueResponse.single(request.transactionId()));
    }

    @PostMapping("/batch")
    public ResponseEntity<EnqueueResponse> enqueueBatch(@RequestBody List<TransactionRequest> requests) {
        if (requests == null || requests.isEmpty()) {
            throw new TransactionValidationException(
                    "Batch validation failed",
                    List.of("Request body must contain at least one transaction")
            );
        }

        int enqueuedCount = worker.enqueueBatch(requests);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(EnqueueResponse.batch(enqueuedCount));
    }

    @GetMapping("/{transactionId}")
    public ResponseEntity<TransactionAuditRecord> getTransaction(@PathVariable String transactionId) {
        TransactionAuditRecord record = processingService.findTransaction(transactionId)
                .orElseThrow(() -> new ResourceNotFoundException("Transaction not found: " + transactionId));
        return ResponseEntity.ok(record);
    }

    private List<String> parseFieldErrors(String formattedReason) {
        if (formattedReason == null || formattedReason.isBlank()) {
            return List.of("Invalid transaction payload");
        }
        return Arrays.stream(formattedReason.split(";\\s*"))
                .filter(part -> !part.isBlank())
                .toList();
    }
}