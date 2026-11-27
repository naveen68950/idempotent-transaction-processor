package com.mphasis.fde.txprocessor.api;

import com.mphasis.fde.txprocessor.domain.ProcessingSummary;
import com.mphasis.fde.txprocessor.service.TransactionProcessingService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/reports")
public class ReportController {

    private final TransactionProcessingService processingService;

    public ReportController(TransactionProcessingService processingService) {
        this.processingService = processingService;
    }

    @GetMapping("/summary")
    public ResponseEntity<ProcessingSummary> getProcessingSummary() {
        return ResponseEntity.ok(processingService.generateSummary());
    }
}