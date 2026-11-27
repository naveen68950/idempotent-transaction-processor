package com.mphasis.fde.txprocessor.validation;

import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

@Component
public class TransactionValidator {

    private static final Pattern ISO_CURRENCY_PATTERN = Pattern.compile("^[A-Z]{3}$");

    public ValidationResult validate(TransactionRequest request) {
        if (request == null) {
            return ValidationResult.invalid(List.of("TransactionRequest payload cannot be null"));
        }

        List<String> errors = new ArrayList<>();

        if (isBlank(request.transactionId())) {
            errors.add("transactionId is required");
        }
        if (isBlank(request.requestId())) {
            errors.add("requestId is required");
        }
        if (isBlank(request.accountId())) {
            errors.add("accountId is required");
        }
        if (request.transactionType() == null) {
            errors.add("transactionType is required (CREDIT, DEBIT, or REVERSAL)");
        }
        if (request.amount() == null || request.amount().compareTo(BigDecimal.ZERO) <= 0) {
            errors.add("amount must be strictly greater than 0 (received: " + request.amount() + ")");
        }
        if (isBlank(request.currency()) || !ISO_CURRENCY_PATTERN.matcher(request.currency()).matches()) {
            errors.add("currency must be a 3-letter uppercase ISO code (received: " + request.currency() + ")");
        }
        if (request.sequenceNumber() == null || request.sequenceNumber() < 1) {
            errors.add("sequenceNumber must be >= 1 (received: " + request.sequenceNumber() + ")");
        }

        return errors.isEmpty() ? ValidationResult.ok() : ValidationResult.invalid(errors);
    }

    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}