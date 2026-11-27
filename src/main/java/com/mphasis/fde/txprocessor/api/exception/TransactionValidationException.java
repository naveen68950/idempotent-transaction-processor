package com.mphasis.fde.txprocessor.api.exception;

import java.util.List;

public class TransactionValidationException extends RuntimeException {

    private final List<String> fieldErrors;

    public TransactionValidationException(String message, List<String> fieldErrors) {
        super(message);
        this.fieldErrors = fieldErrors == null ? List.of() : List.copyOf(fieldErrors);
    }

    public List<String> getFieldErrors() {
        return fieldErrors;
    }
}