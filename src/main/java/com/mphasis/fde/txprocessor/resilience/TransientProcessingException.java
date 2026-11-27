package com.mphasis.fde.txprocessor.resilience;

public class TransientProcessingException extends RuntimeException {

    public TransientProcessingException(String message) {
        super(message);
    }
}