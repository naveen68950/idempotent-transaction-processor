package com.mphasis.fde.txprocessor.resilience;

import com.mphasis.fde.txprocessor.config.ProcessorProperties;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class SimulatedResilientGateway implements DownstreamProcessingGateway {

    private final ProcessorProperties properties;
    private final ConcurrentHashMap<String, Integer> failCountsByTransactionId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> attemptTracker = new ConcurrentHashMap<>();

    public SimulatedResilientGateway(ProcessorProperties properties) {
        this.properties = properties;
        resetFromProperties();
    }

    @Override
    public void execute(TransactionRequest request) {
        String txnId = request.transactionId();
        int currentAttempt = attemptTracker
                .computeIfAbsent(txnId, k -> new AtomicInteger(0))
                .incrementAndGet();

        int configuredFailures = failCountsByTransactionId.getOrDefault(txnId, 0);
        if (currentAttempt <= configuredFailures) {
            throw new TransientProcessingException(
                    "Simulated transient downstream timeout on attempt " + currentAttempt + " for " + txnId
            );
        }
    }

    public void configureTransientFailure(String transactionId, int failCount) {
        failCountsByTransactionId.put(transactionId, failCount);
        attemptTracker.remove(transactionId);
    }

    public void configurePermanentFailure(String transactionId) {
        failCountsByTransactionId.put(transactionId, Integer.MAX_VALUE);
        attemptTracker.remove(transactionId);
    }

    public int getAttemptCount(String transactionId) {
        AtomicInteger counter = attemptTracker.get(transactionId);
        return counter == null ? 0 : counter.get();
    }

    public void reset() {
        failCountsByTransactionId.clear();
        attemptTracker.clear();
        resetFromProperties();
    }

    private void resetFromProperties() {
        if (properties.getSimulatedTransientFailures() != null) {
            failCountsByTransactionId.putAll(properties.getSimulatedTransientFailures());
        }
    }
}