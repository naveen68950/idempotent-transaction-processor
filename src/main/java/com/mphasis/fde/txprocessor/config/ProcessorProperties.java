package com.mphasis.fde.txprocessor.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.HashMap;
import java.util.Map;

@ConfigurationProperties(prefix = "processor")
public class ProcessorProperties {

    private String inputFilePath = "classpath:sample-transactions.json";
    private int maxRetries = 3;
    private long retryDelayMs = 100L;
    private Map<String, Integer> simulatedTransientFailures = new HashMap<>();

    public String getInputFilePath() {
        return inputFilePath;
    }

    public void setInputFilePath(String inputFilePath) {
        this.inputFilePath = inputFilePath;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public long getRetryDelayMs() {
        return retryDelayMs;
    }

    public void setRetryDelayMs(long retryDelayMs) {
        this.retryDelayMs = retryDelayMs;
    }

    public Map<String, Integer> getSimulatedTransientFailures() {
        return simulatedTransientFailures;
    }

    public void setSimulatedTransientFailures(Map<String, Integer> simulatedTransientFailures) {
        this.simulatedTransientFailures = simulatedTransientFailures != null ? simulatedTransientFailures : new HashMap<>();
    }
}