package com.mphasis.fde.txprocessor.ingestion;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mphasis.fde.txprocessor.config.ProcessorProperties;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

@Component
public class JsonFileTransactionSource implements TransactionInputSource {

    private final ProcessorProperties properties;
    private final ResourceLoader resourceLoader;
    private final ObjectMapper objectMapper;

    public JsonFileTransactionSource(
            ProcessorProperties properties,
            ResourceLoader resourceLoader,
            ObjectMapper objectMapper
    ) {
        this.properties = properties;
        this.resourceLoader = resourceLoader;
        this.objectMapper = objectMapper;
    }

    @Override
    public List<TransactionRequest> loadTransactions() {
        String path = properties.getInputFilePath();
        Resource resource = resourceLoader.getResource(path);
        try (InputStream inputStream = resource.getInputStream()) {
            return objectMapper.readValue(inputStream, new TypeReference<List<TransactionRequest>>() {});
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load transactions from path: " + path, e);
        }
    }
}