package com.mphasis.fde.txprocessor.ingestion;

import com.mphasis.fde.txprocessor.domain.TransactionRequest;

import java.util.List;

public interface TransactionInputSource {

    List<TransactionRequest> loadTransactions();
}