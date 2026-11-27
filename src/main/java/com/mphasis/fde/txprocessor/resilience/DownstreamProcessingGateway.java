package com.mphasis.fde.txprocessor.resilience;

import com.mphasis.fde.txprocessor.domain.TransactionRequest;

public interface DownstreamProcessingGateway {

    void execute(TransactionRequest request);
}