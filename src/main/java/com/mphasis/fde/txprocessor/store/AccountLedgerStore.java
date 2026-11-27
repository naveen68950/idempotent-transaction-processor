package com.mphasis.fde.txprocessor.store;

import com.mphasis.fde.txprocessor.domain.AccountSnapshot;
import com.mphasis.fde.txprocessor.domain.LedgerEntry;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public interface AccountLedgerStore {

    LedgerEntry applyTransaction(TransactionRequest request);

    boolean exists(String accountId);

    BigDecimal getBalance(String accountId);

    Map<String, BigDecimal> getAllBalances();

    List<LedgerEntry> getLedgerEntries(String accountId);

    Optional<AccountSnapshot> getAccountSnapshot(String accountId);

    void clear();
}