package com.mphasis.fde.txprocessor.store;

import com.mphasis.fde.txprocessor.domain.AccountSnapshot;
import com.mphasis.fde.txprocessor.domain.LedgerEntry;
import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import com.mphasis.fde.txprocessor.domain.TransactionType;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

@Repository
public class InMemoryAccountLedgerStore implements AccountLedgerStore {

    private final ConcurrentHashMap<String, BigDecimal> balances = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<LedgerEntry>> ledgerEntries = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ReentrantLock> accountLocks = new ConcurrentHashMap<>();

    @Override
    public LedgerEntry applyTransaction(TransactionRequest request) {
        String accountId = request.accountId();
        ReentrantLock lock = accountLocks.computeIfAbsent(accountId, k -> new ReentrantLock());
        lock.lock();
        try {
            BigDecimal currentBalance = balances.getOrDefault(accountId, BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP));
            BigDecimal normalizedAmount = request.amount().setScale(2, RoundingMode.HALF_UP);
            BigDecimal newBalance = computeNextBalance(currentBalance, request.transactionType(), normalizedAmount);

            balances.put(accountId, newBalance);

            LedgerEntry entry = new LedgerEntry(
                    request.transactionId(),
                    accountId,
                    request.transactionType(),
                    normalizedAmount,
                    request.currency(),
                    newBalance,
                    Instant.now()
            );
            ledgerEntries.computeIfAbsent(accountId, k -> new ArrayList<>()).add(entry);
            return entry;
        } finally {
            lock.unlock();
        }
    }

    private BigDecimal computeNextBalance(BigDecimal current, TransactionType type, BigDecimal amount) {
        return switch (type) {
            case CREDIT, REVERSAL -> current.add(amount);
            case DEBIT -> current.subtract(amount);
        };
    }

    @Override
    public boolean exists(String accountId) {
        return accountId != null && balances.containsKey(accountId);
    }

    @Override
    public BigDecimal getBalance(String accountId) {
        if (accountId == null) {
            return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
        }
        return balances.getOrDefault(accountId, BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP));
    }

    @Override
    public Map<String, BigDecimal> getAllBalances() {
        return Collections.unmodifiableMap(new TreeMap<>(balances));
    }

    @Override
    public List<LedgerEntry> getLedgerEntries(String accountId) {
        if (accountId == null) {
            return List.of();
        }
        ReentrantLock lock = accountLocks.get(accountId);
        if (lock == null) {
            return List.of();
        }
        lock.lock();
        try {
            List<LedgerEntry> entries = ledgerEntries.get(accountId);
            return entries == null ? List.of() : List.copyOf(entries);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<AccountSnapshot> getAccountSnapshot(String accountId) {
        if (accountId == null) {
            return Optional.empty();
        }
        ReentrantLock lock = accountLocks.get(accountId);
        if (lock == null) {
            return Optional.empty();
        }
        lock.lock();
        try {
            BigDecimal currentBalance = balances.get(accountId);
            if (currentBalance == null) {
                return Optional.empty();
            }
            List<LedgerEntry> entries = ledgerEntries.get(accountId);
            List<LedgerEntry> entriesCopy = entries == null ? List.of() : List.copyOf(entries);
            return Optional.of(new AccountSnapshot(accountId, currentBalance, entriesCopy));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void clear() {
        balances.clear();
        ledgerEntries.clear();
        accountLocks.clear();
    }
}