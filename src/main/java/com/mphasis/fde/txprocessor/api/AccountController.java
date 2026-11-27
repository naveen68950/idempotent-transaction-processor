package com.mphasis.fde.txprocessor.api;

import com.mphasis.fde.txprocessor.api.dto.AccountDetailsResponse;
import com.mphasis.fde.txprocessor.api.exception.ResourceNotFoundException;
import com.mphasis.fde.txprocessor.domain.AccountSnapshot;
import com.mphasis.fde.txprocessor.store.AccountLedgerStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.Map;

@RestController
@RequestMapping("/api/accounts")
public class AccountController {

    private final AccountLedgerStore ledgerStore;

    public AccountController(AccountLedgerStore ledgerStore) {
        this.ledgerStore = ledgerStore;
    }

    @GetMapping
    public ResponseEntity<?> getAllAccountBalances() {
        return ResponseEntity.ok(ledgerStore.getAllBalances());
    }

    @GetMapping("/{accountId}")
    public ResponseEntity<AccountDetailsResponse> getAccountDetails(@PathVariable String accountId) {
        AccountSnapshot snapshot = ledgerStore.getAccountSnapshot(accountId)
                .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + accountId));

        AccountDetailsResponse response = new AccountDetailsResponse(
                snapshot.accountId(),
                snapshot.currentBalance(),
                snapshot.ledgerEntries().size(),
                snapshot.ledgerEntries()
        );
        return ResponseEntity.ok(response);
    }
}