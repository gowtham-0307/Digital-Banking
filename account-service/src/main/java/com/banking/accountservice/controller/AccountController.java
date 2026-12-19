package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {
    private final AccountService accountService;

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(@Valid @RequestBody CreateAccountRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(request));
    }


    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(@PathVariable String accountNumber) {
        return ResponseEntity.status(HttpStatus.OK).body(accountService.getAccount(accountNumber));
    }

    @GetMapping("/allaccounts")
    public ResponseEntity<List<AccountResponse>> getAllAccounts() {
        return ResponseEntity.status(HttpStatus.OK).body(accountService.getAllAccounts());
    }

    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(@PathVariable String accountNumber) {
        return ResponseEntity.status(HttpStatus.OK).body(accountService.getBalance(accountNumber));
    }

    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(@PathVariable String accountNumber) {
        accountService.blockAccount(accountNumber);
        return ResponseEntity.status(HttpStatus.OK).body("Account blocked successfully");
    }


    /*
    SAGA Step 1: Deduct Balance from Account Service
    Called by Transaction Service when transaction is initiated.
    This method will be called to check if the account has sufficient balance to perform the transaction.
    If the account has sufficient balance, it will block the amount and return a success response.
    If the account does not have sufficient balance, it will return a failure response.
     */

    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<String> deductBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount) {
        accountService.deductBalance(accountNumber, amount);
        return ResponseEntity.status(HttpStatus.OK).body("Balance deducted successfully");
    }

    /*
    SAGA step 4; Compensating transaction endpoint
    CALLED BY TRANSACTION SERVICE IN TWO SCENARIOS:
    1. FRAUD detected in the Transaction Service. - REFUND TO SENDER
    2. TRANSACTION COMPLETED SUCCESSFULLY - CREDIT TO RECEIVER
    This method will be called to refund the amount to the sender account in case of fraud detection
     */

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount) {
        accountService.creditBalance(accountNumber, amount);
        return ResponseEntity.status(HttpStatus.OK).body("Balance credited successfully");
    }

    @PutMapping("/{accountNumber}/refund")
    public ResponseEntity<String> refundBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount) {
        accountService.refundBalance(accountNumber, amount);
        return ResponseEntity.status(HttpStatus.OK).body("Balance refunded successfully");
    }
}
