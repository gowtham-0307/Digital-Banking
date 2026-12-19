package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.security.SecureRandom;
import java.util.List;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {
    private final AccountRepository accountRepository;
    private static SecureRandom secureRandom = new SecureRandom();

    public AccountResponse createAccount(CreateAccountRequest request) {
        log.info("Creating account for: {}", request.getEmail());

        if(accountRepository.existsByEmail(request.getEmail())) {
            log.warn("Account already exists for email: {}", request.getEmail());
            throw new RuntimeException("Account already exists for this email: " + request.getEmail());
        }
        Account account = new Account();
        AccountType accountType = AccountType.valueOf(request.getAccountType());
        account.setAccountHolderName(request.getAccountHolderName());
        account.setEmail(request.getEmail());
        account.setPhoneNumber(request.getPhoneNumber());
        account.setAccountType(accountType);
        account.setAccountStatus(AccountStatus.ACTIVE);
        account.setBalance(request.getInitialDeposit());
        account.setAccountNumber(generateAccountNumber());
        account.setInitialDeposit(request.getInitialDeposit());
        account.setDailyTransactionLimit(
                account.getAccountType() == AccountType.SAVINGS
                        ? new BigDecimal("50000.00")
                        : new BigDecimal("500000.00")
        );
        Account savedAccount = accountRepository.save(account);
        log.info("Account created successfully for: {}", savedAccount.getAccountNumber());
        return mapToResponse(savedAccount);
    }

    public AccountResponse getAccount(String accountNumber) {
        log.info("Fetching account details for: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        return mapToResponse(account);
    }

    public List<AccountResponse> getAllAccounts(){
        log.info("Fetching all the accounts");
        return accountRepository.findAll()
                .stream()
                .map(account -> (mapToResponse(account)))
                .collect(Collectors.toList());
    }

    public BigDecimal getBalance(String accountNumber) {
        log.info("Fetching balance for: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        return account.getBalance();
    }

    /*
    BLOCK ACCOUNT ENDPOINT - Called by Fraud Detection Service when suspicious activity is detected
     */

    @Transactional
    public void blockAccount(String accountNumber) {
        log.info("Blocking account: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        account.setAccountStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account blocked successfully: {}", accountNumber);
    }

    /*
    SAGA Step 1: Deduct Balance from Account Service
    Called by Transaction Service when transaction is initiated.
    This method will be called to check if the account has sufficient balance to perform the transaction.
    If the account has sufficient balance, it will block the amount and return a success response.
    If the account does not have sufficient balance, it will return a failure response.
     */
    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount) {
        log.info("Deducting balance from account: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        if (account.getAccountStatus() != AccountStatus.ACTIVE) {
            log.warn("Attempt to deduct balance from non-active account: {}", accountNumber);
            throw new RuntimeException("Account is not active. Cannot perform transactions.");
        }

        if (account.getBalance().compareTo(amount) < 0) {
            log.warn("Insufficient balance in account: {}", accountNumber);
            throw new RuntimeException("Insufficient balance in account: " + accountNumber);
        }
        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Balance deducted successfully from account: {}. New balance: {}", accountNumber, account.getBalance());
    }

    /*
    SAGA Step 4: Credit Balance to Account Service
    Called by Transaction Service / Kafka consumer when transaction completes.
     */
    @Transactional
    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("Crediting {} to account: {}", amount, accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        if (account.getAccountStatus() != AccountStatus.ACTIVE) {
            log.warn("Attempt to credit balance to non-active account: {}", accountNumber);
            throw new RuntimeException("Account is not active. Cannot perform transactions.");
        }
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Balance credited successfully to account: {}. New balance: {}", accountNumber, account.getBalance());
    }

    /*
    SAGA Compensating Refund: Allowed for ACTIVE or BLOCKED accounts so a concurrent
    fraud block cannot prevent refunding a sender's deducted amount.
     */
    @Transactional
    public void refundBalance(String accountNumber, BigDecimal amount) {
        log.info("Refunding {} to account: {}", amount, accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found for account number: " + accountNumber));
        if (account.getAccountStatus() == AccountStatus.CLOSED) {
            log.warn("Attempt to refund balance to closed account: {}", accountNumber);
            throw new RuntimeException("Account is closed. Cannot refund balance.");
        }
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Balance refunded successfully to account: {}. New balance: {}", accountNumber, account.getBalance());
    }



    // Generate a unique 12-digit account number
    private String generateAccountNumber(){
        String accountNumber;
        do {
            long number = secureRandom.nextLong(1000000000000L);
            accountNumber = String.format("%012d", number);
        } while (accountRepository.existsByAccountNumber(accountNumber));
        return accountNumber;
    }

    private AccountResponse mapToResponse(Account account) {
        AccountResponse response = new AccountResponse();
        response.setId(account.getId());
        response.setAccountNumber(account.getAccountNumber());
        response.setAccountHolderName(account.getAccountHolderName());
        response.setEmail(account.getEmail());
        response.setPhoneNumber(account.getPhoneNumber());
        response.setAccountType(account.getAccountType());
        response.setAccountStatus(account.getAccountStatus());
        response.setBalance(account.getBalance());
        response.setDailyTransactionLimit(account.getDailyTransactionLimit());
        response.setCreatedAt(account.getCreatedAt());
        return response;
    }
}
