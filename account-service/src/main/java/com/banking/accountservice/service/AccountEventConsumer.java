package com.banking.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /*
    Consume transaction complete event from Kafka.
    Credit receiver account with the amount.
     */
    @KafkaListener(topics = "transaction-complete")
    public void consumeTransactionComplete(@Payload Map<String, Object> payload) {
        log.info("Received transaction complete event: {}", payload);
        // Handle the transaction complete event
        try{
            String receiverAccount = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal((String) payload.get("amount"));

            log.info("Crediting account {} with amount {}", receiverAccount, amount);
            accountService.creditBalance(receiverAccount, amount);
        }catch (Exception e) {
            log.error("Error processing transaction complete event: {}", e.getMessage());
        }
    }
    /*
    Consume fraud detected event from Kafka.
    Block the account if fraud is detected.
     */
    @KafkaListener(topics = "fraud-detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        log.info("Received fraud detected event: {}", payload);
        // Handle the fraud detected event
        try{
            String accountNumber = (String) payload.get("accountNumber");
            log.info("Blocking account {} due to fraud detection", accountNumber);
            accountService.blockAccount(accountNumber);
        }catch (Exception e) {
            log.error("Error processing fraud detected event: {}", e.getMessage());
        }
    }
}
