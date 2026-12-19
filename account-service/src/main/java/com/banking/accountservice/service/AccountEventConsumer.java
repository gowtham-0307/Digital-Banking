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
    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionComplete(@Payload Map<String, Object> payload) {
        log.info("Received transaction completed event: {}", payload);
        try {
            String receiverAccount = (String) payload.get("receiverAccountNumber");
            Object rawAmount = payload.get("amount");
            if (receiverAccount == null || rawAmount == null) {
                log.error("Invalid transaction.completed payload - missing receiverAccountNumber or amount: {}", payload);
                return;
            }
            BigDecimal amount = new BigDecimal(String.valueOf(rawAmount));

            log.info("Crediting account {} with amount {}", receiverAccount, amount);
            accountService.creditBalance(receiverAccount, amount);
        } catch (Exception e) {
            log.error("Error processing transaction.completed event: {}", e.getMessage());
        }
    }

    /*
    Consume fraud detected event from Kafka.
    Block the account if fraud is detected.
     */
    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        log.info("Received fraud detected event: {}", payload);
        try {
            Object rawAccount = payload.get("accountNumber") != null
                    ? payload.get("accountNumber")
                    : payload.get("senderAccountNumber");
            if (rawAccount == null) {
                log.error("Invalid fraud.detected payload - missing accountNumber: {}", payload);
                return;
            }
            String accountNumber = rawAccount.toString();
            log.info("Blocking account {} due to fraud detection", accountNumber);
            accountService.blockAccount(accountNumber);
        } catch (Exception e) {
            log.error("Error processing fraud.detected event: {}", e.getMessage());
        }
    }
}
