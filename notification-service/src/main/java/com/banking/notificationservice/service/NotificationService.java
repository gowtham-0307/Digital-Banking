package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload){
        try {
            String accountNumber = String.valueOf(payload.getOrDefault("accountNumber", "UNKNOWN"));
            String otp = String.valueOf(payload.getOrDefault("otp", ""));
            String amount = valueOrDefault(payload, "amount", "N/A");
            String reason = String.valueOf(payload.getOrDefault("reason", "Suspicious activity"));

            sendAlert(accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format("Suspicious activity detected on your account. " +
                            "Reason: %s. " +
                            "A transaction of %s is pending verification. " +
                            "Your OTP is %s (valid for 5 minutes). " +
                            "If this wasn't you, ignore this message.",
                            reason, amount, otp
                    )
            );


        } catch (Exception e) {
            log.error("Error sending OTP notification. {}" , e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload){
        try{
            String senderAccountNumber = (String)payload.get("senderAccountNumber");
            String receiverAccountNumber = (String)payload.get("receiverAccountNumber");
            String amount = payload.get("amount").toString();

            // Send debit alert to sender
            sendAlert(senderAccountNumber,
                    "DEBIT ALERT",
                    String.format("%s has been debited from your account %s", amount, senderAccountNumber));

            // Send credit alert to receiver
            sendAlert(receiverAccountNumber,
                    "CREDIT ALERT",
                    String.format("%s has been credited to your account %s", amount, receiverAccountNumber));

        }catch (Exception e){
            log.error("Error sending transaction completed notification. {}" , e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload){
        try{
            String accountNumber = String.valueOf(
                    payload.getOrDefault("accountNumber", payload.getOrDefault("senderAccountNumber", "UNKNOWN")));
            String reason = String.valueOf(payload.getOrDefault("reason", "Suspicious activity"));
            String amount = valueOrDefault(payload, "amount", "N/A");

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format("Suspicious activity detected on your account. "
                            + "Reason: %s. A transaction of %s was flagged. "
                            + "If this wasn't you, please contact support immediately.",
                            reason, amount));



        }catch (Exception e){
            log.error("Error sending fraud detected notification. {}" , e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(@Payload Map<String, Object> payload){
        try{
            String senderAccountNumber = (String)payload.get("senderAccountNumber");
            String amount = payload.get("amount").toString();
            String reason = (String)payload.get("reason");

            sendAlert(senderAccountNumber,
                    "REFUND PROCESSED",
                            String.format("Your transaction has been cancelled. " +
                                    "Amount: %s has been refunded to %s. " +
                                    "Reason: %s", amount, senderAccountNumber, reason));

        }catch (Exception e){
            log.error("Error sending transaction refunded notification. {}" , e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload){
        try{
            String accountNumber = String.valueOf(payload.getOrDefault("accountNumber", "UNKNOWN"));
            String amount = valueOrDefault(payload, "amount", "N/A");
            String razorpayPaymentId = String.valueOf(payload.getOrDefault("razorpayPaymentId", "N/A"));

            sendAlert(accountNumber,
                    "PAYMENT SUCCESSFUL",
                    String.format("Your payment of %s has been completed successfully. Razorpay Id: %s",
                            amount, razorpayPaymentId));


        }catch (Exception e){
            log.error("Error sending payment completed notification. {}" , e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(@Payload Map<String, Object> payload){
        try{
            String accountNumber = (String)payload.get("accountNumber");
            String amount = payload.get("amount").toString();
            String reason = (String)payload.get("reason");

            sendAlert(accountNumber,
                    "PAYMENT FAILED",
                    String.format("Your payment of %s has failed. Reason: %s", amount, reason));


        } catch (Exception e) {
            log.error("Error sending payment failed notification. {}" , e.getMessage());
        }
    }

    private String valueOrDefault(Map<String, Object> payload, String key, String defaultValue) {
        Object value = payload.get(key);
        return value != null ? value.toString() : defaultValue;
    }

    private void sendAlert(String accountNumber, String subject, String message) {

        log.info("-----------------------------------");
        log.info("Account Number: {}", accountNumber);
        log.info("Subject: {}", subject);
        log.info("Message: {}", message);
        log.info("-----------------------------------");
    }
}
