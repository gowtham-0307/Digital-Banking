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
            String accountNumber = (String)payload.get("accountNumber");
            String otp = (String)payload.get("otp");
            String transactionId = (String)payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String reason = (String)payload.get("reason");

            sendAlert(accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format("Suspicious activity detected on your account. " +
                            "Reason: %s" +
                            "A transaction of %s is pending verification. "+
                            "Your OTP is %s. Valid for 5 mins" +
                            "If this wasn't you - ignore this message.  ",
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
            String accountNumber = (String)payload.get("accountNumber");
            String reason = (String)payload.get("reason");
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format("Suspicious activity detected on your account. "
                            + "Reason: %s" + "A transaction of %s is pending verification. "
                            + "If this wasn't you - please contact our support immediately.  ",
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
            String accountNumber = (String)payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber,
                    "PAYMENT SUCCESSFUL",
                    String.format("Your payment of %s has been completed successfully."
                            , "Razorpay Id %s", amount, payload.get("razorpayPaymentId")));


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

    private void sendAlert(String accountNumber, String subject, String message){

        log.info("-----------------------------------");
        log.info("Account Number" + accountNumber);
        log.info("Subject" + subject);
        log.info("Message" + message);
        log.info("-----------------------------------");
    }
}
