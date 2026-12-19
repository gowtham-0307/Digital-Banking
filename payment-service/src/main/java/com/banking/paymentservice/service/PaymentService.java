package com.banking.paymentservice.service;

import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repository.PaymentRepository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import com.razorpay.Utils;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";
    private static final String PAYMENT_FAILED_TOPIC = "payment.failed";

    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("${razorpay.key-secret}")
    private String keySecret;

    @Value("${razorpay.webhook-secret:}")
    private String webhookSecret;

    /*
    Create Razorpay payment order
    1. create order in Razorpay
    2. Save payment record in DB
    3. Return order details to frontend
    4. Frontend shows Razorpay checkout
    5. User pays
    6. Razorpay calls Webhook
     */
    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException {
        log.info("Creating payment order for account: {} amount: {}",
                request.getAccountNumber(), request.getAmount());

        if (keyId == null || keyId.isBlank() || keySecret == null || keySecret.isBlank()) {
            throw new IllegalStateException("Razorpay credentials are not configured. Set RAZORPAY_KEY_ID and RAZORPAY_KEY_SECRET.");
        }

        RazorpayClient razorpayClient = new RazorpayClient(keyId, keySecret);

        // Convert the amount to paise safely without int overflow
        long convertedAmount = request.getAmount()
                .multiply(BigDecimal.valueOf(100)).longValueExact();

        JSONObject orderRequest = new JSONObject();
        orderRequest.put("amount", convertedAmount);
        orderRequest.put("currency", "INR");
        orderRequest.put("receipt", "rcpt_" + System.currentTimeMillis() + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 10));

        Order razorpayOrder = razorpayClient.orders.create(orderRequest);

        log.info("Razorpay order created: {}", razorpayOrder.get("id").toString());

        // Save payment record in DB
        Payment payment = new Payment();
        payment.setRazorpayOrderId(razorpayOrder.get("id").toString());
        payment.setAccountNumber(request.getAccountNumber());
        payment.setAmount(request.getAmount());
        payment.setCurrency("INR");
        payment.setPaymentStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment savedPayment = paymentRepository.save(payment);

        return new PaymentOrderResponse(
                savedPayment.getId(),
                razorpayOrder.get("id").toString(),
                request.getAmount(),
                "INR",
                "CREATED",
                keyId
        );

    }

    public void handleWebhook(String rawPayload, String signature) {
        if (webhookSecret != null && !webhookSecret.isBlank()) {
            if (signature == null || signature.isBlank()) {
                throw new SecurityException("Missing X-Razorpay-Signature header");
            }
            try {
                boolean valid = Utils.verifyWebhookSignature(rawPayload, signature, webhookSecret);
                if (!valid) {
                    throw new SecurityException("Webhook signature verification failed");
                }
            } catch (RazorpayException e) {
                throw new SecurityException("Webhook signature verification error: " + e.getMessage(), e);
            }
        } else {
            log.warn("RAZORPAY_WEBHOOK_SECRET is not set; skipping webhook signature verification");
        }

        JSONObject root = new JSONObject(rawPayload);
        String event = root.optString("event", "");
        log.info("Received Razorpay webhook: {}", event);

        if ("payment.captured".equals(event)) {
            handlePaymentSuccess(root);
        } else if ("payment.failed".equals(event)) {
            handlePaymentFailure(root);
        }
    }

    private void handlePaymentSuccess(JSONObject root) {
        try {
            JSONObject paymentData = extractPaymentData(root);
            if (paymentData == null) {
                log.error("Invalid Razorpay payment.captured payload: missing payment entity");
                return;
            }
            String orderId = paymentData.optString("order_id", "");
            String paymentId = paymentData.has("id")
                    ? paymentData.optString("id", "")
                    : paymentData.optString("payment_id", "");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found for order: " + orderId));

            payment.setRazorpayPaymentId(paymentId);
            payment.setPaymentStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(payment);

            // Publish event to Kafka after payment is completed
            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("razorpayPaymentId", paymentId);

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC, payment.getId(), event);

            log.info("Payment completed: {}", payment.getId());

        } catch (Exception e) {
            log.error("Error handling payment success: {}", e.getMessage());
        }
    }

    private void handlePaymentFailure(JSONObject root) {
        try {
            JSONObject paymentData = extractPaymentData(root);
            if (paymentData == null) {
                log.error("Invalid Razorpay payment.failed payload: missing payment entity");
                return;
            }
            String orderId = paymentData.optString("order_id", "");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found for order: " + orderId));

            payment.setPaymentStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Razorpay");
            paymentRepository.save(payment);

            // Publish event to Kafka after payment failed
            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("reason", "Payment failed via Razorpay");

            kafkaTemplate.send(PAYMENT_FAILED_TOPIC, payment.getId(), event);

            log.warn("Payment failed: {}", payment.getId());

        } catch (Exception e) {
            log.error("Error handling payment failure: {}", e.getMessage());
        }
    }

    private JSONObject extractPaymentData(JSONObject root) {
        JSONObject payloadObj = root.optJSONObject("payload");
        if (payloadObj == null) {
            return null;
        }
        JSONObject paymentWrapper = payloadObj.optJSONObject("payment");
        if (paymentWrapper == null) {
            return null;
        }
        return paymentWrapper.optJSONObject("entity");
    }

}

























