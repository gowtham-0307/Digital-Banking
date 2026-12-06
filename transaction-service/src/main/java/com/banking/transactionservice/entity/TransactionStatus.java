package com.banking.transactionservice.entity;

/*
PENDING -> PROCESSING -> COMPLETED (SUCCESS SCENARIO)
PENDING -> PROCESSING -> PENDING_VERIFICATION (suspicious detected)
                                              -> COMPLETED (verified)
                                              -> FLAGGED (not verified)
 */

public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FLAGGED,
    FAILED
}
