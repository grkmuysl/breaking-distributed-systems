package com.gorkemuysal.transfer.service;

public class InsufficientFundsException extends RuntimeException {
    public InsufficientFundsException(Long accountId) {
        super("Insufficient funds. Account ID: " + accountId);
    }
}
