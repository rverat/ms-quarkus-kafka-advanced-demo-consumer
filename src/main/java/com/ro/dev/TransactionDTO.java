package com.ro.dev;

import lombok.Builder;
import lombok.Data;

import java.math.BigDecimal;

@Data
@Builder
public class TransactionDTO {
    private String transactionId;
    private String accountId;
    private BigDecimal amount;
    private String type;
    private String timestamp;
}