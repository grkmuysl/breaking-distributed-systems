package com.gorkemuysal.transfer;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "ledger_entries")
public class LedgerEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

   @Column(nullable = false)
    private UUID transferId;

   @Column(nullable = false)
    private Long accountId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    private Instant createdAt;

    public LedgerEntry(UUID transferId, Long accountId, BigDecimal amount){
        this.transferId = transferId;
        this.accountId = accountId;
        this.amount = amount;
        this.createdAt = Instant.now();
    }

    protected  LedgerEntry(){}

}
