package com.gorkemuysal.transfer;

import jakarta.persistence.*;

import java.math.BigDecimal;

@Entity
public class Account {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
   private Long id;

    private String owner;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal balance;

    public Account(String owner, BigDecimal balance) {
        this.owner = owner;
        this.balance = balance;
    }

    protected Account(){}

    public void withdraw(BigDecimal amount) { balance = balance.subtract(amount); }
    public void deposit(BigDecimal amount)  { balance = balance.add(amount); }

    public BigDecimal getBalance(){return balance;}

    public Long getId(){return id;}

}
