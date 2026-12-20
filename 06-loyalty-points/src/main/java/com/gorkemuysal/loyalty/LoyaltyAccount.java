package com.gorkemuysal.loyalty;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "loyalty_accounts")
public class LoyaltyAccount {

    @Id
    private String userId;

    private int points;

    protected LoyaltyAccount() {
    }

    public String getUserId() { return userId; }
    public int getPoints() { return points; }
}