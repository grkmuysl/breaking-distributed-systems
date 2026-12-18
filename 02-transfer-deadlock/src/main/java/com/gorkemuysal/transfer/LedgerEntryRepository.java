package com.gorkemuysal.transfer;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry , Long> {

    @Query("select coalesce(sum(e.amount), 0) from LedgerEntry e where e.accountId = :accountId")
    BigDecimal balanceOf(@Param("accountId") Long accountId);

    // 1. Bütün kayıtların toplamı sıfır olmalı (para yoktan var olmaz, yok olmaz)
    @Query("select coalesce(sum(e.amount), 0) from LedgerEntry e")
    BigDecimal totalOfAllEntries();

    // 2. Her transfer tam 2 satır olmalı ve toplamı 0 olmalı → bu liste boş dönmeli
    @Query("select e.transferId from LedgerEntry e group by e.transferId " +
            "having count(e) <> 2 or sum(e.amount) <> 0")
    List<UUID> unbalancedTransfers();

    // 3. Sistem hesabı dışında hiçbir hesap eksiye düşmemeli → bu liste boş dönmeli
    @Query("select e.accountId from LedgerEntry e where e.accountId <> :systemAccountId " +
            "group by e.accountId having sum(e.amount) < 0")
    List<Long> negativeAccounts(@Param("systemAccountId") Long systemAccountId);

}
