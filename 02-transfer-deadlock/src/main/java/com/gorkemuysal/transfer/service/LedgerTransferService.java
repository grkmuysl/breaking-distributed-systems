package com.gorkemuysal.transfer.service;

import com.gorkemuysal.transfer.Account;
import com.gorkemuysal.transfer.AccountRepository;
import com.gorkemuysal.transfer.LedgerEntry;
import com.gorkemuysal.transfer.LedgerEntryRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service("ledger")
public class LedgerTransferService implements TransferService{
    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;

    LedgerTransferService(AccountRepository accountRepository , LedgerEntryRepository ledgerEntryRepository){
        this.accountRepository = accountRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
    }

    @Transactional
    @Override
    public void transfer(Long fromId, Long toId, BigDecimal amount) {

        if(fromId.equals(toId) || (amount.compareTo(BigDecimal.ZERO ) <= 0)  ){
            throw new IllegalArgumentException("Invalid transfer: from=" + fromId + ", to=" + toId);
        }


        // Kilitleri ID sırasıyla al (deadlock önleme). Dönen nesneleri kullanmıyoruz, satır sadece mutex.
        accountRepository.findByIdForUpdate(Math.min(fromId, toId)).orElseThrow();
        accountRepository.findByIdForUpdate(Math.max(fromId, toId)).orElseThrow();

        checkBalance(fromId , amount);

        UUID transferId = UUID.randomUUID();
        ledgerEntryRepository.save(new LedgerEntry(transferId, fromId, amount.negate()));
        ledgerEntryRepository.save(new LedgerEntry(transferId, toId, amount));

    }


   private void checkBalance(Long fromId, BigDecimal amount){
        BigDecimal balance = ledgerEntryRepository.balanceOf(fromId);

        if(balance.compareTo(amount) < 0){
            throw new InsufficientFundsException(fromId);
        }

    }
}
