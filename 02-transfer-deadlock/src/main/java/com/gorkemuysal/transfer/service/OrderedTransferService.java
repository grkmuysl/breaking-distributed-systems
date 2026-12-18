package com.gorkemuysal.transfer.service;

import com.gorkemuysal.transfer.Account;
import com.gorkemuysal.transfer.AccountRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

@Service("ordered")
public class OrderedTransferService implements TransferService{
    private final AccountRepository accountRepository;

    OrderedTransferService(AccountRepository accountRepository){
        this.accountRepository = accountRepository;
    }

    @Transactional
    @Override
    public void transfer(Long fromId, Long toId, BigDecimal amount) {

        if(fromId.equals(toId) || (amount.compareTo(BigDecimal.ZERO ) <= 0)  ){
            throw new IllegalArgumentException("Invalid transfer: from=" + fromId + ", to=" + toId);
        }


        Account first = accountRepository.findByIdForUpdate(Math.min(fromId , toId)).orElseThrow();

        Account second = accountRepository.findByIdForUpdate(Math.max(fromId , toId)).orElseThrow();

        Account sender   = fromId.equals(first.getId()) ? first : second;
        Account receiver = fromId.equals(first.getId()) ? second : first;

        checkBalance(sender , amount);

        sender.withdraw(amount);

        receiver.deposit(amount);
    }


    void checkBalance(Account account, BigDecimal amount){
        BigDecimal balance = account.getBalance();

        if(balance.compareTo(amount) < 0){
            throw new InsufficientFundsException(account.getId());
        }

    }
}
