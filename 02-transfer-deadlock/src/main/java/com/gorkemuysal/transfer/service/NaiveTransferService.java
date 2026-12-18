package com.gorkemuysal.transfer.service;

import com.gorkemuysal.transfer.Account;
import com.gorkemuysal.transfer.AccountRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

@Service("naive")
public class NaiveTransferService implements TransferService{

   private final AccountRepository accountRepository;

   NaiveTransferService(AccountRepository accountRepository){
       this.accountRepository = accountRepository;
   }

    @Transactional
    @Override
    public void transfer(Long fromId, Long toId, BigDecimal amount) {

        if(fromId.equals(toId) || (amount.compareTo(BigDecimal.ZERO ) <= 0)  ){
                throw new IllegalArgumentException();
        }

        Account sender = accountRepository.findByIdForUpdate(fromId).orElseThrow();

        Account receiver = accountRepository.findByIdForUpdate(toId).orElseThrow();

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
