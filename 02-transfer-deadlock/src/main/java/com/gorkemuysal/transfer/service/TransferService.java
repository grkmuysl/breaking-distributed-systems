package com.gorkemuysal.transfer.service;

import java.math.BigDecimal;

public interface TransferService {

    void transfer(Long fromId, Long toId, BigDecimal amount);


}
