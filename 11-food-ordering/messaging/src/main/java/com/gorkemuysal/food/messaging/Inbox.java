package com.gorkemuysal.food.messaging;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
public class Inbox {

    private final ProcessedMessageRepository processed;

    Inbox(ProcessedMessageRepository processed) {
        this.processed = processed;
    }

    // İlk kez görülüyorsa kaydeder ve true döner; daha önce işlendiyse false.
    // Kayıt, çağıranın işleminin parçasıdır: iş geri alınırsa bu kayıt da geri alınır.
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(String messageKey) {
        if (processed.existsById(messageKey)) {
            return false;
        }
        processed.save(new ProcessedMessage(messageKey));
        return true;
    }
}