package com.gorkemuysal.outbox;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

// Testlerin "tam burada süreç ölsün" diyebilmesi için
@Component
public class CrashSimulator {

    private volatile boolean crashBeforeDbWrite = false;

    // Tek seferlik: sadece bir sonraki yayında çöker, sonra normale döner
    private final AtomicBoolean crashAfterSendOnce = new AtomicBoolean(false);

    public void crashBeforeDbWrite(boolean enabled) {
        this.crashBeforeDbWrite = enabled;
    }

    public void beforeDbWrite() {
        if (crashBeforeDbWrite) {
            throw new IllegalStateException("Simulated crash before DB write");
        }
    }




    public void crashAfterSendOnce() {
        crashAfterSendOnce.set(true);
    }

    public void afterSend() {
        if (crashAfterSendOnce.getAndSet(false)) {
            throw new IllegalStateException("Simulated crash after send, before marking published");
        }
    }
}