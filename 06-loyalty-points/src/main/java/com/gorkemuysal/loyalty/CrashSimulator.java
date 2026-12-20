package com.gorkemuysal.loyalty;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class CrashSimulator {

    private final AtomicBoolean crashAfterDbCommitOnce = new AtomicBoolean(false);

    public void crashAfterDbCommitOnce() {
        crashAfterDbCommitOnce.set(true);
    }

    public void afterDbCommit() {
        if (crashAfterDbCommitOnce.getAndSet(false)) {
            throw new IllegalStateException("Simulated crash after DB commit, before offset commit");
        }
    }
}