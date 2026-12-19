package com.gorkemuysal.outbox.service;

import com.gorkemuysal.outbox.User;

public interface RegistrationService {
    User register(String email);
}