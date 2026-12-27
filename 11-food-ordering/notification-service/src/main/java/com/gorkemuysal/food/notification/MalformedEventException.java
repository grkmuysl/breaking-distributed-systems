package com.gorkemuysal.food.notification;

// Kalıcı hata: mesajın kendisi bozuk. Kaç kez denersek deneyelim sonuç değişmez, o yüzden yeniden denenmez.
class MalformedEventException extends RuntimeException {

    MalformedEventException(String message, Throwable cause) {
        super(message, cause);
    }
}