package com.gorkemuysal.ticket;

import com.gorkemuysal.ticket.service.EventNotFoundException;
import com.gorkemuysal.ticket.service.SoldOutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Tüm controller'lar için merkezi hata yönetimi.
 *
 * Cevaplar RFC 9457 "Problem Details" formatında döner (Content-Type: application/problem+json):
 *   { "type": "about:blank", "title": "Conflict", "status": 409, "detail": "...", "instance": "/events/1/purchase" }
 *
 * ResponseEntityExceptionHandler'ı extend etmek, Spring MVC'nin kendi hatalarını
 * (405 Method Not Allowed, eksik parametre, okunamayan body vb.) da aynı formatta döndürür.
 */
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    /** Biletler tükendi: istek geçerli ama kaynağın mevcut durumuyla çelişiyor → 409. */
    @ExceptionHandler(SoldOutException.class)
    ProblemDetail handleSoldOut(SoldOutException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
    }

    @ExceptionHandler(EventNotFoundException.class)
    ProblemDetail handleEventNotFound(EventNotFoundException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    }

    /** Örn. /events/abc/purchase: path variable Long'a çevrilemedi → 400. */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ProblemDetail handleTypeMismatch(MethodArgumentTypeMismatchException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Invalid value '%s' for parameter '%s'".formatted(ex.getValue(), ex.getName()));
    }

    /**
     * Beklenmeyen her şey → 500. Detayı loglanır ama istemciye sızdırılmaz.
     * Not: Optimistic/serializable yöntemlerde retry'lar tükenirse gelen
     * kilit hataları da şimdilik buraya düşer; o adımda onlara özel handler ekleyeceğiz.
     */
    @ExceptionHandler(Exception.class)
    ProblemDetail handleUnexpected(Exception ex) {
        log.error("Unexpected error", ex);
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error");
    }
}
