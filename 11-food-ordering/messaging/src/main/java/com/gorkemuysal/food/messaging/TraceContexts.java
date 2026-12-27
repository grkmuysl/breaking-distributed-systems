package com.gorkemuysal.food.messaging;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

// İzleme bağlamını metne çevirip saklamak ve saklanan metinden geri kurmak için tek yer.
// Metin W3C traceparent biçiminde: 00-<traceId>-<spanId>-<flags>
@Component
public class TraceContexts {

    private final Tracer tracer;
    private final Propagator propagator;

    TraceContexts(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    // Şu anki bağlam, saklanabilir metin olarak. Bağlam yoksa null.
    public String current() {
        TraceContext context = tracer.currentTraceContext().context();
        if (context == null) {
            return null;
        }
        Map<String, String> headers = new HashMap<>();
        propagator.inject(context, headers, Map::put);
        return headers.get("traceparent");
    }

    // İşi, saklanmış trace'in devamı olan yeni bir span içinde çalıştırır.
    // Böylece zamanlayıcı gibi "kendi başına" uyanan kod, ilgili kaydın hikâyesine eklenir.
    // traceparent yoksa (ör. bu özellikten önce açılmış kayıt) iş şu anki bağlamda çalışır.
    public void continueTrace(String traceparent, String spanName, Runnable work) {
        if (traceparent == null) {
            work.run();
            return;
        }
        Span span = propagator.extract(Map.of("traceparent", traceparent), Map::get)
                .name(spanName)
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            work.run();
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}