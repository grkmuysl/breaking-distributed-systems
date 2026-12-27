package com.gorkemuysal.food.order;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/orders")
public class OrderController {

    // expectedTotalKurus: müşterinin ekranda gördüğü toplam. Fiyat kaynağı DEĞİL, yalnızca onay.
    record PlaceOrder(String customerId, String restaurantId, List<Pricing.Requested> lines, long expectedTotalKurus) {}

    // 409 gövdesi: uygulama "fiyat değişti, yeni toplam şu" ekranını bununla gösterir
    record PriceChanged(String error, long totalKurus, List<OrderLine> lines) {}

    private final OrderService orderService;
    private final OrderRepository orders;
    private final Pricing pricing;

    public OrderController(OrderService orderService, OrderRepository orders, Pricing pricing) {
        this.orderService = orderService;
        this.orders = orders;
        this.pricing = pricing;
    }

    // Idempotency-Key zorunlu: uygulama "Sipariş ver" basışı için bir anahtar üretir, cevap alamazsa aynı
    // anahtarla tekrar dener. Başlık yoksa Spring 400 döner.
    @PostMapping
    ResponseEntity<?> place(@RequestHeader("Idempotency-Key") String idempotencyKey,
                            @RequestBody PlaceOrder request) {
        // Bu basış daha önce sipariş olduysa (ilk cevap yolda kaybolmuş): yeni sipariş yok, ilkini dön.
        // Fiyat kontrolünden ÖNCE: arada fiyat değiştiyse bile verilmiş sipariş verilmiştir.
        String fingerprint = fingerprint(request);
        Optional<Order> earlier = orders.findByCustomerIdAndIdempotencyKey(request.customerId(), idempotencyKey);
        if (earlier.isPresent()) {
            return replay(earlier.get(), fingerprint);
        }

        if (request.lines() == null || request.lines().isEmpty()
                || request.lines().stream().anyMatch(l -> l.itemId() == null || l.quantity() <= 0)) {
            return ResponseEntity.badRequest().body(Map.of("error", "INVALID_LINES"));
        }

        List<OrderLine> lines;
        try {
            lines = pricing.price(request.restaurantId(), request.lines());
        } catch (Pricing.UnknownItemException e) {
            return ResponseEntity.badRequest().body(Map.of("error", "UNKNOWN_ITEM", "itemId", e.itemId));
        }

        long total = lines.stream().mapToLong(OrderLine::lineTotalKurus).sum();
        if (total != request.expectedTotalKurus()) {
            // Müşteri başka bir tutar gördü: onayı olmadan bu tutarı çekemeyiz
            return ResponseEntity.status(HttpStatus.CONFLICT).body(new PriceChanged("PRICE_CHANGED", total, lines));
        }

        try {
            Order order = orderService.place(request.customerId(), request.restaurantId(), lines,
                    idempotencyKey, fingerprint);
            return ResponseEntity.status(HttpStatus.CREATED).body(order);
        } catch (DataIntegrityViolationException e) {
            // Aynı anahtarla iki istek aynı anda geldi; ikisi de yukarıda "yok" gördü. Benzersizlik kısıtı
            // ikincisini durdurdu ve işlemi geri aldı (sipariş de "bloke et" komutu da yazılmadı). Kazananı dön.
            Order winner = orders.findByCustomerIdAndIdempotencyKey(request.customerId(), idempotencyKey).orElseThrow();
            return replay(winner, fingerprint);
        }
    }

    // Anahtar tanıdık. Aynı istekse (tekrar deneme) ilk siparişi dön. Başka bir istekse (ör. sepet değişmiş)
    // ilk siparişi sessizce dönmek müşteriyi yanıltır ("ayran da geldi" sanır): açık hata. Sepet değiştiyse
    // bu yeni bir basıştır, uygulama yeni anahtar üretmeli.
    private static ResponseEntity<?> replay(Order earlier, String fingerprint) {
        if (!earlier.placedBy(fingerprint)) {
            // Siparişin kimliğini söylemiyoruz: anahtarı ele geçiren biri bu yolla başkasının siparişine ulaşamasın
            return ResponseEntity.status(HttpStatus.UNPROCESSABLE_CONTENT)
                    .body(Map.of("error", "IDEMPOTENCY_KEY_REUSED"));
        }
        return ResponseEntity.status(HttpStatus.CREATED).body(earlier);
    }

    // İsteğin anlamını taşıyan alanların SHA-256 özeti. Satırlar ürün kimliğine göre sıralanır: sıra sepetin
    // anlamını değiştirmez. Özet sabit uzunlukta; isteğin kendisini (müşteri bilgisi dahil) saklamaya gerek yok.
    private static String fingerprint(PlaceOrder request) {
        String lines = request.lines() == null ? "" : request.lines().stream()
                .map(l -> l.itemId() + "x" + l.quantity())
                .sorted()
                .collect(Collectors.joining(","));
        String canonical = request.customerId() + "|" + request.restaurantId() + "|"
                + request.expectedTotalKurus() + "|" + lines;
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);   // her JVM'de SHA-256 bulunur
        }
    }

    @GetMapping("/{id}")
    Order get(@PathVariable UUID id) {
        return orders.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}