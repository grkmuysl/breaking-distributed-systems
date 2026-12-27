package com.gorkemuysal.food.order;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
// "order" SQL'de ayrılmış kelime.
// Idempotency anahtarı müşteri başına benzersiz: başka bir müşterinin aynı anahtarı benim siparişime hiç dokunmaz.
// Bu kısıt asıl korumadır: aynı müşterinin aynı anahtarla aynı anda gelen iki isteğinden yalnızca biri yazabilir.
@Table(name = "orders", uniqueConstraints = @UniqueConstraint(columnNames = {"customer_id", "idempotency_key"}))
public class Order {

    @Id
    private UUID id;

    private String customerId;
    private String restaurantId;

    // Para kuruş olarak tam sayı: 250,50 TL = 25050. Kayan noktada yuvarlama hatası olmaz.
    // Satırlardan hesaplanır; istemciden gelmez.
    private long totalKurus;

    // Ayrı bir tabloda (order_lines) tutulur. EAGER: sipariş JSON'a çevrilirken satırlar da hazır olsun.
    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "order_lines", joinColumns = @JoinColumn(name = "order_id"))
    @OrderColumn(name = "line_no")
    private List<OrderLine> lines = new ArrayList<>();

    @Enumerated(EnumType.STRING)
    private OrderStatus status;

    private Instant createdAt;

    // Şu anki bekleme durumunun son tarihi (ör. restoran en geç ne zamana kadar cevap vermeli). Yoksa null.
    private Instant deadline;

    // Siparişin verildiği andaki izleme bağlamı (W3C traceparent). Zamanlayıcı bu siparişle ilgili
    // bir iş yaptığında (ör. süre doldu, iptal) aynı trace'e devam etsin diye saklanır. Yoksa null.
    private String traceparent;

    // İstemcinin "Sipariş ver" basışına verdiği anahtar (Idempotency-Key başlığı). Aynı basışın tekrar denemeleri
    // aynı anahtarı taşır. Benzersizlik kısıtı tablonun üstünde (müşteri + anahtar).
    // Anahtarsız (null) siparişler kısıta takılmaz; Postgres'te birden çok null benzersizliği bozmaz.
    private String idempotencyKey;

    // Anahtarla gelen isteğin parmak izi: aynı anahtar başka bir sepetle gelirse bunu fark etmek için
    private String requestFingerprint;

    protected Order() {
    }

    public Order(String customerId, String restaurantId, List<OrderLine> lines, String idempotencyKey,
                 String requestFingerprint, String traceparent){
        this.id = UUID.randomUUID();
        this.customerId = customerId;
        this.restaurantId = restaurantId;
        this.lines = new ArrayList<>(lines);
        this.totalKurus = lines.stream().mapToLong(OrderLine::lineTotalKurus).sum();
        this.status = OrderStatus.PAYMENT_PENDING;
        this.createdAt = Instant.now();
        this.traceparent = traceparent;
        this.idempotencyKey = idempotencyKey;
        this.requestFingerprint = requestFingerprint;
    }

    // "get" ile başlamıyor: JSON cevabına girmesin, yalnızca karşılaştırma için
    public boolean placedBy(String fingerprint) {
        return fingerprint.equals(requestFingerprint);
    }

    public UUID getId() { return id; }
    public String getCustomerId() { return customerId; }
    public String getRestaurantId() { return restaurantId; }
    public long getTotalKurus() { return totalKurus; }
    public List<OrderLine> getLines() { return List.copyOf(lines); }
    public OrderStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getDeadline() { return deadline; }
    public String getTraceparent() { return traceparent; }
}