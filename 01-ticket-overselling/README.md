# 01 · Ticket Overselling

100 koltuklu bir etkinlik için bilet satan tek bir servis. Aynı anda 500 istek geldiğinde **100'den fazla bilet satılabiliyor mu?** Önce bozdum, sonra 4 farklı yöntemle düzelttim ve ölçtüm.

**Konular:** transaction, isolation seviyeleri, lost update, pessimistic / optimistic locking, retry

## Çalıştırma

Docker açık olmalı (testler Testcontainers ile geçici bir Postgres 17 başlatır).

```bash
./mvnw test -Dtest=OversellingTest
```

Uygulamayı elle çalıştırmak için (`../docker/postgres.yaml` otomatik başlar):

```bash
./mvnw spring-boot:run
curl -X POST "localhost:8080/events/1/purchase?strategy=atomic"
```

`strategy`: `naive`, `atomic`, `pessimistic`, `optimistic`, `serializable`

## Yapı

```
src/main/java/.../ticket
├── Event.java, Ticket.java           ← events (kalan bilet sayacı), tickets (satılan her bilet bir satır)
├── EventRepository.java              ← her yöntemin özel sorgusu burada
├── TicketController.java             ← POST /events/{id}/purchase?strategy=...
├── GlobalExceptionHandler.java       ← ProblemDetail (409 sold out, 404 not found)
└── service/
    ├── TicketService.java            ← ortak interface
    ├── NaiveTicketService.java
    ├── AtomicTicketService.java
    ├── PessimisticLockTicketService.java
    ├── OptimisticLockTicketService.java
    └── SerializableTicketService.java
src/test/java/.../ticket
└── OversellingTest.java              ← aynı test 5 implementasyona karşı (@ParameterizedTest)
```

**Neden iki tablo?** Overselling'in kanıtı `tickets` tablosu. Lost update olduğunda `events.remaining` sayacı masum görünebilir (hatta 0 olabilir), ama `tickets` tablosunda 100'den fazla satır olur.

## Test nasıl çalışıyor?

- 500 görev, 64 thread'li bir `ExecutorService`'e verilir.
- Hepsi bir `CountDownLatch(1)` önünde bekler, latch açılınca **aynı anda** başlar; ikinci bir `CountDownLatch(500)` hepsinin bitmesini bekler.
- Bağlantı havuzu 10 bağlantı, yani aynı anda en fazla 10 transaction çalışır.
- Doğrulanan kurallar (invariant'lar):
  - `tickets <= 100` (kapasite aşılmamalı)
  - `tickets == 100 - remaining` (sayaç ile satışlar tutarlı)
  - `success == tickets` (başarılı dönen her istek gerçekten bir bilet)
  - beklenmeyen exception yok

## Yöntemler

### 0. Naif: SELECT → kontrol → UPDATE ❌

```java
Event event = eventRepository.findById(eventId)...;
if (event.getRemaining() <= 0) throw new SoldOutException(eventId);
eventRepository.updateRemaining(eventId, event.getRemaining() - 1);   // "remaining = 9 yap"
```

Veritabanına giden komut "1 azalt" değil, Java'da hesaplanmış **mutlak değer**: "9 yap". İki transaction aynı anda 10 okursa ikisi de "9 yap" der: 2 bilet satılır, sayaç 1 azalır. Kontrol (`if`) ile yazma arasında da durum değişebildiği için (check-then-act) kapasite kontrolü de işe yaramaz.

### 1. Atomik UPDATE ✅

```sql
UPDATE events SET remaining = remaining - 1 WHERE id = ? AND remaining > 0
```

Kontrol ve düşürme tek bir SQL ifadesinde. Postgres satırı UPDATE sırasında kilitler; bekleyen transaction, kilit açılınca `WHERE` koşulunu ve `remaining - 1` hesabını **satırın en güncel değeri üzerinden** yeniden yapar. Etkilenen satır sayısı 0 ise bilet kalmamıştır.

### 2. Pessimistic lock: `SELECT ... FOR UPDATE` ✅

```java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@Query("select e from Event e where e.id = :id")
Optional<Event> findByIdForUpdate(Long id);
```

Naif akışın aynısı, ama okurken satır kilitlenir. Diğer transaction'lar commit'e kadar `SELECT` satırında bekler, sonra güncel değeri okur. Retry yok, bekleme var.

### 3. Optimistic lock: `@Version` + retry ✅

```java
@Version private Long version;
// UPDATE events SET remaining=?, version=6 WHERE id=? AND version=5   → 0 satır → exception
```

Kilit yok. Çakışma yazma anında fark edilir (`ObjectOptimisticLockingFailureException`) ve işlem baştan denenir. Retry döngüsü **transaction'ın dışında**, her deneme `TransactionTemplate` ile yeni bir transaction; denemeler arasında 1–9 ms rastgele bekleme.

### 4. `SERIALIZABLE` isolation + retry ✅

Kodda kilit veya version yok, naif mantık aynen duruyor; doğruluk veritabanına bırakılıyor. Postgres, transaction'ların sırayla çalışmış gibi davranamayacağını fark ettiğinde birini `SQLState 40001` (`could not serialize access due to concurrent update`) ile iptal eder. Hata Hibernate/Spring katmanlarında farklı sınıflara sarılabildiği için exception zincirinde `40001` kodu aranıp retry ediliyor.

## Sonuçlar

5 çalıştırmanın **medyanı** (aralık parantez içinde). Ortam: MacBook Air, Postgres 17 (Testcontainers), HikariCP 10 bağlantı, 64 thread, 500 istek, 100 koltuk.

| Yöntem | Süre (ms) | Satılan bilet | `remaining` | Retry | Sonuç |
|---|---|---|---|---|---|
| naive | 403 (378–511) | **500** | 47 (44–57) | 0 | ❌ 400 fazla satış |
| atomic | **186** (143–238) | 100 | 0 | 0 | ✅ |
| pessimistic | 323 (281–410) | 100 | 0 | 0 | ✅ |
| optimistic | 322 (262–355) | 100 | 0 | 700 (678–716) | ✅ |
| serializable | 393 (357–467) | 100 | 0 | 445 (416–576) | ✅ |

**Okuma:**

- **Naif:** 500 isteğin hepsine bilet satıldı ama sayaç sadece ~53 azaldı, yani ~447 güncelleme kayboldu. `remaining` hiç eksiye düşmedi: lost update veride iz bırakmıyor.
- **Atomic açık ara en hızlısı:** tek sorgu, veritabanına tek gidiş, retry yok.
- **Pessimistic:** retry yok ama 500 istek tek satırın kilidi için sıraya giriyor ve kilit tutulurken 3 sorgu (SELECT, UPDATE, INSERT) çalışıyor.
- **Optimistic:** ~700 retry, yani istek başına ~1.4 boşa giden transaction. Herkesin aynı satırı güncellediği bu senaryo optimistic locking'in en kötü durumu; çakışma nadir olsaydı retry ~0 olurdu.
- **Serializable:** en yavaşı. Retry'a ek olarak Postgres çakışmaları tespit etmek için ek takip yapıyor ve tek satırlık bu senaryoda bunun bir getirisi yok.
- Yöntemler arasındaki ~50–100 ms'lik farklar bu ölçekte gürültüyle aynı büyüklükte; sağlam olan sonuçlar doğruluk ve retry sayıları.

## Hangisi ne zaman?

| Yöntem | Tercih et | Kaçın |
|---|---|---|
| **Atomik UPDATE** | Kural tek bir SQL ifadesine sığıyorsa: stok düşürme, sayaç, bakiye. **İlk tercih.** | Okuma ile yazma arasında Java mantığı gerekiyorsa |
| **Pessimistic** | Arada Java mantığı var ve **çakışma sık** (örn. "kişi başı en fazla 4 bilet") | Kilit tutarken yavaş iş (dış servis çağrısı) yapılacaksa; birden çok satır kilitlenecekse deadlock riski |
| **Optimistic** | **Çakışma nadir**, kilit tutmak istemiyorsun (profil/form düzenleme, "kayıt başkası tarafından değiştirildi") | Tek bir satıra yoğun yük (bu proje) |
| **Serializable** | Kural **birden fazla satıra** bağlı ve kilitlenecek tek bir satır yok (write skew) | Tek satırlık basit sayaçlar; retry altyapısı yoksa |

## Yol üstünde öğrendiklerim (tuzaklar)

- **`@Transactional` yoksa dirty checking çalışmaz.** `findById` dönen entity takip edilmez, `decrementRemaining()` hiç yazılmaz. Bu durumda lost update değil, "hiç update yok" görürsün.
- **`@Version` entity'nin tamamını etkiler.** Eklediğim anda naif servis de optimistic locking yapmaya başladı. Çözüm: naif servisin yazmasını açık bir JPQL UPDATE'e çevirmek (toplu JPQL sorguları version kontrolü yapmaz).
- **Retry transaction'ın dışında olmalı.** Optimistic exception commit sırasında, metot döndükten sonra proxy içinde fırlar; aynı metodun içindeki `try/catch` yakalayamaz. Aynı sınıftan `this.method()` çağırmak da proxy'yi atlar (self-invocation). `TransactionTemplate` ikisini de çözüyor.
- **Paylaşılan `TransactionTemplate` bean'inin isolation'ını değiştirme.** Serializable servis için kendi template'imi oluşturdum; yoksa optimistic servis de SERIALIZABLE çalışırdı.
- **`jakarta.transaction.Transactional` yerine Spring'in `@Transactional`'ı.** `isolation` parametresi sadece Spring'inkinde var.
- **Sınır koşulu:** `remaining < 0` yazınca 101. bilet satıldı (`remaining = -1`). Kilit doğru çalışıyordu, hata `if`'teydi.
- **Executor exception'ları yutar.** Testte her exception yakalanıp türüne göre sayılıyor, `countDown()` `finally` içinde ve `await` her zaman timeout'lu.

## Kendini test et

**Lost update ile write skew arasındaki fark ne?**

- **Lost update:** İki transaction **aynı satırı** okuyup **aynı satıra** yazar; sonra yazan öncekini ezer. (Bu projedeki naif servis.)
- **Write skew:** İki transaction aynı veriyi okur ama **farklı satırlara** yazar. Kimse kimseyi ezmez; her biri tek başına kuralı korur, ikisi birlikte bozar. Örnek: "en az 1 nöbetçi doktor" kuralı varken Alice ve Bob aynı anda "nöbetçi sayısı 2, ben çıkabilirim" deyip kendi satırlarını günceller → 0 nöbetçi. Koltuk bazlı satışta "5 numaralı koltuk boş mu?" kontrolünden sonra iki ayrı INSERT de aynı problemdir; kilitlenecek satır olmadığı için `@Version` veya `FOR UPDATE` işe yaramaz, unique constraint veya SERIALIZABLE gerekir.

**`READ COMMITTED` hangisini engellemez?** İkisini de.

| Postgres seviyesi | Lost update | Write skew |
|---|---|---|
| READ COMMITTED (varsayılan) | ❌ | ❌ |
| REPEATABLE READ | ✅ (ikinci transaction 40001 alır) | ❌ |
| SERIALIZABLE | ✅ | ✅ |

Bu tablo Postgres'e özel: MySQL'in REPEATABLE READ seviyesi lost update'i engellemez.
