# 01 · Ticket Overselling

100 koltuklu bir etkinlik için bilet satan tek bir servis. Aynı anda 500 istek geldiğinde **100'den fazla bilet satılabiliyor mu?** Önce sistemi bilerek bozdum, sonra dört farklı yöntemle düzeltip her birini ölçtüm.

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

- 500 satın alma görevi, 64 thread'li bir `ExecutorService`'e verilir.
- Görevlerin hepsi bir `CountDownLatch(1)` önünde bekler ve latch açılınca **aynı anda** başlar. İkinci bir `CountDownLatch(500)`, test bitmeden önce hepsinin tamamlanmasını bekler.
- Bağlantı havuzunda 10 bağlantı var, yani veritabanında aynı anda en fazla 10 transaction çalışır.
- Test sonunda şu kurallar (invariant'lar) doğrulanır:
  - `tickets <= 100` (kapasite aşılmamalı)
  - `tickets == 100 - remaining` (sayaç ile satışlar tutarlı)
  - `success == tickets` (başarılı dönen her istek gerçekten bir bilet)
  - beklenmeyen exception yok

## Yöntemler

### 0. Naif: önce oku, kontrol et, sonra yaz ❌

```java
Event event = eventRepository.findById(eventId)...;
if (event.getRemaining() <= 0) throw new SoldOutException(eventId);
eventRepository.updateRemaining(eventId, event.getRemaining() - 1);   // "remaining = 9 yap"
```

Servis önce satırı okuyor (`SELECT`), kalan bilet olup olmadığını Java'da kontrol ediyor ve sonra yeni değeri yazıyor (`UPDATE`). Sorun şu: veritabanına giden komut "1 azalt" değil, Java'da hesaplanmış **mutlak bir değer**, yani "9 yap". İki transaction aynı anda 10 okursa ikisi de "9 yap" der; sonuçta 2 bilet satılır ama sayaç yalnızca 1 azalır. Ayrıca kontrol (`if`) ile yazma arasında başka bir transaction durumu değiştirebildiği için (check-then-act) kapasite kontrolü de koruma sağlamaz.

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

Akış naif sürümle aynı, tek fark okurken satırın kilitlenmesi. Diğer transaction'lar, kilidi tutan transaction commit edene kadar `SELECT` satırında bekler ve sonra güncel değeri okur. Bu yöntemde retry gerekmiyor; bedeli, transaction'ların sırayla beklemesi.

### 3. Optimistic lock: `@Version` + retry ✅

```java
@Version private Long version;
// UPDATE events SET remaining=?, version=6 WHERE id=? AND version=5   → 0 satır → exception
```

Bu yöntemde kilit yok. Her satır bir `version` numarası taşıyor ve UPDATE yalnızca okunan version hâlâ aynıysa uygulanıyor. Arada başka biri satırı değiştirdiyse çakışma yazma anında fark ediliyor (`ObjectOptimisticLockingFailureException`) ve işlem baştan deneniyor. Retry döngüsü **transaction'ın dışında** duruyor: her deneme `TransactionTemplate` ile açılan yeni bir transaction ve denemeler arasında 1–9 ms rastgele bekleniyor.

### 4. `SERIALIZABLE` isolation + retry ✅

Kodda kilit ya da version yok, naif mantık olduğu gibi duruyor; doğruluğu sağlamak veritabanına bırakılıyor. Postgres, transaction'ların sırayla çalışmış gibi davranamayacağını fark ettiğinde birini `SQLState 40001` (`could not serialize access due to concurrent update`) ile iptal eder. Hata Hibernate/Spring katmanlarında farklı sınıflara sarılabildiği için exception zincirinde `40001` kodu aranıp retry ediliyor.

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

- **Naif:** 500 isteğin hepsine bilet satıldı ama sayaç sadece ~53 azaldı, yani ~447 güncelleme kayboldu. `remaining` hiç eksiye düşmedi; lost update veride bir iz bırakmıyor.
- **Atomic açık ara en hızlısı:** her satın alma tek bir sorgu ve veritabanına tek bir gidiş, üstelik hiç retry yok.
- **Pessimistic:** retry yok, ama 500 istek tek satırın kilidi için sıraya giriyor ve kilit tutulduğu sürece üç sorgu (SELECT, UPDATE, INSERT) çalışıyor.
- **Optimistic:** ~700 retry yaptı, yani istek başına ortalama ~1,4 transaction boşa gitti. Herkesin aynı satırı güncellediği bu senaryo optimistic locking için en kötü durum; çakışma nadir olsaydı retry sayısı sıfıra yakın olurdu.
- **Serializable:** en yavaşı. Retry'ların yanında Postgres çakışmaları tespit etmek için ek takip yapıyor, ama tek satırlık bu senaryoda bu takip bir şey kazandırmıyor.
- Yöntemler arasındaki ~50–100 ms'lik süre farkları bu ölçekte ölçüm gürültüsüyle aynı büyüklükte. Güvenilir sonuçlar doğruluk ve retry sayıları.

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
- **Sınır koşulu:** Kontrolde `remaining <= 0` yerine `remaining < 0` yazınca 101. bilet de satıldı ve sayaç `-1` oldu. Kilit doğru çalışıyordu, hata `if` koşulundaydı.
- **Executor, görevlerin içindeki exception'ları sessizce yutar.** Bu yüzden testte her exception yakalanıp türüne göre sayılıyor, `countDown()` `finally` içinde çağrılıyor ve `await` her zaman bir timeout ile kullanılıyor; böylece bir hata testi sonsuza kadar bekletemiyor.

## Kendini test et

**Lost update ile write skew arasındaki fark ne?**

- **Lost update:** İki transaction **aynı satırı** okuyup **aynı satıra** yazar; sonra yazan öncekini ezer. (Bu projedeki naif servis.)
- **Write skew:** İki transaction aynı veriyi okur ama **farklı satırlara** yazar. Kimse kimseyi ezmez; her biri tek başına kuralı korur, ikisi birlikte bozar. Örnek: "en az 1 nöbetçi doktor" kuralı varken Alice ve Bob aynı anda "nöbetçi sayısı 2, ben çıkabilirim" deyip kendi satırlarını günceller ve sonuçta hiç nöbetçi kalmaz. Koltuk bazlı satışta "5 numaralı koltuk boş mu?" kontrolünden sonra iki ayrı INSERT de aynı problemdir; kilitlenecek satır olmadığı için `@Version` veya `FOR UPDATE` işe yaramaz, unique constraint veya SERIALIZABLE gerekir.

**`READ COMMITTED` hangisini engellemez?** İkisini de.

| Postgres seviyesi | Lost update | Write skew |
|---|---|---|
| READ COMMITTED (varsayılan) | ❌ | ❌ |
| REPEATABLE READ | ✅ (ikinci transaction 40001 alır) | ❌ |
| SERIALIZABLE | ✅ | ✅ |

Bu tablo Postgres'e özel: MySQL'in REPEATABLE READ seviyesi lost update'i engellemez.
