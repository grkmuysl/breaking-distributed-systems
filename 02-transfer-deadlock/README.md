# 02 · Transfer Deadlock

Hesaplar arası para transferi yapan bir servis. Bir transfer **iki satırı** kilitlemek zorunda: gönderen ve alıcı. A→B ve B→A transferleri aynı anda gelirse ne olur? Önce deadlock ürettim, sonra kilit sırasıyla düzelttim. Bonus olarak bakiyeyi bir kolon yerine çift taraflı kayıtların (ledger) toplamı yaptım ve mutabakat sorgularıyla doğruladım.

**Konular:** pessimistic locking (`SELECT ... FOR UPDATE`), deadlock, kilit sıralama, double-entry ledger, mutabakat, write skew

## Çalıştırma

Docker açık olmalı (testler Testcontainers ile geçici bir Postgres 17 başlatır).

```bash
./mvnw test -Dtest=DeadlockTest   # naif sürüm kırmızı biter ve ~30 sn sürer, bu beklenen durum
./mvnw test -Dtest=LedgerTest
```

## Yapı

```
src/main/java/.../transfer
├── Account.java                      ← accounts (balance kolonu: naive/ordered için; ledger'da sadece kilit)
├── AccountRepository.java            ← findByIdForUpdate: @Lock(PESSIMISTIC_WRITE) → SELECT ... FOR UPDATE
├── LedgerEntry.java                  ← ledger_entries: (transferId, accountId, işaretli amount)
├── LedgerEntryRepository.java        ← balanceOf + 3 mutabakat sorgusu
└── service/
    ├── TransferService.java          ← ortak interface
    ├── NaiveTransferService.java     ← önce gönderen, sonra alıcı
    ├── OrderedTransferService.java   ← önce küçük ID, sonra büyük ID
    └── LedgerTransferService.java    ← sıralı kilit + bakiye = SUM(kayıtlar)
src/test/java/.../transfer
├── DeadlockTest.java                 ← 100 zıt yönlü transfer, naive vs ordered
└── LedgerTest.java                   ← mutabakat + aynı hesaptan eşzamanlı çekim
```

## 1. Naif: önce gönderen, sonra alıcı ❌

```java
Account sender   = accountRepository.findByIdForUpdate(fromId)...;   // SELECT ... FOR UPDATE
Account receiver = accountRepository.findByIdForUpdate(toId)...;
```

Kod tek başına doğru görünüyor: iki satır da kilitli, lost update yok. Ama zıt yönlü iki transfer kilitleri **ters sırada** alıyor:

```
T1 (A→B): A'yı kilitler ✓          T2 (B→A): B'yi kilitler ✓
T1: B'yi ister → T2'de, bekler ⏳    T2: A'yı ister → T1'de, bekler ⏳
→ döngü: ikisi de sonsuza kadar bekler
```

Postgres bir transaction kilit için `deadlock_timeout` (varsayılan **1 sn**) kadar bekledikten sonra döngü arar, bulursa transaction'lardan birini `SQLState 40P01` ile iptal eder:

```
ERROR: deadlock detected
  Process 77 waits for ExclusiveLock on tuple (0,2) of relation 16386; blocked by process 75.
  Process 75 waits for ShareLock on transaction 744; blocked by process 71.
  Process 71 waits for ExclusiveLock on tuple (0,1) of relation 16386; blocked by process 72.
  ...
```

## 2. Sıralı kilit: önce küçük ID ✅

```java
Account first  = accountRepository.findByIdForUpdate(Math.min(fromId, toId))...;
Account second = accountRepository.findByIdForUpdate(Math.max(fromId, toId))...;
Account sender   = fromId.equals(first.getId()) ? first : second;
Account receiver = fromId.equals(first.getId()) ? second : first;
```

Transferin yönü ne olursa olsun herkes **önce hesap 1'i** kilitlemeye çalışıyor. Hesap 1'i bekleyen bir transferin elinde henüz hiçbir kilit yok, yani kimseyi engelleyemez. Bekleme hep tek yönlü (küçükten büyüğe) olduğu için döngü oluşamaz.

Gönderen/alıcı eşlemesi kritik: `first` her zaman gönderen değil. Bunu atlamak B→A transferinde parayı ters yöne gönderirdi ve toplam değişmediği için test bunu yakalamazdı.

## Sonuçlar: deadlock

3 çalıştırmanın medyanı (aralık parantez içinde). 100 transfer (50 A→B, 50 B→A), 10 thread, HikariCP 10 bağlantı.

| Yöntem | Süre | Başarılı | Deadlock | Toplam para |
|---|---|---|---|---|
| naive | **31 sn** (27–34) | 10 (7–14) | **90** (86–93) | 20.000 ✅ |
| ordered | **0,16 sn** (0,15–0,17) | 100 | 0 | 20.000 ✅ |

**Okuma:**

- Naif sürümde transferlerin **~%90'ı** deadlock yüzünden başarısız oldu. Retry olmadığı için bu transferler kalıcı olarak reddedildi.
- **Süre neden 30 sn?** Neredeyse her deadlock, Postgres'in `deadlock_timeout`'u kadar (1 sn) bekleme demek. Bu süre boyunca iki hesap kilitli ve bağlantılar dolu kalıyor. Bazı deadlock'lar aynı anda çözüldüğü için toplam 90 değil 30 sn.
- **Toplam para hiç değişmedi.** İptal edilen transaction tamamen geri alınıyor. Deadlock veriyi bozmuyor; işlemi başarısız yapıyor ve sistemi yavaşlatıyor. P1'deki lost update bunun tam tersiydi: hızlı ve hatasız görünüyor ama veriyi sessizce bozuyordu.
- Sıralı kilit **~200 kat** daha hızlı; aynı iş, sıfır deadlock.

## Bonus: Ledger (çift taraflı kayıt)

Bakiye artık bir kolon değil. Her para hareketi aynı `transferId`'yi paylaşan **iki satır** olarak yazılıyor ve bakiye bu satırların toplamı:

```
transferId  hesap   tutar
t1          BANK   -100      ← açılış: banka A'ya 100 verdi
t1          A      +100
t2          A       -10      ← A, B'ye 10 gönderdi
t2          B       +10
────────────────────────
Toplam: 0                    A'nın bakiyesi = 100 - 10 = 90
```

**Tasarım kararları:**

- **Sistem hesabı (BANK):** Her hareketin bir karşılığı olmalı, yani bütün kayıtların toplamı her zaman 0. Hesap açılışları BANK'tan yapılan transferler; BANK eksiye düşebilen tek hesap.
- **Kilit hâlâ gerekli:** Bakiye bir `SUM` olduğu için kilitlenecek bir bakiye satırı yok. `accounts` satırı yalnızca bir **mutex** olarak kilitleniyor (yine ID sırasıyla), bakiye kontrolü kilitten **sonra** yapılıyor.
- **`transferId` (UUID):** Aynı transfere ait iki satırı bağlıyor; mutabakatta "her transfer tam 2 satır ve toplamı 0" kontrol edilebiliyor.

### Mutabakat sorguları

| Sorgu | Kural | Beklenen |
|---|---|---|
| `SUM(amount)` (bütün kayıtlar) | Para yoktan var olmaz, yok olmaz | `0` |
| `GROUP BY transferId HAVING count <> 2 OR sum <> 0` | Yarım kalmış transfer yok | boş liste |
| `GROUP BY accountId HAVING sum < 0` (BANK hariç) | Hiçbir müşteri hesabı eksiye düşmez | boş liste |

Testler ayrıca **kayıt sayısını** da kontrol ediyor: boş bir defterin toplamı da 0'dır, yani "kayıtlar hiç yazılmadı" hatası diğer üç sorgudan geçerdi.

### Sonuçlar: ledger

| Test | Senaryo | Sonuç |
|---|---|---|
| `oppositeTransfersKeepLedgerBalanced` | A ve B'ye 10.000 açılış, 100 zıt yönlü transfer | ✅ 100/100 başarılı, 204 kayıt, mutabakat temiz (~130 ms) |
| `concurrentWithdrawalsShouldNotOverdraw` | A'da 100 TL, aynı anda 50 × 10 TL çekim | ✅ tam 10 başarılı, 40 yetersiz bakiye, A = 0 (~70 ms) |
| Aynı test, **kilitler yoruma alınmış** | | ❌ **13–16** başarılı, A eksiye düştü |

**Kilitsiz neden eksiye düşüyor? (write skew)**

```
T1: SUM(A) = 10 → yeterli → INSERT A -10
T2: SUM(A) = 10 → yeterli → INSERT A -10     (T1'in satırını henüz görmüyor)
A = -10
```

İki transaction **farklı satırlara** (iki ayrı INSERT) yazıyor; kimse kimseyi ezmiyor, ama "bakiye eksiye düşmez" kuralı bozuluyor. Kilit, "bakiyeye bak → karar ver → yaz" adımlarını bölünmez hale getiriyor.

**En ilginç bulgu:** Kilitler yokken `opposite` testi **yine yeşil** kalıyor. Her transfer kendi içinde dengeli, toplam hâlâ 0. Yani mutabakat "defter tutarlı mı?" sorusunu cevaplıyor, "kurallara uyuldu mu?" sorusunu değil. İkisini ayrı ayrı kontrol etmek gerekiyor.

## Kilit ne çözdü, sıralama ne çözdü?

| | Ne yapıyor? | Hangi problemi çözüyor? |
|---|---|---|
| **Kilit (`FOR UPDATE`)** | Aynı hesaba dokunan transferleri sıraya sokuyor | Lost update (P1), eksiye düşme / write skew (ledger) |
| **ID sırası** | Kilitlerin hep aynı sırayla alınmasını sağlıyor | Deadlock |

Kilit doğruluğu sağlıyor, sıralama kilitlerin kendi aralarında tıkanmasını önlüyor. Birden fazla şey kilitlenen her yerde ikisi birden gerekiyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **Metodun adı kilit almaz.** `findByIdForUpdate` ilk yazdığımda düz bir `SELECT`'ti. `@Lock(PESSIMISTIC_WRITE)` olmadan deadlock yerine P1'deki lost update görülürdü.
- **`new` kaydetmez.** Veritabanından okunan entity'ler dirty checking ile yazılır, ama yeni bir `LedgerEntry` için `save()` gerekir. Eksik olduğunda transfer hatasız bitiyor, hiçbir şey yazılmıyor ve mutabakat yine "0" diyordu.
- **`@Table` tek başına yetmez.** `@Entity` olmadan JPA sınıfı tanımaz (`Not a managed type`).
- **`BigDecimal` immutable.** `balance.subtract(amount)` sonucu geri atanmazsa bakiye değişmez. Karşılaştırmada `equals` değil `compareTo` kullanılmalı (`2.0` ≠ `2.00`), ve `compareTo`'nun yalnızca **işareti** garantilidir (`== -1` değil `< 0`).
- **Otomatik import tuzağı:** `javax.naming.InsufficientResourcesException` bakiye ile ilgisi olmayan, checked bir exception'dı. Kendi `InsufficientFundsException`'ımı yazdım.
- **Kullanılmayan kilit çağrısı:** Ledger serviste `findByIdForUpdate` sonucunu kullanmıyoruz; yorum satırı olmazsa biri "gereksiz sorgu" deyip silebilir ve write skew geri gelir.

## Kendini test et

**Sıralı kilitleme neden deadlock'u önler?**

Deadlock bir **döngü** gerektirir: "ben seninkini bekliyorum, sen de benimkini". Herkes kilitleri aynı global sırayla (küçük ID → büyük ID) alırsa:

- Küçük ID'yi bekleyen transferin elinde hiç kilit yoktur, kimseyi engelleyemez.
- Büyük ID'yi bekleyen transfer küçük ID'yi zaten almıştır; büyük ID'yi tutan transfer de küçük ID'yi hiç istemeyecektir (onu çoktan almış olmalı).

Bekleme hep tek yönlü olur ve tek yönlü bir zincir kendine geri dönemez.

**Optimistic locking burada neden kötü bir seçim olabilir?**

1. **Sıcak hesaplar:** Bazı hesaplar (mağaza hesabı, BANK) sürekli hareket görür. P1'de tek satıra yoğun yük altında ~700 retry gördük; optimistic locking yalnızca çakışma nadirken iyi çalışır.
2. **İki satır:** Gönderenin veya alıcının version'ı değişirse bütün transfer baştan yapılır; çakışma ihtimali tek satıra göre daha yüksek.
3. **Ledger'da hiçbir şey görmez:** `@Version` yalnızca bir satır **güncellendiğinde** kontrol edilir. Ledger servisi `accounts` satırını hiç güncellemiyor, sadece INSERT yapıyor; çakışma fark edilmez ve hesap eksiye düşer. Çözmek için version'ı zorla artırmak gerekir (`OPTIMISTIC_FORCE_INCREMENT`), bu da "kilitsiz" fikrinden uzaklaşmak demek.
4. **Kullanıcı deneyimi:** Retry limiti dolunca parası yeten kullanıcı "işlem başarısız" alır; pessimistic'te sadece biraz bekler.

Tek avantajı deadlock olmaması, ama bu senaryoda yukarıdakileri karşılamıyor. **Kural:** Çakışma sık ve tutarlılık kritikse (para, stok) pessimistic; çakışma nadirse (profil, form) optimistic.
