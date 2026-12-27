# 02 · Transfer Deadlock

Hesaplar arası para transferi yapan bir servis. Bir transfer **iki satırı** kilitlemek zorunda: gönderen ve alıcı. A'dan B'ye ve B'den A'ya giden iki transfer aynı anda gelirse ne olur? Önce bilerek deadlock ürettim, sonra kilitleri her zaman aynı sırada alarak düzelttim. Bonus olarak bakiyeyi bir kolon yerine çift taraflı kayıtların (ledger) toplamı yaptım ve mutabakat sorgularıyla doğruladım.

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

Postgres, kilit bekleyen bir transaction `deadlock_timeout` süresi (varsayılan **1 sn**) kadar bekledikten sonra bekleme zincirinde bir döngü olup olmadığına bakar. Döngü bulursa transaction'lardan birini `SQLState 40P01` hatasıyla iptal eder:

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

Kilitler sırayla alındıktan sonra hangisinin gönderen, hangisinin alıcı olduğunu ayrıca eşlemek gerekiyor, çünkü `first` her zaman gönderen değil. Bu adım atlansaydı B'den A'ya giden bir transfer parayı ters yöne gönderirdi ve toplam para değişmediği için test bunu yakalamazdı.

## Sonuçlar: deadlock

Değerler 3 çalıştırmanın medyanı, aralık parantez içinde. Testte 100 transfer var: 50'si A'dan B'ye, 50'si B'den A'ya. 10 thread ve 10 bağlantılık bir HikariCP havuzu kullanıldı.

| Yöntem | Süre | Başarılı | Deadlock | Toplam para |
|---|---|---|---|---|
| naive | **31 sn** (27–34) | 10 (7–14) | **90** (86–93) | 20.000 ✅ |
| ordered | **0,16 sn** (0,15–0,17) | 100 | 0 | 20.000 ✅ |

**Okuma:**

- Naif sürümde transferlerin **~%90'ı** deadlock yüzünden başarısız oldu. Retry olmadığı için bu transferler kalıcı olarak reddedildi.
- **Süre neden 30 sn?** Neredeyse her deadlock, Postgres'in `deadlock_timeout` süresi kadar (1 sn) beklemek demek. Bu süre boyunca iki hesap kilitli kalıyor ve bağlantılar dolu oluyor. Bazı deadlock'lar paralel olarak aynı anda çözüldüğü için toplam süre 90 değil ~30 sn.
- **Toplam para hiç değişmedi.** İptal edilen transaction tamamen geri alınıyor. Deadlock veriyi bozmuyor; işlemi başarısız yapıyor ve sistemi yavaşlatıyor. Lost update (iki transaction'ın aynı değeri okuyup birinin diğerinin yazdığını ezmesi) bunun tam tersi: sistem hızlı ve hatasız görünür ama veri sessizce bozulur.
- Sıralı kilit aynı işi **~200 kat** daha hızlı ve hiç deadlock olmadan bitirdi.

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

- **Sistem hesabı (BANK):** Her hareketin bir karşılığı olmalı, bu yüzden bütün kayıtların toplamı her zaman 0. Bir hesaba açılış bakiyesi vermek de BANK'tan yapılan bir transfer olarak yazılıyor; BANK eksiye düşebilen tek hesap.
- **Kilit hâlâ gerekli:** Bakiye bir `SUM` olduğu için kilitlenecek bir bakiye satırı yok. `accounts` satırı yalnızca bir **mutex** olarak kilitleniyor (yine ID sırasıyla), bakiye kontrolü kilitten **sonra** yapılıyor.
- **`transferId` (UUID):** Aynı transfere ait iki satırı birbirine bağlıyor. Böylece mutabakatta "her transferin tam 2 satırı var ve toplamları 0" kuralı kontrol edilebiliyor.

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

İki transaction **farklı satırlara** (iki ayrı INSERT) yazıyor. Kimse kimsenin yazdığını ezmiyor, ama ikisi birlikte "bakiye eksiye düşmez" kuralını bozuyor. Kilit, bakiyeye bakma, karar verme ve yazma adımlarını bölünmez hale getiriyor: ikinci transaction, ilki bitene kadar bakiyeyi okuyamıyor.

**En ilginç bulgu:** Kilitler yokken `opposite` testi **yine yeşil** kalıyor. Her transfer kendi içinde dengeli, toplam hâlâ 0. Yani mutabakat "defter tutarlı mı?" sorusunu cevaplıyor, "kurallara uyuldu mu?" sorusunu değil. İkisini ayrı ayrı kontrol etmek gerekiyor.

## Kilit ne çözdü, sıralama ne çözdü?

| | Ne yapıyor? | Hangi problemi çözüyor? |
|---|---|---|
| **Kilit (`FOR UPDATE`)** | Aynı hesaba dokunan transferleri sıraya sokuyor | Lost update, eksiye düşme / write skew (ledger) |
| **ID sırası** | Kilitlerin hep aynı sırayla alınmasını sağlıyor | Deadlock |

Kilit doğruluğu sağlıyor, sıralama kilitlerin kendi aralarında tıkanmasını önlüyor. Birden fazla şey kilitlenen her yerde ikisi birden gerekiyor.

## Yol üstünde öğrendiklerim (tuzaklar)

- **Metodun adı kilit almaz.** `findByIdForUpdate` ilk yazdığımda adına rağmen düz bir `SELECT`'ti. `@Lock(PESSIMISTIC_WRITE)` olmasaydı deadlock yerine lost update görülürdü: iki transfer aynı bakiyeyi okuyup birbirinin yazdığını ezerdi.
- **`new` ile oluşturulan nesne kendiliğinden kaydedilmez.** Veritabanından okunan entity'lerdeki değişiklikler dirty checking ile otomatik yazılır, ama yeni bir `LedgerEntry` için `save()` çağırmak gerekir. Eksik olduğunda transfer hatasız bitiyor, hiçbir şey yazılmıyor ve mutabakat yine "0" diyordu.
- **`@Table` tek başına yetmez.** `@Entity` olmadan JPA sınıfı tanımaz (`Not a managed type`).
- **`BigDecimal` immutable.** `balance.subtract(amount)` sonucu geri atanmazsa bakiye değişmez. Karşılaştırmada `equals` değil `compareTo` kullanılmalı (`2.0` ≠ `2.00`), ve `compareTo`'nun yalnızca **işareti** garantilidir (`== -1` değil `< 0`).
- **Otomatik import tuzağı:** `javax.naming.InsufficientResourcesException` bakiye ile ilgisi olmayan, checked bir exception'dı. Kendi `InsufficientFundsException`'ımı yazdım.
- **Sonucu kullanılmayan kilit çağrısı:** Ledger serviste `findByIdForUpdate` yalnızca kilit için çağrılıyor, dönen sonuç kullanılmıyor. Yanında açıklayıcı bir yorum olmazsa biri onu "gereksiz sorgu" sanıp silebilir ve write skew geri gelir.

## Kendini test et

**Sıralı kilitleme neden deadlock'u önler?**

Deadlock bir **döngü** gerektirir: "ben seninkini bekliyorum, sen de benimkini". Herkes kilitleri aynı genel sırayla, yani önce küçük ID'yi sonra büyük ID'yi alırsa:

- Küçük ID'yi bekleyen transferin elinde hiç kilit yoktur, kimseyi engelleyemez.
- Büyük ID'yi bekleyen transfer küçük ID'yi zaten almıştır. Büyük ID'yi tutan transfer ise küçük ID'yi artık istemez, çünkü sıra gereği onu çoktan almış olmalıdır.

Bekleme hep tek yönlü olur ve tek yönlü bir zincir kendine geri dönemez.

**Optimistic locking burada neden kötü bir seçim olabilir?**

1. **Sıcak hesaplar:** Bazı hesaplar (mağaza hesabı, BANK) sürekli hareket görür. Tek bir satıra yoğun yük binince optimistic locking sürekli çakışır ve retry eder; bilet satışı projesinde 500 istek ~700 retry yapmıştı. Optimistic locking yalnızca çakışma nadirken iyi çalışır.
2. **İki satır:** Gönderenin ya da alıcının version'ı değişirse bütün transfer baştan yapılır, bu yüzden çakışma ihtimali tek satıra göre daha yüksek.
3. **Ledger'da çakışmayı hiç görmez:** `@Version` yalnızca bir satır **güncellendiğinde** kontrol edilir. Ledger servisi `accounts` satırını hiç güncellemiyor, sadece yeni kayıt ekliyor (INSERT). Bu yüzden çakışma fark edilmez ve hesap eksiye düşer. Bunu çözmek için version'ı zorla artırmak gerekir (`OPTIMISTIC_FORCE_INCREMENT`), bu da "kilitsiz" fikrinden uzaklaşmak demek.
4. **Kullanıcı deneyimi:** Retry limiti dolunca, parası yeten bir kullanıcı bile "işlem başarısız" cevabı alır. Pessimistic locking'de ise yalnızca biraz bekler.

Optimistic locking'in tek avantajı deadlock üretmemesi, ama bu senaryoda bu avantaj yukarıdaki dezavantajları karşılamıyor. **Kural:** Çakışma sık ve tutarlılık kritikse (para, stok) pessimistic locking, çakışma nadirse (profil, form düzenleme) optimistic locking kullanılmalı.
