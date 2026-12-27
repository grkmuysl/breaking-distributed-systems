# 09 · Checkout Service (dengesiz ödeme sağlayıcısı)

Bir ödeme servisi, dışarıdaki bir ödeme sağlayıcısını (PSP) HTTP ile çağırıyor. PSP bazen yavaş, bazen hiç cevap vermiyor, bazen de parayı çekip cevabı kaybediyor. Soru şu: o yavaşlık bizim servisimizi de çökertir mi, ve cevap gelmediğinde müşteriye ne deriz?

Bunu bir restoran gibi düşünüyorum. Tomcat thread'leri garsonlar, PSP ise kart makinesi (POS). Garson kartı makineye takıp cevabı bekliyor; o beklerken başka müşteriye bakamıyor.

**Konular:** timeout, retry, Idempotency-Key, retry fırtınası, exponential backoff + jitter, circuit breaker, bulkhead, mutabakat (reconciliation)

> **Sadeleştirme:** PSP, testlerin içinde çalışan küçük bir HTTP sunucusu (`FakePsp`). Yavaşlığı, çökmeyi, kapasite sınırını ve kaybolan cevabı testler kendisi ayarlıyor.

## Çalıştırma

Docker açık olmalı; Postgres'i Testcontainers kendisi başlatıyor.

```bash
./mvnw test                                # hepsi
./mvnw test -Dtest='RetryStormTests*'      # tek bir sınıf (iç içe testlerle)
```

## Yapı

```
src/main/java/com/gorkemuysal/checkout
├── CheckoutController        ← POST /checkout, GET /ping
├── PspClient                 ← timeout, retry, backoff, Idempotency-Key
├── PspCircuitBreakerConfig   ← circuit breaker ve bulkhead ayarları
├── Payment, PaymentStatus    ← her ödeme PSP'yi aramadan önce tabloya yazılıyor
└── ReconciliationJob         ← cevabı bilinmeyen ödemeleri PSP'ye soruyor

src/test/java/.../FakePsp     ← yavaşlatılabilen, çökertilebilen sahte PSP
```

`/ping` PSP ile hiç ilgisi olmayan bir endpoint. Servisin hâlâ hayatta olup olmadığını onunla ölçüyorum.

## 1. Timeout yoksa: yavaş PSP bütün servisi kilitliyor

Senaryo: servisin 10 garsonu (thread'i) var, PSP 15 saniye boyunca cevap vermiyor ve bu sırada 20 müşteri geliyor:

| | PSP'yi bekleyen garson | `/ping` |
|---|---|---|
| Timeout yok | 10 / 10 | 3 sn'de **cevap yok** |
| Timeout 2 sn | 2 sn sonra serbest kalıyor | ~1,1 sn |

Timeout yokken PSP'nin sorunu bizim sorunumuz oldu: ödemeyle hiç ilgisi olmayan `/ping` de cevap alamadı, çünkü bütün thread'ler PSP'yi bekliyordu.

Timeout servisi kurtarıyor, ama timeout'tan sonra müşteriye **"ödeme alınmadı" diyemiyoruz**. PSP isteği hâlâ işliyor olabilir; biz yalnızca beklemeyi bıraktık. Bu yüzden doğru cevap "bilmiyorum": `504 {"status":"UNKNOWN"}`.

## 2. Retry: iki kez çekim, ve Idempotency-Key

PSP parayı çekip cevabını kaybedince (`loseNextResponses`), istemci timeout aldı ve isteği tekrar gönderdi:

| | Alice'in kartından çekilen |
|---|---|
| Retry, anahtar yok | **2 kez** ❌ |
| Retry + `Idempotency-Key: charge-<orderId>` | 1 kez ✅ |

Anahtar retry döngüsünün **dışında**, yalnızca bir kez üretiliyor ve her denemede aynı anahtar gönderiliyor. Her denemede yeni bir anahtar üretilseydi PSP her denemeyi yeni bir ödeme sanardı. Bu, Idempotency-Key'in istemci tarafı: sunucunun tekrarı tanıyabilmesi, istemcinin aynı anahtarı tekrar göndermesine bağlı.

## 3. Retry fırtınası: backoff + jitter

Önce PSP'yi 2 saniye boyunca tamamen kapattım. Jitter istekleri zamana yaydı ama toplam istek sayısını azaltmadı (200'e karşı 212), çünkü PSP'nin kapalı kalma süresi gelen yüke bağlı değildi.

Retry fırtınası asıl zararı, PSP **kapasitesi dolduğu için** zorlanırken veriyor: her tekrar deneme, zaten dolu olan PSP'ye ek yük bindiriyor. İkinci senaryo: PSP aynı anda en fazla 10 ödeme işleyebiliyor (her biri 300 ms) ve 50 müşteri aynı anda geliyor. Her müşteriye 10 deneme hakkı var.

| | Sabit aralık (100 ms) | Exponential backoff + jitter |
|---|---|---|
| PSP'ye giden istek (50 ödeme için) | **320** | **217** |
| "Aşırı yük" diye reddedilen | 280 | 167 |
| Ödeme alınan müşteri | **40 / 50** ❌ | 50 / 50 ✅ |
| Hepsinin bittiği süre | 1,4 sn | 3,7 sn |

```
Sabit aralık                               Backoff + jitter
0.00s ################################ 90  0.00s ################################ 131
0.25s ############################     80  0.25s #############                     45
0.50s #####################            60  0.50s ####                              15
0.75s ####################             58  0.75s ###                               10
1.00s ###########                      32  1.00s ##                                 6
```

- **Sabit aralık:** reddedilen herkes aynı anda geri geliyor ve PSP her turda yine 10'unu alıp gerisini reddediyor. 10 müşteri bütün deneme haklarını harcadı ve ödeme yapamadan gitti.
- **Backoff + jitter:** bekleme süresinin üst sınırı her denemede ikiye katlanıyor (100, 200, 400 ms…) ve gerçek bekleme 0 ile bu sınır arasında rastgele seçiliyor. Böylece kalabalık zamana yayılıyor ve PSP'nin işini bitirmesine fırsat kalıyor.
- **Bedeli:** son müşterinin ödemesi daha geç tamamlanıyor.

Sabit aralık kötü sonuç verdi, çünkü 100 ms'lik bekleme bir ödemenin süresinden (300 ms) kısaydı. Daha uzun bir bekleme farkı küçültürdü, ama doğru sabit süre yüke göre değişiyor; jitter bu süreyi tahmin etme ihtiyacını ortadan kaldırıyor.

Rastgelelik yüzünden sayılar her çalıştırmada biraz değişiyor, ama üç çalıştırmada da tablonun gösterdiği sonuç aynı kaldı.

## 4. Circuit breaker: çöktüğünü biliyorsan hiç arama

PSP çökmüşken arka arkaya 10 müşteri geliyor. Circuit breaker olarak Resilience4j kullandım: son 10 çağrının yarısı başarısızsa devre açılıyor ve karar vermek için en az 5 çağrı gerekiyor.

```
down-1 … down-5   504 UNKNOWN       ~500 ms   PSP'yi arıyor, timeout'a kadar bekliyor
PSP circuit: CLOSED → OPEN
down-6 … down-10  503 NOT_CHARGED    ~5 ms    PSP'yi hiç aramıyor
PSP received 5 of 10 calls
PSP circuit: OPEN → HALF_OPEN       (2 sn sonra)
after-recovery    200 PAID                    PSP düzelmiş, devre kapandı
```

**Devre açıkken müşteriye ne dönülmeli?** Bu adımın en önemli sonucu:

| Cevap | Anlamı |
|---|---|
| `504 UNKNOWN` | PSP'yi aradık ama cevap gelmedi, yani para çekilmiş **olabilir** |
| `503 NOT_CHARGED` | PSP'yi **hiç aramadık**, yani para **kesinlikle** çekilmedi |

Devre açıkken müşteriye belirsiz bir "kontrol ediyoruz" yerine kesin bir "kartınızdan çekim yapılmadı, birazdan tekrar deneyin" diyebiliyoruz.

## 5. Bulkhead: kaç garson aynı anda bekleyebilir?

Birinci bölümdeki senaryoyu bu kez **timeout olmadan**, yalnızca "aynı anda en fazla 5 PSP çağrısı" sınırıyla çalıştırdım:

| Koruma | PSP'yi bekleyen garson | `/ping` |
|---|---|---|
| Hiçbiri | 10 / 10 | **cevap yok** |
| Timeout 2 sn (+ circuit breaker) | önce 10, sonra devre açılıyor | ~1,2 sn |
| Bulkhead (5), timeout yok | **5 / 10** | **13 ms** |

Sınırın dışında kalan 15 müşteri ilk saniye dolmadan `NOT_CHARGED` cevabı aldı ve 5 garson başka işler için boşta kaldı.

| | Neyi sınırlıyor? |
|---|---|
| Timeout | Bir garson **ne kadar** bekler |
| Circuit breaker | PSP'nin bozuk olduğu **anlaşılınca** hiç aranmaz |
| Bulkhead | **Kaç** garson aynı anda bekleyebilir; bozukluk anlaşılmadan, ilk saniyeden koruyor |

Bulkhead dışta, circuit breaker içte duruyor. Yer olmadığı için reddedilen bir istek PSP'ye hiç ulaşmadığından, "PSP hata verdi" sayımına girmemeli; aksi halde bulkhead'in reddettiği istekler devreyi yanlışlıkla açardı.

**Bedeli:** PSP yalnızca biraz yavaşken bile 6. müşteri reddediliyor. Bu yüzden sınır, normal trafikte aynı anda yapılan PSP çağrısı sayısına bakılarak seçilmeli.

## 6. Mutabakat: `UNKNOWN` ödemeyi sonradan sormak

Her ödeme, PSP aranmadan **önce** `payments` tablosuna `PENDING` olarak yazılıyor ve sonuca göre güncelleniyor. `ReconciliationJob` belirli aralıklarla sonucu bilinmeyen (`UNKNOWN`) ödemeleri PSP'ye soruyor (`GET /charges/charge-<orderId>`):

```
alice got: 504 {"status":"UNKNOWN"}
Reconciled alice: UNKNOWN → PAID           ← para çekilmişti, cevap yolda kaybolmuştu
bob got: 504 {"status":"UNKNOWN"}
Reconciled bob: UNKNOWN → NOT_CHARGED      ← PSP isteği hiç işlememişti
```

- Job yalnızca **soruyor**, parayı tekrar çekmiyor; Alice'ten bir kez çekildi. PSP'ye bu ödemeyi sorabilmemizi sağlayan şey, 2. bölümdeki Idempotency-Key: ödemenin PSP'deki kimliği o.
- **Önce kaydet, sonra ara.** Sıra ters olsaydı ve uygulama PSP çağrısı sırasında çökseydi, elde hiçbir kayıt kalmazdı: para çekilmiş ama kimsenin haberi yok. Bu, iki ayrı sisteme (veritabanı ve PSP) tek bir işlemmiş gibi yazmaya çalışmanın (dual write) klasik sorunu.
- PSP çağrısı sürerken veritabanı transaction'ı açık tutulmuyor; böylece PSP 15 saniye cevap vermezse veritabanı bağlantısı da 15 saniye boyunca meşgul kalmıyor.
- PSP hâlâ cevap vermiyorsa ödeme `UNKNOWN` kalıyor ve bir sonraki turda tekrar soruluyor.

## Bilinen sınırlar

- **PSP'nin `404` cevabı her zaman "hiç çekilmedi" demek değil.** İstek ağda hâlâ yolda olabilir ve PSP onu biz sorduktan sonra işleyebilir. Gerçek bir sistemde job, ödeme belli bir süre `UNKNOWN` kalmadan sormamalı ve PSP'nin gönderdiği **webhook**'lar da dinlenmeli.
- **Aynı sipariş tekrar ödenmeye çalışılırsa** satır yeniden `PENDING` olarak yazılıyor ve önceki durumun üzerine yazılıyor. Önce mevcut duruma bakıp, ödeme zaten varsa onun sonucunu döndürmek gerekirdi.
- **Circuit breaker, retry'lar bittikten sonra sayıyor.** Bir müşterinin 3 denemesi, devre için tek bir başarısız çağrı sayılıyor.
- **Sayılar tek bir makinede ve sahte bir PSP ile ölçüldü.** Gerçek bir PSP'nin hız sınırı (`429`) ve `Retry-After` başlığı hesaba katılmadı.
