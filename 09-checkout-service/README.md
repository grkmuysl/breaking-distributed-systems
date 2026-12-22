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

10 garson, PSP 15 saniye susuyor, 20 müşteri geliyor:

| | PSP'yi bekleyen garson | `/ping` |
|---|---|---|
| Timeout yok | 10 / 10 | 3 sn'de **cevap yok** |
| Timeout 2 sn | 2 sn sonra serbest | ~1,1 sn |

PSP'nin sorunu bizim sorunumuz oldu: ödemeyle ilgisi olmayan `/ping` de cevap alamadı.

Timeout'tan sonra müşteriye **"ödeme alınmadı" diyemiyoruz**. PSP isteği işliyor olabilir; biz sadece beklemeyi bıraktık. Doğru cevap `504 {"status":"UNKNOWN"}`.

## 2. Retry: iki kez çekim, ve Idempotency-Key

PSP parayı çekip cevabı kaybedince (`loseNextResponses`) istemci timeout alıp tekrar denedi:

| | Alice'in kartından çekilen |
|---|---|
| Retry, anahtar yok | **2 kez** ❌ |
| Retry + `Idempotency-Key: charge-<orderId>` | 1 kez ✅ |

Anahtar retry döngüsünün **dışında**, bir kez üretiliyor. Her denemede yeni bir anahtar üretilseydi PSP her denemeyi yeni bir ödeme sanardı (P6'daki Idempotency-Key'in istemci tarafı).

## 3. Retry fırtınası: backoff + jitter

Önce PSP'yi 2 saniye tamamen kapattım. Jitter istekleri dağıttı ama toplam sayıyı azaltmadı (200'e karşı 212): kapalı kalma süresi yüke bağlı değildi.

Fırtına asıl, PSP **kapasitesi dolduğu için** zorlanırken zarar veriyor. İkinci senaryo: PSP aynı anda en fazla 10 ödeme işleyebiliyor (her biri 300 ms) ve 50 müşteri aynı anda geliyor. Her müşteriye 10 deneme hakkı var.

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

- **Sabit aralık:** herkes aynı anda geri geliyor, PSP her turda yine 10'unu alıp gerisini reddediyor. 10 müşteri bütün denemelerini harcayıp ödeme yapamadan gitti.
- **Backoff + jitter:** bekleme üst sınırı her denemede ikiye katlanıyor (100, 200, 400 ms…) ve gerçek bekleme 0 ile o sınır arasında rastgele. Kalabalık dağılıyor, PSP nefes alıyor.
- **Bedeli:** son müşteri daha geç bitiyor.

Sabit aralık kötü çıktı, çünkü 100 ms ödeme süresinden (300 ms) kısaydı. Daha uzun bir bekleme farkı küçültürdü, ama "doğru sabit süre" yüke göre değişiyor; jitter bu tahmini gereksiz kılıyor.

Sayılar rastgelelik yüzünden her çalıştırmada biraz değişiyor; üç çalıştırmada tablo aynı kaldı.

## 4. Circuit breaker: çöktüğünü biliyorsan hiç arama

PSP çökükken arka arkaya 10 müşteri (Resilience4j; son 10 çağrının yarısı başarısızsa devre açılıyor, en az 5 çağrı gerekiyor):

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
| `504 UNKNOWN` | PSP'yi aradık, cevap gelmedi: para çekilmiş **olabilir** |
| `503 NOT_CHARGED` | PSP'yi **hiç aramadık**: para **kesinlikle** çekilmedi |

Devre açıkken müşteriye belirsiz bir "kontrol ediyoruz" yerine kesin bir "kartınızdan çekim yapılmadı, birazdan tekrar deneyin" diyebiliyoruz.

## 5. Bulkhead: kaç garson aynı anda bekleyebilir?

Birinci adımdaki senaryo, **timeout olmadan**, sadece "aynı anda en fazla 5 PSP çağrısı" sınırıyla:

| Koruma | PSP'yi bekleyen garson | `/ping` |
|---|---|---|
| Hiçbiri | 10 / 10 | **cevap yok** |
| Timeout 2 sn (+ circuit breaker) | önce 10, sonra devre açılıyor | ~1,2 sn |
| Bulkhead (5), timeout yok | **5 / 10** | **13 ms** |

15 müşteri ilk saniye dolmadan `NOT_CHARGED` aldı, 5 garson boşta kaldı.

| | Neyi sınırlıyor? |
|---|---|
| Timeout | Bir garson **ne kadar** bekler |
| Circuit breaker | PSP'nin bozuk olduğu **anlaşılınca** hiç aranmaz |
| Bulkhead | **Kaç** garson aynı anda bekleyebilir; bozukluk anlaşılmadan, ilk saniyeden koruyor |

Bulkhead dışta, circuit breaker içte: yer olmadığı için reddedilen istek PSP'ye hiç ulaşmadığı için "PSP hata verdi" sayımına girmemeli.

**Bedeli:** PSP sadece biraz yavaşken bile 6. müşteri reddediliyor. Sınır, normal trafikteki eşzamanlı PSP çağrısı sayısına bakarak seçilmeli.

## 6. Mutabakat: `UNKNOWN` ödemeyi sonradan sormak

Her ödeme PSP aranmadan **önce** `payments` tablosuna `PENDING` olarak yazılıyor ve sonuca göre güncelleniyor. `ReconciliationJob` periyodik olarak `UNKNOWN` olanları PSP'ye soruyor (`GET /charges/charge-<orderId>`):

```
alice got: 504 {"status":"UNKNOWN"}
Reconciled alice: UNKNOWN → PAID           ← para çekilmişti, cevap yolda kaybolmuştu
bob got: 504 {"status":"UNKNOWN"}
Reconciled bob: UNKNOWN → NOT_CHARGED      ← PSP isteği hiç işlememişti
```

- Job sadece **soruyor**, tekrar çekmiyor: Alice'ten 1 kez çekildi. Sorabilmeyi sağlayan şey 2. adımdaki Idempotency-Key.
- **Önce kaydet, sonra ara.** Ters sırada, uygulama PSP çağrısı sırasında çökerse elde hiç kayıt kalmazdı: para çekilmiş, kimsenin haberi yok. P5'teki dual write sorununun aynısı.
- PSP çağrısı sırasında DB transaction'ı açık tutulmuyor; PSP 15 saniye susarsa bağlantı da 15 saniye kilitli kalmasın diye.
- PSP hâlâ cevap vermiyorsa ödeme `UNKNOWN` kalıyor ve bir sonraki turda tekrar soruluyor.

## Bilinen sınırlar

- **`404` her zaman "hiç çekilmedi" demek değil.** İstek ağda hâlâ yolda olabilir ve PSP onu biz sorduktan sonra işleyebilir. Gerçekte job, ödeme belli bir süre `UNKNOWN` kalmadan sormamalı; PSP'nin gönderdiği **webhook** da dinlenmeli.
- **Aynı sipariş tekrar ödenmeye çalışılırsa** satır yeniden `PENDING` olarak yazılıyor ve önceki durumu eziyor. Önce mevcut duruma bakmak (P6'daki gibi) gerekirdi.
- **Circuit breaker retry'lardan sonra sayıyor.** Bir müşterinin 3 denemesi devre için tek başarısız çağrı.
- **Sayılar tek makinede, sahte PSP ile.** Gerçek bir PSP'nin hız sınırı (`429`) ve `Retry-After` başlığı yok sayıldı.
