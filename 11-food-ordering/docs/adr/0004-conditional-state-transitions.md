# 0004 · Durum değişiklikleri şartlı UPDATE ile, yarışı veritabanı çözer

**Durum:** kabul edildi

## Bağlam

Aynı siparişe aynı anda birden fazla şey olabilir:
- Restoranın kabulü ile 5 dakikalık zaman aşımı aynı anda gelir.
- Kurye atanırken sipariş iptal edilir.
- Banka cevabı ile "vazgeç" kararı yarışır.

"Oku → kontrol et → yaz" yaklaşımında iki işlem de aynı eski durumu okur ve ikisi de yazar: sipariş hem iptal edilir hem tahsil edilir.

## Karar

Her durum geçişi tek bir şartlı UPDATE'tir: `UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status = 'AWAITING_RESTAURANT'`. Etkilenen satır sayısı 1 ise geçiş bu işleme aittir ve telafi komutları **aynı işlemde** outbox'a yazılır. 0 ise başkası önce davranmıştır: hiçbir şey yapılmaz, loglanır.

Birden fazla satırın birlikte değişmesi gereken yerlerde (kurye ataması: teslimat + kurye) satır kilidi kullanılır. `Dispatcher` atama, iptal ve teslim için **aynı teslimat satırını** `FOR UPDATE` ile kilitler. Kurye kapma işlemi de şartlıdır (`claim ... WHERE status = 'AVAILABLE'`).

## Alternatifler

- **Optimistic locking (`@Version`):** çakışmada istisna fırlatır ve tekrar deneme gerektirir. Burada kaybeden tarafın tekrar denemesine gerek yok, "geç kaldın" demek yeterli.
- **SERIALIZABLE izolasyon:** doğru, ama her çakışmada işlem iptal edilir ve tekrar denenmesi gerekir.
- **Uygulama içi kilit (`synchronized`):** birden fazla örnekte ve yeniden başlatmada işe yaramaz.

## Sonuçlar

- "İlk gelen kazanır" kuralı veritabanında, tek satırda uygulanıyor. Kaybedenin hiçbir yan etkisi olmuyor.
- Geç gelen ama artık geçersiz cevaplar sessizce yutulmuyor, telafi ediliyor. Örneğin para, sipariş iptal edildikten sonra bloke edildiyse order hemen `ReleasePayment` gönderiyor (`onPaymentAuthorized`).
- Bir durumda otomatik düzeltme yok: yemek iptal edilmiş bir siparişe teslim edilirse order `ERROR` loglar ve bir insanın bakmasını bekler. İptal ve iade geri alınmaz.
