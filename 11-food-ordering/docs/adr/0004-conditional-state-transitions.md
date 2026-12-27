# 0004 · Durum değişiklikleri şartlı UPDATE ile, yarışı veritabanı çözer

**Durum:** kabul edildi

## Bağlam

Aynı siparişe aynı anda birden fazla şey olabilir:
- Restoranın kabulü ile 5 dakikalık zaman aşımı aynı anda gelir.
- Kurye atanırken sipariş iptal edilir.
- Banka cevabı ile "vazgeç" kararı yarışır.

Önce durumu okuyup kontrol eden, sonra yazan bir yaklaşımda iki işlem de aynı eski durumu okur ve ikisi de yazar. Sonuçta sipariş hem iptal edilir hem de parası tahsil edilir.

## Karar

Her durum geçişi tek bir şartlı UPDATE'tir: `UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status = 'AWAITING_RESTAURANT'`. Etkilenen satır sayısı 1 ise geçiş bu işleme aittir ve gereken telafi komutları **aynı işlemde** outbox'a yazılır. 0 ise başka bir işlem daha önce davranmıştır; hiçbir şey yapılmaz, yalnızca durum loglanır.

Birden fazla satırın birlikte değişmesi gereken yerlerde satır kilidi kullanılır; örneğin kurye atamasında hem teslimat hem de kurye satırı değişir. `Dispatcher` atama, iptal ve teslim için **aynı teslimat satırını** `FOR UPDATE` ile kilitler. Kurye kapma işlemi de şartlıdır (`claim ... WHERE status = 'AVAILABLE'`).

## Alternatifler

- **Optimistic locking (`@Version`):** Çakışmada exception fırlatır ve tekrar deneme gerektirir. Burada kaybeden tarafın tekrar denemesine gerek yok; ona "geç kaldın" demek yeterli.
- **SERIALIZABLE izolasyon:** Doğru sonuç verir, ama her çakışmada işlemlerden biri iptal edilir ve tekrar denenmesi gerekir.
- **Uygulama içi kilit (`synchronized`):** Servisin birden fazla örneği çalıştığında ya da servis yeniden başladığında işe yaramaz.

## Sonuçlar

- "İlk gelen kazanır" kuralı veritabanında, tek bir satır üzerinde uygulanıyor ve kaybeden işlemin hiçbir yan etkisi olmuyor.
- Geç gelen ve artık geçersiz olan cevaplar sessizce yok sayılmıyor, telafi ediliyor. Örneğin para, sipariş iptal edildikten sonra bloke edildiyse order hemen `ReleasePayment` gönderiyor (`onPaymentAuthorized`).
- Bir durum için otomatik düzeltme yok: iptal edilmiş bir siparişin yemeği yine de teslim edilirse order `ERROR` loglar ve bir insanın bakmasını bekler. Yapılmış iptal ve iade geri alınmaz.
