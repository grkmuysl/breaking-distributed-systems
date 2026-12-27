# 0005 · Banka zaman aşımı "bilinmiyor" demek: önce kaydet, aynı anahtarla tekrar sor

**Durum:** kabul edildi

## Bağlam

Payment bankaya "bloke et" der ve 2 saniye içinde cevap gelmez. Üç ihtimal var: istek bankaya hiç ulaşmadı, banka işledi ama cevap yolda kayboldu, ya da banka hâlâ işliyor. Zaman aşımı "olmadı" demek değil, **"bilmiyorum"** demek.

- Zaman aşımını "olmadı" sayıp siparişi iptal edersek, bankada sahipsiz bir bloke kalabilir; bu, "iptal edilen siparişin parası tutulmaz" kuralını (D5) bozar.
- Körü körüne yeniden denersek banka iki ayrı bloke yapabilir; bu da "çift tahsilat yok" kuralını (D2) bozar.
- Banka çağrısı sırasında payment çökerse, yeniden açıldığında bankaya böyle bir istek gönderdiğini hatırlamaz.

## Karar

1. **Önce kaydet:** bankayı çağırmadan önce kısa bir işlemde ödeme `PENDING` olarak ve bir sonraki deneme zamanıyla yazılır. Banka çağrısı işlemin **dışında** yapılır: beklerken bağlantı ve kilit tutulmaz.
2. **Anahtar siparişten türetilir:** Bankaya giden her istek `Idempotency-Key: authorize-<siparişId>` başlığını taşır. Tahsilat, iade ve bloke kaldırma anahtarları da bundan türetilir (`capture-authorize-<id>` gibi). Böylece aynı soruyu kaç kez sorarsak soralım banka işlemi yalnızca bir kez yapar.
3. **`PendingPaymentJob` yarım kalanları tamamlar:** Her saniye uyanır ve zamanı gelen `PENDING` ödemeleri bankaya aynı anahtarla yeniden sorar. Denemeler arasındaki bekleme her seferinde ikiye katlanır (5 sn, 10 sn, 20 sn… en fazla başlangıcın 64 katı).
4. **Son tarih:** 2 dakika sonra sonuç hâlâ bilinmiyorsa vazgeçilir. Tek bir işlemde ödeme `RELEASING` durumuna geçer ve order'a `PaymentFailed` gönderilir. Ardından bankaya **koşulsuz** olarak "blokeyi kaldır" denir; bloke hiç yapılmadıysa banka yine "tamam" der.
5. **Tahsilat ve iadenin son tarihi yok:** Tahsilatta yemek pişmeye başlamıştır, iadede de müşterinin parası mutlaka geri dönmelidir. Bu yüzden banka onaylayana kadar denenir; 10 denemeden sonra `ERROR` loglanır, burası bir alarm noktasıdır.

## Alternatifler

- **Uzun bir zaman aşımı:** Sorunu ortadan kaldırmaz, yalnızca daha seyrek yaşanmasını sağlar. Üstelik beklerken payment'ın iş parçacıkları tükenir.
- **Rastgele anahtarla tekrar deneme:** `BankCrashIT`'in mutasyon denemesi tam olarak bunu gösterdi: anahtar rastgele üretilince aynı sipariş için bankada **2 bloke** oluştu.
- **Bankaya "bu işlemi yaptın mı?" diye ayrı bir sorgu:** Bankada ayrı bir uç nokta gerektirir. Aynı anahtarla isteği tekrar göndermek, aynı soruyu ek bir maliyet olmadan soruyor.

## Sonuçlar

- Payment banka çağrısının ortasında SIGKILL ile ölse de ödeme kaybolmuyor ve iki kez bloke edilmiyor (`PaymentCrashIT`, `BankCrashIT`).
- Doğruluk, bankanın idempotency desteğine dayanıyor. Bunu desteklemeyen bir banka için bu tasarım yetmez; bankadan gelen bir mutabakat raporu gerekir.
- `PENDING` bir ödeme, müşteriye en fazla 2 dakika boyunca "ödeme bekleniyor" olarak görünür. Bu, hızlı cevap ile kesin cevap arasında yapılan bir takas.
- Banka zaman aşımı payment'ta, sipariş saatleri ise order'da tutuluyor. Bir siparişin en geç ne zaman kesin bir sonuca ulaşacağı bu zincirden hesaplanıyor. Sistem testlerinde süreler kısaltıldı: payment 45 sn sonra vazgeçiyor, restoran süresi 90 sn.
