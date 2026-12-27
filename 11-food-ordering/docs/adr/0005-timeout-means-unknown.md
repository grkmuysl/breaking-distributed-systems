# 0005 · Banka zaman aşımı "bilinmiyor" demek: önce kaydet, aynı anahtarla tekrar sor

**Durum:** kabul edildi

## Bağlam

Payment bankaya "bloke et" der ve 2 saniye içinde cevap gelmez. Üç ihtimal var: istek bankaya hiç ulaşmadı, banka işledi ama cevap yolda kayboldu, ya da banka hâlâ işliyor. Zaman aşımı "olmadı" demek değil, **"bilmiyorum"** demek.

- "Olmadı" sayıp siparişi iptal edersek, bankada sahipsiz bir bloke kalabilir (D5).
- Körü körüne yeniden denersek, banka iki bloke yapabilir (D2).
- Banka çağrısı sırasında payment çökerse, yeniden açıldığında böyle bir soru sorduğunu hatırlamaz.

## Karar

1. **Önce kaydet:** bankayı çağırmadan önce kısa bir işlemde ödeme `PENDING` olarak ve bir sonraki deneme zamanıyla yazılır. Banka çağrısı işlemin **dışında** yapılır: beklerken bağlantı ve kilit tutulmaz.
2. **Anahtar siparişten türer:** bankaya her istek `Idempotency-Key: authorize-<siparişId>` taşır. Tahsilat, iade ve bloke kaldırma da bundan türer (`capture-authorize-<id>`...). Kaç kez sorarsak soralım banka aynı işlemi bir kez yapar.
3. **`PendingPaymentJob` tamamlatır:** her saniye uyanır, zamanı gelen `PENDING` ödemeleri aynı anahtarla yeniden sorar. Bekleme her denemede ikiye katlanır (5 sn, 10 sn, 20 sn... en fazla 64 katı).
4. **Son tarih:** 2 dakika sonra hâlâ bilinmiyorsa vazgeçilir. Tek işlemde ödeme `RELEASING` olur ve order'a `PaymentFailed` gider. Bankaya **koşulsuz** "blokeyi kaldır" denir: bloke yoksa banka yine "tamam" der.
5. **Tahsilat ve iadenin son tarihi yok:** yemek pişmeye başladı ya da müşterinin parası geri dönmeli. Banka onaylayana kadar denenir; 10 denemeden sonra `ERROR` loglanır (alarm noktası).

## Alternatifler

- **Uzun zaman aşımı:** sorunu ortadan kaldırmaz, yalnızca seyrekleştirir. Beklerken payment'ın iş parçacıkları tükenir.
- **Rastgele anahtarla tekrar deneme:** `BankCrashIT`'in mutasyonu tam olarak bunu gösterdi. Anahtarı rastgele yapınca aynı sipariş için bankada **2 bloke** oluştu.
- **Bankaya "bu işlemi yaptın mı?" diye sorgu:** ayrı bir uç nokta gerektirir. Aynı anahtarla tekrar sormak aynı soruyu bedavaya soruyor.

## Sonuçlar

- Payment banka çağrısının ortasında SIGKILL ile ölse de ödeme kaybolmuyor ve iki kez bloke edilmiyor (`PaymentCrashIT`, `BankCrashIT`).
- Doğruluk bankanın idempotency desteğine dayanıyor. Desteklemeyen bir banka için bu tasarım yetmez; mutabakat raporu gerekir.
- `PENDING` bir ödeme müşteriye en fazla 2 dakika "ödeme bekleniyor" gösterir. Hızlı cevap ile kesin cevap arasındaki takas bu.
- Zaman aşımı payment'ta, sipariş saatleri order'da. Bir siparişin en uzun "sonunda" süresi bu zincirden hesaplanıyor. Sistem testlerinde süreler kısaltıldı: give-up 45 sn, restoran 90 sn.
