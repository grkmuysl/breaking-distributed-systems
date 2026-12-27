# 0001 · Ana akışta orkestrasyonlu saga, bildirimde koreografi

**Durum:** kabul edildi

## Bağlam

Bir sipariş dört servise dokunur: para bloke edilir (`payment`), restoran onaylar (`restaurant`), para tahsil edilir, kurye atanır (`courier`). Her servisin kendi veritabanı var; hepsini kapsayan bir veritabanı işlemi yok. Adımlardan biri başarısız olursa öncekilerin telafi edilmesi gerekir (bloke kaldırılır, tahsilat iade edilir, fiş iptal edilir).

Bu akışta zaman da bir karar: restoran 5 dakika susarsa sipariş iptal edilir, 30 dakikada kurye bulunamazsa para iade edilir. Birinin bu saatleri tutması ve "artık vazgeçiyoruz" demesi gerekiyor.

## Karar

- **Ana akış orkestrasyon:** şef `order` servisidir. Komut gönderir (`AuthorizePayment`, `RequestRestaurantApproval`, `CapturePayment`, `FindCourier`), cevapları dinler, saatleri (`deadline` sütunu) ve iptal kararlarını tek yerde tutar. Siparişin durumu yalnızca order'ın veritabanında.
- **Bildirimler koreografi:** order `order.events`'e "şu oldu" yazar (`OrderAccepted`, `OrderCancelled`...). `notification` bunu duyar ve müşteriye ne söyleyeceğine kendisi karar verir. Kimse onu beklemez.

Kural: **sonucu beklenen işler orkestrasyonla, kimsenin beklemediği yan etkiler koreografiyle.**

## Alternatifler

- **Tamamen koreografi** (her servis bir öncekinin olayına tepki verir): "bu sipariş şu an hangi adımda?" sorusunun cevabı servislere dağılır. Zaman aşımının sahibi belirsizleşir: restoran susarsa iptali kim başlatır, payment mı restaurant mı? Telafi zinciri olay grafiğinin içine gömülür.
- **Dağıtık işlem (2PC/XA):** Kafka ve dış banka API'si buna katılamaz. Katılabilseydi bile koordinatör çökünce kilitler herkesi bekletir.
- **Bildirimi de orkestre etmek:** order "SMS gönderildi mi?" diye beklerse SMS sağlayıcısının çöküşü sipariş akışını durdurur. Bildirim, siparişin doğruluğu için gerekli değil.

## Sonuçlar

- Bütün durum geçişleri tek veritabanında olduğu için yarışlar (geç gelen restoran cevabı ile zaman aşımı) şartlı UPDATE ile çözülebiliyor ([0004](0004-conditional-state-transitions.md)).
- Order bir darboğaz ve tek hata noktası gibi görünür. Ama durumu tablosunda, komutları outbox'ta, cevapları Kafka'da bekliyor: çökerse kaldığı yerden devam eder. Bunu `ChaosIT` kanıtlıyor.
- Order diğer servislerin komutlarını bilmek zorunda. Yeni bir adım eklemek order'ı değiştirmeyi gerektirir.
- Bildirim sırası garanti değil: geç gelen "kurye yolda" olayı "teslim edildi"den sonra işlenebilir. `notification` bunu aşama kontrolüyle (`OrderProgress`) kendisi çözüyor: daha ileri bir aşama görüldüyse bayat olay gönderilmez.
