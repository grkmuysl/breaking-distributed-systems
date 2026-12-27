# 0001 · Ana akışta orkestrasyonlu saga, bildirimde koreografi

**Durum:** kabul edildi

## Bağlam

Bir sipariş dört servise dokunur: para bloke edilir (`payment`), restoran onaylar (`restaurant`), para tahsil edilir, kurye atanır (`courier`). Her servisin kendi veritabanı var; hepsini kapsayan bir veritabanı işlemi yok. Adımlardan biri başarısız olursa öncekilerin telafi edilmesi gerekir (bloke kaldırılır, tahsilat iade edilir, fiş iptal edilir).

Bu akışta zaman da bir karar: restoran 5 dakika susarsa sipariş iptal edilir, 30 dakikada kurye bulunamazsa para iade edilir. Birinin bu saatleri tutması ve "artık vazgeçiyoruz" demesi gerekiyor.

## Karar

- **Ana akış orkestrasyonla yönetilir:** akışı `order` servisi yönetir. Diğer servislere komut gönderir (`AuthorizePayment`, `RequestRestaurantApproval`, `CapturePayment`, `FindCourier`), cevaplarını dinler, saatleri (`deadline` sütunu) ve iptal kararlarını tek bir yerde tutar. Siparişin durumu yalnızca order'ın veritabanında bulunur.
- **Bildirimler koreografiyle gönderilir:** order, `order.events` topic'ine olup biteni duyuran olaylar yazar (`OrderAccepted`, `OrderCancelled` gibi). `notification` bu olayları dinler ve müşteriye ne söyleyeceğine kendisi karar verir. Hiçbir adım onun işini bitirmesini beklemez.

Kural: **sonucu beklenen işler orkestrasyonla, kimsenin beklemediği yan etkiler koreografiyle.**

## Alternatifler

- **Tamamen koreografi** (her servis bir öncekinin olayına tepki verir): "bu sipariş şu an hangi adımda?" sorusunun cevabı servislere dağılır. Zaman aşımının sahibi de belirsizleşir: restoran cevap vermezse iptali kim başlatacak, payment mı yoksa restaurant mı? Telafi zinciri de servisler arasındaki olay akışının içine gömülür ve tek bir yerden okunamaz.
- **Dağıtık işlem (2PC/XA):** Kafka ve dışarıdaki banka API'si böyle bir işleme katılamaz. Katılabilseydi bile koordinatör çöktüğünde tutulan kilitler herkesi bekletirdi.
- **Bildirimi de orkestrasyonla yönetmek:** order "SMS gönderildi mi?" diye beklerse, SMS sağlayıcısının çökmesi sipariş akışını da durdurur. Oysa bildirim, siparişin doğru tamamlanması için gerekli değil.

## Sonuçlar

- Bütün durum geçişleri tek veritabanında olduğu için yarışlar (geç gelen restoran cevabı ile zaman aşımı) şartlı UPDATE ile çözülebiliyor ([0004](0004-conditional-state-transitions.md)).
- Order bir darboğaz ve tek hata noktası gibi görünür. Ama siparişlerin durumu tabloda, gönderilecek komutlar outbox'ta, servislerin cevapları da Kafka'da bekliyor; bu yüzden order çökerse kaldığı yerden devam eder. Bunu `ChaosIT` kanıtlıyor.
- Order, diğer servislerin komutlarını bilmek zorunda. Akışa yeni bir adım eklemek order'ı değiştirmeyi gerektirir.
- Bildirimlerin sırası garanti değil: geç gelen bir "kurye yolda" olayı "teslim edildi" olayından sonra işlenebilir. `notification` bunu aşama kontrolüyle (`OrderProgress`) kendisi çözüyor: sipariş için daha ileri bir aşama görüldüyse eski (bayat) olay için bildirim gönderilmez.
