# 0007 · `POST /orders` müşteri kapsamlı `Idempotency-Key` ve istek parmak izi ister

**Durum:** kabul edildi

## Bağlam

Sistemin içindeki bütün idempotency mekanizmaları sipariş kimliğinden türüyor (inbox anahtarı, banka anahtarı). Ama sipariş kimliği, siparişin kendisi oluşturulurken üretiliyor.

Müşteri mobil uygulamada "Sipariş ver"e basar. Order siparişi yazar, ama cevap yolda kaybolur: ağ kopabilir ya da order cevap vermeden ölebilir. Uygulama isteği tekrar gönderir ve order **yeni bir sipariş ve yeni bir kimlik** üretir. İçerideki mekanizmaların hepsi sipariş kimliğine dayandığı için hiçbiri bunu tanımaz; sonuçta iki sipariş ve iki bloke oluşur.

## Karar

1. İstemci her "Sipariş ver" basışı için bir anahtar üretir ve bütün tekrar denemelerde **aynı** anahtarı gönderir. Başlık zorunludur; gönderilmezse istek 400 ile reddedilir.
2. Order anahtarı siparişle birlikte saklar. Benzersizlik kısıtı `(customer_id, idempotency_key)` çifti üzerindedir.
3. Önce bu müşterinin bu anahtarla verilmiş bir siparişi var mı diye bakılır. Varsa ilk sipariş döndürülür. Bu kontrol fiyat kontrolünden **önce** yapılır, çünkü arada fiyat değişmiş olsa bile verilmiş bir sipariş verilmiştir. Yoksa yeni sipariş `saveAndFlush` ile hemen veritabanına yazılır.
4. Aynı anahtarla iki istek **aynı anda** gelirse ikisi de "yok" görür. Benzersizlik kısıtı ikincisinin yazmasını durdurur ve ikinci işlem geri alınır; ne sipariş ne de "bloke et" komutu yazılır. İkinci isteğe kazanan sipariş döndürülür.
5. İsteğin **parmak izi** de saklanır: müşteri, restoran, beklenen toplam ve ürüne göre sıralanmış satırlardan hesaplanan bir SHA-256 özeti. Aynı anahtar farklı bir parmak iziyle gelirse **422 `IDEMPOTENCY_KEY_REUSED`** döner ve cevapta sipariş kimliği yer almaz.

## Alternatifler

- **Yalnızca uygulamada kontrol etmek ("var mı?" sorgusu):** Aynı anda gelen iki isteğin ikisi de "yok" görür. `OrderIdempotencyTest`'te benzersizlik kısıtı kaldırılınca 20 turluk eşzamanlı test daha ilk turda iki sipariş üretti.
- **Bütün müşteriler için tek bir anahtar alanı:** Başka bir müşteri aynı anahtarı gönderirse benim siparişimle çakışır; parmak izi de tutarsa benim siparişim ona döndürülür ve bilgi sızar.
- **Aynı anahtar farklı bir sepetle gelince ilk siparişi iptal edip yenisini koymak:** Bu bir tekrar deneme değil, sipariş değiştirmektir. İlk sipariş bu arada ilerlemiş olabilir (para bloke edilmiş, restoran kabul etmiş olabilir). Sipariş değiştirme ayrı ve bilinçli bir işlem olarak tasarlanmalı.
- **Aynı anahtar farklı bir sepetle gelince sessizce ilk siparişi döndürmek:** Müşteri, sonradan eklediği ürünün de geleceğini sanır.

## Sonuçlar

- Cevabı kaybolan bir sipariş isteği güvenle tekrar gönderilebilir; sonuçta tek bir sipariş ve tek bir bloke oluşur.
- Anahtarlar sonsuza kadar saklanıyor. Üretimde bir saklama süresi (örneğin 24 saat) ve bir temizlik işi gerekir.
- Anahtarsız siparişler (yalnızca iç çağrılar ve testler için olan 3 parametreli `place(...)`) kısıta takılmaz, çünkü Postgres'te birden fazla `NULL` değer benzersizlik kısıtını bozmaz.
- **Kimlik doğrulama yok:** `customerId` istek gövdesinden geliyor. Kendini başka bir müşteri olarak tanıtan birini bu karar durdurmaz. Gerçek sistemde müşteri kimliği kimlik doğrulamadan (ör. JWT) alınır, istek gövdesinden değil.
