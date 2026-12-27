# 0007 · `POST /orders` müşteri kapsamlı `Idempotency-Key` ve istek parmak izi ister

**Durum:** kabul edildi

## Bağlam

Sistemin içindeki bütün idempotency mekanizmaları sipariş kimliğinden türüyor (inbox anahtarı, banka anahtarı). Ama sipariş kimliği, siparişin kendisi oluşturulurken üretiliyor.

Mobil uygulama "Sipariş ver"e basar. Order siparişi yazar ama cevap yolda kaybolur (ağ kopar, order cevap vermeden ölür). Uygulama tekrar dener, order **yeni bir sipariş ve yeni bir kimlik** üretir. İçerideki hiçbir mekanizma bunu tanımaz: iki sipariş, iki bloke.

## Karar

1. İstemci her "Sipariş ver" basışı için bir anahtar üretir ve bütün tekrar denemelerde **aynı** anahtarı gönderir. Başlık zorunlu; yoksa 400.
2. Order anahtarı siparişle birlikte saklar. Benzersizlik kısıtı `(customer_id, idempotency_key)` üzerinde.
3. Akış: önce bu müşterinin bu anahtarla siparişi var mı diye bakılır. Varsa ilk sipariş döner; bu, fiyat kontrolünden **önce** yapılır (arada fiyat değiştiyse bile verilmiş sipariş verilmiştir). Yoksa sipariş `saveAndFlush` ile yazılır.
4. Aynı anahtarla iki istek **aynı anda** gelirse ikisi de "yok" görür. Benzersizlik kısıtı ikincisini durdurur, işlemi geri alınır (ne sipariş ne "bloke et" komutu yazılır) ve kazanan döner.
5. İsteğin **parmak izi** de saklanır: müşteri, restoran, beklenen toplam ve ürüne göre sıralanmış satırların SHA-256'sı. Aynı anahtar farklı bir parmak iziyle gelirse **422 `IDEMPOTENCY_KEY_REUSED`** döner. Cevapta sipariş kimliği yoktur.

## Alternatifler

- **Yalnızca uygulama tarafı kontrol ("var mı?" sorgusu):** eşzamanlı iki istek ikisi de "yok" görür. `OrderIdempotencyTest`'te kısıt kaldırılınca 20 turluk eşzamanlı test ilk turda iki sipariş üretti.
- **Global benzersiz anahtar:** başka bir müşteri aynı anahtarı gönderirse benim siparişime çarpar; parmak izi tutarsa siparişim ona döner (bilgi sızıntısı).
- **Aynı anahtar, farklı sepet → ilkini iptal edip yenisini koymak:** bu bir tekrar deneme değil, sipariş değiştirmedir. İlk sipariş bu arada ilerlemiş olabilir (bloke, restoran kabulü). Değiştirme ayrı, bilinçli bir işlem olarak tasarlanmalı.
- **Aynı anahtar, farklı sepet → sessizce ilk siparişi dönmek:** müşteri eklediği ürünün de geldiğini sanır.

## Sonuçlar

- Cevabı kaybolan sipariş isteği güvenle tekrar denenebilir: tek sipariş, tek bloke.
- Anahtarlar sonsuza kadar saklanıyor. Üretimde bir saklama süresi (ör. 24 saat) ve temizlik gerekir.
- Anahtarsız siparişler (`place(...)` 3 parametreli, yalnızca iç çağrılar ve testler için) kısıta takılmaz: Postgres'te birden çok `NULL` benzersizliği bozmaz.
- **Kimlik doğrulama yok:** `customerId` istek gövdesinden geliyor. Kendini başka bir müşteri olarak tanıtan birini bu karar durdurmaz. Gerçek sistemde müşteri kimliği kimlik doğrulamadan (ör. JWT) alınır, istek gövdesinden değil.
