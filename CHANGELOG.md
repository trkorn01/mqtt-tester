# Sürüm notları

## v0.1.0

İlk sürüm.

**Kurulum:** `MQTTTester-Setup-0.1.0.exe` dosyasını indirip çalıştırın. Yönetici yetkisi gerekmez. Masaüstü kısayolu oluşturulur ve uygulama sistem tepsisinde (saatin yanında) simge olarak çalışır. Kurulum istemeyenler için `portable.zip` de var.

- Broker: MQTT 3.1.1 ve 5.0, QoS 0/1/2, saklanan mesaj, son vasiyet, kalıcı oturum, ortak abonelik, kullanıcı adı ve parola
- "Kim ne aldı?": her mesajın hangi aboneye ulaştığı, kuyrukta beklediği ya da kaybolduğu
- Hata enjeksiyonu: mesajı ya da onayı kaybet, geciktir, bağlantıyı kopar, PING'e yanıt verme
- İstemci: abonelikler, konu ağacı, yayın butonları, istek/yanıt, otomatik yeniden bağlanma
- Saha simülatörü: güneş santrali, batarya, sayaç, kesici ve özel cihazlar
- QoS deneyi: üç hizmet düzeyinin aynı bozuk hatta karşılaştırması
- Mesaj kaydı ve bayt bayt çözüm
- Serbest tasarımlı, çok sayfalı Dashboard
- 24 bölümlük görsel MQTT rehberi, etkileşimli araçlar ve sınav

**Bilinen durumlar**
- Kurulum dosyası dijital imzalı olmadığı için Windows SmartScreen uyarı verebilir: "Ek bilgi → Yine de çalıştır".
- TLS, WebSocket ve Sparkplug B henüz yok.
- Oturumlar ve saklanan mesajlar program kapanınca silinir.
