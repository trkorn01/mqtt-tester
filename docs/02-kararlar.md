# Tasarım kararları

| Konu | Karar |
|---|---|
| Amaç | MQTT test ve öğrenme aracı. Üretimde kullanılacak bir broker'ın yerine geçmez |
| Roller | Broker + istemci + saha simülatörü tek uygulamada |
| Teknoloji | Saf Python asyncio, FastAPI + WebSocket, derleme istemeyen arayüz. Broker ve istemci sıfırdan yazıldı: her onay görülebilsin, hata bilerek üretilebilsin |
| Sürümler | MQTT 3.1.1 ve 5.0 aynı portta. 3.1 (MQIsdp) reddedilir |
| Kapsam | QoS 0/1/2, saklanan mesaj, son vasiyet (gecikmeli dahil), kalıcı oturum, ortak abonelik, konu takma adı, mesaj ömrü, kullanıcı adı ve parola |
| Güvenlik | Broker ilk açılışta yalnız 127.0.0.1 dinler. Broker parolaları özet (scrypt) olarak saklanır, mesaj kaydında parola gizlenir |
| Bellek | Oturumlar ve saklanan mesajlar bellektedir; broker durunca silinir |
| Yeniden gönderim | Yalnız yeniden bağlanınca, DUP işaretiyle (MQTT 5 kuralı; 3.1.1'de de aynı uygulanır) |
| Kesişen abonelik | Bir istemciye tek kopya, eşleşen en yüksek QoS ile |
| Sonraki sürüm | TLS, WebSocket, Sparkplug B, konu bazlı yetki, köprü (bridge) |

## Hata enjeksiyonu

Broker'da istemci adına göre kural tanımlanır: gelen mesajı kaybet, giden mesajı kaybet, onayı kaybet, onayı geciktir, onaydan önce bağlantıyı kopar, PINGRESP gönderme, bağlantıyı reddet. **QoS deneyi** bunları ayrı, geçici bir broker üzerinde kullanarak üç QoS düzeyini yan yana karşılaştırır.
