# MQTT Tester yapım planı

**Hedef:** 02-kararlar.md'deki aracı çalışır ve kurulabilir hâle getirmek.
**Yapı:** `protocol/` (paket, konu eşleştirme) → `broker.py` → `client.py` (motor) → `explorer.py` (arayüzün istemcisi), `sim.py`, `experiment.py` → `web/`.

| # | Parça | Kanıt |
|---|---|---|
| 1 | `protocol/packet.py`, `protocol/topics.py`: kodla/çöz, alan izi | `tests/test_packet.py`, `tests/test_topics.py` |
| 2 | `broker.py`: oturum, QoS, saklanan, vasiyet, teslim izi, hata kuralları | `tests/test_broker.py` (ham baytla) |
| 3 | `client.py`, `explorer.py`, `sim.py`, `experiment.py` | `tests/test_client.py` |
| 4 | `web/app.py` ve statik arayüz | `tests/test_web.py`, tarayıcı |
| 5 | Rehber | tarayıcı; örnek mesajların hepsi çözülür |
| 6 | Bağımsız istemci (paho-mqtt) ile karşılıklı deneme | `tests/test_interop.py` |
| 7 | Tepsi, exe, kurulum | sessiz kurulum, açılış, kaldırma |

## Özellikle sınanacak durumlar

1. İstemci DISCONNECT göndermeden kopar ya da donar: vasiyet yayınlanır, kapanışta yayınlanmaz.
2. Aynı istemci kimliğiyle ikinci bağlantı: eskisi kapatılır, oturum bozulmaz.
3. Onay kaybolur, istemci yeniden bağlanır: QoS 1 iki kez, QoS 2 bir kez ulaşır.
4. Bozuk ya da yarım paket: yalnız o bağlantı kapanır, broker çalışmaya devam eder.
5. Çevrimdışı kalıcı abone: kuyruk sınırı aşılınca broker şişmez, atılan mesaj görünür.
