# MQTT Tester

MQTT 3.1.1 ve 5.0 için broker, istemci ve saha simülatörü bir arada. Protokol katmanı ve broker sıfırdan Python ile yazılmıştır; hata denemeleri için her bayt kontrol edilebilir.

![lisans](https://img.shields.io/badge/lisans-MIT-blue) ![platform](https://img.shields.io/badge/platform-Windows%2010%2F11-0b4aa8)

## Kurulum (Windows)

1. [Releases](../../releases/latest) sayfasından `MQTTTester-Setup-<sürüm>.exe` dosyasını indirin.
2. Çalıştırın. Yönetici yetkisi gerekmez; kurulum masaüstüne kısayol koyar, isterseniz Windows açılışında başlatır.
3. Tarayıcıda arayüz açılır ve saatin yanındaki **sistem tepsisinde** MQTT simgesi belirir. Çift tıklamak arayüzü yeniden açar; **Çıkış** sağ tık menüsündedir.

Ayarlar `%APPDATA%\MQTT Tester\data` içinde saklanır; kaldırınca silinmez. Taşınabilir sürüm için `MQTTTester-<sürüm>-portable.zip` içindeki `MQTTTester.exe`'yi çalıştırın.

> İmzasız bir uygulama olduğu için Windows SmartScreen uyarı verebilir: **Ek bilgi → Yine de çalıştır**.

## Hızlı deneme

1. **Broker** sayfasında **Demoyu başlat**: broker açılır, altı saha cihazı ve istemci bağlanır.
2. **Yayınla** sayfasında **Kesici AÇ** düğmesine basın, QoS 2'nin dört adımını izleyin.
3. **Saha simülatörü**nde bir cihazın **kablosunu çekin** ve son vasiyetin yayınlanışını **Kim ne aldı?** sayfasında görün.
4. MQTT'ye yeniyseniz **MQTT Bilgi** sayfasından başlayın.

## Sayfalar

| Sayfa | İçerik |
|---|---|
| Broker | Başlat/durdur, sınırlar, bağlı istemciler, oturumlar ve kuyruklar, saklanan mesajlar, kullanıcılar, hata enjeksiyonu |
| Kim ne aldı? | Her mesajın hangi aboneye, hangi QoS ile, kaç ms'de ulaştığı |
| Saha simülatörü | İnvertör, hava istasyonu, batarya, sayaç, kesici ve özel cihazlar; kapat, kabloyu çek, dondur |
| İstemci ayarları | Sürüm, kimlik, oturum, son vasiyet, haberleşme sağlığı, ağ testi |
| Konular | Konu ağacı, abonelikler, JSON alanları, saklanan mesajı silme |
| Yayınla | Kullanıcı tanımlı butonlar, MQTT 5 özellikleri, QoS akış çizimi, yayın kaydı, ham bayt |
| Mesaj kaydı | Her paket; tıklayınca bayt bayt çözüm; CSV |
| Dashboard | Lamba, değer, gösterge, süreli grafik, yayın butonu; sürükle-bırak, çok sayfa |
| QoS deneyi | Aynı bozuk hatta QoS 0, 1 ve 2'nin kayıp ve tekrar sayıları |
| MQTT Bilgi | 24 bölümlük görsel rehber: benzetmeler, diyagramlar, etkileşimli araçlar, sınav |

## Kapsam

Broker ve istemci: MQTT 3.1.1 ve 5.0, QoS 0/1/2, saklanan mesaj, son vasiyet, kalıcı oturum, ortak abonelik, konu takma adı, akış denetimi, kullanıcı adı ve parola. TLS, WebSocket, konu bazlı yetki, gelişmiş kimlik doğrulama (AUTH) ve Sparkplug B çözümü yoktur. Broker'ın oturumları ve saklanan mesajları bellektedir; program kapanınca silinir.

**Test ve eğitim aracıdır.** Üretimde Mosquitto, EMQX ya da HiveMQ gibi olgun bir broker kullanın.

## Güvenlik

Broker varsayılan olarak yalnız bu bilgisayardan (`127.0.0.1`) erişilir. Tüm ağa açacaksanız önce kullanıcı ekleyip parolasız girişi kapatın; TLS olmadığı için parola ağda açık gider. Broker kullanıcılarının parolaları özetlenerek saklanır; istemci parolası siz istemedikçe diske yazılmaz.

## Kaynak koddan çalıştırma

`baslat.bat` dosyasına çift tıklayın ya da:

```powershell
.venv\Scripts\python.exe -m mqtttester
```

Seçenekler: `--port 8300`, `--host 127.0.0.1`, `--no-browser`, `--tray`.

## Testler ve yayın

```powershell
.venv\Scripts\python.exe -m pip install -e .[dev]
.venv\Scripts\python.exe -m pytest -q -n 4
powershell -ExecutionPolicy Bypass -File packaging\build.ps1
```

Broker, bağımsız Eclipse paho-mqtt istemcisiyle de sınanır (`tests/test_interop.py`). Derleme için Python 3.11+ ve [Inno Setup 6](https://jrsoftware.org/isinfo.php) gerekir. Yeni sürüm için `mqtttester/__init__.py` ve `pyproject.toml` içindeki sürümü artırıp `CHANGELOG.md`'yi güncelleyin ve `v0.1.0` biçiminde etiket gönderin; GitHub Actions kurulumu derleyip Releases'a ekler.

## Klasör yapısı

```
mqtttester/
  protocol/      packet (kodlama), topics (eşleştirme), dissect (bayt çözümü)
  broker.py      broker          client.py      istemci
  explorer.py    arayüzün istemcisi, yeniden bağlanma
  sim.py         saha cihazları  experiment.py  QoS deneyi
  web/           FastAPI + statik arayüz        tray.py  sistem tepsisi
packaging/       PyInstaller, Inno Setup, simge, build.ps1
tests/  docs/
```

## Lisans

[MIT](LICENSE)
