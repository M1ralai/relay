# relay

[![ci](https://github.com/M1ralai/relay/actions/workflows/ci.yml/badge.svg)](https://github.com/M1ralai/relay/actions/workflows/ci.yml)

C ve unix syscall'ları ile yazılmış, topic tabanlı basit bir pub/sub sunucusu ve istemcisi. Go paketi aynı C kodunun üstünde ince bir sarmalayıcı. Komutlar ve protokol: [docs/start.md](docs/start.md).

> **Bu bir öğrenme projesi.** Bir broker'ın içeride nasıl çalıştığını anlamak için yazıldı. Kimlik doğrulama ve şifreleme yok, sunucu bütün ağ arayüzlerini dinliyor. Üretimde [NATS](https://nats.io), IoT için [Mosquitto](https://mosquitto.org) kullanın.
>
> İlk sürümü elle yazdım. Worker'lar, teslim garantisi, disk kaydı, istemci, Go paketi ve Windows desteği büyük ölçüde yapay zekâ yardımıyla eklendi.

## Go

```
go get github.com/M1ralai/relay
```

```go
client := relay.New(relay.Config{Addr: "localhost:8080"})

pub, err := client.Pub("ev/nem")
err = pub.Send([]byte("55"))

sub, err := client.Sub("ev/#")
for message := range sub.Messages() {
	fmt.Println(message.Topic, message)
}
```

`Publisher` bir `io.Writer`, `Subscriber` bir `io.Reader`; her satır bir mesaj:

```go
fmt.Fprintln(pub, "56")
json.NewEncoder(pub).Encode(olcum)
io.Copy(os.Stdout, sub)
```

Sunucu da Go'dan başlatılabiliyor:

```go
err := relay.Serve(relay.ServerConfig{Port: 8080, History: 100, Data: "relay-data"})
```

- cgo kullanıyor, derlemek için C derleyicisi gerekir. Linux, macOS ve Windows'ta çalışıyor, Windows için aşağıya bakın.
- Mesajın içinde `\n` olamaz, çünkü protokol satır tabanlı. İkili veri için base64 gibi bir kodlama gerekir.
- Her `Pub` ve `Sub` ayrı bir bağlantı.
- Bir süreçte tek sunucu çalışabilir ve durdurulup yeniden başlatılamaz.

## Windows

Windows 10 (2004) ya da sonrası ve [MinGW-w64](https://www.mingw-w64.org) gerekir, MSVC ile derlenmiyor. Unix'ten farkları [platform.h](include/platform.h) içinde toplandı. Bilinen farklar:

- Bağlantılar `WSAPoll` ile bekleniyor. epoll ve kqueue'dan farklı olarak her seferinde bütün bağlantılara bakıyor, çok sayıda boş bağlantıda daha yavaş olur. Hız ölçülmedi.
- Sunucunun stderr'i bir pipe ise ve kimse okumuyorsa, pipe dolunca sunucu bekler. Unix'te log satırı atılır.
- `ctrl-c`, `ctrl-break` ve pencereyi kapatmak history'yi kaydeder. Görev yöneticisinden sonlandırmak çökme gibidir.
- `make bench` çalışmıyor, testler sanitizer'sız.

## Teslim garantisi

Bağlantı kopunca iki taraf da kendiliğinden yeniden bağlanıyor.

- **Yayıncı** onaylanmayan mesajları tekrar gönderiyor (en az bir kez). Yalnızca onayı kaybolan mesaj iki kez gelebilir. `QoS: relay.AtMostOnce` ile tekrar kapatılır.
- **Abone** son aldığı mesajdan devam ediyor. Program yeniden başlayınca da devam etmek için `message.Sequence` değerini saklayıp `client.SubFrom(topic, sequence)` kullanın.
- **Kayıp gizlenmiyor.** Araya giren mesajlar history'de kalmadıysa sonraki mesajın `Gap` alanı `true` oluyor. Emin olunamayan durumlarda da `true` olur, örneğin sunucu çöktükten sonra.
- Onay, mesajın sunucunun belleğinde olduğunu söyler, diske yazıldığını değil. Sunucu çökerse onaylanmış son birkaç milisaniye kaybolabilir.
- `--history 0` iken abone kaçırdığını geri alamaz.

```
make            sanitizer'lı debug derlemesi, bin/relay
make release    bin/relay-release
make test       sunucu testleri, python3 gerekir
make go-test    Go paketinin testleri
make bench      benchmark, yaklaşık 3 dakika
```

## Ayarlar

Bütün ayarlar tek bir yapıda: [config.h](include/config.h). Her alan aynı zamanda bir komut satırı seçeneği, `ServerConfig` de aynı alanları kullanıyor. Yeniden derlemek gerekmiyor. Liste ve varsayılanlar için geçersiz bir seçenek vermek yeterli: `bin/relay --help`.

## CI

Her push'ta [GitHub Actions](.github/workflows/ci.yml) sunucu ve Go testlerini Linux, macOS ve Windows'ta çalıştırıyor. `v*` etiketi atılınca, testler geçerse derlenmiş sunucularla bir GitHub Release oluşuyor.

## Son değişiklikler

- **Windows desteği ve CI.** Ayrıntılar yukarıda.
- **Teslim garantisi, istemci ve Go paketi.** Ayrıntılar yukarıda.
- **Ayarlar `Config` yapısında.** Derleme zamanı `#define`'larının yerini aldı.
- **History diske kaydedilebiliyor.** `--history N --data klasör` ile sunucu yeniden başlayınca son mesajlar geri geliyor. Ayrıntılar aşağıda.
- **Yayınlar master'dan geçmiyor.** Worker'lar blokları [mailbox](src/mailbox.c) üzerinden birbirine doğrudan veriyor. Master yalnızca bağlantı kabul ediyor, dağıtıyor ve çöken worker'ı yeniliyor.
- **Topic kilidi kısaldı.** Satırlar kilit dışında sayılıyor. Kilit hâlâ tek, bütün worker'lar mesajları aynı sırada görüyor.
- **Donma düzeltildi.** Bir worker çökünce macOS'ta bütün sunucu kilitlenebiliyordu. Master artık son mesaj olarak `WORKER_STOP` gönderiyor.
- **Benchmark yenilendi.** Senaryolar publisher, subscriber ve topic sayılarıyla tanımlı. Her biri worker'sız ve 1, 2, 4, 8 worker ile ölçülüyor.

## Kalıcılık

Yayınlar bir tampona ekleniyor, diske [ayrı bir thread](src/storage.c) yazıyor. Yayın yolu diski beklemiyor. Log büyüyünce bellekteki history'den bir snapshot alınıyor ve eski dosyalar siliniyor, yani disk kullanımı history'nin boyutuna bağlı.

| Durum | Kaybolabilecek olan |
|---|---|
| `SIGTERM`, ctrl-c | Hiçbir şey |
| Sunucu çökmesi | Son birkaç milisaniye |
| Elektrik kesintisi | Yaklaşık son bir saniye |
| Disk dolu ya da yavaş | Yayın sürüyor, disk bir sonraki snapshot'ta belleğe yetişiyor |

`--history 1000` ile, diske kaydetmenin throughput'a etkisi (M msg/s, 3 tekrarın medyanı):

| Pub | Sub | Topic | Worker'sız, bellek | Worker'sız, disk | 4 worker, bellek | 4 worker, disk |
|--:|--:|--:|--:|--:|--:|--:|
| 1 | 10 | 1 | 50.07 ±23% | 47.08 ±3% | 31.53 ±3% | 30.29 ±3% |
| 10 | 100 | 10 | 40.96 ±6% | 37.18 ±2% | 38.37 ±3% | 37.28 ±2% |
| 10 | 100 | 100 | 1.17 ±6% | 1.20 ±2% | 0.91 ±2% | 0.87 ±2% |
| 10 | 10 | 10 | 12.53 ±0% | 10.86 ±3% | 11.70 ±2% | 9.71 ±2% |

En belirgin maliyet, az aboneli ve çok yayınlı son satırda: %13–17. Elektrik kesintisi denenmedi.

## Benchmark

Apple M2 (4P + 4E), macOS, loopback TCP, 23 Aralık 2026. Saniyede alınan milyon mesaj, 100 bayt, 3 tekrarın medyanı. `±`, en yüksek ile en düşük sonuç arasındaki farkın yarısı.

| Pub | Sub | Topic | Worker'sız | 1 | 2 | 4 | 8 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 1 | 1 | **19.11** ±2% | 18.08 ±3% | 17.06 ±5% | 17.50 ±3% | 17.91 ±2% |
| 1 | 10 | 1 | **52.63** ±13% | 38.64 ±15% | 30.83 ±16% | 28.95 ±18% | 26.51 ±11% |
| 1 | 100 | 1 | 42.66 ±38% | **60.46** ±25% | 42.21 ±2% | 30.61 ±6% | 28.98 ±2% |
| 1 | 1000 | 1 | 53.44 ±0% | **53.47** ±1% | 37.95 ±11% | 24.47 ±3% | 24.22 ±6% |
| 10 | 10 | 1 | 24.61 ±33% | **35.10** ±8% | 29.46 ±16% | 23.15 ±13% | 21.50 ±7% |
| 100 | 10 | 1 | 22.13 ±8% | **27.67** ±20% | 24.46 ±17% | 24.49 ±14% | 19.80 ±17% |
| 1 | 100 | 100 | 1.18 ±22% | 1.12 ±8% | **1.21** ±10% | 0.94 ±4% | 0.61 ±5% |
| 10 | 100 | 10 | **50.25** ±4% | 50.16 ±2% | 41.36 ±1% | 29.69 ±1% | 27.34 ±4% |
| 10 | 100 | 100 | 1.31 ±4% | 1.27 ±4% | **1.73** ±3% | 1.17 ±2% | 0.99 ±0% |
| 100 | 100 | 100 | 17.08 ±1% | **23.90** ±2% | 20.72 ±0% | 14.44 ±0% | 16.58 ±1% |

Topic'ler istemcilere eşit dağıtılıyor. Birden çok topic'i olan publisher her mesajda topic değiştiriyor.

### Bulgular

1. **4 ve 8 worker hiçbir senaryoda en iyi sonucu vermedi.** En iyi sonuç hep worker'sız, 1 ya da 2 worker ile geldi.
2. **Topic'in sık değişmesi en pahalı durum.** Art arda gelen aynı topic'li mesajlar tek blokta taşınıyor. Topic her mesajda değişince bu gruplama kayboluyor ve sonuç 1–2M'ye düşüyor. 2 worker'ın öne geçtiği iki senaryo da bunlar, ama yalnızca 10/100/100'deki fark gürültüden belirgin biçimde büyük.
3. **Tek topic'li fan-out worker ekleyince yavaşlıyor.** 1000 abonede 1 worker 53M, 4 worker 24M.

### Sınırlar

- Üreteç aynı makinede 4 thread'e kadar kullanıyor ve çekirdekleri sunucuyla paylaşıyor. Çok worker'lı sonuçlar sunucunun tek başına yapabileceğinden düşük.
- Bazı hücreler gürültülü, küçük farklar anlamlı değil.
- Bu benchmark gecikmeyi ölçmüyor. Testler Linux'ta da geçiyor, ama hız orada ve gerçek ağda ölçülmedi.

Darboğazların ayrıntılı analizi: [docs/worker-olceklenme-raporu.md](docs/worker-olceklenme-raporu.md). Oradaki sayılar başka bir üreteçle ölçüldü, bu tabloyla doğrudan karşılaştırılmamalı.

## Eksikler

Bilinerek bırakıldı, yeni özellik planlanmıyor:

- **Güvenlik.** Kimlik doğrulama, TLS ve dinlenecek adresi seçme yok.
- **Diske yazılınca onay yok.** Onay yalnızca mesajın sunucunun belleğinde olduğunu söyler.
- **Topic değişen yük yavaş.** Farklı topic'lerin mesajları tek blokta taşınmıyor.
- **4 ve 8 worker bu ölçümde kazandırmadı.** Sebep kod mu, macOS loopback'i ve paylaşılan çekirdekler mi, ayrılmadı. `--workers` sayısız verilince 4 worker açılıyor, bu makinede 1 veya 2 daha iyi.
- **Bağlantılar trafiğe göre dağıtılmıyor.** Yalnızca bağlantı sayısına bakılıyor.

## Lisans

[MIT](LICENSE)
