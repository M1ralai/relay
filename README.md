# relay

C ve unix syscall'ları ile yazılmış, topic tabanlı basit bir pub/sub sunucusu. Komutlar ve protokol: [docs/start.md](docs/start.md).

```
make            sanitizer'lı debug derlemesi, bin/relay
make release    bin/relay-release
make test       testler, python3 gerekir
make bench      benchmark, yaklaşık 3 dakika
```

## Son değişiklikler

- **Yayınlar master'dan geçmiyor.** Worker'lar blokları [mailbox](src/mailbox.c) üzerinden birbirine doğrudan veriyor. Master yalnızca bağlantı kabul ediyor, dağıtıyor ve çöken worker'ı yeniliyor.
- **Topic kilidi kısaldı.** Satırlar kilit dışında sayılıyor. Kilit hâlâ tek, bütün worker'lar mesajları aynı sırada görüyor.
- **Donma düzeltildi.** Bir worker çökünce macOS'ta bütün sunucu kilitlenebiliyordu. Master artık son mesaj olarak `WORKER_STOP` gönderiyor.
- **Benchmark yenilendi.** Senaryolar publisher, subscriber ve topic sayılarıyla tanımlı. Her biri worker'sız ve 1, 2, 4, 8 worker ile ölçülüyor.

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
- Bu benchmark gecikmeyi ölçmüyor. Linux'ta ve gerçek ağda ölçüm yapılmadı.

Darboğazların ayrıntılı analizi: [docs/worker-olceklenme-raporu.md](docs/worker-olceklenme-raporu.md). Oradaki sayılar başka bir üreteçle ölçüldü, bu tabloyla doğrudan karşılaştırılmamalı.

## Sırada ne var

Henüz karar verilmedi. Seçenekler:

- **Topic değişen yükü hızlandırmak.** Farklı topic'lerin mesajlarını da tek blokta taşımak. En yavaş senaryoları hedefliyor.
- **Linux'ta ve ayrı bir üreteç makinesiyle ölçmek.** Worker'ların ölçeklenmemesi koddan mı, macOS loopback'inden ve paylaşılan çekirdeklerden mi geliyor, bunu ayırır.
- **Varsayılan worker sayısını düşürmek.** `--workers` sayısız verilince 4 worker açılıyor, bu makinede 1 veya 2 daha iyi.
- **Bağlantıları trafiğe göre dağıtmak.** Bugün yalnızca bağlantı sayısına bakılıyor.
