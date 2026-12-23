# Worker ölçeklenmesi: teknik analiz ve mimari değerlendirme

23 Aralık 2026 · Apple M2 (4P + 4E, 8 GB, 128 B cache line) · macOS (Darwin 27)

> **Güncelleme (23 Aralık 2026):** 8. bölümdeki 3. adım uygulandı. Master artık yalnızca control plane, yayınlar [mailbox.c](../src/mailbox.c) üzerinden worker'lar arasında doğrudan gidiyor. Aşağıdaki "mevcut mimari" ifadeleri değişiklikten **önceki** kodu (`e462f95`) anlatır. Uygulamanın ölçümleri 10. bölümde.

## 1. Sonuç

Tek bir sebep yok. Hangi sınıra önce çarpıldığı iş yüküne bağlı:

| # | Darboğaz | Ne zaman belirleyici | Kanıt |
|---|---|---|---|
| 1 | **macOS loopback TCP yolu tek çekirdekte seri çalışıyor.** Relay'den bağımsız. | Büyük fan-out ve küçük mesajlı fan-out. Projenin kendi benchmark'ı da burada. | Ölçüldü |
| 2 | **Master her mesajı taşıyor.** Mesaj başına 13 syscall (worker'sız 3), iki ek socket geçişi. | Topic'in sık değiştiği, batch'lenemeyen trafik | Ölçüldü |
| 3 | **Global topic kilidi.** Bugün master'ın arkasında gizli, master kalkınca öne çıkıyor. | Çok publisher, çok topic | Ölçüldü (prototip) |
| 4 | **Dört P-core var** ve üreteç, çekirdek ve sunucu bunları paylaşıyor. | 2 worker'dan sonra her senaryo | Ölçüldü |

Sorulara kısa yanıtlar:

- **Master data path'ten çıkarılmalı mı?** Evet. Prototipte topic'in sürekli değiştiği yükte 4 worker 0.25M'den 1.29M msg/s'ye çıktı (5.2 kat). Düşük yükte p50 gecikme 34 µs'den 22 µs'ye indi.
- **Tek başına yeterli mi?** Hayır. Global kilidin kritik bölgesi de küçültülmeli. İkisi birlikte çok topic'li yükte 4 worker'ı 17.4M'den 30.0M msg/s'ye çıkardı. Dört bağımsız sürecin verdiği üst sınır 31.6M.
- **Fan-out hızlanır mı?** Bu makinede loopback TCP ile hayır. Hiçbir mimari o tavanı aşamaz.
- **Mevcut benchmark ölçeklenmeyi gösterebilir mi?** Hayır. Tek publisher kullanıyor ve tek thread'li sunucu zaten loopback tavanında.

## 2. Mevcut veri yolu

```
publisher ─TCP→ worker A ─socketpair→ MASTER ─socketpair→ worker B ─TCP→ aboneler
                                        └ topic_publish(): global kilit + sıra numarası
```

Yayıncı ve abone aynı worker'da olsa bile mesaj master'a gidip geri döner (`serve_client`, `serve_workers`).

**20.000 msg/s'de, batch'siz, mesaj başına syscall.** Koddan sayılan ve sayaçtan okunan değerler aynı:

| Aşama | Çağrılar | Adet |
|---|---|---|
| Worker A | `kevent`, `recv`, `send` | 3 |
| Master | `poll`, `recv`×3, `send` | 5 |
| Worker B | `kevent`, `recv`×3, `send` | 5 |
| **Toplam** | (worker'sız: `kevent`, `recv`, `send` = 3) | **13** |

`recv`×3'ün sebebi `receive_message`: önce header'ı, sonra gövdeyi okuyor, ardından kanal boşalana kadar deneyip `EAGAIN` alıyor.

**Blok başına kopya** (`k` = ilgili worker, `S` = abone; koddan sayıldı):

| Mimari | Kopya |
|---|---|
| Worker'sız | `2 + S` |
| Mevcut | `4 + 2k + S` |
| Doğrudan mailbox | `3 + S` |

`S` büyükse kopya farkı önemsizleşir. `S` küçükse master yolu baskındır.

## 3. Yöntem

- Kaynak koda dokunulmadı. Bütün derlemeler, üreteç ve prototipler ayrı bir kopyada.
- `-O2`, sanitizer'sız. Her yapılandırma 5 kez, karışık sırayla, 0.6–0.7 s. Tablolar medyan.
- CPU, P/E payı, IPC, syscall ve context switch sayıları `proc_pid_rusage` ve `proc_pidinfo` ile sunucu sürecinden okundu. Yığın profilleri `sample` ile alındı.
- Üreteç ve sunucu aynı makinede. Makine pille çalışıyordu ve masaüstü uygulamaları açıktı. Mutlak sayılar setler arasında yaklaşık %15 oynuyor, bu yüzden yalnızca aynı tablo içindeki değerler karşılaştırılmalı.

| Senaryo | Yayıncı × topic × abone/topic | Batch |
|---|---|---|
| fan10 | 1 × 1 × 10 | 160 satır |
| fan1000 | 1 × 1 × 1000 | 160 satır |
| mid | 16 × 16 × 16 | 160 satır |
| small | 8 × 8 × 32 | 1 satır |
| many | 64 × 64 × 1 | 160 satır |
| many1 | 64 × 64 × 1 | 1 satır |
| inter | 8 × 64 × 1, her satırda topic değişiyor | 64 satır |

Mesaj boyu her senaryoda 100 bayt.

## 4. Ölçümler: mevcut mimari

### 4.1 Throughput (milyon teslim edilen mesaj/s)

| Senaryo | worker'sız | 1 | 2 | 4 | 8 |
|---|---|---|---|---|---|
| fan10 | **63.8** | 54.5 | 54.9 | 48.7 | 33.9 |
| fan1000 | **71.5** | 70.0 | 59.3 | 46.8 | 44.9 |
| mid | 55.9 | 50.8 | **61.2** | 54.4 | 43.6 |
| small | **8.10** | 7.73 | 5.91 | 5.20 | 3.09 |
| many | **19.2** | 12.3 | 16.2 | 17.4 | 16.4 |
| many1 | **0.728** | 0.723 | 0.515 | 0.525 | 0.431 |
| inter | **0.945** | 0.327 | 0.406 | 0.250 | 0.196 |

Yedi senaryonun altısında en hızlı seçenek worker'sız mod. `mid`'deki 2 worker farkı ölçüm aralığının içinde (47–70M).

Projenin kendi benchmark'ı da aynı eğilimi gösteriyor (10 abone): 61.7 / 55.3 / 63.1 / 52.2 / 33.9.

### 4.2 Ölçeklenme verimi: T(W) / (W × T(1))

| Senaryo | 2 | 4 | 8 |
|---|---|---|---|
| fan10 | %50 | %22 | %8 |
| fan1000 | %42 | %17 | %8 |
| mid | %60 | %27 | %11 |
| small | %38 | %17 | %5 |
| many | %66 | %35 | %17 |
| many1 | %36 | %18 | %7 |
| inter | %62 | %19 | %7 |

### 4.3 Sunucu CPU'su (çekirdek) ve mesaj başına maliyet

| Senaryo | CPU: worker'sız | 1 | 2 | 4 | 8 | ns/mesaj: worker'sız → 8 |
|---|---|---|---|---|---|---|
| fan10 | 0.97 | 1.24 | 2.01 | 3.10 | 3.33 | 15 → 98 |
| fan1000 | 0.98 | 0.99 | 1.66 | 2.65 | 3.41 | 14 → 76 |
| small | 0.78 | 1.06 | 1.82 | 3.42 | 4.50 | 97 → 1.456 |
| many | 0.99 | 1.53 | 2.19 | 3.14 | 3.42 | 51 → 209 |
| inter | 0.99 | 1.36 | 2.83 | 3.78 | 3.55 | 1.049 → 18.086 |

Eklenen CPU faydalı işe değil, iletişime gidiyor.

### 4.4 Gecikme (sabit hız, µs)

| | worker'sız | 1 | 2 | 4 | 8 |
|---|---|---|---|---|---|
| Tek abone, 20k msg/s, p50 | **22** | 34 | 35 | 35 | 36 |
| Tek abone, p99 | **66** | 96 | 100 | 102 | 97 |
| 100 abone, 2k yayın/s, p50 | 145 | **144** | 186 | 168 | 194 |
| 100 abone, p95 | 713 | 908 | 451 | **357** | 396 |
| 100 abone, p99 | 1258 | 1389 | 1089 | **958** | 963 |

Son iki satır worker'ların tek net faydası: fan-out'ta kuyruk gecikmesi düşüyor, çünkü aboneler tek bir uzun gönderim döngüsünü beklemiyor.

### 4.5 Worker başına yük (çekirdek)

| Yapılandırma | Master | Worker'lar |
|---|---|---|
| inter, 4 | **0.89** | 0.63 · 0.63 · 0.63 · 0.63 |
| many, 4 | **0.83** | 0.59 · 0.58 · 0.59 · 0.59 |
| many, 8 | **0.86** | sekizi de 0.34 |
| fan10, 4 | 0.70 | 0.72 · 0.62 · 0.63 · 0.48 |

Simetrik yükte dağılım dengeli, yani dengesizlik ana sebep değil. Ancak atama **bağlantı sayısına** göre yapılıyor, trafiğe göre değil. 1 aktif ve 1000 boş abonede tek worker çalışıyor, diğerleri bekliyor. Bu durumda proje benchmark'ı 18.1M'den yaklaşık 11.5M'ye düşüyor.

## 5. Darboğazların kanıtı

### 5.1 Loopback TCP: relay'den bağımsız tavan

Relay yok, yalnızca `send`/`recv` çiftleri, 16 KB blok:

| Çift | 1 | 2 | 3 | 4 | 8 |
|---|---|---|---|---|---|
| TCP loopback, GB/s | 3.6 | 5.7 | **5.9** | 5.4 | 4.5 |
| Unix socket, GB/s | 8.2 | **12.8** | 10.3 | 10.4 | 11.7 |

- `kernel_task` CPU'su boşta %9. TCP'de 4 çiftte **%102**, 8 çiftte **%103**. Unix socket'te %9. Çekirdek içinde tek thread'in dolduğunu gösteren tipik desen bu.
- 100 baytlık gönderimde 1 çift ~1.3M, 4 çift ~1.5M paket/s. Neredeyse hiç ölçeklenmiyor.
- Relay'in tek thread'le ulaştığı 60–70M msg/s, yani 6–7 GB/s, bu tavanla aynı mertebede.
- **Bağımsız süreç testi:** `small` yükünde hiçbir şey paylaşmayan 1/2/3/4 relay toplam 8.3 / 6.9 / 6.8 / 6.2M yapıyor ve dördü birlikte yalnızca 0.97 çekirdek kullanıyor. Süreçler çalışmıyor, çekirdeği bekliyor.

Seri aşamanın lo0 arayüzünün giriş thread'i olduğu XNU bilgisine dayalı bir **çıkarım**. Sembolik çekirdek profili root gerektirdiği için alınmadı.

### 5.2 Master: seri aşama ve büyüyen servis süresi

`inter`, 4 worker'da master'ın 772 örneğinin yalnızca 11'i `poll`'da (**%98.6 meşgul**). 388'i `send`, 362'si `recv`. Yönlendirme mantığı görünmeyecek kadar küçük, maliyetin tamamı taşıma.

| Worker | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| Master CPU'su / iletilen mesaj (µs) | 1.2 | 2.3 | 3.6 | 4.4 |
| Bunun koyduğu üst sınır (M msg/s) | 0.82 | 0.43 | 0.28 | 0.23 |
| Ölçülen | 0.33 | 0.41 | 0.25 | 0.20 |

2 worker'dan itibaren ölçüm master sınırına yapışıyor. 1 worker'da sınır master değil, 0.98 çekirdekle dolu olan worker.

Batch'li yükte bir blok ~160 satır taşıdığı için bu maliyet bölünüyor. `many`'nin `inter`'den çok daha iyi durmasının sebebi bu.

### 5.3 Amdahl yetmiyor

Karp–Flatt ile deneysel seri oran (Amdahl geçerliyse sabit kalmalı):

| | 2 | 4 | 8 |
|---|---|---|---|
| Mevcut, many | 0.51 | 0.61 | 0.71 |
| Mevcut, inter | 0.61 | 1.41 | 1.76 |
| Doğrudan + kısa kilit, many | 0.24 | 0.44 | 0.56 |

Oran worker'la **artıyor**, `inter`'de 1'i aşıyor. Sabit bir seri kısımdan ziyade worker sayısıyla büyüyen iletişim maliyeti var. Universal Scalability Law'ın negatif ölçeklenme bölgesi bu.

### 5.4 Global topic kilidi

`many`, 4 worker, `mutexwait`'te geçen örnekler:

| Sürüm | Pay |
|---|---|
| Mevcut (5 thread) | %9 |
| Master'sız prototip (4 worker) | **%40** |

Kilit altında, her yayında blok baştan sona taranıp satır sayılıyor (`topic_publish`). Sayımı kilit dışına alıp sıralama kilidini topic'e göre bölünce:

| many, M msg/s | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| Doğrudan mailbox | 17.1 | 21.3 | 21.8 | 20.7 |
| + kısa kritik bölge | 17.4 | 27.9 | **30.0** | 28.1 |

### 5.5 P/E çekirdekler ve scheduler

- 4 worker'da sunucu ~3, üreteç ~2, çekirdek ağ thread'i ~1 çekirdek istiyor. Dört P-core'a sığmıyor.
- `fan10`'da sunucunun P-core payı 0.97'den (worker'sız) 0.68'e (2) ve ~0.5'e (4–8) iniyor. IPC 2.57'den 1.29'a düşüyor.
- Sunucu `taskpolicy -c background` ile E-core'lara sıkıştırılınca `fan10` 59.7M'den 10.6M'ye iniyor. Bu mod frekansı da düşürdüğü için (1.2–1.9 GHz) farkı abartır. Yine de yön net: E-core'daki worker eş değer bir worker değil.
- Context switch `fan10`'da saniyede 5 binden 185 bine, `inter`'de 1 binden 220 bine çıkıyor. Bu bir sonuç: her socket geçişi karşı tarafı uyandırıyor.
- macOS'ta thread'i çekirdeğe sabitleme yok, yalnızca QoS ipucu var. "Çekirdek başına bir thread" tasarımı burada garanti edilemez.

### 5.6 Benchmark aracı

> Bu bölüm eski benchmark'ı anlatır. Yenisi publisher, subscriber ve topic sayılarıyla çalışıyor, sonuçları [README](../README.md)'de.

- **Tek publisher:** tek bağlantı tek worker'da okunur ve ayrıştırılır. Bu aşama worker eklenerek paralelleşmez.
- **Kaynak yarışı:** 3 okuyucu ve 1 yayıncı thread, sunucuyla aynı P-core'ları kullanıyor. Worker'sız modda okuyucu 1'den 3'e çıkınca sonuç 41M'den 55M'ye çıkıyor. Yani üreteç de sonucu belirliyor.
- **False sharing riski:** `received[]` bitişik ve üç thread yazıyor. 128 bayta hizalı kendi üretecim aynı sonucu verdi (63.8M ve 61.7M), etkisi ölçülebilir değil.
- **Benim hatam:** ilk üretecim satırları tek tek ürettiği için `many`'yi ~6.5M/yayıncı thread'inde sınırlıyordu ve bütün mimarileri eşit gösteriyordu. Düzeltip yeniden ölçtüm, tablolar düzeltilmiş hali. Aynı makinedeki üretece güvenmemek için iyi bir örnek.

## 6. Ölçülen ve teorik sorunlar

| Konu | Durum | Değerlendirme |
|---|---|---|
| Loopback tavanı | **Ölçüldü** | Fan-out'ta birincil |
| Master serileştirmesi | **Ölçüldü** | Batch'siz trafikte birincil |
| Syscall 3 → 13 | **Ölçüldü** | Gecikme ve CPU maliyetinin kaynağı |
| Global kilit | **Ölçüldü** | Bugün ikincil, master kalkınca birincil |
| P/E ve çekirdek yetersizliği | **Ölçüldü** | 2 worker'dan sonra her yerde |
| Batch küçülmesi | **Ölçüldü** | `small`'da 1 → 8 worker'da mesaj başına syscall 0.17 → 0.45 |
| Yük dengesizliği | Ölçüldü | Yalnızca çarpık trafikte |
| False sharing | Teorik | `Worker`'lar ayrı ayrı ayrılıyor, `WorkerInfo`'ya yalnızca master yazıyor. Belirti yok |
| Cache coherence | Dolaylı | Kilit ve sayaç satırları gerçekten paylaşılıyor. IPC düşüşü uyumlu, ama E-core etkisinden ayrıştırılmadı |
| Memory ordering | Sorun yok | TSan 4 worker yük altında temiz |
| Allocator | Sorun yok | Prototipte `malloc` örneklerin %1'inden az |
| Derleyici | Küçük etki | Zamanın çoğu çekirdekte (`fan10` %76, `inter` 8 worker %92). İstisna: worker'sız `many`'de %63 kullanıcı kodu |
| Statik analiz | Sorun yok | cppcheck temiz. Clang analyzer'ın 2 uyarısından `index_of` olanı yanlış pozitif (kapasite 0 iken erişilmiyor). `copy_history_locked` uyarısı da öyle görünüyor: iki geçiş aynı kilit altında aynı satırları sayıyor |

Açıklanamayan bir gözlem: `fan1000`'de kullanıcı zamanı 1 worker'da 0.05'ten 8 worker'da 0.70 çekirdeğe çıkıyor. Sebebini araştırmadım.

## 7. Mimari alternatifler

`W` worker, `k` ilgili worker sayısı.

| Mimari | Yayın başına iletişim | Artı | Eksi | Bu makinede |
|---|---|---|---|---|
| **A. Mevcut** | `1 + k` socket geçişi, hepsi tek thread'den | Toplam sıra bedava, basit hata yönetimi | Seri nokta, 13 syscall | Ölçüldü |
| **B. A + tamponlu kanal okuma** | Aynı geçiş, daha az syscall | Küçük ve güvenli değişiklik | Seri nokta kalıyor | Ölçülmedi |
| **C. Master control plane + worker mailbox** | `k` işaretçi ekleme, yalnızca boş kutuda uyandırma | Tek kopya, düşük yükte 3 syscall | Refcount, backpressure ve çökme mantığı yeniden yazılır | **Ölçüldü** |
| **D. C + topic bazlı sıra kilidi** | Aynı | Kilit bekleme azalıyor | Topic'ler arası ortak sıra kaybolur | **Ölçüldü** |
| **E. Topic sharding (sahip worker)** | Sahip değilse 1, sonra `k` | Topic durumu ve history kilitsiz | Sıcak topic bölünemez, `ev/#` her shard'a kaydolmalı | Ölçülmedi |
| **F. W×W SPSC kuyruk ağı** | `k` kilitsiz ekleme | Kilit yok | `W²` kuyruk, üreticiler arası topic sırası için ek mekanizma | Ölçülmedi |
| **G. Tam shared-nothing (ayrı süreçler)** | 0 | En yüksek tavan | İstemci doğru sürece bağlanmalı, shard'lar arası abonelik yok | **Ölçüldü** |
| **H. Tek thread** | 0 | En basit, burada çoğu yükte en hızlı | Tek çekirdek tavanı, uzun fan-out kuyruğu | Ölçüldü |

### Aynı koşullarda karşılaştırma (M msg/s)

| | A: mevcut 2 / 4 / 8 | C: doğrudan 2 / 4 / 8 | G: 2 / 4 süreç | H: tek thread |
|---|---|---|---|---|
| inter | 0.41 / 0.25 / 0.20 | **1.88 / 1.29 / 0.91** | 1.93 / 2.58 | 0.95 |
| many | 16.2 / 17.4 / 16.4 | 21.3 / 21.8 / 20.8 | 27.6 / 31.6 | 19.2 |
| fan10 | 49.6 / 40.9 / 30.4 | 61.5 / 49.0 / 42.0 | 64.3 / 60.7 | 55.3 |
| small | 5.5 / 5.2 / 2.7 | 5.5 / 4.6 / 4.7 | 6.9 / 6.2 | 7.9 |
| p50, 20k msg/s (µs) | 34 / 35 / 35 | **22 / 22 / 22** | – | 22 |

- **C, `inter` ve `many`'yi düzeltiyor, `small`'u düzeltmiyor.** `small`'da sınır mimaride değil. `fan10`'da hop maliyetini geri kazandırıyor ama tek thread'i belirgin biçimde geçmiyor.
- **Loopback kaldırılınca bile fan-out az ölçekleniyor.** Unix socket ile `fan10`: tek thread 78.7M, C ile 4 worker 80.3M. Yayıncının worker'ı 0.99 çekirdekle dolu. Tek publisher'ın seri aşaması görünür hale geliyor.
- **8 worker hiçbir yerde kazanmıyor.** 4 P-core'lu bir makine için beklenen sonuç.

### Sharding'in önündeki engel: sıra numarası

`last_sequence` bütün topic'ler için ortak ve üç iş yapıyor:

1. Abone olurken history ile canlı akışı boşluksuz birleştiriyor (`joined_at`).
2. Çakışan aboneliklerde aynı mesajın iki kez gitmesini önlüyor (`received`).
3. Wildcard history'yi yayın sırasına diziyor.

Shard başına sayaç kullanılırsa bunların `(shard, sıra)` çiftiyle yeniden kurulması gerekir ve topic'ler arası ortak sıra garantisi kalkar. MQTT benzeri bir broker için topic içi sıra genelde yeterlidir, ama bu bilinçli bir ürün kararı olmalı.

## 8. Öneri

**Hedef mimari: C, ardından D.** E'ye ancak çok çekirdekli bir sunucuda kilit yeniden darboğaz olursa geçin. F'nin `W²` karmaşıklığını haklı çıkaracak bir ölçüm yok.

1. **Önce benchmark'ı düzeltin.** Çok publisher'lı, topic'i sık değişen ve sabit hızlı gecikme senaryoları ekleyin. Üreteci mümkünse ayrı makinede çalıştırın. Bağımsız süreç testini üst sınır olarak tutun. Bu olmadan hiçbir iyileştirme görünmez.
2. **Bugünkü kodla M2'de worker'sız modu kullanın.** Kuyruk gecikmesi veya 1023 bağlantı sınırı önemliyse 2–4 worker. 8 kullanmayın.
3. **Master'ı control plane'e indirin.** Accept, atama, yeniden başlatma ve kapasite onda kalsın. Yayınlar refcount'lu blok olarak ilgili worker'ların kutusuna gitsin, uyandırma yalnızca kutu boşken yapılsın.
4. **Kritik bölgeyi küçültün.** Satır sayımını kilit dışına alın, sırayı topic bazında koruyun.
5. **Atamayı trafiğe duyarlı yapın.** Bağlantı sayısı yerine son dönemdeki bayt veya CPU kullanılabilir.

Allocator, hizalama, PGO ve SIMD bu listede yok, çünkü ölçümler onları işaret etmiyor.

## 9. Prototipin ve ölçümlerin sınırları

- Prototip üretim kodu değil. Projenin test setinde 118 testin 110'u geçti. Beş hata worker çökmesi testlerinde: test kancası, prototipin artık kullanmadığı kanal yolunda duruyor. `test_busy_topic_does_not_delay_others`, `test_line_limit` ve `shutdown` hatalarını incelemedim. İlki backpressure tasarımının gerçekten çözülmesi gerektiğini düşündürüyor.
- `+ kısa kritik bölge` varyantı yalnızca `many` ile ölçüldü, test setinden geçirilmedi.
- Orijinal kod tam koşuda 115/118 aldı. Üç worker çökmesi testi zaman aşımına uğradı, tek başına iki kez çalıştırıldığında 6/6 geçti. Yük altında kararsız görünüyorlar.
- Süreler kısa. Dakikalar süren yükte termal davranış ölçülmedi.
- Sonuçlar macOS loopback'e özgü. Linux'ta ve gerçek ağda 1 numaralı darboğaz büyük olasılıkla değişir, 2 ve 3 kodun yapısından geldiği için kalır. Bunu ölçmedim.

## 10. Uygulama sonrası ölçümler

Aynı üreteç, eski ve yeni kod karışık sırayla, 4 tekrarın medyanı. Throughput M msg/s.

| Senaryo | Worker | Eski | Yeni |
|---|---|---|---|
| inter | 2 | 0.42 | **1.99** |
| inter | 4 | 0.27 | **1.33** |
| inter | 8 | 0.20 | **0.85** |
| many | 2 | 15.6 | **20.5** |
| many | 4 | 16.5 | **19.6** |
| many | 8 | 16.1 | **17.6** |
| fan10 | 4 | 54.0 | 61.5 |
| fan1000 | 4 | 43.1 | 44.1 |
| small | 4 | 5.2 | 4.8 |

20.000 msg/s'de, 4 worker: p50 35 → **22 µs**, mesaj başına syscall 13 → **3**, sunucu CPU'su 0.39 → **0.15** çekirdek.

- `fan1000` ve `small` değişmedi (farklar ölçüm aralığı içinde). Sınırları loopback, master değil.
- Bütün worker'ların blokları aynı sırada görmesi korunuyor: sıra numarası ve kutulara ekleme tek kilit altında. 5.4'teki kilit maliyeti 11. bölümde ele alındı.
- `MAILBOX_MAX` 32 KB. 64 KB, `many`'de %5–10 daha hızlı, ama her topic'in önündeki kuyruğu uzatıyor.
- 9. bölümde incelenmemiş üç hatanın nedenleri: `shutdown`, her yayının master'ı uyandırmasına dayanıyordu. `test_busy_topic_does_not_delay_others`, Python okuyucunun hızına bağlıydı; eski kodun release derlemesi de 6/6 kalıyor. `test_line_limit` (`no_memory`) eski kodda da ~%25 kalıyor: hata cevabı gönderilemezse bağlantı cevap beklemeden kapanıyordu. Sonradan düzeltildi (300/300).
- Linux tarafı (`eventfd`) yalnızca derlendi, çalıştırılmadı.

## 11. Kilidin kısaltılması

8. bölümdeki 4. adımın ilk yarısı uygulandı: satırları `handle_input` sayıyor, `topic_publish` kilit altında blok taramıyor. Kilit hâlâ tek ve ortak sıra korunuyor.

Kopyada karşılaştırılan seçenekler, `many`, M msg/s, 4 tekrarın medyanı:

| Worker | Önce | Tek kısa kilit | 64 parçalı kilit |
|---|---|---|---|
| 2 | 21.0 | **32.7** | 26.8 |
| 4 | 19.5 | **32.7** | 30.3 |
| 8 | 17.8 | 28.1 | 28.2 |

4 worker'da `mutexwait` payı %36'dan %6'ya indi. Kilidi bölmek ek kazanç getirmediği için yapılmadı.

Uygulanan kodun son ölçümü (4 worker, 10 tekrar, makine daha meşgulken): `many` 15.7 → **22.6**, `inter` 1.20 → 1.26 (fark ölçüm aralığı içinde), p50 26 → 26 µs. `--history` açıkken satırlar hâlâ kilit altında kaydediliyor, o yol hızlanmadı.

### Bu sırada bulunan donma

Bir worker çökünce bütün sunucu kilitlenebiliyordu. Master ve worker kanalı aynı anda `shutdown` ile kapattığında macOS, blocking `recv` bekleyen worker'ı bazen uyandırmıyor, master da `pthread_join`'de kalıyordu. Relay'siz bir programla da üretildi (90.000 denemede 10). `e462f95`'te de vardı.

Master artık son mesaj olarak `WORKER_STOP` gönderiyor. Yük altında çökme testlerinde donma 8/108'den 0/480'e indi. 9. bölümdeki "kararsız" çökme testlerinin nedeni büyük olasılıkla buydu.
