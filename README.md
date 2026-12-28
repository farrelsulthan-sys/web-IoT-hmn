# web-IoT-hmn — Dashboard Monitoring MQTT

Website dashboard statis untuk memantau data sensor dari broker MQTT (mode **read-only / monitoring saja**). Saat ini berjalan dalam **mode tampilan simulasi lokal** tanpa perlu backend atau build step, sehingga siap langsung di-deploy ke **Vercel**.

## Fitur Utama

- **Ringkasan Monitoring** — Kartu KPI (suhu rata-rata, kelembapan, daya listrik, status perangkat) lengkap dengan sparkline, grafik tren interaktif (Suhu & RH, Daya, CO₂) dengan tooltip hover, grafik trafik pesan MQTT, kondisi node per lokasi, dan cuplikan pesan terbaru.
- **Daftar Perangkat IoT** — Tabel perangkat dengan pencarian, filter status (`Online`, `Peringatan`, `Offline`), kekuatan sinyal (RSSI), baterai, topik MQTT, dan waktu terakhir aktif.
- **Log Pesan MQTT** — Stream pesan masuk dengan filter topik dan QoS, tombol jeda/lanjutkan stream, bersihkan log, serta **Inspector Payload** JSON dengan tombol salin.
- **Broker & Topik (Preview UI)** — Pratinjau konfigurasi broker WebSocket (`wss://`) dan daftar topik subscribe read-only.
- **Tema Gelap / Terang & Responsif** — Tersimpan di `localStorage` dan nyaman diakses di desktop maupun mobile.

## Struktur File

- `index.html` — Struktur halaman dashboard
- `styles.css` — Desain responsif dengan dukungan light/dark mode
- `app.js` — Logika tampilan, grafik Canvas HiDPI, dan simulator data MQTT lokal
- `vercel.json` — Konfigurasi statis ringan untuk deployment Vercel

## Cara Menjalankan di Lokal

Karena tidak menggunakan bundler / Node.js, kamu bisa langsung membuka `index.html` di browser, atau jalankan server statis sederhana dengan Python:

```bash
python -m http.server 8000
```

Lalu buka `http://localhost:8000`.

## Cara Deploy ke Vercel

1. Push isi folder ini ke branch `main` repository GitHub `web-IoT-hmn`.
2. Buka [vercel.com](https://vercel.com), pilih **Add New → Project**, lalu import repository `web-IoT-hmn`.
3. Pada pengaturan project:
   - **Framework Preset:** `Other`
   - **Build Command:** *(kosongkan)*
   - **Output Directory:** `.` (default)
4. Klik **Deploy**.

## Integrasi Broker MQTT Asli (Tahap Selanjutnya)

Saat siap menghubungkan ke broker asli (misalnya HiveMQ, EMQX, atau Mosquitto), browser membutuhkan endpoint **MQTT over WebSocket (`wss://`)**. Bagian simulator di `app.js` dapat diganti dengan library `mqtt.js` untuk meneruskan payload asli ke UI yang sudah tersedia.
