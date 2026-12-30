# SiagaBanjir v0.5 — Dashboard Monitoring MQTT (`web-IoT-hmn`)

Dashboard monitoring **satu layar (read-only)** berbasis tampilan `dashboard_usb.html` yang telah diadaptasi ke **MQTT over WebSocket (`MQTT.js v5`)** dengan backend **Vercel Serverless API** untuk broker **EMQX Cloud Serverless** sesuai source code terbaru (`SiagaBanjir_source_IoT.zip`).

## Arsitektur

- **Frontend ([`index.html`](index.html))** — Satu file mandiri (HTML + CSS + JS + SVG):
  - Grafik SVG 30 detik terakhir + kurva **Ramalan AI 1 jam ke depan** dengan pita warna status (`AMAN`, `WASPADA`, `SIAGA`, `AWAS`) dan tooltip hover.
  - Visual **Posisi pelat** terhadap sensor (`0–20 cm`), kartu **Status sekarang** & **Ramalan AI** dengan ikon bentuk+warna, kartu **Sensor hujan**, **Pintu air (servo)**, **Baterai / Sinyal WiFi (`rssi`)**, serta **Riwayat perubahan status**.
  - Popover **Log MQTT** dan **⚙ Broker & Topik** (otomatis memuat `/api/mqtt-config`, tetap mendukung override manual), tombol **Jeda**, dan **Mode tampilan** (terang/gelap).
- **Backend Vercel Serverless (`api/`)**:
  - [`api/mqtt-config.js`](api/mqtt-config.js) (`GET /api/mqtt-config`) — Menyuplai `EMQX_WSS_URL`, akun dasbor read-only, `EMQX_NODE_ID`, dan `EMQX_KEEP_ALIVE` dari Environment Variables Vercel (`Cache-Control: no-store, private`).
  - [`api/health.js`](api/health.js) (`GET /api/health`) — Cek status konfigurasi backend tanpa mengekspos kredensial.

## Topik Subscribe Aktif (`firmware/main/main.c` & `BACA_DULU_IOT.md`)

| Topik | QoS | Retain | Isi |
|---|---|---|---|
| `siagabanjir/<NODE_ID>/data` | `0` | Tidak | JSON tiap 1 detik (`h`, `h_pct`, `jarak`, `laju`, `hujan`, `status`, `status_ai`, `ramal`, `status_ambang`, `eta`, `servo`, `rssi`) |
| `siagabanjir/<NODE_ID>/status` | `1` | Ya | `AMAN`, `WASPADA`, `SIAGA`, `AWAS` |
| `siagabanjir/<NODE_ID>/online` | `1` | Ya | `online` / `offline` (Last Will — otomatis ditandai **Data Lama** saat offline) |

Topik `siagabanjir/<NODE_ID>/cmd` **tidak di-subscribe dan tidak di-publish** (dashboard khusus monitoring).

## Konfigurasi Vercel Environment Variables

Isi variabel berikut di **Vercel → Project Settings → Environment Variables** (lihat juga [`.env.example`](.env.example)), lalu **Redeploy**:

- `EMQX_WSS_URL` = `wss://<alamat-emqx-kamu>:8084/mqtt`
- `EMQX_USERNAME` = username akun dasbor read-only
- `EMQX_PASSWORD` = password akun dasbor read-only
- `EMQX_NODE_ID` = `+` (semua node) atau nama spesifik (mis. `node1`)
- `EMQX_KEEP_ALIVE` = `30`
- `EMQX_ALLOWED_ORIGINS` *(opsional)*

> Cek kesiapan setelah deploy di `https://<domain-kamu>.vercel.app/api/health`.
