# SiagaBanjir — Dashboard Monitoring EMQX (`web-IoT-hmn`)

Dashboard monitoring **satu halaman (read-only)** untuk sistem peringatan dini banjir **SiagaBanjir** yang tersambung langsung ke **EMQX Cloud Serverless** melalui arsitektur **Vercel Serverless API + EMQX WebSocket TLS (`wss://`)**.

## Arsitektur

- **Backend (Vercel Serverless Functions)**:
  - `api/mqtt-config.js` (`GET /api/mqtt-config`) — Membaca konfigurasi EMQX Cloud dari **Environment Variables Vercel** (tanpa hardcode alamat/password di GitHub) dengan header `Cache-Control: no-store, private`.
  - `api/health.js` (`GET /api/health`) — Cek status backend & validasi `EMQX_WSS_URL` tanpa mengekspos kredensial.
- **Frontend (`index.html`, `styles.css`, `app.js`)**:
  - Otomatis memuat `/api/mqtt-config` saat halaman dibuka, langsung terhubung ke `wss://...:8084/mqtt` dengan **Client ID unik per tab**, dan subscribe read-only ke topik SiagaBanjir.
  - Menampilkan 4 KPI utama, grafik tren interaktif (garis ambang 4 / 8 / 12 cm), indikator tangki air, daftar node sensor (dengan penanda **Offline — Data Lama**), dan log pesan MQTT ringkas + inspector payload inline.
  - Ikon **Pengaturan (⚙)** di kanan atas untuk override manual atau memuat ulang Env Vercel.

## Topik Subscribe Aktif (sesuai `EMQX.md`)

| Topik | QoS | Retain |
|---|---|---|
| `siagabanjir/<NODE_ID>/data` | `0` | Tidak |
| `siagabanjir/<NODE_ID>/status` | `1` | Ya |
| `siagabanjir/<NODE_ID>/online` | `1` | Ya |

Topik `siagabanjir/<NODE_ID>/cmd` **tidak di-subscribe dan tidak di-publish** (dashboard murni monitoring read-only).

## Konfigurasi EMQX Cloud Serverless & Vercel

### 1. Atur Hak Akses Read-Only di EMQX Cloud
1. Buka **Access Control → Authentication**, buat akun khusus dasbor (terpisah dari akun ESP32).
2. Buka **Access Control → Authorization**, beri akun dasbor izin **Allow → Subscribe** hanya untuk:
   - `siagabanjir/+/data`
   - `siagabanjir/+/status`
   - `siagabanjir/+/online`
3. **Tolak / jangan beri izin Publish** (terutama ke `siagabanjir/+/cmd`).

### 2. Isi Environment Variables di Vercel
Buka **Vercel Dashboard → Project → Settings → Environment Variables**, lalu tambahkan variabel berikut (lihat juga [`.env.example`](.env.example)):

| Variabel | Wajib | Contoh Nilai |
|---|---|---|
| `EMQX_WSS_URL` | Ya | `wss://xxxx.ala.asia-southeast1.emqxsl.com:8884/mqtt` |
| `EMQX_USERNAME` | Opsional* | `user_dasbor_readonly` |
| `EMQX_PASSWORD` | Opsional* | `password_dasbor_readonly` |
| `EMQX_NODE_ID` | Opsional | `+` (semua node) atau `node1` |
| `EMQX_KEEP_ALIVE` | Opsional | `30` |
| `EMQX_ALLOWED_ORIGINS` | Opsional | `https://namaproject.vercel.app` |

*\*Wajib untuk EMQX Cloud Serverless; kosongkan hanya jika memakai broker publik.*

> **Keamanan:** File `.env` / `.env.local` sudah diblokir di `.gitignore` agar kredensial tidak pernah ter-commit ke GitHub.

### 3. Deploy & Verifikasi di Vercel
1. Push folder `web-IoT-hmn` ke branch `main` GitHub.
2. Import di Vercel dengan **Framework Preset:** `Other`, **Build Command:** *(kosong)*, **Output Directory:** `.`.
3. Setelah deploy selesai, buka `https://<domain-kamu>.vercel.app/api/health` untuk memastikan `"envConfigured": true` dan `"hasCredentials": true`.
4. Buka halaman utama — dashboard otomatis terhubung ke EMQX dan menampilkan data real-time saat ESP32 mengirim.

## Menjalankan di Lokal

- **Dengan Vercel CLI** (jika Node.js terpasang): salin `.env.example` menjadi `.env.local`, isi variabelnya, lalu jalankan `vercel dev`.
- **Statis tanpa Node.js** (Python): jalankan `python -m http.server 8000` lalu klik ikon **⚙** di kanan atas untuk memasukkan URL & akun EMQX secara manual (tersimpan hanya di memori tab).
