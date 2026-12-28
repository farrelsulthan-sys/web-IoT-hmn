# SiagaBanjir — Dashboard Monitoring EMQX (`web-IoT-hmn`)

Dashboard monitoring **satu halaman (read-only)** untuk sistem peringatan dini banjir **SiagaBanjir** via broker **EMQX** (MQTT over WebSocket TLS). Mode simulasi/dummy sudah dinonaktifkan — website langsung terhubung dan subscribe ke topik EMQX saat dibuka.

## Fitur Utama

- **Ringkasan Utama** — 4 kartu KPI (`Tinggi Air`, `Status Alarm`, `Ramalan AI`, `Laju & Hujan`), grafik tren interaktif (garis ambang 4 / 8 / 12 cm), serta indikator tangki air visual.
- **Node Sensor & Log Pesan MQTT dalam Satu Halaman** — Daftar node terdeteksi otomatis (klik untuk memantau detail) dan log pesan MQTT ringkas dengan filter channel (`data`, `status`, `online`), penanda QoS/Retain, serta inspector payload inline.
- **Status Offline → Data Lama** — Jika topik `online` berisi `offline` (Last Will), node otomatis ditandai **Offline — Data Lama**.
- **Pengaturan Broker & Topik (Ikon Gear kanan atas)** — Tersedia di sebelah tombol **Jeda** dan **Mode Tampilan** untuk mengatur URL EMQX (`wss://...:8084/mqtt`), filter `NODE_ID`, `Client ID` unik per tab, dan akun dasbor (username/password tidak disimpan di repo atau `localStorage`).

## Topik Subscribe Aktif (sesuai `EMQX.md`)

| Topik | QoS | Retain |
|---|---|---|
| `siagabanjir/<NODE_ID>/data` | `0` | Tidak |
| `siagabanjir/<NODE_ID>/status` | `1` | Ya |
| `siagabanjir/<NODE_ID>/online` | `1` | Ya |

Topik `siagabanjir/<NODE_ID>/cmd` **tidak di-subscribe dan tidak di-publish** (dashboard murni read-only).

## Menjalankan Lokal & Deploy ke Vercel

**Lokal:** buka `index.html` di browser atau jalankan:

```powershell
python -m http.server 8000
```

**Vercel:** push folder `web-IoT-hmn` ke branch `main` GitHub, lalu import ke Vercel dengan **Framework Preset:** `Other`, **Build Command:** *(kosong)*, **Output Directory:** `.`.

> **Catatan:** Secara default dashboard mencoba terhubung ke `wss://broker.emqx.io:8084/mqtt`. Untuk memakai **EMQX Cloud Serverless**, klik ikon **Pengaturan (⚙)** di kanan atas, masukkan URL `wss://ALAMAT:8084/mqtt` beserta akun khusus dasbor (hak **Subscribe saja**), lalu klik **Hubungkan & Subscribe**.
