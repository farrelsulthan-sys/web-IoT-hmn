# SiagaBanjir — Dashboard Monitoring EMQX (`web-IoT-hmn`)

Website dashboard statis (**read-only / monitoring saja**) untuk memantau sistem peringatan dini banjir **SiagaBanjir** melalui broker **EMQX** (WebSocket TLS). Tanpa build step sehingga siap langsung di-deploy ke **Vercel**.

## Fitur Utama

- **Ringkasan SiagaBanjir**:
  - Kartu KPI sesuai payload asli firmware (`h`, `h_pct`, `status`, `status_ambang`, `status_ai`, `ramal`, `eta`, `laju`, `hujan`, `servo`).
  - **Indikator Ketinggian Air (Tangki Visual)** dengan garis batas **WASPADA (4 cm)**, **SIAGA (8 cm)**, **AWAS (12 cm)**, dan garis putus-putus ramalan AI.
  - Grafik tren interaktif (`Tinggi Air & AI`, `Laju`, `Hujan`) lengkap dengan tooltip hover.
  - Penanganan **Data Lama**: jika topik `siagabanjir/<NODE_ID>/online` berisi `offline` (Last Will), node otomatis ditandai **Offline — Data Lama**.
- **Daftar Node Sensor**: Auto-deteksi semua node dari topik `siagabanjir/<NODE_ID>/{data,status,online}`, filter berdasarkan status (`AMAN`, `WASPADA`, `SIAGA`, `AWAS`, `Offline`), dan klik baris untuk melihat detail.
- **Log Pesan MQTT**: Stream pesan masuk dengan filter topik, jenis channel (`data`, `status`, `online`), QoS, penanda **Retain**, serta **Inspector Payload JSON/teks**.
- **Koneksi EMQX Live (MQTT.js v5)**: Dapat langsung terhubung dari browser ke **EMQX Cloud Serverless** atau **EMQX Publik** (`wss://...:8084/mqtt`), dengan **Mode Simulasi Lokal** sebagai default awal.
- **Light / Dark Mode** responsif (tersimpan di `localStorage`).

## Aturan Topik Subscribe (sesuai `EMQX.md`)

| Topik | QoS | Retain | Keterangan |
|---|---|---|---|
| `siagabanjir/<NODE_ID>/data` | `0` | Tidak | JSON telemetri tiap 1 detik |
| `siagabanjir/<NODE_ID>/status` | `1` | Ya | Status alarm: `AMAN`, `WASPADA`, `SIAGA`, `AWAS` |
| `siagabanjir/<NODE_ID>/online` | `1` | Ya | Liveness: `online` / `offline` (Last Will) |
| `siagabanjir/<NODE_ID>/cmd` | — | — | **Tidak digunakan** pada dashboard read-only ini demi keamanan |

Isi `<NODE_ID>` dengan `+` untuk memantau semua node sekaligus, atau isi nama node spesifik (mis. `node1`).

## Cara Menghubungkan ke Broker EMQX

1. Buka menu **Broker EMQX & Topik** di sidebar dashboard.
2. Pilih preset:
   - **EMQX Cloud Serverless**: ganti `ALAMAT_DEPLOYMENT` dengan alamat deployment di halaman *Overview* EMQX Cloud (`wss://ALAMAT:8084/mqtt`), lalu isi akun khusus dasbor.
   - **EMQX Publik (Uji Coba)**: `wss://broker.emqx.io:8084/mqtt` (username & password kosong).
3. Pastikan **Client ID** unik per tab browser (otomatis di-generate acak).
4. Klik **Hubungkan ke EMQX**.

> **Catatan keamanan:** Jangan pernah menaruh password atau token di kode repo publik. Pada EMQX Cloud (**Access Control → Authorization**), berikan akun dasbor hak **Subscribe (read-only)** saja dan jangan beri izin publish ke `siagabanjir/+/cmd`.

## Batas Status Tinggi Air (Maket)

- `AMAN`: `< 4.0 cm`
- `WASPADA`: `4.0 – 7.9 cm`
- `SIAGA`: `8.0 – 11.9 cm`
- `AWAS`: `>= 12.0 cm` (`H_BAHAYA = 12.00 cm`, `H_PASANG = 20.18 cm`)

## Menjalankan di Lokal & Deploy ke Vercel

**Lokal** (tanpa Node.js): buka `index.html` di browser, atau jalankan:

```powershell
python -m http.server 8000
```

**Vercel**: push isi folder `web-IoT-hmn` ke branch `main` GitHub, lalu import di Vercel dengan **Framework Preset:** `Other`, **Build Command:** *(kosong)*, **Output Directory:** `.`.
