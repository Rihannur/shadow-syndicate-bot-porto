# Porto bot Example

Bot Discord asisten AI multimodal yang dibangun menggunakan `discord.py`, native Google GenAI SDK (`google-genai`), dan penyimpanan persisten SQLite (WAL mode). Dirancang agar stabil untuk penggunaan harian di DM maupun channel server dengan dukungan streaming real-time, pemrosesan banyak format file, dan rotasi multi API key otomatis.

## Preview

![Demo Chat dan Streaming](screenshots/demo-chat.png)
![Demo Model Picker dan Status](screenshots/demo-status.png)

## Fitur Utama

### 1. Streaming Real-Time & Kontrol Interaktif
- Jawaban muncul bertahap langsung di Discord lengkap dengan pemecahan pesan otomatis jika melewati batas karakter Discord.
- Tombol **Stop** saat AI sedang mengetik untuk membatalkan generasi di tengah jalan.
- Tombol **Regenerate** dan **Hapus** di akhir jawaban yang otomatis menyinkronkan ulang riwayat di memori dan database.

### 2. Input Multimodal
Bot dapat memproses teks sekaligus lampiran atau tautan dalam satu perintah:
- **Gambar:** `png`, `jpg`, `jpeg`, `webp`, `gif`, `heic`, `heif`
- **Pesan Suara & Audio:** `ogg`, `mp3`, `wav`, `aac`, `flac`, `aiff`
- **Dokumen PDF:** ekstraksi teks otomatis per halaman menggunakan `pypdf`
- **File Kode & Teks:** `.py`, `.js`, `.ts`, `.json`, `.csv`, `.md`, `.html`, `.css`, `.sql`, `.svg`, dan file teks lainnya (batas lampiran 8 MB)
- **Tautan Web & YouTube:** membaca isi tautan web (`url_context`) dan mengambil transkrip publik video YouTube secara otomatis

### 3. Rotasi Multi API Key & Pemulihan Error
- Mendukung banyak API key sekaligus (`LLM_API_KEYS`) dengan rotasi otomatis ketika terjadi limit (`429`) atau error kredensial.
- Sistem cooldown terpisah untuk setiap kombinasi `(key, model)` agar bot tidak membuang request ke key atau model yang sedang bermasalah.
- **Model Picker (`ModelPickerView`):** jika model pilihan tidak tersedia di semua key, bot menampilkan dropdown agar pengguna dapat memilih model lain secara manual atau menjadikannya default.

### 4. Memori Hybrid & Database (SQLite WAL)
- Memisahkan konteks percakapan **DM (privat)** dan **Channel Server (grup)**.
- **Passive Channel Buffer:** mencatat obrolan terbaru di channel ke RAM lokal tanpa memakai token API hingga bot dipanggil.
- Semua preferensi pengguna, daftar channel auto-chat, riwayat obrolan, dan pengingat disimpan di **SQLite (`WAL` mode)** sehingga data tetap aman dan tidak hilang saat bot restart, dijalankan di thread terpisah agar event loop Discord tidak terblokir.

### 5. Pengingat & Utilitas Tambahan
- `/ingatkan`: timer pengingat (1 detik sampai 24 jam) yang disimpan di database sehingga tetap berjalan meski bot sempat restart.
- Health check HTTP server bawaan (`aiohttp`) di endpoint `/` dan `/health` untuk kebutuhan deployment di Railway atau platform container lainnya.

## Daftar Slash Command

| Command | Fungsi |
| :--- | :--- |
| `/tanya` | Kirim pertanyaan atau lampiran (gambar, audio, PDF, kode) ke AI |
| `/model` | Ganti model Gemini pilihan (`3.6 Flash`, `3.5 Flash-Lite`, `3.8 Flash`, `4 Hydrogen`) |
| `/thinking` | Atur kedalaman berpikir model (`minimal`, `low`, `auto`, `medium`, `high`, `xhigh`) |
| `/search` | Nyalakan atau matikan Google Search Grounding |
| `/autochat` | Toggle balas otomatis tanpa mention di channel (khusus izin Manage Channels) |
| `/persona` | Atur gaya bicara atau instruksi khusus AI per pengguna |
| `/reset` | Bersihkan riwayat obrolan di DM atau channel saat ini |
| `/ingatkan` | Pasang pengingat dengan format durasi (`30d`, `15m`, `2j`) |
| `/status` | Cek key aktif, model, buffer channel, cooldown aktif, dan ping server |

## Tech Stack

- **Bahasa:** Python 3.11+
- **Bot Framework:** `discord.py`
- **AI SDK:** `google-genai` (`v1beta`)
- **Database:** `sqlite3` (WAL mode)
- **Web Health Server:** `aiohttp`
- **Ekstraksi Dokumen & Media:** `pypdf`, `youtube-transcript-api`

## Menjalankan Secara Lokal

1. Clone repository ini lalu masuk ke foldernya:
```bash
git clone https://github.com/Rihannur/shadow-syndicate-bot-porto
cd shadow-syndicate-bot-porto
```

2. Install dependensi:
```bash
pip install -r requirements.txt
```

3. Buat file `.env` di folder utama dan isi seperti berikut:
```env
DISCORD_TOKEN=token_bot_discord_anda
LLM_API_KEYS=key_pertama,key_kedua
LLM_MODEL=gemini-3.6-flash
DEFAULT_THINKING=low
DB_PATH=data/bot.db
PORT=10000
```

4. Jalankan bot:
```bash
python bot.py
```

## Author

**Roy** / Shadow Syndicate Teams (2022)
