# Laporan Implementasi UTS

## Identitas

- Nama: ................................
- NIM: ................................
- Mata Kuliah: ................................
- Judul: Event Aggregator Service (FastAPI + asyncio)

## Bab 1. Pendahuluan

Sistem event-driven sering menerima delivery berulang (at-least-once delivery). Jika tidak ditangani, event yang sama dapat diproses berkali-kali dan menyebabkan inkonsistensi data. Pada tugas ini dibangun layanan aggregator lokal berbasis Python yang mampu memvalidasi event, memproses event secara asynchronous, mendeduplikasi event secara idempotent, serta menyediakan endpoint observability.

Tujuan implementasi:

1. Menerima event single/batch melalui API.
2. Menjamin idempotency berdasarkan `(topic, event_id)`.
3. Memastikan dedup store persisten terhadap restart.
4. Menyediakan metrik operasional sistem.
5. Menyediakan artefak reproducible melalui Docker.

## Bab 2. Landasan Teori

Konsep yang digunakan:

1. **Asynchronous processing** dengan `asyncio.Queue` untuk decoupling antara penerimaan request dan pemrosesan event.
2. **Idempotency key** menggunakan pasangan `(topic, event_id)` agar event identik diproses sekali.
3. **Dedup persistence** dengan SQLite agar state dedup tidak hilang saat service restart.
4. **At-least-once delivery** yang secara alamiah memunculkan duplikasi pada publisher.
5. **Observability** melalui endpoint statistik dan logging warning duplikasi.

## Bab 3. Analisis Kebutuhan

Kebutuhan fungsional utama:

1. `POST /publish` menerima single/batch event dan validasi skema.
2. Worker memproses queue internal dan dedup event.
3. `GET /events` mengembalikan event unik, bisa difilter `topic`.
4. `GET /stats` mengembalikan `received`, `unique_processed`, `duplicate_dropped`, `topics`, `uptime_seconds`.

Kebutuhan nonfungsional:

1. Persisten lokal (tanpa service eksternal).
2. Responsif pada skala >=5000 event dengan >=20% duplikasi.
3. Reproducible melalui Docker image.
4. Dapat diuji otomatis dengan pytest.

## Bab 4. Desain Sistem

### 4.1 Arsitektur

```text
publisher --> POST /publish --> FastAPI app --> asyncio.Queue --> QueueWorker --> SQLite (processed_events)
                                                          \-----> StatsTracker
```

### 4.2 Komponen

1. `src/models.py`: model Pydantic v2 (`Event`, `PublishResponse`, `StatsResponse`).
2. `src/main.py`: endpoint API dan lifecycle startup/shutdown.
3. `src/queue_worker.py`: consumer async untuk dedup processing.
4. `src/dedup_store.py`: akses SQLite (`CREATE TABLE`, `SELECT`, `INSERT`).
5. `src/stats.py`: tracker metrik thread-safe menggunakan `asyncio.Lock`.
6. `publisher/publisher.py`: simulator pengiriman 6000 event dengan 20% duplikasi.

### 4.3 Keputusan Ordering

Total ordering tidak dibutuhkan pada aggregator ini. Tujuan sistem adalah agregasi dan deduplikasi event, bukan strict sequence processing. Karena itu, partial ordering per topic (best-effort) sudah memadai.

## Bab 5. Implementasi

### 5.1 API dan Validasi

- `POST /publish`: menerima `Event | list[Event]`.
- `GET /events?topic=...`: event unik berdasarkan penyimpanan dedup.
- `GET /stats`: snapshot metrik runtime.

### 5.2 Idempotency dan Dedup

- Tabel SQLite:
  - `processed_events(topic, event_id, timestamp, source, payload, processed_at)`
  - `PRIMARY KEY(topic, event_id)`
- Alur dedup:
  1. `SELECT` by `(topic, event_id)`.
  2. Jika ada -> drop + log warning.
  3. Jika tidak ada -> `INSERT` + increment `unique_processed`.

### 5.3 Docker dan Reproducibility

- Image aggregator dibangun dari `python:3.11-slim`.
- Non-root user (`appuser`) dipakai saat runtime.
- Compose memisahkan `aggregator` dan `publisher` dalam jaringan internal default.

Perintah utama:

```bash
docker build -t uts-aggregator .
docker run -p 8080:8080 uts-aggregator
```

Bonus compose:

```bash
docker compose up --build
```

## Bab 6. Pengujian dan Hasil

Total unit test: 10 test (`tests/test_aggregator.py`).

Cakupan:

1. Validasi event schema valid.
2. Invalid event tanpa `topic`.
3. Invalid timestamp non-ISO8601.
4. Publish batch.
5. Dedup single duplicate.
6. Dedup many duplicates.
7. Persistensi dedup store.
8. Konsistensi stats.
9. Filter events by topic.
10. Stress kecil batch 1000 event dengan batas waktu wajar.

Hasil eksekusi lokal:

- `pytest tests/ -v` -> **10 passed**.

### 6.1 Analisis Performa

- Publisher mengirim 6000 event (`DUPLICATE_RATIO=0.20`) dengan async batching.
- Sistem tetap responsif karena request ingestion dipisah dari processing melalui queue.
- Dedup dilakukan pada worker dan disimpan persisten di SQLite.

## Bab 7. Kesimpulan dan Saran

Kesimpulan:

1. Sistem memenuhi spesifikasi API, dedup idempotent, dan observability.
2. Dedup store SQLite persisten terhadap restart.
3. Pengujian otomatis menunjukkan perilaku inti sistem benar.
4. Deployment lokal reproducible menggunakan Docker.

Saran pengembangan:

1. Menambahkan retry/backoff pada publisher untuk skenario jaringan buruk.
2. Menambahkan endpoint `/health` jika dibutuhkan integrasi orchestrator tertentu.
3. Menambahkan metrik latency (p50/p95) per endpoint.

## Keterkaitan dengan Rubrik Penilaian

1. Arsitektur & Correctness: endpoint dan worker sesuai spesifikasi.
2. Idempotency & Dedup: dedup berbasis `(topic, event_id)` dengan logging warning.
3. Dockerfile & Reproducibility: image slim non-root, build/run mulus.
4. Unit Tests: 10 test mencakup fungsi inti.
5. Observability & Stats: endpoint `/stats` dan logging tersedia.
6. Dokumentasi: README + laporan + instruksi run.
7. Video Demo: dibuktikan dengan link publik di README/laporan.

## Link Video Demo

- YouTube (publik, 5-8 menit): `PASTE_LINK_VIDEO_YOUTUBE_DI_SINI`

## Daftar Pustaka (APA 7)

Catatan: sesuaikan item pertama dengan metadata resmi buku utama dari LMS (`docs/buku-utama.pdf`) sebelum submit final.

1. [Buku utama dari LMS].
2. FastAPI. (2026). _FastAPI documentation_. https://fastapi.tiangolo.com/
3. Python Software Foundation. (2026). _asyncio — Asynchronous I/O_. https://docs.python.org/3/library/asyncio.html
4. SQLite. (2026). _SQLite documentation_. https://www.sqlite.org/docs.html
5. Pydantic. (2026). _Pydantic documentation_. https://docs.pydantic.dev/
6. Docker, Inc. (2026). _Docker documentation_. https://docs.docker.com/
