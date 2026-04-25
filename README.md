# UTS Event Aggregator Service

Layanan ini adalah event aggregator berbasis Python (FastAPI + asyncio) dengan deduplikasi idempotent berbasis `(topic, event_id)` dan penyimpanan dedup persisten menggunakan SQLite.

## Fitur Utama

- `POST /publish` menerima **single event** atau **batch event**.
- Validasi skema event menggunakan **Pydantic v2**.
- Pipeline internal menggunakan **asyncio.Queue**.
- Worker async melakukan dedup berdasarkan `(topic, event_id)`.
- Dedup store persisten (SQLite) tetap efektif setelah restart container.
- `GET /events` dan `GET /events?topic=...` untuk membaca event unik.
- `GET /stats` untuk observability (`received`, `unique_processed`, `duplicate_dropped`, `topics`, `uptime_seconds`).
- Publisher async untuk simulasi **at-least-once delivery** dengan >=20% duplikasi.
- Unit test pytest (10 test) mencakup schema, dedup, persistensi, stats, dan stress kecil.

## Event Schema

```json
{
  "topic": "string",
  "event_id": "string",
  "timestamp": "ISO8601",
  "source": "string",
  "payload": {}
}
```

## Arsitektur Singkat

```text
publisher --> POST /publish --> FastAPI --> asyncio.Queue --> worker --> SQLite dedup store
                                                            \--> stats tracker
```

## Struktur Proyek

```text
src/
  main.py
  models.py
  queue_worker.py
  dedup_store.py
  stats.py
publisher/
  publisher.py
  Dockerfile
tests/
  test_aggregator.py
Dockerfile
docker-compose.yml
requirements.txt
report.md
```

## Prasyarat

- Python 3.11+
- Docker Desktop (untuk mode container)

## Menjalankan Lokal

```bash
python -m venv .venv
source .venv/Scripts/activate  # Git Bash
pip install -r requirements.txt
uvicorn src.main:app --host 0.0.0.0 --port 8080
```

API tersedia di `http://localhost:8080`.

## Menjalankan Test

```bash
pytest tests/ -v
```

## Build dan Run Docker (sesuai instruksi soal)

```bash
docker build -t uts-aggregator .
docker run -p 8080:8080 uts-aggregator
```

Rekomendasi untuk persistensi dedup lokal host:

```bash
docker run --rm -p 8080:8080 -v "$(pwd)/data:/app/data" uts-aggregator
```

## Menjalankan dengan Docker Compose

```bash
docker compose up --build
docker compose logs -f aggregator
docker compose logs -f publisher
docker compose down -v
```

- `aggregator` dan `publisher` berjalan pada jaringan internal default Compose.
- `publisher` menunggu `aggregator` sehat (`/stats`) sebelum mulai kirim event.

## Endpoint API

### 1) Publish Event

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic":"orders",
    "event_id":"evt-1",
    "timestamp":"2026-04-25T09:00:00Z",
    "source":"manual",
    "payload":{"amount":100}
  }'
```

### 2) Get All Events

```bash
curl http://localhost:8080/events
```

### 3) Get Events by Topic

```bash
curl "http://localhost:8080/events?topic=orders"
```

### 4) Get Stats

```bash
curl http://localhost:8080/stats
```

## Simulasi 5000+ Event dan Duplikasi 

```bash
export AGGREGATOR_URL=http://localhost:8080
python -m publisher.publisher
```

Konfigurasi default publisher:

- `TOTAL_EVENTS = 5000`
- `DUPLICATE_RATIO = 0.20`
- `BATCH_SIZE = 50`

