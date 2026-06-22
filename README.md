# Distributed Web Crawler & AI Web Intelligence Platform

A high-performance, horizontally-scalable distributed web crawler designed to index websites concurrently, parse their metadata and headings, respect robots.txt compliance, and index the results into an AI-powered retrieval-augmented generation (RAG) platform.

Includes a real-time, glassmorphic monitoring dashboard visualizing active queues, worker nodes, response speeds, live logs stream, and an interactive QA chatbot interface.

## System Architecture

```
                       User (Browser)
                             │
                             ▼
                 [ FastAPI API & Dashboard ] <──┐
                             │                  │ (WebSocket / SSE)
                             ▼                  │
                      [ Redis Queue ]           │
                   ┌─────────┼─────────┐        │
                   ▼         ▼         ▼        │
                Worker1   Worker2   Worker3 ────┘
                   │         │         │ (Publish Logs)
                   └────┬────┴────┬────┘
                        ▼         ▼
                 [ Deduplication & Rate Limiting ]
                        │
                        ▼
                 [ PostgreSQL + pgvector ]
                        │ (Search Context)
                        ▼
               [ Gemini RAG Chatbot ]
```

### Modes of Operation
1. **Distributed Mode (Production)**: Uses multiple Docker containers for workers, coordinating via **Redis** queues and locks, and writing to **PostgreSQL**.
2. **Standalone Mode (Local)**: Automatically falls back to running an in-process async worker loop, using an in-memory priority queue, and storing crawled pages inside a local **SQLite** database (`./crawler.db`). **Requires no Docker, Redis, or Postgres setup to test!**

---

## Features

- **Concurrent Async Crawling**: Utilizes `httpx` async calls to crawl thousands of URLs with low footprint.
- **Priority Queueing**: Score-based URL queueing prioritizes shorter depth paths.
- **Deduplication**: Fast Redis set deduplication paired with a custom in-memory **Bloom Filter** fallback.
- **Polite Rate Limiting**: Per-domain rate limit locks to prevent server blocklisting.
- **Robots.txt Cache**: Resolves and caches robots.txt rules for 1 hour.
- **RAG Chatbot**: Automatically embeds page titles, descriptions, and content, allowing users to query crawled knowledge using a dense vector index.
- **Interactive UI**: Clean, glassmorphic dark-mode dashboard displaying live statistics, crawling speed charts, searchable indexes, and a terminal streaming worker logs via Server-Sent Events (SSE).

---

## Installation & Setup

### 1. Offline Standalone Mode (Quickstart)

Standalone mode runs both the API server and worker threads inside a single Python process, storing data locally in an SQLite database.

1. Install requirements:
   ```bash
   pip install -r requirements.txt
   ```
2. Start the local server:
   ```bash
   python run_local.py
   ```
3. Open your browser and navigate to **[http://127.0.0.1:8000](http://127.0.0.1:8000)**.
4. Paste seed URLs (e.g. `https://quotes.toscrape.com`), click **Launch Crawler**, and watch the logs stream!

### 2. Distributed Production Mode (Docker)

Distributed mode launches PostgreSQL, Redis, the API server, and scalable workers.

1. Ensure the Docker daemon is running on your system.
2. (Optional) Provide your Gemini API key inside `.env` to enable the RAG chatbot:
   ```bash
   echo "GEMINI_API_KEY=your_gemini_api_key_here" > .env
   ```
3. Start the cluster:
   ```bash
   docker-compose up --build
   ```
4. Scale worker nodes horizontally to crawl faster:
   ```bash
   docker-compose up --scale worker=3
   ```
5. Access the dashboard at **[http://localhost:8000](http://localhost:8000)**.

---

## API Documentation

- `POST /api/crawl`: Queues seed URLs for crawling.
  - Body: `{"seeds": ["https://quotes.toscrape.com"], "max_depth": 2, "max_pages": 50, "name": "Test Crawl"}`
- `GET /api/status`: Returns current queue sizes, success rates, active workers count, and recent logs.
- `POST /api/stop`: Halts an active crawl job.
- `GET /api/results`: Searches and returns paginated crawl results. Accepts a `search` query parameter.
- `POST /api/query`: Submits a question to the RAG vector index. Returns the generated answer and source citations.
- `GET /api/logs`: SSE event stream powering the dashboard logs terminal.

---

## Directory Structure

```
distributed-crawler/
├── api/                   # FastAPI Web Server and Event Streams
├── database/              # DB Sessions (Postgres / SQLite) and Declarative Models
├── docker/                # Build definitions for API and Worker containers
├── monitoring/            # Glassmorphic Static Web Dashboard (HTML/CSS/JS)
├── parser/                # HTML parsing, metadata extraction, robots.txt caching
├── scheduler/             # Priority queues, Bloom filters, and domain rate limiters
├── storage/               # Relational operations and RAG Vector similarity search
├── tests/                 # Unit & Integration tests (pytest)
├── workers/               # Async worker loop executing crawls
├── docker-compose.yml     # Service Orchestration definition
├── requirements.txt       # Dependencies manifest
└── run_local.py           # Standalone offline execution script
```
