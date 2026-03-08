# SC Decisions Pipeline

Two-stage scraping pipeline for Philippine Supreme Court decisions.

## Quick Start

```bash
docker-compose up --build
```

Services will start automatically and logs will stream to console.

## Architecture

1. **Publisher 1** → Reads `sources.json`, scrapes listing pages, publishes decision URLs to Redis Queue 1
2. **Consumer 1** → Dequeues URLs, scrapes decision pages, publishes structured payloads to Redis Queue 2
3. **Consumer 2** → Dequeues payloads, stores to MongoDB with idempotency on `gr_number`, enriches with (mocked) LLM

## Services

- **Redis** – Message queue (two separate queues)
- **MongoDB** – Persistent storage for decisions
- **Publisher 1** – Discovers decision links from listing pages
- **Consumer 1** – Scrapes individual decisions and extracts content
- **Consumer 2** – Stores decisions to MongoDB

## MongoDB Schema

```
sc_decisions collection:
  - gr_number (string, unique index)
  - title
  - decision_date
  - division
  - ponente
  - decision_url
  - full_text
  - scraped_at
  - stored_at
  - llm_insights (summary, topics, sentiment, landmark)
```

## Key Features

- **Rate Limiting**: 1-second delay between HTTP requests (innovation feature)
- **Idempotency**: Upsert on `gr_number` prevents duplicates
- **Error Handling**: Malformed entries are logged and skipped
- **LLM Integration**: Stub function that can be replaced with real provider (OpenAI, Claude, etc)

## Design Notes

- Rate limiter enforces politeness to SC E-Library
- Two Redis queues decouple the pipeline stages
- MongoDB unique index on `gr_number` ensures no duplicates on reruns
- LLM enrichment is optional; mocked implementation included

