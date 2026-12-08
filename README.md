# cold-chain-weather.dashboard-output

**Condense custom output connector: enriched risk records → dashboard (HTTPS) + optional driver webhook.**

Consumes `cw.risk.enriched`, batches records and POSTs them to the dashboard's `/api/ingest` with a bearer token.
Offsets are committed **only after the dashboard accepted the batch** (at-least-once delivery); failures retry with
exponential backoff and, if retries are exhausted, the batch is redelivered. `driver-alert` records can additionally be
forwarded to an SMS/push gateway webhook.

```
cw.risk.enriched ──►  [this connector]  ──► POST https://<dashboard>/api/ingest
                                       └──► POST $DRIVER_WEBHOOK_URL   (driver-alert records, optional)
```

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| *(serve mode, default)* | | The connector keeps the latest state in memory and serves it at `GET /api/state` on its HTTP port (`HEALTH_PORT`, 8080), exposed by the Condense ingress. The dashboard reads it. No database |
| `CORS_ORIGIN` | `*` | Origin allowed to read `/api/state`, e.g. `https://<project>.vercel.app` |
| `DASHBOARD_INGEST_URL` | – | Optional **push mode**: also POST every batch to a dashboard API (used by the local docker compose), e.g. `http://localhost:5173/api/ingest` |
| `INGEST_TOKEN` | `dev-token` | Push mode only: shared secret for `DASHBOARD_INGEST_URL` |
| `DRIVER_WEBHOOK_URL` | – | Optional: receives each `driver-alert` record as JSON |
| `MAX_RETRIES` | `8` | Per-batch retries before redelivery |
| `TOPIC_ENRICHED`, `GROUP_ID`, `KAFKA_*`, `HEALTH_PORT` | – | As other components |

## Run

```bash
npm install
DASHBOARD_INGEST_URL=http://localhost:5173/api/ingest INGEST_TOKEN=dev-token KAFKA_BROKERS=localhost:19092 npm start
```
