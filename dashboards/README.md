# Cairn observability dashboards

A ready-to-import [OpenObserve](https://openobserve.ai) dashboard for a Cairn node, plus the
generator that produces it.

| File | What it is |
|---|---|
| `Cairn.dashboard.json` | The dashboard, in OpenObserve's community v5 schema — import this. |
| `generate.py` | Regenerates the JSON. Edit this, not the JSON. |

## What it shows

Five tabs, 38 panels, shaped around Cairn's actual architecture rather than a generic
object-store template:

| Tab | Answers |
|---|---|
| **Overview** | How busy is the node? Buckets, visible objects, stored payload, declared traffic, request rate, errors and S3 latency quantiles. |
| **Requests** | Which requests or transfers fail? Status, method, latency, share responses, body outcomes and bytes actually produced. |
| **Storage** | How much history is retained? Other versions and markers, average version size, logical-to-physical ratio, logical bytes and version growth. |
| **Metadata engine** | Cairn's distinctive core: the single group-committing writer. Queue depth, completed-stage timings, commits/sec, group-commit duration and batch-size quantiles, cache hit ratio, WAL size and checkpoints. |
| **Replication & integrity** | Pending, claimed and failed entries, lag and refused plaintext reads with mismatched lengths. |

The two response-body panels cover the standard HTTP path. A `complete` body
means the transport took the expected bytes, not that a remote client verified
them. Use the separate fast-path counters for experimental file sends. See
[metric definitions and boundaries](../docs/observability.md#262-metrics).

Two invariants are enforced by `generate.py` at build time rather than by eye:

- **No duplicated information.** No query string may appear twice anywhere in the dashboard;
  `assert_unique()` fails the build otherwise. A scalar whose *current value* matters is a stat
  tile; a series whose *trend* matters is a chart — never both for the same thing.
- **Correct units.** Only units in OpenObserve's vocabulary are accepted, and `percent` is
  rejected unless the query already scales to 0–100 (a raw 0–1 fraction needs `percent-1`).

## Import

Console → **Dashboards → Import**, and upload `Cairn.dashboard.json`. Or via the API:

```sh
curl -u "$O2_USER:$O2_PASS" -X POST \
  "$O2_URL/api/default/dashboards" \
  -H 'Content-Type: application/json' \
  --data-binary @Cairn.dashboard.json
```

## Getting Cairn's metrics into OpenObserve

Cairn serves Prometheus text at `GET /metrics` on the S3/API listener
(`:7373` by default). It has a separate, bounded concurrency budget and
does not require an S3 signature. Use an internal route for the scraper.
Cairn does not push OTLP. An external OpenTelemetry Collector with the
Prometheus receiver can scrape Cairn and forward the results to OpenObserve.
This example assumes both endpoints are on the collector's loopback network:

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: cairn
          scrape_interval: 15s
          metrics_path: /metrics
          scheme: http
          static_configs:
            - targets: ['127.0.0.1:7373']
              labels:
                node: cairn-1

processors:
  batch: { send_batch_size: 8192, timeout: 10s }

exporters:
  otlphttp/openobserve:
    endpoint: http://127.0.0.1:5080/api/default
    headers:
      Authorization: "Basic <base64 of email:password>"
      stream-name: cairn

service:
  pipelines:
    metrics:
      receivers: [prometheus]
      processors: [batch]
      exporters: [otlphttp/openobserve]
```

Prometheus itself with `remote_write` to
`$O2_URL/api/default/prometheus/api/v1/write` works equally well.

## Regenerating

```sh
python3 generate.py     # rewrites Cairn.dashboard.json, failing on duplicate data or bad units
```

The metric definitions are in `crates/cairn-server/src/observability.rs`. For
TLS listeners use `scheme: https`, the matching server name and a trusted CA.
