# Real-Time Streaming Analytics

A Kafka + Spark Structured Streaming pipeline that processes e-commerce events in
near real time, with the observability bits (lag monitoring, alerts, dashboards)
that you actually need to run something like this in production.

## Why

Most streaming tutorials stop at "look, words are counting in a console!" and skip
the part that actually bites you in prod — what happens when the consumer falls
behind, or a malformed event shows up, or you need to know *right now* whether data
is even flowing. I'd built batch pipelines for years but wanted to get properly
comfortable with the streaming side, and specifically with the operational stuff
around it rather than just the happy path.

So this is a working pipeline (events → Kafka → Spark windowed aggregation) wrapped
in the monitoring I'd want if I were on call for it: consumer lag tracking, a dead
letter queue for bad events, Prometheus alert rules, and a Grafana dashboard.

## How it fits together

```
produce.py  ──►  Kafka (ecommerce.events)  ──►  consume.py (Spark Structured Streaming)
                       │                              │
                       │                              ├─► windowed rollups (revenue, counts)
                       │                              └─► bad events ──► DLQ topic
                       │
                 lag_monitor.py ──► metrics ──► Prometheus ──► alerts + Grafana
```

The producer fires synthetic e-commerce events (page views, add-to-cart, checkout,
payment) keyed by user. The Spark consumer reads them, parses against a fixed schema,
and does 1-minute tumbling-window aggregations with a watermark so late events still
get counted. Anything that fails to parse goes to a dead letter queue instead of
silently vanishing.

## Running it

Spin up the stack (Kafka, Zookeeper, Prometheus, Grafana):

```bash
docker-compose up -d
```

Then in two terminals:

```bash
# terminal 1 - start the consumer
python consumers/consume.py

# terminal 2 - fire some events
python producers/produce.py --rate 200 --duration 120
```

You'll see windowed aggregates print in the consumer terminal. To watch lag:

```bash
python monitoring/lag_monitor.py
```

Grafana is at localhost:3000 (admin/admin), Prometheus at localhost:9090.

Tests (just the pure logic — event generation and validation, no cluster needed):

```bash
pytest tests/
```

## Challenges & learnings

**Producer/consumer counts didn't add up at first.** I kept seeing fewer events on
the consumer side than I'd sent. Turned out the producer was using default acks, so
when I restarted a broker mid-test some sends were getting acked before they were
durably written and then lost. Setting `acks=all` fixed it. Annoying to track down
because it only showed up under restarts, not steady state.

**Watermarks finally clicked.** I understood them in theory but the practical version
is: the watermark is you telling Spark "I'll wait this long for stragglers, after that
I'm closing the window and dropping its state." Too short and you lose late events, too
long and state memory grows. 2 minutes felt right for 1-minute windows. Getting this
wrong is how streaming jobs quietly OOM.

**Lag is the metric that matters.** I'd been instinctively reaching for throughput
graphs, but for a consumer the real health signal is lag — how far behind the latest
offset you are. If it's flat you're keeping up, if it's climbing you're not, simple as
that. The whole monitoring setup ended up centered on that one number.

**Keeping validation testable.** Early on my DLQ module imported the Kafka client at
the top, which meant I couldn't unit-test the validation logic without a running
cluster. Moved the import inside the function that actually needs it so the pure
`validate_event()` is testable on its own. Small thing but it's the difference between
having tests and not.

## Stack

Kafka, Spark Structured Streaming (PySpark), Prometheus + Grafana for observability,
Datadog/StatsD for metrics, Docker Compose to run it all locally.
