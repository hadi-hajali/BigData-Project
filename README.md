# Smart IoT Sensor Monitoring and Anomaly Detection

Big Data Engineering course project, Fall 2026. The system simulates temperature and humidity readings from 100 laboratory sensors, publishes JSON events to Kafka, processes them with Scala Spark Structured Streaming, stores events and analytics in MongoDB, and serves a live dashboard.

## Run it

### Full Kafka + Spark + MongoDB stack

Requirements: Docker Desktop with Docker Compose v2, internet access for the first image and Maven downloads, and about 6 GB of available memory. Docker builds the Scala assembly inside the app image, so SBT is not required on the host.

```powershell
Copy-Item .env.example .env
.\scripts\run-stack.ps1
```

Open [http://localhost:8080](http://localhost:8080). The simulator creates the `sensor-readings` topic and begins publishing as soon as Kafka is healthy. Spark starts the streaming and batch jobs; the dashboard refreshes every five seconds.

Useful commands:

```powershell
docker compose ps
docker compose logs -f stream-processor simulator batch-analytics
docker compose down
```

`docker compose down -v` also removes Kafka, MongoDB, and Spark checkpoint data. Credentials in `.env.example` are for local development only; change them before exposing any service beyond the local machine.

### Offline preview

The Scala preview runs without containers and is suitable for a quick UI and Bloom filter demonstration. It uses an in-process simulator and exact set, so it does not claim to be a live Kafka/Spark/MongoDB run.

```powershell
.\scripts\run-preview.ps1
```

Open [http://127.0.0.1:8090](http://127.0.0.1:8090). Press `Ctrl+C` in the terminal to stop it. The script uses installed SBT when available; otherwise it uses cached Scala 2.12.21 compiler jars under your `.sbt` directory. Install SBT if those jars are missing.

Run the standalone deterministic Bloom evaluation:

```powershell
.\scripts\run-benchmark.ps1
```

The optional first argument to `BloomBenchmark` is the number of inserted unique IDs. The default is 100,000.

## Pipeline

```mermaid
flowchart LR
  A[Scala sensor simulator] -->|JSON, key=sensorId| B[Kafka: sensor-readings]
  B --> C[Spark Structured Streaming]
  C --> D[Parse and validate]
  D --> E[2 minute watermark + exact stateful dedup]
  E --> F[MongoDB event sink]
  F --> G[Bloom pre-screen]
  G -->|possible match| H[Exact MongoDB _id lookup]
  H --> I[MongoDB: events, alerts, windows, Bloom metrics]
  I --> J[Scala dashboard]
  I --> K[Spark SQL batch analytics every 5 min]
  K --> I
```

Spark Structured Streaming reads Kafka directly. Its watermarked `dropDuplicatesWithinWatermark` stage removes repeated event IDs while Spark retains bounded state. A persistent Bloom filter then screens IDs at the MongoDB sink. A definite Bloom miss avoids a database membership query; a positive is checked against the exact MongoDB `_id`, so a Bloom false positive is retained as a new event. Persisting the filter in MongoDB lets it continue to screen replays after a Spark checkpoint is reset.

The streaming job writes:

| MongoDB collection | Contents |
| --- | --- |
| `sensor_events` | Valid, unique readings keyed by `eventId` |
| `sensor_aggregates` | Per-room, one-minute event-time windows |
| `sensor_alerts` | Readings at or above the configurable temperature threshold |
| `bloom_state` | Serialized Bloom bit array and capacity/FPP metadata |
| `bloom_metrics` | Per-microbatch exact-lookup count, false positives, memory, and timing |
| `batch_insights` | Periodic Spark SQL room, hot-room, and hourly summaries |

## Data and behavior

- 100 simulated sensors are assigned to four rooms.
- JSON includes `eventId`, `sensorId`, `roomId`, `temperatureC`, `humidityPct`, `eventTime`, and simulator `sequence`.
- The default producer rate is 20 events/second and is limited to 50; duplicates and temperature spikes are configurable.
- A small portion of events are delayed to exercise event-time processing. The default Spark watermark is two minutes.
- Temperature alerts default to 30°C.
- The Bloom filter is sized for 1,000,000 unique IDs at a 1% target false-positive probability. Its estimated FPP is written to MongoDB so capacity pressure is visible.

Tune the simulator, watermark, threshold, Spark worker, and rate-limit values in `.env`. The app image uses Spark 3.5.6, Scala 2.12, Kafka 3.9.1, MongoDB 7.0, and Java 17.

## Evaluation

`docs/FINAL_REPORT.pdf` records the design, requirement mapping, Bloom equations, synthetic benchmark, limitations, and each member's contribution. `BloomBenchmark` compares an exact hash set with Bloom screening plus exact verification. It reports false-positive and false-negative counts, theoretical and observed FPP, candidate exact checks, serialized Bloom memory, and an exact-key-payload lower bound.

Other project deliverables: [presentation](docs/PROJECT_PRESENTATION.pptx), [proposal](docs/PROPOSAL.md), [five-minute demo script](docs/DEMO_SCRIPT.md), and [AI-use acknowledgment](docs/AI_USAGE.md).

The benchmark is intentionally separate from the full stack run. Its in-memory hash-set timings do not model remote MongoDB latency; the main production benefit measured by the streaming job is reduced exact database membership queries. Do not present offline-preview timings as full-pipeline throughput.

## Team

- Hadi Haj Ali (12323671) — ingestion, Kafka producer/topics, MongoDB integration, and dashboard charts; team leader.
- Hasan Musleh (12340566) — Spark Structured Streaming, parsing, cleaning, watermarking, windows, and anomaly detection.
- Ameer Ibdah (12323137) — Bloom filter, exact duplicate verification, evaluation, and Spark SQL batch analytics.
- Shared — end-to-end integration, report, presentation, and demo.

The course requires commits from every member and a public repository link. This folder is the complete local source deliverable; it has not been published to a Git hosting account.

## Current execution status

The offline Scala preview and deterministic Bloom benchmark ran in the authoring environment. Docker CLI/Compose are not installed there, so the Kafka + Spark + MongoDB containers could not be started in this session. The Compose project and source code are prepared for that full run; the report clearly separates the verified preview/benchmark from the unrun container pipeline.
