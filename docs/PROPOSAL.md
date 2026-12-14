# Smart IoT Sensor Monitoring and Anomaly Detection

**Course:** Big Data Engineering, Fall 2026 — An-Najah National University  
**Team:** Hadi Haj Ali (12323671, Sunday, leader); Hasan Musleh (12340566, Sunday); Ameer Ibdah (12323137, Sunday)

## Problem and question

University laboratories need timely detection of unusual temperature and humidity readings. The project asks: **Can a small real-time pipeline detect room-level temperature anomalies and summarize sensor conditions while screening duplicate event IDs with lower exact-lookup cost?** Facility operators use the answer to investigate a room or sensor before a condition becomes disruptive.

## Data

A Scala simulator produces JSON records for 100 sensors across four laboratory rooms. Each event contains an event ID, sensor ID, room ID, temperature, humidity, and event timestamp. The default stream rate is 20 events/second (configurable up to 50), with occasional duplicates, delayed events, and temperature spikes. The stream is synthetic and has no personal or physical sensor data.

## Pipeline and expected results

Scala simulator → Kafka topic `sensor-readings` → Spark Structured Streaming parse/validation → event-time watermark and windowed Spark SQL → MongoDB → Scala dashboard. The stream uses a two-minute watermark, one-minute room windows, and a configurable 30°C alert threshold. Spark's bounded exact state handles near-time duplicate events. A persistent Bloom filter screens event IDs before MongoDB membership checks; every Bloom positive is verified against the exact MongoDB `_id` before any event can be suppressed.

Outputs include average/minimum/maximum room temperature, average humidity, one-minute room trends, threshold alerts, recent readings, Bloom false-positive rate, memory use, exact checks, and lookup reduction. Spark SQL batch analytics adds room summaries, hot-room counts, and hourly trends over the MongoDB event collection.

## Probabilistic data structure and evaluation

For expected capacity `n` and target false-positive probability `p`, the Bloom filter uses `m = -n ln(p)/(ln 2)^2` bits and `k = (m/n) ln 2` hash probes. The implementation targets 1,000,000 unique IDs and 1% FPP. A possible match is never considered proof of duplication: exact MongoDB lookup guards against false positives. The evaluation reports observed FPP, false positives, false negatives, Bloom bytes, exact key-payload bytes, exact membership time, and Bloom-plus-exact time on a deterministic synthetic trace. Streaming metrics additionally compare exact DB checks with and without Bloom screening.

## Work division

Hadi: Scala simulator, Kafka, MongoDB sink integration, dashboard. Hasan: Spark Structured Streaming, validation, watermark, windows, alerts. Ameer: Bloom filter, exact verification, benchmark, Spark SQL batch analytics. All members: integration, reproducibility, report, and presentation.
