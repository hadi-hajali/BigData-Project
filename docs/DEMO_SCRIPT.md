# Five-minute demonstration script

This script is for the final course recording. The current authoring session ran the Scala offline preview and Bloom benchmark; record the Kafka/Spark/MongoDB steps only after the Compose stack is started and the collections contain data.

| Time | Screen | Narration |
| --- | --- | --- |
| 0:00-0:20 | Project title and dashboard | Introduce the project and the facility operator's need for timely room-level alerts and trends. State that readings are simulated. |
| 0:20-0:50 | `SensorSimulator.scala` or simulator logs | Show the 100 sensor IDs, four rooms, event schema, configurable 20 events/sec default, and examples of duplicate, late, and spike events. |
| 0:50-1:25 | Architecture slide and Compose services | Trace Scala producer -> Kafka -> Spark Structured Streaming -> MongoDB -> dashboard. Point out the scheduled Spark SQL batch job. |
| 1:25-2:05 | Spark logs and MongoDB collections | Show parsed records, the two-minute watermark, exact event-ID deduplication, one-minute room windows, and a threshold alert. Use real container output from the completed run. |
| 2:05-2:55 | Bloom filter slide and metrics | Explain that a negative avoids an exact lookup; a positive is checked against MongoDB `_id`. Show why a false positive is retained rather than dropped. |
| 2:55-3:45 | Benchmark slide | Show 100,000 inserted IDs, 5,000 duplicates, 100,000 absent IDs, 0 false negatives, 0.971% observed FPP, 5,971 exact candidates, and 94.3% fewer exact checks. Note the in-memory timing caveat. |
| 3:45-4:35 | Live dashboard and batch insights | Point to a room's temperature/humidity trend, current alerts, event-time window summary, and latest Spark SQL batch output. Refresh after the batch job runs. |
| 4:35-5:00 | Repository / closing | Identify each member's work, show the public repository link, and close with the measured limitation or next workload test. |

## Capture checklist

1. Run `scripts/run-stack.ps1` and wait for Kafka, Spark, MongoDB, the producer, and dashboard to be healthy.
2. Confirm the dashboard shows readings and at least one completed window. Confirm `bloom_metrics` and `batch_insights` have recent documents.
3. Keep the recording to five minutes or less. Avoid showing `.env` credentials or unrelated desktop notifications.
4. Use real full-stack logs and measurements in the video. The offline preview is useful for rehearsing the flow, but it does not substitute for the Kafka/Spark/MongoDB run.
