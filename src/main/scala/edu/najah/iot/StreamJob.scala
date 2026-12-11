package edu.najah.iot

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Kafka -> Spark Structured Streaming -> MongoDB analytics pipeline. */
object StreamJob {
  def main(args: Array[String]): Unit = {
    val brokers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    val topic = env("KAFKA_TOPIC", "sensor-readings")
    val mongoUri = env("MONGO_URI", "mongodb://iot:iotpass@mongodb:27017/?authSource=admin")
    val database = env("MONGO_DATABASE", "smart_iot")
    val checkpointRoot = env("CHECKPOINT_ROOT", "/checkpoints")
    val threshold = envDouble("TEMPERATURE_THRESHOLD_C", 30.0)

    val spark = SparkSession.builder()
      .appName("SmartIoTSensorMonitoring")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "6"))
      .getOrCreate()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))

    val schema = StructType(Seq(
      StructField("eventId", StringType, nullable = false),
      StructField("sensorId", IntegerType, nullable = false),
      StructField("roomId", StringType, nullable = false),
      StructField("temperatureC", DoubleType, nullable = false),
      StructField("humidityPct", DoubleType, nullable = false),
      StructField("eventTime", TimestampType, nullable = false),
      StructField("sequence", LongType, nullable = true)
    ))

    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", brokers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .option("maxOffsetsPerTrigger", env("MAX_OFFSETS_PER_TRIGGER", "5000"))
      .load()

    val parsed = kafka
      .select(from_json(col("value").cast("string"), schema).as("event"))
      .select("event.*")
      .filter(col("eventId").isNotNull && col("sensorId").isNotNull && col("roomId").isNotNull &&
        col("eventTime").isNotNull && col("temperatureC").between(-20.0, 80.0) &&
        col("humidityPct").between(0.0, 100.0))

    // Spark's state store removes duplicate IDs that arrive within the watermark.
    // MongoSink's durable Bloom filter screens replayed IDs after checkpoint loss;
    // all positive Bloom candidates are checked against the exact MongoDB _id.
    val unique = parsed
      .withWatermark("eventTime", env("WATERMARK_DELAY", "2 minutes"))
      .dropDuplicatesWithinWatermark("eventId")

    val eventsQuery = unique.writeStream
      .queryName("clean-sensor-events")
      .outputMode("append")
      .option("checkpointLocation", checkpointRoot + "/events")
      .foreachBatch((batch: DataFrame, batchId: Long) => MongoSink.persistEvents(batch, batchId, mongoUri, database))
      .start()

    val roomWindows = unique
      .groupBy(window(col("eventTime"), "1 minute", "1 minute"), col("roomId"))
      .agg(
        avg(col("temperatureC")).as("avgTemperatureC"),
        min(col("temperatureC")).as("minTemperatureC"),
        max(col("temperatureC")).as("maxTemperatureC"),
        avg(col("humidityPct")).as("avgHumidityPct"),
        count(lit(1)).as("readingCount")
      )

    val aggregatesQuery = roomWindows.writeStream
      .queryName("room-minute-aggregates")
      .outputMode("update")
      .option("checkpointLocation", checkpointRoot + "/aggregates")
      .foreachBatch((batch: DataFrame, _: Long) => MongoSink.upsertAggregates(batch, mongoUri, database))
      .start()

    val alertQuery = unique.filter(col("temperatureC") >= threshold).writeStream
      .queryName("temperature-anomaly-alerts")
      .outputMode("append")
      .option("checkpointLocation", checkpointRoot + "/alerts")
      .foreachBatch((batch: DataFrame, _: Long) => MongoSink.writeAlerts(batch, threshold, mongoUri, database))
      .start()

    println("Structured Streaming is running. Topic=" + topic + ", threshold=" + threshold + "°C")
    spark.streams.awaitAnyTermination()
    eventsQuery.stop()
    aggregatesQuery.stop()
    alertQuery.stop()
    spark.stop()
  }

  private def env(key: String, default: String): String = Option(System.getenv(key)).filter(_.nonEmpty).getOrElse(default)
  private def envDouble(key: String, default: Double): Double = Option(System.getenv(key)).flatMap(v => scala.util.Try(v.toDouble).toOption).getOrElse(default)
}
