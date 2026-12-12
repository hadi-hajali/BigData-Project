package edu.najah.iot

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.time.Instant
import org.apache.spark.sql.types._
/** Spark SQL batch queries over the event collection persisted in MongoDB. */
object BatchAnalytics {
  def main(args: Array[String]): Unit = {
    val mongoUri = env("MONGO_URI", "mongodb://iot:iotpass@mongodb:27017/?authSource=admin")
    val database = env("MONGO_DATABASE", "smart_iot")
    val threshold = envDouble("TEMPERATURE_THRESHOLD_C", 30.0)
    val spark = SparkSession.builder()
      .appName("SmartIoTBatchAnalytics")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))

    val eventSchema = new StructType()
      .add("eventTime", TimestampType)
      .add("roomId", StringType)
      .add("temperatureC", DoubleType)
      .add("humidityPct", DoubleType)

    val events = spark.read.format("mongodb")
      .schema(eventSchema)
      .option("spark.mongodb.read.connection.uri", mongoUri)
      .option("database", database)
      .option("collection", "sensor_events")
      .load()
      .filter(col("eventTime").isNotNull)

    if (events.isEmpty) {
      println("No sensor events available yet. Skipping batch analytics.")
      spark.stop()
      return
    }
    events.createOrReplaceTempView("sensor_events")
    val sql =
      """SELECT 'room-summary' AS insightType,
        |       roomId AS insightKey,
        |       to_json(named_struct('readingCount', COUNT(*),
        |         'avgTemperatureC', ROUND(AVG(temperatureC), 2),
        |         'maxTemperatureC', ROUND(MAX(temperatureC), 2),
        |         'avgHumidityPct', ROUND(AVG(humidityPct), 2))) AS payload
        |FROM sensor_events GROUP BY roomId
        |UNION ALL
        |SELECT 'hot-room' AS insightType,
        |       roomId AS insightKey,
        |       to_json(named_struct('alertCount', COUNT(*),
        |         'maxTemperatureC', ROUND(MAX(temperatureC), 2))) AS payload
        |FROM sensor_events WHERE temperatureC >= %s GROUP BY roomId
        |UNION ALL
        |SELECT 'hourly-trend' AS insightType,
        |       CONCAT(roomId, ':', CAST(date_trunc('hour', eventTime) AS STRING)) AS insightKey,
        |       to_json(named_struct('roomId', roomId,
        |         'hour', date_trunc('hour', eventTime),
        |         'readingCount', COUNT(*),
        |         'avgTemperatureC', ROUND(AVG(temperatureC), 2),
        |         'avgHumidityPct', ROUND(AVG(humidityPct), 2))) AS payload
        |FROM sensor_events GROUP BY roomId, date_trunc('hour', eventTime)""".stripMargin.format(threshold)
    val analytics = spark.sql(sql)
    val runId = Instant.now().toString.replace(":", "-")
    val output = analytics
      .withColumn("runId", lit(runId))
      .withColumn("computedAt", current_timestamp())
      .withColumn("_id", concat_ws(":", col("runId"), col("insightType"), col("insightKey")))

    output.write.format("mongodb")
      .option("spark.mongodb.write.connection.uri", mongoUri)
      .option("database", database)
      .option("collection", "batch_insights")
      .mode("append")
      .save()

    println("Spark SQL wrote " + analytics.count() + " batch insights to MongoDB (run " + runId + ")")
    spark.stop()
  }

  private def env(key: String, default: String): String = Option(System.getenv(key)).filter(_.nonEmpty).getOrElse(default)
  private def envDouble(key: String, default: Double): Double = Option(System.getenv(key)).flatMap(v => scala.util.Try(v.toDouble).toOption).getOrElse(default)
}
