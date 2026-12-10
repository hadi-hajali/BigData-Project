package edu.najah.iot

import com.mongodb.client.{MongoClients, MongoCollection}
import com.mongodb.client.model.{Filters, ReplaceOptions, Sorts, Updates, WriteModel, ReplaceOneModel, BulkWriteOptions}
import org.bson.Document
import org.bson.types.Binary
import org.apache.spark.sql.{DataFrame, Row}
import java.util.{ArrayList, Date}
import scala.collection.JavaConverters._

/** Mongo persistence, exact duplicate verification, and Bloom metrics. */
object MongoSink extends Serializable {
  private val BloomExpectedItems = 1000000L
  private val BloomTargetFpp = 0.01
  private val EventsCollection = "sensor_events"
  private val BloomCollection = "bloom_state"

  def persistEvents(batch: DataFrame, batchId: Long, mongoUri: String, database: String): Unit = {
    val started = System.nanoTime()
    val client = MongoClients.create(mongoUri)
    try {
      val db = client.getDatabase(database)
      val events = db.getCollection(EventsCollection)
      val bloomState = db.getCollection(BloomCollection)
      val bloom = loadBloom(bloomState)
      val broadcastBloom = batch.sparkSession.sparkContext.broadcast(bloom)
      val bloomUdf = org.apache.spark.sql.functions.udf((id: String) => broadcastBloom.value.mightContain(id))
      val scored = batch.withColumn("__bloom_maybe", bloomUdf(org.apache.spark.sql.functions.col("eventId")))
      val maybeIds = scored.filter(org.apache.spark.sql.functions.col("__bloom_maybe"))
        .select("eventId").distinct().collect().map(_.getString(0)).toSeq

      val exactMatches = findExistingIds(events, maybeIds)
      val exactSet = batch.sparkSession.sparkContext.broadcast(exactMatches)
      val exactUdf = org.apache.spark.sql.functions.udf((id: String) => exactSet.value.contains(id))
      val newRows = scored.filter(!org.apache.spark.sql.functions.col("__bloom_maybe") ||
        !exactUdf(org.apache.spark.sql.functions.col("eventId")))

      // Each executor partition idempotently upserts event records and returns
      // a compact Bloom delta. The driver merges deltas and persists one state.
      val deltas = newRows.rdd.mapPartitions(rows => writePartition(rows, mongoUri, database)).collect()
      deltas.foreach(delta => bloom.mergeInPlace(BloomFilter.fromBytes(delta._1)))

      val written = deltas.map(_._2).sum
      val inputRows = batch.count()
      val falsePositives = maybeIds.size.toLong - exactMatches.size.toLong
      val absentLookups = inputRows - exactMatches.size.toLong
      val metrics = new Document("_id", "batch-" + batchId)
        .append("batchId", batchId)
        .append("processedAt", new Date())
        .append("inputUniqueRows", inputRows)
        .append("bloomPositiveCandidates", maybeIds.size.toLong)
        .append("exactComparisonsWithBloom", maybeIds.size.toLong)
        .append("exactComparisonsWithoutBloom", inputRows)
        .append("exactDuplicateMatches", exactMatches.size.toLong)
        .append("falsePositives", falsePositives)
        .append("observedFalsePositiveRate", if (absentLookups <= 0L) 0.0 else falsePositives.toDouble / absentLookups)
        .append("lookupReductionPercent", if (inputRows == 0L) 0.0 else 100.0 * (inputRows - maybeIds.size) / inputRows)
        .append("newEventsWritten", written)
        .append("bloomMemoryBytes", bloom.estimatedMemoryBytes)
        .append("bloomInsertedIds", bloom.insertedItems)
        .append("bloomEstimatedFpp", bloom.estimatedFalsePositiveRate)
        .append("bloomTargetFpp", BloomTargetFpp)
        .append("processingMs", (System.nanoTime() - started) / 1000000.0)
      db.getCollection("bloom_metrics").replaceOne(Filters.eq("_id", metrics.getString("_id")), metrics, new ReplaceOptions().upsert(true))

      val state = new Document("_id", "global")
        .append("bits", new Binary(bloom.toBytes))
        .append("expectedItems", BloomExpectedItems)
        .append("targetFpp", BloomTargetFpp)
        .append("insertedUniqueIds", bloom.insertedItems)
        .append("estimatedMemoryBytes", bloom.estimatedMemoryBytes)
        .append("estimatedFpp", bloom.estimatedFalsePositiveRate)
        .append("updatedAt", new Date())
      bloomState.replaceOne(Filters.eq("_id", "global"), state, new ReplaceOptions().upsert(true))
    } finally client.close()
  }

  def upsertAggregates(batch: DataFrame, mongoUri: String, database: String): Unit = {
    batch.rdd.foreachPartition { rows =>
      val client = MongoClients.create(mongoUri)
      try {
        val collection = client.getDatabase(database).getCollection("sensor_aggregates")
        rows.foreach { row =>
          val window = row.getAs[Row]("window")
          val room = row.getAs[String]("roomId")
          val start = window.getAs[java.sql.Timestamp]("start")
          val end = window.getAs[java.sql.Timestamp]("end")
          val id = room + "-" + start.getTime
          val doc = new Document("_id", id)
            .append("roomId", room)
            .append("windowStart", new Date(start.getTime))
            .append("windowEnd", new Date(end.getTime))
            .append("avgTemperatureC", row.getAs[Double]("avgTemperatureC"))
            .append("minTemperatureC", row.getAs[Double]("minTemperatureC"))
            .append("maxTemperatureC", row.getAs[Double]("maxTemperatureC"))
            .append("avgHumidityPct", row.getAs[Double]("avgHumidityPct"))
            .append("readingCount", row.getAs[Long]("readingCount"))
            .append("updatedAt", new Date())
          collection.replaceOne(Filters.eq("_id", id), doc, new ReplaceOptions().upsert(true))
        }
      } finally client.close()
    }
  }

  def writeAlerts(batch: DataFrame, threshold: Double, mongoUri: String, database: String): Unit = {
    batch.rdd.foreachPartition { rows =>
      val client = MongoClients.create(mongoUri)
      try {
        val collection = client.getDatabase(database).getCollection("sensor_alerts")
        rows.foreach { row =>
          val id = row.getAs[String]("eventId")
          val timestamp = row.getAs[java.sql.Timestamp]("eventTime")
          val doc = new Document("_id", id)
            .append("eventId", id)
            .append("sensorId", row.getAs[Int]("sensorId"))
            .append("roomId", row.getAs[String]("roomId"))
            .append("temperatureC", row.getAs[Double]("temperatureC"))
            .append("thresholdC", threshold)
            .append("eventTime", new Date(timestamp.getTime))
            .append("createdAt", new Date())
            .append("severity", if (row.getAs[Double]("temperatureC") >= threshold + 3.0) "critical" else "warning")
          collection.replaceOne(Filters.eq("_id", id), doc, new ReplaceOptions().upsert(true))
        }
      } finally client.close()
    }
  }

  private def loadBloom(collection: MongoCollection[Document]): BloomFilter = {
    val state = collection.find(Filters.eq("_id", "global")).first()
    if (state == null) BloomFilter.create(BloomExpectedItems, BloomTargetFpp)
    else BloomFilter.fromBytes(state.get("bits").asInstanceOf[Binary].getData)
  }

  private def findExistingIds(collection: MongoCollection[Document], ids: Seq[String]): Set[String] = {
    if (ids.isEmpty) return Set.empty[String]
    val matches = scala.collection.mutable.Set.empty[String]
    ids.grouped(500).foreach { group =>
      val cursor = collection.find(Filters.in("_id", group: _*)).projection(new Document("_id", 1)).iterator()
      try while (cursor.hasNext) matches += cursor.next().getString("_id")
      finally cursor.close()
    }
    matches.toSet
  }

  private def writePartition(rows: Iterator[Row], mongoUri: String, database: String): Iterator[(Array[Byte], Long)] = {
    val client = MongoClients.create(mongoUri)
    try {
      val collection = client.getDatabase(database).getCollection(EventsCollection)
      val delta = BloomFilter.create(BloomExpectedItems, BloomTargetFpp)
      val writes = new ArrayList[WriteModel[Document]]()
      var count = 0L
      while (rows.hasNext) {
        val row = rows.next()
        val id = row.getAs[String]("eventId")
        val timestamp = row.getAs[java.sql.Timestamp]("eventTime")
        val document = new Document("_id", id)
          .append("eventId", id)
          .append("sensorId", row.getAs[Int]("sensorId"))
          .append("roomId", row.getAs[String]("roomId"))
          .append("temperatureC", row.getAs[Double]("temperatureC"))
          .append("humidityPct", row.getAs[Double]("humidityPct"))
          .append("eventTime", new Date(timestamp.getTime))
          .append("ingestedAt", new Date())
        writes.add(new ReplaceOneModel[Document](Filters.eq("_id", id), document, new ReplaceOptions().upsert(true)))
        delta.add(id)
        count += 1L
        if (writes.size() >= 500) flushWrites(collection, writes)
      }
      flushWrites(collection, writes)
      Iterator((delta.toBytes, count))
    } finally client.close()
  }

  private def flushWrites(collection: MongoCollection[Document], writes: ArrayList[WriteModel[Document]]): Unit = {
    if (!writes.isEmpty) {
      collection.bulkWrite(writes, new BulkWriteOptions().ordered(false))
      writes.clear()
    }
  }
}
