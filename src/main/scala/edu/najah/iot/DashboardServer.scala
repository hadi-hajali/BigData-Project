package edu.najah.iot

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.mongodb.client.MongoClients
import com.mongodb.client.model.{Filters, Indexes, Sorts}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.bson.Document
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.{ArrayList, Date}
import scala.collection.JavaConverters._

/** Dashboard backend: one JSON endpoint over the MongoDB output collections plus a static page
 * (src/main/resources/dashboard.html) that renders everything in the browser. */
object DashboardServer {
  private val uri = env("MONGO_URI", "mongodb://iot:iotpass@mongodb:27017/?authSource=admin")
  private val database = env("MONGO_DATABASE", "smart_iot")
  private val threshold = envDouble("TEMPERATURE_THRESHOLD_C", 30.0)
  private val mapper = new ObjectMapper()
  private lazy val client = MongoClients.create(uri)

  private lazy val pageHtml: String = {
    val in = getClass.getResourceAsStream("/dashboard.html")
    if (in == null) "<h1>dashboard.html is missing from the jar</h1>"
    else try scala.io.Source.fromInputStream(in, "UTF-8").mkString finally in.close()
  }

  def main(args: Array[String]): Unit = {
    val port = args.headOption.map(_.toInt).getOrElse(env("DASHBOARD_PORT", "8080").toInt)
    ensureIndexes()
    val server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0)
    server.createContext("/health", (exchange: HttpExchange) => respond(exchange, 200, "ok", "text/plain; charset=utf-8"))
    server.createContext("/", (exchange: HttpExchange) => {
      val path = exchange.getRequestURI.getPath
      try {
        path match {
          case "/api/data"    => respond(exchange, 200, buildData(), "application/json; charset=utf-8")
          case "/api/summary" => respond(exchange, 200, summaryJson, "application/json; charset=utf-8")
          case "/" | "/index.html" => respond(exchange, 200, pageHtml, "text/html; charset=utf-8")
          case _              => respond(exchange, 404, "not found", "text/plain; charset=utf-8")
        }
      } catch {
        case e: Exception =>
          respond(exchange, 500, mapper.createObjectNode().put("error", String.valueOf(e.getMessage)).toString, "application/json; charset=utf-8")
      }
    })
    server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool())
    server.start()
    println("Smart IoT dashboard listening on port " + port)
  }

  /** Indexes keep the 3-second polling cheap when the collections grow. */
  private def ensureIndexes(): Unit = {
    try {
      val db = client.getDatabase(database)
      db.getCollection("sensor_events").createIndex(Indexes.descending("eventTime"))
      db.getCollection("sensor_events").createIndex(Indexes.descending("ingestedAt"))
      db.getCollection("sensor_alerts").createIndex(Indexes.descending("eventTime"))
      db.getCollection("sensor_alerts").createIndex(Indexes.descending("createdAt"))
      db.getCollection("sensor_aggregates").createIndex(Indexes.descending("windowStart"))
      db.getCollection("bloom_metrics").createIndex(Indexes.descending("processedAt"))
      db.getCollection("batch_insights").createIndex(Indexes.descending("computedAt"))
    } catch {
      case e: Exception => println("Index setup skipped: " + e.getMessage)
    }
  }

  private def buildData(): String = {
    val db = client.getDatabase(database)
    val now = new Date()
    val root = mapper.createObjectNode()
    root.put("serverTime", now.toInstant.toString)
    root.put("threshold", threshold)

    val events = db.getCollection("sensor_events")
    val alerts = db.getCollection("sensor_alerts")
    val aggregates = db.getCollection("sensor_aggregates")
    val batchCol = db.getCollection("batch_insights")

    val totals = root.putObject("totals")
    totals.put("events", events.estimatedDocumentCount())
    totals.put("alerts", alerts.estimatedDocumentCount())
    totals.put("windows", aggregates.estimatedDocumentCount())
    totals.put("batchInsights", batchCol.estimatedDocumentCount())
    totals.put("alertsLast10m", alerts.countDocuments(Filters.gte("createdAt", new Date(now.getTime - 600000L))))

    val rate = root.putObject("rate")
    rate.put("eventsPerSecond", events.countDocuments(Filters.gte("ingestedAt", new Date(now.getTime - 60000L))) / 60.0)
    val lastEvent = events.find().sort(Sorts.descending("ingestedAt")).limit(1).first()
    putDate(rate, "lastEventAt", if (lastEvent == null) null else lastEvent.getDate("ingestedAt"))

    // Latest readings
    val recent = root.putArray("recent")
    events.find().sort(Sorts.descending("eventTime")).limit(14).into(new ArrayList[Document]()).asScala.foreach { d =>
      val o = recent.addObject()
      o.put("roomId", str(d, "roomId"))
      o.put("sensorId", num(d, "sensorId").toInt)
      o.put("temperatureC", num(d, "temperatureC"))
      o.put("humidityPct", num(d, "humidityPct"))
      putDate(o, "eventTime", d.getDate("eventTime"))
    }

    // Alerts
    val alertArr = root.putArray("alerts")
    alerts.find().sort(Sorts.descending("eventTime")).limit(14).into(new ArrayList[Document]()).asScala.foreach { d =>
      val o = alertArr.addObject()
      o.put("eventId", str(d, "eventId"))
      o.put("roomId", str(d, "roomId"))
      o.put("sensorId", num(d, "sensorId").toInt)
      o.put("temperatureC", num(d, "temperatureC"))
      o.put("severity", str(d, "severity"))
      putDate(o, "eventTime", d.getDate("eventTime"))
    }

    // Room windows: latest ~2 minutes weighted by reading count, plus a series for the charts
    val rooms = root.putArray("rooms")
    val aggDocs = aggregates.find().sort(Sorts.descending("windowStart")).limit(400)
      .into(new ArrayList[Document]()).asScala.toVector
    aggDocs.groupBy(d => str(d, "roomId")).toVector.sortBy(_._1).foreach { case (room, docs) =>
      val latest = docs.take(2)
      val n = latest.map(d => num(d, "readingCount")).sum
      def weighted(key: String): Double =
        if (n <= 0) 0.0 else latest.map(d => num(d, key) * num(d, "readingCount")).sum / n
      val o = rooms.addObject()
      o.put("roomId", room)
      o.put("avgTemperatureC", weighted("avgTemperatureC"))
      o.put("maxTemperatureC", latest.map(d => num(d, "maxTemperatureC")).max)
      o.put("avgHumidityPct", weighted("avgHumidityPct"))
      o.put("readings", n.toLong)
      putDate(o, "windowStart", docs.head.getDate("windowStart"))
      val series = o.putArray("series")
      docs.take(40).reverse.foreach { d =>
        val s = series.addObject()
        s.put("t", d.getDate("windowStart").getTime)
        s.put("avg", num(d, "avgTemperatureC"))
        s.put("max", num(d, "maxTemperatureC"))
        s.put("hum", num(d, "avgHumidityPct"))
        s.put("n", num(d, "readingCount").toLong)
      }
    }

    // Bloom filter state (without the large bit array) and per-batch metrics
    val bloom = root.putObject("bloom")
    val state = db.getCollection("bloom_state").find(Filters.eq("_id", "global"))
      .projection(new Document("bits", 0)).first()
    if (state == null) bloom.putNull("state")
    else {
      val s = bloom.putObject("state")
      s.put("expectedItems", num(state, "expectedItems").toLong)
      s.put("targetFpp", num(state, "targetFpp"))
      s.put("insertedUniqueIds", num(state, "insertedUniqueIds").toLong)
      s.put("estimatedMemoryBytes", num(state, "estimatedMemoryBytes").toLong)
      s.put("estimatedFpp", num(state, "estimatedFpp"))
    }
    val metrics = bloom.putArray("metrics")
    db.getCollection("bloom_metrics").find().sort(Sorts.descending("processedAt")).limit(30)
      .into(new ArrayList[Document]()).asScala.toVector.reverse.foreach { d =>
        val o = metrics.addObject()
        o.put("batchId", num(d, "batchId").toLong)
        putDate(o, "processedAt", d.getDate("processedAt"))
        o.put("inputUniqueRows", num(d, "inputUniqueRows").toLong)
        o.put("candidates", num(d, "bloomPositiveCandidates").toLong)
        o.put("falsePositives", num(d, "falsePositives").toLong)
        o.put("exactDuplicateMatches", num(d, "exactDuplicateMatches").toLong)
        o.put("lookupReductionPercent", num(d, "lookupReductionPercent"))
        o.put("observedFalsePositiveRate", num(d, "observedFalsePositiveRate"))
        o.put("processingMs", num(d, "processingMs"))
      }

    // Latest Spark SQL batch run
    val batch = root.putObject("batch")
    val roomSummary = batch.putArray("roomSummary")
    val hotRooms = batch.putArray("hotRooms")
    val hourly = batch.putArray("hourly")
    val latestInsight = batchCol.find().sort(Sorts.descending("computedAt")).limit(1).first()
    if (latestInsight != null) {
      val runId = str(latestInsight, "runId")
      batch.put("runId", runId)
      putDate(batch, "computedAt", latestInsight.getDate("computedAt"))
      batchCol.find(Filters.eq("runId", runId)).limit(500).into(new ArrayList[Document]()).asScala.foreach { d =>
        val payload = try mapper.readTree(str(d, "payload")) catch { case _: Exception => null }
        if (payload != null && payload.isObject) {
          val o = payload.asInstanceOf[ObjectNode]
          o.put("key", str(d, "insightKey"))
          str(d, "insightType") match {
            case "room-summary" => roomSummary.add(o)
            case "hot-room"     => hotRooms.add(o)
            case "hourly-trend" => hourly.add(o)
            case _              => ()
          }
        }
      }
    }
    root.toString
  }

  private def summaryJson: String = {
    val db = client.getDatabase(database)
    val metrics = db.getCollection("bloom_metrics").find().sort(Sorts.descending("processedAt")).first()
    val bloom = db.getCollection("bloom_state").find(new Document("_id", "global")).projection(new Document("bits", 0)).first()
    val o = mapper.createObjectNode()
    o.put("events", db.getCollection("sensor_events").estimatedDocumentCount())
    o.put("alerts", db.getCollection("sensor_alerts").estimatedDocumentCount())
    o.put("falsePositives", if (metrics == null) 0L else num(metrics, "falsePositives").toLong)
    o.put("bloomMemoryBytes", if (bloom == null) 0L else num(bloom, "estimatedMemoryBytes").toLong)
    o.put("estimatedFpp", if (bloom == null) 0.0 else num(bloom, "estimatedFpp"))
    o.put("lookupReductionPercent", if (metrics == null) 0.0 else num(metrics, "lookupReductionPercent"))
    o.toString
  }

  private def num(d: Document, key: String): Double = d.get(key) match {
    case n: Number => n.doubleValue()
    case _         => 0.0
  }
  private def str(d: Document, key: String): String = Option(d.get(key)).map(_.toString).getOrElse("")
  private def putDate(node: ObjectNode, key: String, date: Date): Unit =
    if (date == null) node.putNull(key) else node.put(key, date.toInstant.toString)

  private def respond(exchange: HttpExchange, status: Int, body: String, contentType: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.getResponseHeaders.set("Cache-Control", "no-store")
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    val out = exchange.getResponseBody
    try out.write(bytes) finally out.close()
  }
  private def env(key: String, default: String): String = Option(System.getenv(key)).filter(_.nonEmpty).getOrElse(default)
  private def envDouble(key: String, default: Double): Double =
    Option(System.getenv(key)).flatMap(v => scala.util.Try(v.toDouble).toOption).getOrElse(default)
}