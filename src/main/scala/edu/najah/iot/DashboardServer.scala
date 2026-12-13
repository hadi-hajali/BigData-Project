package edu.najah.iot

import com.mongodb.client.MongoClients
import com.mongodb.client.model.Sorts
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.bson.Document
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.{ArrayList, Date}
import scala.collection.JavaConverters._

/** Server-rendered local dashboard backed by the MongoDB output collections. */
object DashboardServer {
  private val uri = env("MONGO_URI", "mongodb://iot:iotpass@mongodb:27017/?authSource=admin")
  private val database = env("MONGO_DATABASE", "smart_iot")

  def main(args: Array[String]): Unit = {
    val port = args.headOption.map(_.toInt).getOrElse(env("DASHBOARD_PORT", "8080").toInt)
    val server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0)
    server.createContext("/health", (exchange: HttpExchange) => respond(exchange, "ok", "text/plain; charset=utf-8"))
    server.createContext("/", (exchange: HttpExchange) => {
      if (exchange.getRequestURI.getPath == "/api/summary") respond(exchange, summaryJson, "application/json; charset=utf-8")
      else respond(exchange, renderPage(), "text/html; charset=utf-8")
    })
    server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool())
    server.start()
    println("Smart IoT dashboard listening on port " + port)
  }

  private def renderPage(): String = {
    val client = MongoClients.create(uri)
    try {
      val db = client.getDatabase(database)
      val events = db.getCollection("sensor_events")
        .find().sort(Sorts.descending("eventTime")).limit(160).into(new ArrayList[Document]()).asScala.toVector.reverse
      val alerts = db.getCollection("sensor_alerts")
        .find().sort(Sorts.descending("eventTime")).limit(12).into(new ArrayList[Document]()).asScala.toVector
      val aggregateRows = db.getCollection("sensor_aggregates")
        .find().sort(Sorts.descending("windowStart")).limit(12).into(new ArrayList[Document]()).asScala.toVector
      val batchRows = db.getCollection("batch_insights")
        .find().sort(Sorts.descending("computedAt")).limit(12).into(new ArrayList[Document]()).asScala.toVector
      val latestMetrics = db.getCollection("bloom_metrics").find()
        .sort(Sorts.descending("processedAt")).first()
      val bloom = db.getCollection("bloom_state").find(new Document("_id", "global")).first()

      val eventCount = db.getCollection("sensor_events").countDocuments()
      val alertCount = db.getCollection("sensor_alerts").countDocuments()
      val temperatureValues = events.map(_.getDouble("temperatureC").doubleValue())
      val humidityValues = events.map(_.getDouble("humidityPct").doubleValue())
      val averageTemperature = average(temperatureValues)
      val averageHumidity = average(humidityValues)
      val recentEvents = events.takeRight(10).reverse.map { doc =>
        val alert = doc.getDouble("temperatureC") >= 30.0
        "<tr><td>" + escape(doc.getString("roomId")) + "</td><td>S-%03d</td><td>%.1f°C</td><td>%.1f%%</td><td>%s</td><td>%s</td></tr>".format(
          doc.getInteger("sensorId"), doc.getDouble("temperatureC"), doc.getDouble("humidityPct"),
          instant(doc.getDate("eventTime")), if (alert) "<span class='alert'>ALERT</span>" else "Normal")
      }.mkString
      val aggregateHtml = if (aggregateRows.isEmpty) "<tr><td colspan='6'>Waiting for the first completed event-time window.</td></tr>" else aggregateRows.map { doc =>
        "<tr><td>" + escape(doc.getString("roomId")) + "</td><td>" + instant(doc.getDate("windowStart")) +
          "</td><td>%.1f°C</td><td>%.1f°C</td><td>%.1f%%</td><td>%d</td></tr>".format(
            doc.getDouble("avgTemperatureC"), doc.getDouble("maxTemperatureC"), doc.getDouble("avgHumidityPct"), doc.getLong("readingCount"))
      }.mkString
      val batchHtml = if (batchRows.isEmpty) "<tr><td colspan='4'>The scheduled Spark SQL batch query will populate this table.</td></tr>" else batchRows.map { doc =>
        "<tr><td>" + escape(doc.getString("insightType")) + "</td><td>" + escape(doc.getString("insightKey")) +
          "</td><td><code>" + escape(doc.getString("payload")) + "</code></td><td>" + instant(doc.getDate("computedAt")) + "</td></tr>"
      }.mkString
      val falsePositiveCount = longMetric(latestMetrics, "falsePositives")
      val comparisonCount = longMetric(latestMetrics, "exactComparisonsWithBloom")
      val reduction = numberMetric(latestMetrics, "lookupReductionPercent")
      val fpp = numberMetric(bloom, "estimatedFpp") * 100.0
      val bloomBytes = longMetric(bloom, "estimatedMemoryBytes")

      """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="5"><title>Smart IoT Lab Monitor</title>
<style>*{box-sizing:border-box}body{margin:0;background:#f1f5f9;color:#172235;font:15px/1.5 Segoe UI,Arial,sans-serif}.wrap{max-width:1180px;margin:0 auto;padding:28px}.hero{background:linear-gradient(120deg,#0b2545,#124e78);color:white;border-radius:18px;padding:26px 30px;box-shadow:0 10px 28px #15304a22}.eyebrow{color:#a7d9ff;text-transform:uppercase;letter-spacing:.14em;font-size:11px;font-weight:700}.hero h1{margin:7px 0;font-size:30px}.hero p{margin:0;color:#d1e6f5}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin:18px 0}.card,.panel{background:#fff;border:1px solid #e1e8ef;border-radius:14px;padding:18px;box-shadow:0 3px 12px #17223508}.label{color:#65758a;font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:.07em}.value{font-size:28px;font-weight:750;margin-top:3px}.sub{color:#718198;font-size:12px}.cols{display:grid;grid-template-columns:1fr 1fr;gap:14px}.panel h2{font-size:17px;margin:0 0 12px}.chart{width:100%%;height:215px}.table{margin-top:14px;overflow:auto}.table h2{margin:0 0 10px}table{width:100%%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:9px 10px;border-bottom:1px solid #edf1f5;white-space:nowrap}th{color:#617188;font-size:11px;text-transform:uppercase;letter-spacing:.06em}.alert{color:#a32b2b;background:#fff0ee;padding:3px 7px;border-radius:99px;font-size:11px;font-weight:700}.foot{margin:16px 2px;color:#687b91;font-size:12px}@media(max-width:760px){.wrap{padding:14px}.grid{grid-template-columns:repeat(2,1fr)}.cols{grid-template-columns:1fr}.hero h1{font-size:24px}}</style></head><body><div class="wrap">
<section class="hero"><div class="eyebrow">Big Data Engineering · Fall 2026</div><h1>Smart IoT Sensor Monitoring</h1><p>Kafka events · Spark watermarked processing · MongoDB persistence</p></section>
<section class="grid"><div class="card"><div class="label">Stored readings</div><div class="value">%d</div><div class="sub">unique event IDs</div></div><div class="card"><div class="label">Mean temperature</div><div class="value">%.1f°C</div><div class="sub">latest %s · threshold 30°C</div></div><div class="card"><div class="label">Mean humidity</div><div class="value">%.1f%%</div><div class="sub">last 160 readings</div></div><div class="card"><div class="label">Temperature alerts</div><div class="value">%d</div><div class="sub">stored alert events</div></div></section>
<section class="cols"><div class="panel"><h2>Temperature trend</h2>%s</div><div class="panel"><h2>Humidity trend</h2>%s</div></section>
<section class="panel table"><h2>Room-level one-minute windows</h2><table><thead><tr><th>Room</th><th>Window starts</th><th>Average</th><th>Maximum</th><th>Humidity avg.</th><th>Readings</th></tr></thead><tbody>%s</tbody></table></section>
<section class="panel table"><h2>Scheduled Spark SQL batch insights</h2><table><thead><tr><th>Query</th><th>Key</th><th>Result payload</th><th>Computed at</th></tr></thead><tbody>%s</tbody></table></section>
<section class="panel table"><h2>Recent readings</h2><table><thead><tr><th>Room</th><th>Sensor</th><th>Temperature</th><th>Humidity</th><th>Event time</th><th>Status</th></tr></thead><tbody>%s</tbody></table></section>
<section class="grid"><div class="card"><div class="label">Bloom exact candidates</div><div class="value">%d</div><div class="sub">in latest Spark microbatch</div></div><div class="card"><div class="label">False positives</div><div class="value">%d</div><div class="sub">kept after MongoDB exact check</div></div><div class="card"><div class="label">Bloom memory</div><div class="value">%d B</div><div class="sub">persisted bit array and header</div></div><div class="card"><div class="label">Estimated Bloom FPP</div><div class="value">%.2f%%</div><div class="sub">exact lookup reduction %.1f%% in latest batch</div></div></section>
<div class="foot">Refreshes every five seconds. Event IDs are exact-verified in MongoDB whenever the Bloom filter reports “possibly present.” Spark Structured Streaming maintains a two-minute watermark for late data and bounded duplicate state.</div></div></body></html>""".format(
        eventCount, averageTemperature, events.lastOption.map(d => "%.1f°C".format(d.getDouble("temperatureC"))).getOrElse("—"),
        averageHumidity, alertCount, chart(temperatureValues, 18.0, 36.0, "#e26c4e", "°C"),
        chart(humidityValues, 20.0, 80.0, "#2876ad", "%"), aggregateHtml, batchHtml, recentEvents,
        comparisonCount, falsePositiveCount, bloomBytes, fpp, reduction)
    } finally client.close()
  }

  private def summaryJson: String = {
    val client = MongoClients.create(uri)
    try {
      val db = client.getDatabase(database)
      val metrics = db.getCollection("bloom_metrics").find().sort(Sorts.descending("processedAt")).first()
      val bloom = db.getCollection("bloom_state").find(new Document("_id", "global")).first()
      """{"events":%d,"alerts":%d,"falsePositives":%d,"bloomMemoryBytes":%d,"estimatedFpp":%.6f,"lookupReductionPercent":%.3f}""".format(
        db.getCollection("sensor_events").countDocuments(), db.getCollection("sensor_alerts").countDocuments(),
        longMetric(metrics, "falsePositives"), longMetric(bloom, "estimatedMemoryBytes"),
        numberMetric(bloom, "estimatedFpp"), numberMetric(metrics, "lookupReductionPercent"))
    } finally client.close()
  }

  private def chart(values: Seq[Double], min: Double, max: Double, color: String, unit: String): String = {
    if (values.isEmpty) return "<div class='chart'>Waiting for readings…</div>"
    val data = values.takeRight(100)
    val width = 560.0
    val height = 210.0
    val padding = 24.0
    val points = data.zipWithIndex.map { case (value, index) =>
      val x = padding + (width - 2 * padding) * index.toDouble / math.max(1, data.size - 1)
      val y = height - padding - (value - min) / (max - min) * (height - 2 * padding)
      "%.1f,%.1f".format(x, y.max(padding).min(height - padding))
    }.mkString(" ")
    val grid = (0 to 3).map { i =>
      val y = padding + (height - 2 * padding) * i / 3.0
      val label = max - (max - min) * i / 3.0
      "<line x1='24' y1='%.1f' x2='536' y2='%.1f' stroke='#e6edf3'/><text x='2' y='%.1f' fill='#718198' font-size='10'>%.0f%s</text>".format(y, y, y - 2, label, escape(unit))
    }.mkString
    "<svg class='chart' viewBox='0 0 560 210' role='img' aria-label='trend chart'>" + grid +
      "<polyline fill='none' stroke='" + color + "' stroke-width='3' stroke-linecap='round' stroke-linejoin='round' points='" + points + "'/></svg>"
  }

  private def average(values: Seq[Double]): Double = if (values.isEmpty) 0.0 else values.sum / values.size
  private def instant(date: Date): String = if (date == null) "-" else java.time.format.DateTimeFormatter.ISO_INSTANT.format(date.toInstant)
  private def longMetric(doc: Document, key: String): Long = if (doc == null || doc.get(key) == null) 0L else doc.get(key).asInstanceOf[Number].longValue()
  private def numberMetric(doc: Document, key: String): Double = if (doc == null || doc.get(key) == null) 0.0 else doc.get(key).asInstanceOf[Number].doubleValue()
  private def escape(value: String): String = Option(value).getOrElse("").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")
  private def respond(exchange: HttpExchange, body: String, contentType: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.getResponseHeaders.set("Cache-Control", "no-store")
    exchange.sendResponseHeaders(200, bytes.length.toLong)
    val out = exchange.getResponseBody
    try out.write(bytes) finally out.close()
  }
  private def env(key: String, default: String): String = Option(System.getenv(key)).filter(_.nonEmpty).getOrElse(default)
}
