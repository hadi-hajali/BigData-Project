package edu.najah.iot

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.concurrent.{Executors, TimeUnit}
import scala.collection.mutable
import scala.util.Random

/** Offline dashboard preview. It exercises the same Bloom filter and exact
  * verification rule without requiring Docker, Kafka, Spark, or MongoDB.
  */
object LocalDemo {
  private case class Reading(
      eventId: String,
      at: Instant,
      room: String,
      sensor: Int,
      temperature: Double,
      humidity: Double,
      anomaly: Boolean
  )

  private val random = new Random(17L)
  private val recent = mutable.Queue.empty[Reading]
  private val exactIds = mutable.HashSet.empty[String]
  private val bloom = BloomFilter.create(20000L, 0.01)
  private var sequence = 0L
  private var rawEvents = 0L
  private var acceptedEvents = 0L
  private var duplicates = 0L
  private var bloomCandidates = 0L
  private var exactChecks = 0L
  private var falsePositives = 0L
  private var alerts = 0L

  def main(args: Array[String]): Unit = {
    if (args.headOption.contains("--render")) {
      (1 to 24).foreach(_ => generateReading())
      println(pageHtml)
      return
    }
    val port = args.headOption.map(_.toInt).getOrElse(8090)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0)
    server.createContext("/api/state", (exchange: HttpExchange) => respond(exchange, apiJson, "application/json; charset=utf-8"))
    server.createContext("/", (exchange: HttpExchange) => {
      if (exchange.getRequestURI.getPath == "/health") respond(exchange, "{\"status\":\"ok\"}", "application/json; charset=utf-8")
      else {
        try respond(exchange, pageHtml, "text/html; charset=utf-8")
        catch {
          case error: Throwable =>
            error.printStackTrace()
            respond(exchange, "Dashboard rendering failed: " + error.toString, "text/plain; charset=utf-8")
        }
      }
    })
    server.setExecutor(Executors.newCachedThreadPool())
    server.start()

    val generator = Executors.newSingleThreadScheduledExecutor()
    generator.scheduleAtFixedRate(new Runnable {
      override def run(): Unit = generateReading()
    }, 0L, 250L, TimeUnit.MILLISECONDS)
    println("Smart IoT offline preview listening at http://127.0.0.1:" + port)
    println("This preview uses a local simulator; Kafka, Spark, and MongoDB run in the Compose stack.")
  }

  private def generateReading(): Unit = synchronized {
    sequence += 1L
    rawEvents += 1L
    val repeated = sequence % 19L == 0L && recent.nonEmpty
    val reading = if (repeated) recent.last else {
      val sensor = ((sequence - 1L) % 100L).toInt + 1
      val room = "LAB-" + ((sensor - 1) / 25 + 1)
      val spike = sequence % 37L == 0L
      val temperature = (if (spike) 30.5 + random.nextDouble() * 4.0 else 20.0 + random.nextDouble() * 8.0)
      val humidity = 30.0 + random.nextDouble() * 45.0
      val lateness = if (sequence % 43L == 0L) 75L else 0L
      Reading("evt-" + UUID.randomUUID().toString, Instant.now().minusSeconds(lateness), room,
        sensor, temperature, humidity, temperature >= 30.0)
    }

    val maybeSeen = bloom.mightContain(reading.eventId)
    if (maybeSeen) {
      bloomCandidates += 1L
      exactChecks += 1L
      if (exactIds.contains(reading.eventId)) duplicates += 1L
      else falsePositives += 1L
    }

    // A negative Bloom result is definitely new. A positive result is only
    // suppressed after exact verification, so false positives never lose data.
    if (!maybeSeen || !exactIds.contains(reading.eventId)) {
      exactIds += reading.eventId
      bloom.add(reading.eventId)
      acceptedEvents += 1L
      if (reading.anomaly) alerts += 1L
      recent.enqueue(reading)
      while (recent.length > 160) recent.dequeue()
    }
  }

  private def respond(exchange: HttpExchange, body: String, contentType: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.getResponseHeaders.set("Cache-Control", "no-store")
    exchange.sendResponseHeaders(200, bytes.length.toLong)
    val output = exchange.getResponseBody
    try output.write(bytes) finally output.close()
  }

  private def apiJson: String = synchronized {
    val current = recent.toVector
    val latestTemp = current.lastOption.map(_.temperature).getOrElse(0.0)
    val avgTemp = if (current.isEmpty) 0.0 else current.map(_.temperature).sum / current.length
    val avgHumidity = if (current.isEmpty) 0.0 else current.map(_.humidity).sum / current.length
    """{"mode":"offline-preview","rawEvents":%d,"acceptedEvents":%d,"duplicates":%d,"alerts":%d,"bloomCandidates":%d,"exactChecks":%d,"falsePositives":%d,"bloomBytes":%d,"estimatedFpp":%.6f,"latestTemp":%.2f,"avgTemp":%.2f,"avgHumidity":%.2f}""".format(
      rawEvents, acceptedEvents, duplicates, alerts, bloomCandidates, exactChecks,
      falsePositives, bloom.estimatedMemoryBytes, bloom.estimatedFalsePositiveRate,
      latestTemp, avgTemp, avgHumidity)
  }

  private def pageHtml: String = synchronized {
    val readings = recent.toVector
    val temperatures = readings.map(_.temperature)
    val humidities = readings.map(_.humidity)
    val latest = readings.lastOption
    val averageTemp = if (temperatures.isEmpty) 0.0 else temperatures.sum / temperatures.size
    val averageHumidity = if (humidities.isEmpty) 0.0 else humidities.sum / humidities.size
    val rows = readings.takeRight(10).reverse.map { r =>
      "<tr><td>" + escape(r.room) + "</td><td>S-%03d</td><td>%.1f°C</td><td>%.1f%%</td><td>%s</td><td>%s</td></tr>".format(
        r.sensor, r.temperature, r.humidity, DateTimeFormatter.ISO_INSTANT.format(r.at),
        if (r.anomaly) "<span class='alert'>ALERT</span>" else "Normal")
    }.mkString("\n")
    """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="3">
<title>Smart IoT Lab Monitor</title><style>
*{box-sizing:border-box}body{margin:0;background:#f1f5f9;color:#172235;font:15px/1.5 Segoe UI,Arial,sans-serif}.wrap{max-width:1180px;margin:0 auto;padding:28px}.hero{background:linear-gradient(120deg,#0b2545,#124e78);color:white;border-radius:18px;padding:26px 30px;box-shadow:0 10px 28px #15304a22}.eyebrow{color:#a7d9ff;text-transform:uppercase;letter-spacing:.14em;font-size:11px;font-weight:700}.hero h1{margin:7px 0;font-size:30px}.hero p{margin:0;color:#d1e6f5}.pill{display:inline-block;margin-top:16px;padding:5px 10px;border-radius:999px;background:#fff2d7;color:#7a4a00;font-size:12px;font-weight:700}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin:18px 0}.card,.panel{background:#fff;border:1px solid #e1e8ef;border-radius:14px;padding:18px;box-shadow:0 3px 12px #17223508}.label{color:#65758a;font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:.07em}.value{font-size:28px;font-weight:750;margin-top:3px}.sub{color:#718198;font-size:12px}.cols{display:grid;grid-template-columns:1fr 1fr;gap:14px}.panel h2{font-size:17px;margin:0 0 12px}.chart{width:100%%;height:215px}.legend{font-size:12px;color:#62748a}.table{margin-top:14px;overflow:auto}.table h2{margin:0 0 10px}table{width:100%%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:9px 10px;border-bottom:1px solid #edf1f5;white-space:nowrap}th{color:#617188;font-size:11px;text-transform:uppercase;letter-spacing:.06em}.alert{color:#a32b2b;background:#fff0ee;padding:3px 7px;border-radius:99px;font-size:11px;font-weight:700}.foot{margin:16px 2px;color:#687b91;font-size:12px}@media(max-width:760px){.wrap{padding:14px}.grid{grid-template-columns:repeat(2,1fr)}.cols{grid-template-columns:1fr}.hero h1{font-size:24px}}
</style></head><body><div class="wrap">
<section class="hero"><div class="eyebrow">Big Data Engineering · Fall 2026</div><h1>Smart IoT Sensor Monitoring</h1><p>Near real-time room conditions, anomaly alerts, and probabilistic duplicate screening.</p><span class="pill">OFFLINE PREVIEW — simulated locally</span></section>
<section class="grid">
<div class="card"><div class="label">Unique readings</div><div class="value">%d</div><div class="sub">of %d generated messages</div></div>
<div class="card"><div class="label">Average temperature</div><div class="value">%.1f°C</div><div class="sub">latest %s · threshold 30°C</div></div>
<div class="card"><div class="label">Average humidity</div><div class="value">%.1f%%</div><div class="sub">last 160 accepted readings</div></div>
<div class="card"><div class="label">Anomaly alerts</div><div class="value">%d</div><div class="sub">temperature at or above 30°C</div></div>
</section>
<section class="cols"><div class="panel"><h2>Temperature trend</h2>%s<div class="legend">Readings use event time; the full Spark pipeline accepts late data within its configured watermark.</div></div>
<div class="panel"><h2>Humidity trend</h2>%s<div class="legend">The dashboard refreshes every three seconds.</div></div></section>
<section class="panel table"><h2>Recent readings</h2><table><thead><tr><th>Room</th><th>Sensor</th><th>Temperature</th><th>Humidity</th><th>Event time</th><th>Status</th></tr></thead><tbody>%s</tbody></table></section>
<section class="grid">
<div class="card"><div class="label">Bloom maybe-seen</div><div class="value">%d</div><div class="sub">candidates checked exactly</div></div>
<div class="card"><div class="label">False positives</div><div class="value">%d</div><div class="sub">kept after exact verification</div></div>
<div class="card"><div class="label">Bloom memory</div><div class="value">%d B</div><div class="sub">bit-array + header</div></div>
<div class="card"><div class="label">Estimated FPP</div><div class="value">%.2f%%</div><div class="sub">target 1.00%%; duplicates are never dropped by Bloom alone</div></div>
</section><div class="foot">Preview mode uses an in-process Scala simulator, Bloom filter, and exact set. The Docker Compose project runs Kafka, Spark Structured Streaming, MongoDB, and the persisted dashboard.</div></div></body></html>""".format(
      acceptedEvents, rawEvents, averageTemp, latest.map(r => "%.1f°C".format(r.temperature)).getOrElse("—"),
      averageHumidity, alerts, chart(temperatures, 18.0, 36.0, "#e26c4e", "°C"),
      chart(humidities, 20.0, 80.0, "#2876ad", "%"), rows, bloomCandidates,
      falsePositives, bloom.estimatedMemoryBytes, bloom.estimatedFalsePositiveRate * 100.0)
  }

  private def chart(values: Seq[Double], min: Double, max: Double, color: String, unit: String): String = {
    val data = values.takeRight(100)
    if (data.isEmpty) return "<div class='chart'></div>"
    val width = 560.0
    val height = 210.0
    val padding = 24.0
    val points = data.zipWithIndex.map { case (v, i) =>
      val x = padding + (width - 2 * padding) * i.toDouble / math.max(1, data.size - 1)
      val y = height - padding - (v - min) / (max - min) * (height - 2 * padding)
      "%.1f,%.1f".format(x, y.max(padding).min(height - padding))
    }.mkString(" ")
    val grid = (0 to 3).map { i =>
      val y = padding + (height - 2 * padding) * i / 3.0
      val label = max - (max - min) * i / 3.0
      "<line x1='%s' y1='%.1f' x2='%s' y2='%.1f' stroke='#e6edf3'/><text x='2' y='%.1f' fill='#718198' font-size='10'>%.0f%s</text>".format(
        padding, y, width - padding, y, y - 2, label, escape(unit))
    }.mkString
    "<svg class='chart' viewBox='0 0 560 210' role='img' aria-label='trend chart'>" + grid +
      "<polyline fill='none' stroke='" + color + "' stroke-width='3' stroke-linecap='round' stroke-linejoin='round' points='" + points + "'/>" +
      "</svg>"
  }

  private def escape(value: String): String = value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")
}
