package edu.najah.iot

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.errors.TopicExistsException
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Instant
import java.util.{Collections, Properties, UUID}
import java.util.concurrent.{ExecutionException, TimeUnit}
import scala.collection.JavaConverters._
import scala.util.Random

/** Scala source that generates realistic, replayable IoT readings for Kafka. */
object SensorSimulator {
  private case class Event(
      eventId: String,
      sensorId: Int,
      roomId: String,
      temperatureC: Double,
      humidityPct: Double,
      eventTime: String,
      sequence: Long
  )

  def main(args: Array[String]): Unit = {
    val brokers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    val topic = env("KAFKA_TOPIC", "sensor-readings")
    val rate = envInt("EVENTS_PER_SECOND", 20).max(1).min(50)
    val duplicatePercent = envInt("DUPLICATE_PERCENT", 4).max(0).min(30)
    val spikePercent = envInt("SPIKE_PERCENT", 3).max(0).min(50)
    val random = new Random(envLong("SIMULATOR_SEED", 20261126L))
    val mapper = new ObjectMapper()
    ensureTopic(brokers, topic)

    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    properties.put(ProducerConfig.LINGER_MS_CONFIG, "10")

    val producer = new KafkaProducer[String, String](properties)
    val recent = scala.collection.mutable.ArrayBuffer.empty[Event]
    var sequence = 0L
    var sent = 0L
    var lastSummary = System.nanoTime()
    val intervalNanos = TimeUnit.SECONDS.toNanos(1L) / rate
    println("Publishing to Kafka topic " + topic + " at " + rate + " events/second")

    try {
      while (true) {
        val start = System.nanoTime()
        sequence += 1L
        val isDuplicate = recent.nonEmpty && random.nextInt(100) < duplicatePercent
        val event = if (isDuplicate) recent(random.nextInt(recent.length)) else {
          val sensorId = random.nextInt(100) + 1
          val roomId = "LAB-" + (((sensorId - 1) / 25) + 1)
          val isSpike = random.nextInt(100) < spikePercent
          val temperature = if (isSpike) 30.0 + random.nextDouble() * 5.0 else 19.0 + random.nextDouble() * 9.0
          val humidity = 28.0 + random.nextDouble() * 48.0
          val secondsLate = if (random.nextInt(100) == 0) 180L else if (random.nextInt(100) < 8) 20L else 0L
          val value = Event(UUID.randomUUID().toString, sensorId, roomId,
            round1(temperature), round1(humidity), Instant.now().minusSeconds(secondsLate).toString, sequence)
          recent += value
          while (recent.length > 300) recent.remove(0)
          value
        }

        val json = mapper.createObjectNode()
        json.put("eventId", event.eventId)
        json.put("sensorId", event.sensorId)
        json.put("roomId", event.roomId)
        json.put("temperatureC", event.temperatureC)
        json.put("humidityPct", event.humidityPct)
        json.put("eventTime", event.eventTime)
        json.put("sequence", event.sequence)

        producer.send(new ProducerRecord[String, String](topic, event.sensorId.toString, mapper.writeValueAsString(json)))
        sent += 1L
        if (sent % 100L == 0L) producer.flush()
        val now = System.nanoTime()
        if (now - lastSummary >= TimeUnit.SECONDS.toNanos(10L)) {
          println("sent=" + sent + " topic=" + topic + " rate=" + rate + " msg/s")
          lastSummary = now
        }
        val remaining = intervalNanos - (System.nanoTime() - start)
        if (remaining > 0L) TimeUnit.NANOSECONDS.sleep(remaining)
      }
    } catch {
      case _: InterruptedException => Thread.currentThread().interrupt()
    } finally {
      producer.flush()
      producer.close()
    }
  }

  private def ensureTopic(brokers: String, topic: String): Unit = {
    val properties = new Properties()
    properties.put("bootstrap.servers", brokers)
    var attempts = 0
    while (attempts < 30) {
      attempts += 1
      try {
        val admin = AdminClient.create(properties)
        try admin.createTopics(Collections.singleton(new NewTopic(topic, 3, 1.toShort))).all().get(10, TimeUnit.SECONDS)
        finally admin.close()
        return
      } catch {
        case _: TopicExistsException => return
        case e: ExecutionException if e.getCause.isInstanceOf[TopicExistsException] => return
        case e: Exception if attempts < 30 =>
          println("Waiting for Kafka (" + attempts + "/30): " + e.getMessage)
          TimeUnit.SECONDS.sleep(2L)
      }
    }
    throw new IllegalStateException("Kafka did not become ready at " + brokers)
  }

  private def round1(value: Double): Double = math.rint(value * 10.0) / 10.0
  private def env(key: String, default: String): String = Option(System.getenv(key)).filter(_.nonEmpty).getOrElse(default)
  private def envInt(key: String, default: Int): Int = Option(System.getenv(key)).flatMap(v => scala.util.Try(v.toInt).toOption).getOrElse(default)
  private def envLong(key: String, default: Long): Long = Option(System.getenv(key)).flatMap(v => scala.util.Try(v.toLong).toOption).getOrElse(default)
}
