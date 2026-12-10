package edu.najah.iot

import java.nio.charset.StandardCharsets
import java.util.HashSet

/** Deterministic local benchmark for the approximate membership layer. */
object BloomBenchmark {
  def main(args: Array[String]): Unit = {
    val insertedCount = args.headOption.map(_.toInt).getOrElse(100000)
    val duplicateQueries = insertedCount / 20
    val absentQueries = insertedCount
    val filter = BloomFilter.create(insertedCount.toLong, 0.01)
    val exact = new HashSet[String](insertedCount * 2)
    var exactKeyBytes = 0L
    var i = 0
    while (i < insertedCount) {
      val id = eventId(i)
      exact.add(id)
      exactKeyBytes += id.getBytes(StandardCharsets.UTF_8).length.toLong
      filter.add(id)
      i += 1
    }

    val duplicateIds = Array.tabulate(duplicateQueries)(i => eventId((i * 7919) % insertedCount))
    val absentIds = Array.tabulate(absentQueries)(i => "absent-" + eventId(i + insertedCount + 1000))
    val queries = duplicateIds ++ absentIds

    var exactStart = System.nanoTime()
    var exactFound = 0
    i = 0
    while (i < queries.length) {
      if (exact.contains(queries(i))) exactFound += 1
      i += 1
    }
    val exactNanos = System.nanoTime() - exactStart

    var candidateCount = 0
    var truePositiveCount = 0
    var falsePositiveCount = 0
    var falseNegativeCount = 0
    val bloomStart = System.nanoTime()
    i = 0
    while (i < queries.length) {
      val id = queries(i)
      if (filter.mightContain(id)) {
        candidateCount += 1
        if (exact.contains(id)) truePositiveCount += 1
        else falsePositiveCount += 1
      } else if (exact.contains(id)) {
        falseNegativeCount += 1
      }
      i += 1
    }
    val bloomNanos = System.nanoTime() - bloomStart

    val fpp = if (absentQueries == 0) 0.0 else falsePositiveCount.toDouble / absentQueries
    val reduction = if (queries.isEmpty) 0.0 else 1.0 - candidateCount.toDouble / queries.length
    val bloomBytes = filter.estimatedMemoryBytes
    val ratio = if (bloomBytes == 0L) 0.0 else exactKeyBytes.toDouble / bloomBytes
    println("Smart IoT Bloom benchmark (synthetic, deterministic IDs)")
    println("inserted_unique=" + insertedCount)
    println("duplicate_queries=" + duplicateQueries)
    println("absent_queries=" + absentQueries)
    println("exact_memberships_found=" + exactFound)
    println("bloom_candidates_sent_to_exact_lookup=" + candidateCount)
    println("bloom_true_positives=" + truePositiveCount)
    println("bloom_false_positives=" + falsePositiveCount)
    println("bloom_false_negatives=" + falseNegativeCount)
    println("observed_false_positive_rate=" + fpp)
    println("exact_lookup_reduction_percent=" + (reduction * 100.0))
    println("bloom_memory_bytes=" + bloomBytes)
    println("exact_utf8_key_bytes_lower_bound=" + exactKeyBytes)
    println("exact_key_payload_to_bloom_memory_ratio=" + ratio)
    println("estimated_bloom_false_positive_rate=" + filter.estimatedFalsePositiveRate)
    println("exact_query_time_ms=" + (exactNanos / 1000000.0))
    println("bloom_plus_candidate_exact_time_ms=" + (bloomNanos / 1000000.0))
  }

  private def eventId(index: Int): String = "evt-" + ("0" * math.max(0, 12 - index.toString.length)) + index
}
