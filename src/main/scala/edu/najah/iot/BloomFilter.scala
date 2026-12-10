package edu.najah.iot

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.Base64

/** A serializable Bloom filter with deterministic double hashing.
  *
  * The filter only answers "definitely absent" or "possibly present". Callers
  * must verify positive matches against the exact MongoDB event key before
  * suppressing a reading.
  */
final class BloomFilter private (
    val bitCount: Int,
    val hashCount: Int,
    val expectedItems: Long,
    val targetFalsePositiveRate: Double,
    private val words: Array[Long],
    private var insertedCount: Long
) extends Serializable {

  def add(value: String): Unit = {
    require(value != null, "Bloom filter keys cannot be null")
    val (h1, h2) = BloomFilter.hashPair(value)
    var i = 0
    while (i < hashCount) {
      val index = java.lang.Math.floorMod(h1 + i.toLong * h2, bitCount.toLong).toInt
      words(index >>> 6) |= (1L << (index & 63))
      i += 1
    }
    insertedCount += 1L
  }

  def mightContain(value: String): Boolean = {
    if (value == null) return false
    val (h1, h2) = BloomFilter.hashPair(value)
    var i = 0
    while (i < hashCount) {
      val index = java.lang.Math.floorMod(h1 + i.toLong * h2, bitCount.toLong).toInt
      if ((words(index >>> 6) & (1L << (index & 63))) == 0L) return false
      i += 1
    }
    true
  }

  def mergeInPlace(other: BloomFilter): Unit = {
    require(bitCount == other.bitCount && hashCount == other.hashCount,
      "Only Bloom filters with matching dimensions can be merged")
    var i = 0
    while (i < words.length) {
      words(i) |= other.words(i)
      i += 1
    }
    insertedCount += other.insertedCount
  }

  def insertedItems: Long = insertedCount
  def estimatedMemoryBytes: Long = words.length.toLong * 8L + 20L

  def estimatedFalsePositiveRate: Double = {
    val fill = 1.0 - math.exp(-hashCount.toDouble * insertedCount.toDouble / bitCount.toDouble)
    math.pow(fill, hashCount.toDouble)
  }

  def toBytes: Array[Byte] = {
    val buffer = ByteBuffer.allocate(20 + words.length * 8)
    buffer.putInt(BloomFilter.Magic)
    buffer.putInt(bitCount)
    buffer.putInt(hashCount)
    buffer.putLong(insertedCount)
    words.foreach(buffer.putLong)
    buffer.array()
  }

  def toBase64: String = Base64.getEncoder.encodeToString(toBytes)
}

object BloomFilter {
  private val Magic = 0x53494F54 // "SIOT"
  private val SeedOne = 0x9747b28cL
  private val SeedTwo = 0x5bd1e995L

  def create(expectedItems: Long, falsePositiveRate: Double): BloomFilter = {
    require(expectedItems > 0L, "expectedItems must be positive")
    require(falsePositiveRate > 0.0 && falsePositiveRate < 1.0,
      "falsePositiveRate must be between 0 and 1")
    val m = math.ceil(-expectedItems.toDouble * math.log(falsePositiveRate) /
      (math.log(2.0) * math.log(2.0))).toLong
    val bitCount = math.max(64L, m).min(Int.MaxValue.toLong - 64L).toInt
    val k = math.max(1, math.round(bitCount.toDouble / expectedItems.toDouble * math.log(2.0)).toInt)
    new BloomFilter(bitCount, k, expectedItems, falsePositiveRate,
      new Array[Long]((bitCount + 63) >>> 6), 0L)
  }

  def fromBytes(bytes: Array[Byte]): BloomFilter = {
    require(bytes != null && bytes.length >= 20, "Invalid Bloom filter state")
    val buffer = ByteBuffer.wrap(bytes)
    require(buffer.getInt() == Magic, "Unrecognized Bloom filter state")
    val bitCount = buffer.getInt()
    val hashCount = buffer.getInt()
    val inserted = buffer.getLong()
    require(bitCount > 0 && hashCount > 0 && bytes.length == 20 + ((bitCount + 63) >>> 6) * 8,
      "Invalid Bloom filter dimensions")
    val words = new Array[Long]((bitCount + 63) >>> 6)
    var i = 0
    while (i < words.length) {
      words(i) = buffer.getLong()
      i += 1
    }
    // The target rate and expected capacity are metadata used for reporting.
    new BloomFilter(bitCount, hashCount, 0L, 0.01, words, inserted)
  }

  def fromBase64(value: String): BloomFilter = fromBytes(Base64.getDecoder.decode(value))

  private[iot] def hashPair(value: String): (Long, Long) = {
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    val first = murmur64(bytes, SeedOne)
    val second = murmur64(bytes, SeedTwo) | 1L
    (first, second)
  }

  // Murmur-style 64-bit finalizer and byte mixer. The same key always maps to
  // the same pair on every JVM, which is required when executors share a filter.
  private def murmur64(bytes: Array[Byte], seed: Long): Long = {
    var hash = seed ^ (bytes.length.toLong * 0xc6a4a7935bd1e995L)
    var i = 0
    while (i + 8 <= bytes.length) {
      var block = 0L
      var j = 0
      while (j < 8) {
        block |= (bytes(i + j).toLong & 0xffL) << (j * 8)
        j += 1
      }
      block *= 0xc6a4a7935bd1e995L
      block ^= block >>> 47
      block *= 0xc6a4a7935bd1e995L
      hash ^= block
      hash *= 0xc6a4a7935bd1e995L
      i += 8
    }
    var tail = 0L
    var shift = 0
    while (i < bytes.length) {
      tail |= (bytes(i).toLong & 0xffL) << shift
      shift += 8
      i += 1
    }
    if (shift > 0) {
      hash ^= tail
      hash *= 0xc6a4a7935bd1e995L
    }
    hash ^= hash >>> 47
    hash *= 0xc6a4a7935bd1e995L
    hash ^= hash >>> 47
    hash
  }
}
