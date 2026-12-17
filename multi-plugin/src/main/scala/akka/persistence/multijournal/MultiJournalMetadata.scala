/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import java.nio.ByteBuffer
import java.util.Arrays

import akka.actor.ExtendedActorSystem
import akka.annotation.InternalApi
import akka.serialization.BaseSerializer
import akka.serialization.SerializerWithStringManifest

/**
 * INTERNAL API
 *
 * Saved with each event written by the multi-journal: the highest sequence number of the persistence ID in each journal
 * older than the one the event is written to.
 *
 * The journals are contiguous, from `firstJournalId`, and their sequence numbers never decrease. It is kept as one
 * array of primitives, as it is attached to every event.
 */
@InternalApi
private[multijournal] final class MultiJournalMetadata private (
    val firstJournalId: Int,
    private val highSeqNrs: Array[Long]) {
  def isEmpty: Boolean = highSeqNrs.length == 0

  /** The newest journal with a sequence number; meaningless when empty */
  def lastJournalId: Int = firstJournalId + highSeqNrs.length - 1

  def get(journalId: Int): Option[Long] =
    if (isEmpty || journalId < firstJournalId || journalId > lastJournalId) None
    else Some(highSeqNrs(journalId - firstJournalId))

  def maxSeqNrKnown: Option[Long] = if (isEmpty) None else Some(highSeqNrs(highSeqNrs.length - 1))

  def toMap: Map[Int, Long] =
    highSeqNrs.indices.iterator.map(i => (firstJournalId + i) -> highSeqNrs(i)).toMap

  override def equals(obj: Any): Boolean =
    obj match {
      case other: MultiJournalMetadata =>
        (isEmpty && other.isEmpty) ||
          (firstJournalId == other.firstJournalId && Arrays.equals(highSeqNrs, other.highSeqNrs))
      case _ => false
    }

  override def hashCode: Int = if (isEmpty) 0 else 31 * firstJournalId + Arrays.hashCode(highSeqNrs)

  override def toString: String =
    highSeqNrs.indices
      .map(i => s"${firstJournalId + i} -> ${highSeqNrs(i)}")
      .mkString("MultiJournalMetadata(", ", ", ")")

  private def toBinary: Array[Byte] = {
    val buffer = ByteBuffer.allocate(MultiJournalMetadata.EntrySize * highSeqNrs.length)
    highSeqNrs.indices.foreach { i =>
      buffer.putInt(firstJournalId + i)
      buffer.putLong(highSeqNrs(i))
    }
    buffer.array
  }
}

/** INTERNAL API */
@InternalApi
private[multijournal] object MultiJournalMetadata {

  /** Bytes per journal in the serialized form: the journal ID (int), then its highest sequence number (long) */
  private val EntrySize = 12

  val Empty = new MultiJournalMetadata(0, Array.emptyLongArray)

  /**
   * The highest sequence number in each journal. A journal missing between two others gets the sequence number of the
   * older one, as it holds no events for the persistence ID.
   *
   * @throws IllegalArgumentException
   *   if a journal ID is negative, or a newer journal has a lower sequence number than an older one
   */
  def apply(highSeqNrs: Map[Int, Long]): MultiJournalMetadata =
    if (highSeqNrs.isEmpty) Empty
    else {
      val first = highSeqNrs.keys.min
      val last = highSeqNrs.keys.max
      require(first >= 0, "journal IDs must be non-negative")
      val dense = new Array[Long](last - first + 1)
      (first to last).foldLeft(0L) { (previous, journalId) =>
        val seqNr = highSeqNrs.getOrElse(journalId, previous)
        require(seqNr >= previous, "sequence numbers must be (non-strictly) increasing")
        dense(journalId - first) = seqNr
        seqNr
      }
      new MultiJournalMetadata(first, dense)
    }

  final class Serializer(val system: ExtendedActorSystem) extends SerializerWithStringManifest with BaseSerializer {
    val Manifest = "MultiJournalMetadata"

    def manifest(o: AnyRef): String =
      o match {
        case _: MultiJournalMetadata => Manifest
        case _                       => throw new IllegalArgumentException(s"misregistered class ${o.getClass.getName}")
      }

    def toBinary(o: AnyRef): Array[Byte] =
      o match {
        case metadata: MultiJournalMetadata => metadata.toBinary
        case _ => throw new IllegalArgumentException(s"misregistered class ${o.getClass.getName}")
      }

    def fromBinary(bytes: Array[Byte], manifest: String): AnyRef =
      manifest match {
        case Manifest =>
          require(
            bytes.length % EntrySize == 0,
            s"$Manifest must be a multiple of $EntrySize bytes long, was ${bytes.length}")
          if (bytes.length == 0) Empty
          else {
            val buffer = ByteBuffer.wrap(bytes)
            val highSeqNrs = new Array[Long](bytes.length / EntrySize)
            val first = buffer.getInt(0)
            require(first >= 0, s"Negative journal ID found: [$first]")
            highSeqNrs.indices.foreach { i =>
              val journalId = buffer.getInt()
              val seqNr = buffer.getLong()
              require(journalId == first + i, s"Malformed $Manifest: journal ID [$journalId] at position [$i]")
              require(
                i == 0 || seqNr >= highSeqNrs(i - 1),
                s"Malformed $Manifest: sequence number [$seqNr] for journal [$journalId] is lower than for an older journal")
              highSeqNrs(i) = seqNr
            }
            new MultiJournalMetadata(first, highSeqNrs)
          }

        case _ => throw new IllegalArgumentException(s"misregistered manifest $manifest")
      }
  }
}
