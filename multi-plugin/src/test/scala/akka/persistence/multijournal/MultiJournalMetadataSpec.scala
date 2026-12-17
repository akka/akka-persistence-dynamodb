/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream

import akka.actor.ActorSystem
import akka.actor.ExtendedActorSystem
import org.scalatest.BeforeAndAfterAll
import org.scalatest.OptionValues
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class MultiJournalMetadataSpec
    extends AnyWordSpec
    with BeforeAndAfterAll
    with Matchers
    with OptionValues
    with ScalaFutures {

  val system = ActorSystem(getClass.getSimpleName).asInstanceOf[ExtendedActorSystem]
  val serializer = new MultiJournalMetadata.Serializer(system)

  override def afterAll(): Unit = {
    system.terminate().futureValue
    super.afterAll()
  }

  private def bytes(entries: (Int, Long)*): Array[Byte] = {
    val baos = new ByteArrayOutputStream
    val os = new DataOutputStream(baos)
    try entries.foreach { case (journalId, seqNr) =>
      os.writeInt(journalId)
      os.writeLong(seqNr)
    } finally os.close()
    baos.toByteArray
  }

  private def roundTrip(metadata: MultiJournalMetadata): MultiJournalMetadata =
    serializer
      .fromBinary(serializer.toBinary(metadata), serializer.manifest(metadata))
      .asInstanceOf[MultiJournalMetadata]

  "Empty MultiJournalMetadata" should {
    "be empty" in {
      val metadata = MultiJournalMetadata.Empty
      metadata.isEmpty shouldBe true
      Seq(-1, 0, 1, Int.MaxValue).foreach(journalId => metadata.get(journalId) shouldBe empty)
      metadata.maxSeqNrKnown shouldBe empty
      metadata.toMap shouldBe empty
    }

    "be constructed from an empty Map" in {
      MultiJournalMetadata(Map.empty) shouldBe theSameInstanceAs(MultiJournalMetadata.Empty)
    }

    "serialize round-trip" in {
      serializer.toBinary(MultiJournalMetadata.Empty) shouldBe empty
      roundTrip(MultiJournalMetadata.Empty) shouldBe theSameInstanceAs(MultiJournalMetadata.Empty)
    }
  }

  "Non-empty MultiJournalMetadata" should {
    "be constructed from a Map" in {
      val single = MultiJournalMetadata(Map(1 -> 42L))
      single.isEmpty shouldBe false
      single.firstJournalId shouldBe 1
      single.lastJournalId shouldBe 1
      single.get(0) shouldBe empty
      single.get(1) should contain(42L)
      single.get(2) shouldBe empty
      single.maxSeqNrKnown should contain(42L)
      single.toMap shouldBe Map(1 -> 42L)
    }

    "give a missing journal between two others the sequence number of the older one" in {
      val metadata = MultiJournalMetadata(Map(3 -> 10L, 6 -> 20L))
      (2 to 7).map(metadata.get) shouldBe Seq(None, Some(10L), Some(10L), Some(10L), Some(20L), None)
      metadata.toMap shouldBe Map(3 -> 10L, 4 -> 10L, 5 -> 10L, 6 -> 20L)
      metadata.maxSeqNrKnown should contain(20L)
    }

    "reject negative journal IDs" in {
      an[IllegalArgumentException] shouldBe thrownBy { MultiJournalMetadata(Map(-1 -> 500L)) }
    }

    "reject sequence numbers which decrease" in {
      val iae = the[IllegalArgumentException] thrownBy MultiJournalMetadata(Map(0 -> 14L, 1 -> 13L))
      iae.getMessage should include("must be (non-strictly) increasing")
    }

    "be equal to metadata with the same sequence numbers" in {
      val metadata = MultiJournalMetadata(Map(3 -> 10L, 6 -> 20L))
      val same = MultiJournalMetadata(Map(3 -> 10L, 4 -> 10L, 5 -> 10L, 6 -> 20L))
      metadata shouldEqual same
      metadata.hashCode shouldBe same.hashCode
      (metadata should not).equal(MultiJournalMetadata(Map(3 -> 10L, 6 -> 21L)))
      (metadata should not).equal(MultiJournalMetadata(Map(4 -> 10L, 6 -> 20L)))
      metadata.toString shouldBe "MultiJournalMetadata(3 -> 10, 4 -> 10, 5 -> 10, 6 -> 20)"
    }

    "serialize round-trip" in {
      val metadata = MultiJournalMetadata(Map(3 -> 127L, 5 -> 127L * 127, 8 -> 127L * 127 * 127 * 127))
      val deserialized = roundTrip(metadata)
      deserialized shouldEqual metadata
      deserialized.hashCode shouldBe metadata.hashCode
    }
  }

  "MultiJournalMetadata serializer" should {
    "throw on misregistered classes" in {
      (the[IllegalArgumentException] thrownBy { serializer.manifest(new AnyRef) }).getMessage should startWith(
        "misregistered class")

      (the[IllegalArgumentException] thrownBy { serializer.toBinary(new AnyRef) }).getMessage should startWith(
        "misregistered class")
    }

    "emit the correct manifest" in {
      serializer.manifest(MultiJournalMetadata.Empty) shouldBe "MultiJournalMetadata"
    }

    "reject unknown manifests" in {
      an[IllegalArgumentException] shouldBe thrownBy {
        serializer.fromBinary(new Array[Byte](12), "Not a MultiJournalManifest")
      }
    }

    "reject payloads that aren't a multiple of 12 bytes" in {
      Seq(7, 18).foreach { length =>
        val iae = the[IllegalArgumentException] thrownBy {
          serializer.fromBinary(new Array[Byte](length), "MultiJournalMetadata")
        }
        iae.getMessage should include("must be a multiple of 12 bytes long")
      }
    }

    "reject payloads with negative journal IDs" in {
      an[IllegalArgumentException] shouldBe thrownBy {
        serializer.fromBinary(bytes(-7 -> 5L, -6 -> 6L), "MultiJournalMetadata")
      }
    }

    "reject payloads with journal IDs out of order" in {
      an[IllegalArgumentException] shouldBe thrownBy {
        serializer.fromBinary(bytes(0x4b4c -> 22L, 0x414b -> 17L), "MultiJournalMetadata")
      }
    }

    "reject payloads with gaps between journal IDs" in {
      an[IllegalArgumentException] shouldBe thrownBy {
        serializer.fromBinary(bytes(0x414b -> 17L, 0x4b41 -> 22L), "MultiJournalMetadata")
      }
    }

    "reject payloads with sequence numbers which decrease" in {
      an[IllegalArgumentException] shouldBe thrownBy {
        serializer.fromBinary(bytes(0x4b41 -> 22L, 0x4b42 -> 17L), "MultiJournalMetadata")
      }
    }

    "accept payloads with contiguous journal IDs and non-decreasing sequence numbers" in {
      serializer.fromBinary(
        bytes(0x414b -> 17L, 0x414c -> 17L, 0x414d -> 170L),
        "MultiJournalMetadata") shouldEqual MultiJournalMetadata(Map(0x414b -> 17L, 0x414d -> 170L))
    }

    "serialize each journal in order, as its ID then its sequence number" in {
      val metadata = MultiJournalMetadata(Map(3 -> 127L, 5 -> 127L * 127, 8 -> 127L * 127 * 127 * 127))
      val serialized = serializer.toBinary(metadata)
      serialized.length shouldBe 12 * 6

      val is = new DataInputStream(new ByteArrayInputStream(serialized))
      (3 to 8).foreach { journalId =>
        withClue(journalId) {
          is.readInt() shouldBe journalId
          is.readLong() shouldBe metadata.get(journalId).value
        }
      }
    }
  }
}
