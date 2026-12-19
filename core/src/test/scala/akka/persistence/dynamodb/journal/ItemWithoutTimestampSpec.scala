/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.journal

import java.time.Instant

import scala.concurrent.Future
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import akka.Done
import akka.actor.testkit.typed.scaladsl.FishingOutcomes
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.DeleteMessagesSuccess
import akka.persistence.JournalProtocol.DeleteMessagesTo
import akka.persistence.JournalProtocol.RecoverySuccess
import akka.persistence.JournalProtocol.ReplayMessages
import akka.persistence.JournalProtocol.ReplayMessagesFailure
import akka.persistence.JournalProtocol.ReplayedMessage
import akka.persistence.dynamodb.TestActors.Persister
import akka.persistence.dynamodb.TestConfig
import akka.persistence.dynamodb.TestData
import akka.persistence.dynamodb.TestDbLifecycle
import akka.persistence.dynamodb.cleanup.scaladsl.EventSourcedCleanup
import akka.persistence.dynamodb.internal.InstantFactory
import akka.persistence.dynamodb.internal.JournalAttributes._
import akka.persistence.dynamodb.query.scaladsl.DynamoDBReadJournal
import akka.persistence.query.PersistenceQuery
import akka.stream.scaladsl.Sink
import org.scalatest.wordspec.AnyWordSpecLike
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest

class ItemWithoutTimestampSpec
    extends ScalaTestWithActorTestKit(TestConfig.config)
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with LogCapturing {

  override def typedSystem: ActorSystem[_] = system

  private lazy val cleanup = new EventSourcedCleanup(system)
  private lazy val query =
    PersistenceQuery(testKit.system).readJournalFor[DynamoDBReadJournal](DynamoDBReadJournal.Identifier)
  private lazy val journal = persistenceExt.journalFor("akka.persistence.dynamodb.journal")

  private val future = Instant.now().plusSeconds(3600)
  private val tombstone = Deleted -> AttributeValue.fromBool(true)
  private val expiry = Expiry -> AttributeValue.fromN(future.getEpochSecond.toString)
  private val expiryMarker = ExpiryMarker -> AttributeValue.fromN(future.getEpochSecond.toString)

  private def key(pid: String, seqNr: Long): Map[String, AttributeValue] =
    Map(Pid -> AttributeValue.fromS(pid), SeqNr -> AttributeValue.fromN(seqNr.toString))

  // an item as earlier versions of the cleanup tool could write it
  private def writeItemWithoutTimestamp(pid: String, seqNr: Long, attribute: (String, AttributeValue)): Unit = {
    val item = (key(pid, seqNr) + attribute).asJava
    client.putItem(PutItemRequest.builder.tableName(settings.journalTable).item(item).build).asScala.futureValue
  }

  private def deleteItem(pid: String, seqNr: Long): Unit =
    client
      .deleteItem(DeleteItemRequest.builder.tableName(settings.journalTable).key(key(pid, seqNr).asJava).build)
      .asScala
      .futureValue

  private def persistEvents(pid: String, n: Int): Unit = {
    val persister = spawn(Persister(pid))
    val ackProbe = createTestProbe[Done]()
    (1 to n).foreach { i =>
      persister ! Persister.PersistWithAck(i, ackProbe.ref)
      ackProbe.expectMessage(Done)
    }
    testKit.stop(persister)
  }

  private def expectRecovered(pid: String, state: String, seqNr: Long): Unit = {
    val persister = spawn(Persister(pid))
    val stateProbe = createTestProbe[String]()
    val seqNrProbe = createTestProbe[Long]()
    persister ! Persister.GetState(stateProbe.ref)
    stateProbe.expectMessage(state)
    persister ! Persister.GetSeqNr(seqNrProbe.ref)
    seqNrProbe.expectMessage(seqNr)
    testKit.stop(persister)
  }

  private def seqNrs(pid: String): Seq[Long] =
    getEventItemsFor(pid).map(_(SeqNr).n.toLong)

  private def eventSeqNrs(pid: String): Seq[Long] =
    query
      .currentEventsByPersistenceIdTyped[String](pid, 0, Long.MaxValue)
      .map(_.sequenceNr)
      .runWith(Sink.seq)
      .futureValue

  private def failureMessage(result: Future[Done]): String =
    result.failed.futureValue.getMessage

  // the failure message of a replay, or the highest sequence number when the replay succeeds. -1 replays only the
  // last event.
  private def replayOutcome(pid: String, fromSequenceNr: Long = 1): String = {
    val probe = createTestProbe[Any]()
    journal ! ReplayMessages(fromSequenceNr, Long.MaxValue, Long.MaxValue, pid, probe.ref.toClassic)
    val outcome = probe
      .fishForMessagePF(probe.remainingOrDefault) {
        case _: ReplayedMessage                            => FishingOutcomes.continueAndIgnore
        case _: ReplayMessagesFailure | _: RecoverySuccess => FishingOutcomes.complete
      }
      .last
    outcome match {
      case ReplayMessagesFailure(cause)  => cause.getMessage
      case RecoverySuccess(highestSeqNr) => s"RecoverySuccess($highestSeqNr)"
      case other                         => fail(s"Unexpected $other")
    }
  }

  "A journal item without a timestamp" must {

    "be ignored at sequence number 0" in {
      Seq(tombstone, expiryMarker).foreach { attribute =>
        withClue(s"${attribute._1}: ") {
          val pid = nextPid()
          writeItemWithoutTimestamp(pid, 0, attribute)

          cleanup.deleteEventsTo(pid, 5).futureValue shouldBe Done
          cleanup.setExpiryForEvents(pid, 5, future).futureValue shouldBe Done
          cleanup.deleteAllEvents(pid, resetSequenceNumber = false).futureValue shouldBe Done
          cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = false, future).futureValue shouldBe Done
          seqNrs(pid) shouldBe Seq(0L)
          eventSeqNrs(pid) shouldBe empty
          expectRecovered(pid, "", 0L)

          persistEvents(pid, 2)
          eventSeqNrs(pid) shouldBe Seq(1L, 2L)
          expectRecovered(pid, "1|2", 2L)
        }
      }
    }

    "count as deleted below the highest event" in {
      val pid = nextPid()
      persistEvents(pid, 5)
      (1 to 3).foreach(seqNr => deleteItem(pid, seqNr))
      writeItemWithoutTimestamp(pid, 2, expiry)
      writeItemWithoutTimestamp(pid, 3, tombstone)

      expectRecovered(pid, "4|5", 5L)
      eventSeqNrs(pid) shouldBe Seq(4L, 5L)
      query.timestampOf(pid, 2).futureValue shouldBe None
      query.loadEnvelope[String](pid, 2).failed.futureValue shouldBe a[NoSuchElementException]

      cleanup.deleteAllEvents(pid, resetSequenceNumber = false).futureValue shouldBe Done
      seqNrs(pid) shouldBe Seq(5L)
    }

    "be deleted with deleteAllEvents when its expiry has passed" in {
      val past = Instant.now().minusSeconds(1)
      val pid = nextPid()
      persistEvents(pid, 2)
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, past).futureValue
      writeItemWithoutTimestamp(pid, 3, Expiry -> AttributeValue.fromN(past.getEpochSecond.toString))

      cleanup.deleteAllEvents(pid, resetSequenceNumber = false).futureValue shouldBe Done
      getEventItemsFor(pid) shouldBe empty
    }

    "fail with a clear error when it is the highest item" in {
      // a tombstone above the highest event, and the events below it deleted
      val pid1 = nextPid()
      writeItemWithoutTimestamp(pid1, 5, tombstone)

      // items with an expiry above the highest event
      val pid2 = nextPid()
      persistEvents(pid2, 3)
      writeItemWithoutTimestamp(pid2, 4, expiry)
      writeItemWithoutTimestamp(pid2, 5, expiryMarker)
      eventSeqNrs(pid2) shouldBe Seq(1L, 2L, 3L)

      Seq(pid1, pid2).foreach { pid =>
        withClue(s"$pid: ") {
          val message = s"The highest journal item of persistenceId [$pid], sequence number [5], has no timestamp."
          replayOutcome(pid) should startWith(message)
          replayOutcome(pid, fromSequenceNr = 4) should startWith(message)
          replayOutcome(pid, fromSequenceNr = -1) should startWith(message)
          failureMessage(cleanup.deleteEventsTo(pid, 5)) should startWith(message)
          failureMessage(cleanup.setExpiryForEvents(pid, 5, future)) should startWith(message)
          failureMessage(cleanup.deleteAllEvents(pid, resetSequenceNumber = false)) should startWith(message)
          failureMessage(cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = false, future)) should startWith(
            message)
        }
      }
    }

    "keep the sequence number after the repair that the error describes" in {
      Seq(tombstone, expiry, expiryMarker).foreach { attribute =>
        withClue(s"${attribute._1}: ") {
          val pid = nextPid()
          persistEvents(pid, 3)
          writeItemWithoutTimestamp(pid, 5, attribute)
          replayOutcome(pid) should include(s"set the attribute [$Deleted] to true")

          val repair = UpdateItemRequest.builder
            .tableName(settings.journalTable)
            .key(key(pid, 5).asJava)
            .updateExpression(s"SET $Deleted = :del, $Timestamp = :ts")
            .expressionAttributeValues(Map(
              ":del" -> AttributeValue.fromBool(true),
              ":ts" -> AttributeValue.fromN(InstantFactory.toEpochMicros(InstantFactory.now()).toString)).asJava)
            .build
          client.updateItem(repair).asScala.futureValue

          replayOutcome(pid) shouldBe "RecoverySuccess(5)"
          eventSeqNrs(pid) shouldBe Seq(1L, 2L, 3L)
          expectRecovered(pid, "1|2|3", 5L)
        }
      }
    }
  }

  "A tombstone where the event is missing" must {

    "get a timestamp in deleteEventsTo" in {
      val pid = nextPid()
      persistEvents(pid, 5)
      deleteItem(pid, 3) // as if removed by Time to Live

      cleanup.deleteEventsTo(pid, 3).futureValue shouldBe Done
      val items = getEventItemsFor(pid)
      items.map(_(SeqNr).n.toLong) shouldBe Seq(3L, 4L, 5L)
      items.head.get(Deleted).map(_.bool.booleanValue) shouldBe Some(true)
      items.head.contains(Timestamp) shouldBe true
      expectRecovered(pid, "4|5", 5L)
    }

    "get a timestamp in a journal delete" in {
      val pid = nextPid()
      persistEvents(pid, 5)
      deleteItem(pid, 3) // as if removed by Time to Live

      val probe = createTestProbe[Any]()
      journal ! DeleteMessagesTo(pid, 3, probe.ref.toClassic)
      probe.expectMessage(DeleteMessagesSuccess(3))
      val items = getEventItemsFor(pid)
      items.map(_(SeqNr).n.toLong) shouldBe Seq(3L, 4L, 5L)
      items.head.get(Deleted).map(_.bool.booleanValue) shouldBe Some(true)
      items.head.contains(Timestamp) shouldBe true
      expectRecovered(pid, "4|5", 5L)
    }
  }
}
