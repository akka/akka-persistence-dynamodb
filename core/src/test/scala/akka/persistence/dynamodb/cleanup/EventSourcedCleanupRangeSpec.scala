/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.cleanup

import java.time.Instant

import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import akka.Done
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorSystem
import akka.persistence.dynamodb.TestActors.Persister
import akka.persistence.dynamodb.TestConfig
import akka.persistence.dynamodb.TestData
import akka.persistence.dynamodb.TestDbLifecycle
import akka.persistence.dynamodb.cleanup.scaladsl.EventSourcedCleanup
import org.scalatest.wordspec.AnyWordSpecLike
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest

class EventSourcedCleanupRangeSpec
    extends ScalaTestWithActorTestKit(TestConfig.config)
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with LogCapturing {

  override def typedSystem: ActorSystem[_] = system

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

  private def seqNrs(pid: String): Seq[Long] = {
    import akka.persistence.dynamodb.internal.JournalAttributes._
    getEventItemsFor(pid).map(_(SeqNr).n.toLong)
  }

  // sequence number, expiry and expiry marker of each item
  private def expiries(pid: String): Seq[(Long, Option[Long], Option[Long])] = {
    import akka.persistence.dynamodb.internal.JournalAttributes._
    getEventItemsFor(pid).map { item =>
      (item(SeqNr).n.toLong, item.get(Expiry).map(_.n.toLong), item.get(ExpiryMarker).map(_.n.toLong))
    }
  }

  "EventSourcedCleanup" must {

    "do nothing in deleteAllEvents when there are no events" in {
      val cleanup = new EventSourcedCleanup(system)
      Seq(false, true).foreach { reset =>
        withClue(s"resetSequenceNumber = $reset: ") {
          val pid = nextPid()
          cleanup.deleteAllEvents(pid, resetSequenceNumber = reset).futureValue shouldBe Done
          getEventItemsFor(pid) shouldBe empty
        }
      }
    }

    "delete all events after all events have expired" in {
      val cleanup = new EventSourcedCleanup(system)
      val past = Instant.now().minusSeconds(1)

      val pid1 = nextPid()
      persistEvents(pid1, 3)
      cleanup.setExpiryForAllEvents(pid1, resetSequenceNumber = true, past).futureValue
      cleanup.deleteAllEvents(pid1, resetSequenceNumber = true).futureValue shouldBe Done
      getEventItemsFor(pid1) shouldBe empty
      expectRecovered(pid1, "", 0L)

      // the expiry with reset already gave up the sequence number, so no tombstone is kept
      val pid2 = nextPid()
      persistEvents(pid2, 3)
      cleanup.setExpiryForAllEvents(pid2, resetSequenceNumber = true, past).futureValue
      cleanup.deleteAllEvents(pid2, resetSequenceNumber = false).futureValue shouldBe Done
      getEventItemsFor(pid2) shouldBe empty
      expectRecovered(pid2, "", 0L)
      persistEvents(pid2, 1)
      expectRecovered(pid2, "1", 1L)
    }

    "do nothing in deleteEventsTo after all events have expired" in {
      val cleanup = new EventSourcedCleanup(system)
      val past = Instant.now().minusSeconds(1)
      val pid = nextPid()
      persistEvents(pid, 3)
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, past).futureValue

      cleanup.deleteEventsTo(pid, 2).futureValue shouldBe Done
      cleanup.deleteEventsTo(pid, 1000).futureValue shouldBe Done
      seqNrs(pid) shouldBe Seq(1L, 2L, 3L)
      expectRecovered(pid, "", 0L)
    }

    "delete events to a sequence number above the highest" in {
      import akka.persistence.dynamodb.internal.JournalAttributes._

      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)

      cleanup.deleteEventsTo(pid, 5).futureValue shouldBe Done
      val eventItems = getEventItemsFor(pid)
      eventItems.map(_(SeqNr).n.toLong) shouldBe Seq(3L)
      eventItems.head.get(Deleted).map(_.bool.booleanValue) shouldBe Some(true)
      expectRecovered(pid, "", 3L)

      cleanup.deleteAllEvents(pid, resetSequenceNumber = false).futureValue shouldBe Done
    }

    "do nothing in deleteEventsTo when there are no events" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      cleanup.deleteEventsTo(pid, 5).futureValue shouldBe Done
      getEventItemsFor(pid) shouldBe empty
    }

    "do nothing in deleteEventsTo below the lowest sequence number" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 5)

      cleanup.deleteEventsTo(pid, 3).futureValue
      cleanup.deleteEventsTo(pid, 2).futureValue shouldBe Done

      seqNrs(pid) shouldBe Seq(3L, 4L, 5L)
      expectRecovered(pid, "4|5", 5L)
    }

    "set expiry for all events again after the expiry time" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val past = Instant.now().minusSeconds(1)

      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, past).futureValue shouldBe Done
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, past).futureValue shouldBe Done

      val p = past.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, Some(p), None))
      expectRecovered(pid, "", 0L)
    }

    "do nothing in setExpiryForAllEvents when there are no events" in {
      val cleanup = new EventSourcedCleanup(system)
      val future = Instant.now().plusSeconds(3600)
      Seq(false, true).foreach { reset =>
        withClue(s"resetSequenceNumber = $reset: ") {
          val pid = nextPid()
          cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = reset, future).futureValue shouldBe Done
          getEventItemsFor(pid) shouldBe empty
        }
      }
    }

    "do nothing in setExpiryForEvents when there are no events" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      cleanup.setExpiryForEvents(pid, 3, Instant.now().plusSeconds(3600)).futureValue shouldBe Done
      getEventItemsFor(pid) shouldBe empty
    }

    "do nothing in setExpiryForEvents after all events have expired with reset" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val past = Instant.now().minusSeconds(1)

      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, past).futureValue
      cleanup.setExpiryForEvents(pid, 3, Instant.now().plusSeconds(3600)).futureValue shouldBe Done

      val p = past.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, Some(p), None))
      expectRecovered(pid, "", 0L)
    }

    "set expiry for events to a sequence number above the highest" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val past = Instant.now().minusSeconds(1)

      cleanup.setExpiryForEvents(pid, 5, past).futureValue shouldBe Done

      val p = past.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, None, Some(p)))
      expectRecovered(pid, "", 3L)
    }

    "not make expired events visible again" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val past = Instant.now().minusSeconds(1)
      val future = Instant.now().plusSeconds(3600)

      cleanup.setExpiryForEvents(pid, 2, past).futureValue
      expectRecovered(pid, "3", 3L)

      cleanup.setExpiryForEvents(pid, 3, future).futureValue shouldBe Done

      val p = past.getEpochSecond
      val f = future.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, None, Some(f)))
      expectRecovered(pid, "3", 3L)
    }

    "not move an expiry to a later time" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 5)
      val future = Instant.now().plusSeconds(3600)
      val later = Instant.now().plusSeconds(7200)

      cleanup.setExpiryForEvents(pid, 2, future).futureValue
      cleanup.setExpiryForEvents(pid, 4, later).futureValue shouldBe Done

      val f = future.getEpochSecond
      val l = later.getEpochSecond
      expiries(pid) shouldBe Seq(
        (1L, Some(f), None),
        (2L, Some(f), None),
        (3L, Some(l), None),
        (4L, Some(l), None),
        (5L, None, None))
    }

    "put the expiry marker only on the highest event" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 4)
      val past = Instant.now().minusSeconds(1)
      val p = past.getEpochSecond

      cleanup.setExpiryForEvents(pid, 3, past).futureValue
      // item 2 keeps its expiry, so that Time to Live removes it
      cleanup.setExpiryForEvents(pid, 2, past).futureValue
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, Some(p), None), (4L, None, None))
      expectRecovered(pid, "4", 4L)

      cleanup.setExpiryForEvents(pid, 4, past).futureValue
      expiries(pid) shouldBe Seq((1L, Some(p), None), (2L, Some(p), None), (3L, Some(p), None), (4L, None, Some(p)))
      expectRecovered(pid, "", 4L)
    }

    "put the expiry marker on the highest event that has not expired" in {
      import akka.persistence.dynamodb.internal.JournalAttributes._

      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 5)

      // event 5 has expired, but Time to Live has not removed it yet
      val expired = Instant.now().minusSeconds(10).getEpochSecond
      val request = UpdateItemRequest.builder
        .tableName(settings.journalTable)
        .key(Map(Pid -> AttributeValue.fromS(pid), SeqNr -> AttributeValue.fromN("5")).asJava)
        .updateExpression(s"SET $Expiry = :expiry")
        .expressionAttributeValues(Map(":expiry" -> AttributeValue.fromN(expired.toString)).asJava)
        .build()
      client.updateItem(request).asScala.futureValue
      expectRecovered(pid, "1|2|3|4", 4L)

      val past = Instant.now().minusSeconds(1)
      val p = past.getEpochSecond
      cleanup.setExpiryForEvents(pid, 4, past).futureValue shouldBe Done
      expiries(pid) shouldBe Seq(
        (1L, Some(p), None),
        (2L, Some(p), None),
        (3L, Some(p), None),
        (4L, None, Some(p)),
        (5L, Some(expired), None))
      expectRecovered(pid, "", 4L)
    }

    "write only the events whose expiry changes" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 5)
      val future = Instant.now().plusSeconds(3600)
      val later = Instant.now().plusSeconds(7200)

      cleanup.setExpiryForEvents(pid, 2, future).futureValue

      // items 1 and 2 already have the earlier expiry
      LoggingTestKit
        .debug(s"Updated expiry of events for persistenceId [$pid], for sequence numbers [3] to [4],")
        .expect {
          cleanup.setExpiryForEvents(pid, 4, later).futureValue
        }

      // all items already have their expiry
      LoggingTestKit
        .debug(s"Updated expiry of events for persistenceId [$pid]")
        .withOccurrences(0)
        .expect {
          cleanup.setExpiryForEvents(pid, 4, later).futureValue
        }
    }

    "move an expiry to an earlier time" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val future = Instant.now().plusSeconds(3600)
      val later = Instant.now().plusSeconds(7200)

      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, later).futureValue
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, future).futureValue shouldBe Done

      val f = future.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(f), None), (2L, Some(f), None), (3L, Some(f), None))
    }

    "replace the expiry marker when the sequence number is reset" in {
      val cleanup = new EventSourcedCleanup(system)
      val pid = nextPid()
      persistEvents(pid, 3)
      val future = Instant.now().plusSeconds(3600)
      val later = Instant.now().plusSeconds(7200)

      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = false, future).futureValue
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = true, later).futureValue shouldBe Done

      val f = future.getEpochSecond
      expiries(pid) shouldBe Seq((1L, Some(f), None), (2L, Some(f), None), (3L, Some(f), None))
    }

  }
}
