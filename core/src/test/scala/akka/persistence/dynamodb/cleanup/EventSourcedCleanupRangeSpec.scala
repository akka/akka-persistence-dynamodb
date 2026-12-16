/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.cleanup

import java.time.Instant

import akka.Done
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorSystem
import akka.persistence.dynamodb.TestActors.Persister
import akka.persistence.dynamodb.TestConfig
import akka.persistence.dynamodb.TestData
import akka.persistence.dynamodb.TestDbLifecycle
import akka.persistence.dynamodb.cleanup.scaladsl.EventSourcedCleanup
import org.scalatest.wordspec.AnyWordSpecLike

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
      expectRecovered(pid1, "", 0L)

      val pid2 = nextPid()
      persistEvents(pid2, 3)
      cleanup.setExpiryForAllEvents(pid2, resetSequenceNumber = true, past).futureValue
      cleanup.deleteAllEvents(pid2, resetSequenceNumber = false).futureValue shouldBe Done
      seqNrs(pid2) shouldBe Seq(1L, 2L, 3L)
      expectRecovered(pid2, "", 0L)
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

  }
}
