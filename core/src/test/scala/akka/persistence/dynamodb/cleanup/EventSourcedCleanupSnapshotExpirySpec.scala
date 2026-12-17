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
import akka.persistence.dynamodb.internal.SnapshotAttributes.Expiry
import org.scalatest.wordspec.AnyWordSpecLike

class EventSourcedCleanupSnapshotExpirySpec
    extends ScalaTestWithActorTestKit(TestConfig.config)
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with LogCapturing {

  override def typedSystem: ActorSystem[_] = system

  private lazy val cleanup = new EventSourcedCleanup(system)

  private val past = Instant.now().minusSeconds(1)
  private val future = Instant.now().plusSeconds(3600)
  private val later = Instant.now().plusSeconds(7200)

  // events 1 to 3, and a snapshot at 3
  private def persistWithSnapshot(pid: String): Unit = {
    val persister = spawn(Persister(pid))
    val ackProbe = createTestProbe[Done]()
    Seq[Any](1, 2, "3-snap").foreach { event =>
      persister ! Persister.PersistWithAck(event, ackProbe.ref)
      ackProbe.expectMessage(Done)
    }
    testKit.stop(persister)
  }

  private def expectRecoveredState(pid: String, state: String): Unit = {
    val persister = spawn(Persister(pid))
    val stateProbe = createTestProbe[String]()
    persister ! Persister.GetState(stateProbe.ref)
    stateProbe.expectMessage(state)
    testKit.stop(persister)
  }

  private def snapshotExpiry(pid: String): Option[Long] =
    getSnapshotItemFor(pid).flatMap(_.get(Expiry)).map(_.n.toLong)

  "EventSourcedCleanup" must {

    "not make an expired snapshot visible again" in {
      val pid = nextPid()
      persistWithSnapshot(pid)
      // with the events expired, the state comes from the snapshot only
      cleanup.setExpiryForAllEvents(pid, resetSequenceNumber = false, past).futureValue
      expectRecoveredState(pid, "1|2|3-snap")

      cleanup.setExpiryForSnapshot(pid, past).futureValue
      expectRecoveredState(pid, "")

      cleanup.setExpiryForSnapshot(pid, future).futureValue shouldBe Done
      expectRecoveredState(pid, "")
      snapshotExpiry(pid) shouldBe Some(past.getEpochSecond)
    }

    "not move a snapshot expiry to a later time" in {
      val pid = nextPid()
      persistWithSnapshot(pid)
      cleanup.setExpiryForSnapshot(pid, future).futureValue
      cleanup.setExpiryForSnapshot(pid, later).futureValue shouldBe Done
      snapshotExpiry(pid) shouldBe Some(future.getEpochSecond)
    }

    "move a snapshot expiry to an earlier time" in {
      val pid = nextPid()
      persistWithSnapshot(pid)
      cleanup.setExpiryForSnapshot(pid, later).futureValue
      cleanup.setExpiryForSnapshot(pid, future).futureValue shouldBe Done
      snapshotExpiry(pid) shouldBe Some(future.getEpochSecond)
    }
  }
}
