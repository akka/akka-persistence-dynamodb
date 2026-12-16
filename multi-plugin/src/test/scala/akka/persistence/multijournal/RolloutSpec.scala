/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import scala.concurrent.Await
import scala.concurrent.duration.DurationInt

import akka.actor.ActorRef
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.JournalProtocol
import akka.persistence.Persistence
import akka.persistence.PersistentRepr
import akka.persistence.dynamodb.DynamoDBSettings
import akka.persistence.dynamodb.util.ClientProvider
import akka.persistence.dynamodb.util.scaladsl.CreateTables
import akka.persistence.typed.PersistenceId
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AnyWordSpecLike

object RolloutSpec {
  // Each multi-journal plugin ID stands in for a node: they share the journals, but each has its own per-pid caches
  val Config: Config = ConfigFactory
    .parseString(s"""
    |akka.persistence.dynamodb.client.local.enabled = true
    |akka.persistence.dynamodb.journal.publish-events = off
    |akka.actor.testkit.typed.default-timeout = 10s
    |
    |rollout-old = $${akka.persistence.dynamodb}
    |rollout-old.journal.table = "rollout_old"
    |rollout-new = $${akka.persistence.dynamodb}
    |rollout-new.journal.table = "rollout_new"
    |
    |# after the first deployment: the new journal is read-only
    |rollout-step-1 = $${akka.persistence.multi-journal}
    |rollout-step-1 {
    |  journals {
    |    0 = "rollout-old.journal"
    |    1 = "rollout-new.journal"
    |  }
    |  read-only-tail = 1
    |}
    |rollout-step-1-b = $${rollout-step-1}
    |
    |# after the second deployment
    |rollout-step-2 = $${rollout-step-1}
    |rollout-step-2.read-only-tail = 0
    |rollout-step-2-b = $${rollout-step-2}
    |rollout-step-2-c = $${rollout-step-2}
    |""".stripMargin)
    .withFallback(ConfigFactory.load())
    .resolve()
}

class RolloutSpec
    extends ScalaTestWithActorTestKit(RolloutSpec.Config)
    with AnyWordSpecLike
    with BeforeAndAfterAll
    with LogCapturing
    with TestData {
  import ReadTheWritesSpec.TestActor
  import TestActor._

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    Seq("rollout-old", "rollout-new").foreach { path =>
      val settings = DynamoDBSettings(system.settings.config.getConfig(path))
      val client = ClientProvider(system).clientFor(s"$path.client")
      Await.result(CreateTables.createJournalTable(system, settings, client, deleteIfExists = true), 10.seconds)
    }
  }

  private def journal(id: String): ActorRef = Persistence(system.classicSystem).journalFor(id)

  /** Starts the entity with the given journal, checks its recovered state, persists the events and stops it */
  private def run(pid: String, journalPluginId: String, expectedState: Vector[String], persist: String*): Unit = {
    val state = createTestProbe[Vector[String]]()
    val entity = spawn(TestActor(pid, journalPluginId))
    entity ! GetState(state.ref)
    state.expectMessage(expectedState)
    if (persist.nonEmpty) {
      entity ! Persist(persist, state.ref)
      state.expectMessage(expectedState ++ persist)
    }
    testKit.stop(entity)
  }

  /** The events stored in one of the plain journals */
  private def stored(journalPluginId: String, pid: String): Vector[PersistentRepr] = {
    val probe = createTestProbe[Any]()
    journal(journalPluginId) ! JournalProtocol.ReplayMessages(1, Long.MaxValue, Long.MaxValue, pid, probe.ref.toClassic)
    var events = Vector.empty[PersistentRepr]
    var done = false
    while (!done) {
      probe.receiveMessage() match {
        case JournalProtocol.ReplayedMessage(repr) => events :+= repr
        case _: JournalProtocol.RecoverySuccess    => done = true
        case other                                 => fail(s"Unexpected $other")
      }
    }
    events
  }

  private def multiJournalMetadata(repr: PersistentRepr): Option[Map[Int, Long]] =
    repr.metadata.collect { case m: MultiJournalMetadata => m.toMap }

  "A multi-journal" should {
    "keep sequence numbers unique and in order through a two-step rollout of a new journal" in {
      val pid = PersistenceId("Rollout", nextPid()).id

      // after the first deployment, events still go to the old journal
      run(pid, "rollout-step-1", Vector.empty, "e1", "e2")

      // a node with the second deployment writes to the new journal
      run(pid, "rollout-step-2", Vector("e1", "e2"), "e3", "e4")

      // a node without the second deployment yet must follow the events to the new journal
      run(pid, "rollout-step-1-b", Vector("e1", "e2", "e3", "e4"), "e5")
      // including the node which wrote the first events (and so has the layout from then)
      run(pid, "rollout-step-1", Vector("e1", "e2", "e3", "e4", "e5"), "e6")

      val inOldJournal = stored("rollout-old.journal", pid)
      inOldJournal.map(_.sequenceNr) shouldBe Vector(1L, 2L)
      // no plugin metadata in the old journal, so nodes without the plugin can still read its events
      inOldJournal.map(_.metadata).distinct shouldBe Vector(None)
      val inNewJournal = stored("rollout-new.journal", pid)
      inNewJournal.map(_.sequenceNr) shouldBe Vector(3L, 4L, 5L, 6L)
      inNewJournal.map(multiJournalMetadata).distinct shouldBe Vector(Some(Map(0 -> 2L)))

      run(pid, "rollout-step-2-b", Vector("e1", "e2", "e3", "e4", "e5", "e6"))
    }

    "write new persistence IDs to the old journal until the second deployment" in {
      val pid = PersistenceId("Rollout", nextPid()).id
      run(pid, "rollout-step-1", Vector.empty, "e1")
      run(pid, "rollout-step-1-b", Vector("e1"), "e2")
      stored("rollout-old.journal", pid).map(_.sequenceNr) shouldBe Vector(1L, 2L)
      stored("rollout-new.journal", pid) shouldBe empty
    }

    "recover and keep writing after rolling back to the plain journal on the new table and forward again" in {
      // events in the old journal from before the multi-journal was used
      val pidWithHistory = PersistenceId("Rollout", nextPid()).id
      run(pidWithHistory, "rollout-old.journal", Vector.empty, "e1", "e2")
      run(pidWithHistory, "rollout-step-2", Vector("e1", "e2"), "e3")

      // rolled back: the plain journal on the new table sees only the events there, and writes without metadata
      run(pidWithHistory, "rollout-new.journal", Vector("e3"), "e4")
      multiJournalMetadata(stored("rollout-new.journal", pidWithHistory).last) shouldBe None

      // rolled forward again
      run(pidWithHistory, "rollout-step-2-b", Vector("e1", "e2", "e3", "e4"), "e5")
      stored("rollout-new.journal", pidWithHistory).map(_.sequenceNr) shouldBe Vector(3L, 4L, 5L)
      multiJournalMetadata(stored("rollout-new.journal", pidWithHistory).last) shouldBe Some(Map(0 -> 2L))
      run(pidWithHistory, "rollout-step-2-c", Vector("e1", "e2", "e3", "e4", "e5"))
    }
  }
}
