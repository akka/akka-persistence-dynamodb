/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import scala.concurrent.duration.DurationInt

import akka.actor.PoisonPill
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.AtomicWrite
import akka.persistence.DeleteMessagesFailure
import akka.persistence.JournalProtocol
import akka.persistence.Persistence
import akka.persistence.PersistentRepr
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

object JournalStoppedSpec {
  val Config: Config = ConfigFactory
    .parseString("""
    |akka.persistence.multi-journal.journals {
    |  0 = "cold-journal"
    |  1 = "hot-journal"
    |}
    """.stripMargin)
    .withFallback(TestMultiJournal.Config)
    .withFallback(TestProbeJournal.config("journal-stopped-spec-cold-journal", "cold-journal"))
    .withFallback(TestProbeJournal.config("journal-stopped-spec-hot-journal", "hot-journal"))
    .withFallback(ConfigFactory.load())
}

class JournalStoppedSpec
    extends ScalaTestWithActorTestKit(JournalStoppedSpec.Config)
    with AnyWordSpecLike
    with LogCapturing {

  private val persistence = Persistence(system)
  private val journal = persistence.journalFor("akka.persistence.multi-journal")

  // the multi-journal answers promptly, well within the 10s call-timeout of its circuit breaker
  private val prompt = 3.seconds

  private def isJournalStopped(cause: Throwable): Boolean =
    cause.getMessage.contains("Journal [0] (cold-journal) of the multi-journal has stopped")

  "A multi-journal whose underlying journal has stopped" should {
    "fail every operation promptly" in {
      val replies = createTestProbe[Any]()
      persistence.journalFor("cold-journal") ! PoisonPill

      // this replay is sent either before the multi-journal sees the journal stop (and fails as its per-pid actor stops)
      // or after (and fails with the cause): either way, it fails rather than waiting for a reply that never comes
      journal ! JournalProtocol.ReplayMessages(1, Long.MaxValue, Long.MaxValue, "pid-1", replies.ref.toClassic)
      replies.expectMessageType[JournalProtocol.ReplayMessagesFailure](prompt)

      journal ! JournalProtocol.ReplayMessages(1, Long.MaxValue, Long.MaxValue, "pid-2", replies.ref.toClassic)
      val replayFailure = replies.expectMessageType[JournalProtocol.ReplayMessagesFailure](prompt)
      assert(isJournalStopped(replayFailure.cause), replayFailure.cause)

      val repr = PersistentRepr("event", sequenceNr = 1, persistenceId = "pid-3")
      journal ! JournalProtocol.WriteMessages(Seq(AtomicWrite(repr)), replies.ref.toClassic, 1)
      val writeFailure = replies.expectMessageType[JournalProtocol.WriteMessagesFailed](prompt)
      assert(isJournalStopped(writeFailure.cause), writeFailure.cause)
      replies.expectMessageType[JournalProtocol.WriteMessageFailure](prompt)

      journal ! JournalProtocol.DeleteMessagesTo("pid-4", 1, replies.ref.toClassic)
      val deleteFailure = replies.expectMessageType[DeleteMessagesFailure](prompt)
      assert(isJournalStopped(deleteFailure.cause), deleteFailure.cause)
    }
  }
}
