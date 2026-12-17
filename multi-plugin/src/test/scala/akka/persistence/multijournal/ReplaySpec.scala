/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import java.time.Instant

import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration.DurationInt

import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.{ TestProbe => TypedTestProbe }
import akka.persistence.AtomicWrite
import akka.persistence.JournalProtocol
import akka.persistence.Persistence
import akka.persistence.PersistentRepr
import akka.testkit.TestProbe
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.wordspec.AnyWordSpecLike

object ReplaySpec {
  val Journals = TestMultiJournal.Config
    .withFallback(TestProbeJournal.config("replay-spec-cold-journal", "cold-journal"))
    .withFallback(TestProbeJournal.config("replay-spec-lukewarm-journal", "lukewarm-journal"))
    .withFallback(TestProbeJournal.config("replay-spec-hot-journal", "hot-journal"))

  val OneJournalConfig = ConfigFactory
    .parseString("""
    |akka.persistence.multi-journal {
    |  journals {
    |    0 = "cold-journal"
    |  }
    |}
    """.stripMargin)
    .withFallback(Journals)
    .withFallback(ConfigFactory.load())

  val ShiftedOneJournalConfig = ConfigFactory
    .parseString("""
    |akka.persistence.multi-journal.journals {
    |  1 = "cold-journal"
    |}
    """.stripMargin)
    .withFallback(Journals)
    .withFallback(ConfigFactory.load())

  val TwoJournalsConfig = ConfigFactory
    .parseString("""
    |akka.persistence.multi-journal {
    |  # the replay filter buffers events, which would hide whether they are passed on as they arrive
    |  replay-filter.mode = off
    |  journals {
    |    0 = "cold-journal"
    |    1 = "lukewarm-journal"
    |  }
    |}""".stripMargin)
    .withFallback(Journals)
    .withFallback(ConfigFactory.load())

  val ThreeJournalConfig = ConfigFactory
    .parseString("""
    |akka.persistence.multi-journal {
    |  journals {
    |    0 = "cold-journal"
    |    1 = "lukewarm-journal"
    |    2 = "hot-journal"
    |  }
    |}""".stripMargin)
    .withFallback(Journals)
    .withFallback(ConfigFactory.load())

  val ThreeJournalReadOnlyTailConfig = ConfigFactory
    .parseString("akka.persistence.multi-journal.read-only-tail = 1")
    .withFallback(ThreeJournalConfig)

  class Setup(td: TestData)(implicit classicSystem: akka.actor.ActorSystem) {
    val pid = td.nextPid()
    val actorProbe = TestProbe()

    def replayMessagesReq(fromSeqNr: Long, toSeqNr: Long, max: Long) =
      JournalProtocol.ReplayMessages(fromSeqNr, toSeqNr, max, pid, actorProbe.ref)

    def event(seqNr: Long, time: Instant, metadata: Option[Any]): PersistentRepr =
      metadata.fold(baseEvent(seqNr, time))(m => baseEvent(seqNr, time).withMetadata(m))

    def events(seqNrs: Seq[Long], metadata: Option[Any]): Seq[PersistentRepr] =
      seqNrs.map(event(_, Instant.now(), metadata))

    private def baseEvent(seqNr: Long, time: Instant): PersistentRepr =
      PersistentRepr(s"e-$seqNr", seqNr, pid).withTimestamp(time.toEpochMilli)
  }
}

/**
 * Answers the calls the multi-journal makes to a journal. The probe journals are plain `AsyncWriteJournal`s, so each
 * replay request shows up as a read of the highest sequence number, followed by a replay if there is anything to
 * replay.
 */
trait JournalAnswers { this: ScalaTestWithActorTestKit =>
  import ProbeOps._

  /** The multi-journal asking a journal for its latest event, when locating the events for the pid */
  def answerProbe(
      journal: TypedTestProbe[TestProbeJournal.Invocation],
      pid: String,
      highest: Long,
      latest: Option[PersistentRepr]): Unit = {
    journal.asserting[TestProbeJournal.ReadHighestSeqNr] { read =>
      read.pid shouldBe pid
      read.fromSequenceNr shouldBe 0
      read.promise.success(highest)
    }
    if (highest > 0) {
      journal.asserting[TestProbeJournal.ReplayMessages] { replay =>
        replay.pid shouldBe pid
        replay.fromSequenceNr shouldBe -1
        replay.toSequenceNr shouldBe highest
        replay.max shouldBe 1
        replay.promise.success(latest.toSeq)
      }
    }
  }

  /** The multi-journal replaying a range of events from a journal */
  def answerReplay(
      journal: TypedTestProbe[TestProbeJournal.Invocation],
      pid: String,
      from: Long,
      to: Long,
      max: Long,
      highest: Long,
      events: Seq[PersistentRepr]): Unit = {
    journal.asserting[TestProbeJournal.ReadHighestSeqNr] { read =>
      read.pid shouldBe pid
      read.fromSequenceNr shouldBe math.max(0L, from - 1)
      read.promise.success(highest)
    }
    if (math.min(to, highest) >= from) {
      journal.asserting[TestProbeJournal.ReplayMessages] { replay =>
        replay.pid shouldBe pid
        replay.fromSequenceNr shouldBe from
        replay.toSequenceNr shouldBe math.min(to, highest)
        replay.max shouldBe max
        replay.promise.success(events)
      }
    }
  }

  def expectReplayed(actorProbe: TestProbe, seqNrs: Seq[Long]): Unit =
    seqNrs.foreach { seqNr =>
      val replayed = actorProbe.expectMsgType[JournalProtocol.ReplayedMessage].persistent
      replayed.sequenceNr shouldBe seqNr
      replayed.metadata shouldBe empty
    }

  def expectRecoverySuccess(actorProbe: TestProbe, highest: Long): Unit =
    actorProbe.expectMsgType[JournalProtocol.RecoverySuccess].highestSequenceNr shouldBe highest
}

abstract class SingleJournalReplaySpecBase(config: Config, journalId: Int)
    extends ScalaTestWithActorTestKit(config)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing
    with TestData
    with JournalAnswers {
  import ProbeOps._
  import ReplaySpec._

  implicit val classicSystem: akka.actor.ActorSystem = system.classicSystem
  val journal = Persistence(system).journalFor("akka.persistence.multi-journal")
  val coldJournalProbe = TestProbeJournal.getProbe("replay-spec-cold-journal")

  def getMetadata(pid: String): Future[Map[Int, Long]] = {
    val promise = Promise[Map[Int, Long]]()
    journal ! MultiJournal.GetMetadata(pid, promise)
    promise.future
  }

  // Journal 0 cannot have legitimate metadata; the shifted journal has metadata about events in (unconfigured) journal 0
  def metadataForEarlierEvents(highestSequenceNr: Long): Option[MultiJournalMetadata] =
    if (journalId == 0) None else Some(MultiJournalMetadata(Map(0 -> highestSequenceNr)))

  def metadataAsMap(highestSequenceNr: Long): Map[Int, Long] =
    metadataForEarlierEvents(highestSequenceNr).fold(Map.empty[Int, Long])(_.toMap)

  override def beforeAll(): Unit = {
    super.beforeAll()
    getMetadata(nextPid()).futureValue shouldBe Map.empty
  }

  override def afterEach(): Unit = {
    super.afterEach()
    coldJournalProbe.expectNoMessage(10.millis)
  }

  (if (journalId == 0) "MultiJournal (one journal)" else "MultiJournal (one shifted journal)") should {
    "report failed replays" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      coldJournalProbe.asserting[TestProbeJournal.ReadHighestSeqNr] { read =>
        read.promise.failure(new RuntimeException("journal go boom"))
      }
      actorProbe.expectMsgType[JournalProtocol.ReplayMessagesFailure].cause.getMessage shouldBe "journal go boom"
      getMetadata(pid).futureValue shouldBe Map.empty

      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 6, Some(event(6, Instant.now(), None)))
      coldJournalProbe.expectMessageType[TestProbeJournal.ReadHighestSeqNr].promise.success(6)
      coldJournalProbe.asserting[TestProbeJournal.ReplayMessages] { replay =>
        replay.fromSequenceNr shouldBe 1
        replay.toSequenceNr shouldBe 6
        replay.promise.failure(new RuntimeException("journal go boom (replaying)"))
      }
      actorProbe
        .expectMsgType[JournalProtocol.ReplayMessagesFailure]
        .cause
        .getMessage shouldBe "journal go boom (replaying)"
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (no snapshot) [no events in journal]" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 0, None)
      expectRecoverySuccess(actorProbe, 0)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (no snapshot) [events in journal]" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 10, Some(event(10, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 1, 10, Long.MaxValue, 10, events(1L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 10)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (no snapshot) [deleted events in journal]" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 11, Some(event(11, Instant.now(), metadataForEarlierEvents(5))))
      // in the shifted journal, the metadata says that events up to 5 are in (unconfigured) journal 0
      val from = if (journalId == 0) 1L else 6L
      answerReplay(coldJournalProbe, pid, from, 11, Long.MaxValue, 11, events(6L to 11L, metadataForEarlierEvents(5)))
      expectReplayed(actorProbe, 6L to 11L)
      expectRecoverySuccess(actorProbe, 11)
      getMetadata(pid).futureValue shouldBe metadataAsMap(5)
    }

    "proxy replay (from snapshot) [no events since snapshot]" in new Setup(this) {
      journal ! replayMessagesReq(43, Long.MaxValue, Long.MaxValue)
      // the latest event is enough to know that there is nothing to replay
      answerProbe(coldJournalProbe, pid, 42, Some(event(42, Instant.now(), None)))
      expectRecoverySuccess(actorProbe, 42)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (from snapshot) [some events after snapshot are deleted/expired]" in new Setup(this) {
      journal ! replayMessagesReq(421, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 567, Some(event(567, Instant.now(), metadataForEarlierEvents(460))))
      val from = if (journalId == 0) 421L else 461L
      answerReplay(
        coldJournalProbe,
        pid,
        from,
        Long.MaxValue,
        Long.MaxValue,
        567,
        events(499L to 567L, metadataForEarlierEvents(460)))
      expectReplayed(actorProbe, 499L to 567L)
      expectRecoverySuccess(actorProbe, 567)
      getMetadata(pid).futureValue shouldBe metadataAsMap(460)
    }

    "proxy bounded replays" in new Setup(this) {
      journal ! replayMessagesReq(50, 550, 501)
      answerProbe(coldJournalProbe, pid, 1000, Some(event(1000, Instant.now(), metadataForEarlierEvents(49))))
      answerReplay(coldJournalProbe, pid, 50, 550, 501, 1000, events(50L to 550L, metadataForEarlierEvents(49)))
      expectReplayed(actorProbe, 50L to 550L)
      expectRecoverySuccess(actorProbe, 1000)
      getMetadata(pid).futureValue shouldBe metadataAsMap(49)
    }

    "support the read-highest-seq-nr query" in new Setup(this) {
      journal ! replayMessagesReq(1, 0, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 20, Some(event(20, Instant.now(), None)))
      expectRecoverySuccess(actorProbe, 20)
    }

    "support the replay-only-last query" in new Setup(this) {
      journal ! replayMessagesReq(-1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 27, Some(event(27, Instant.now(), metadataForEarlierEvents(13))))
      expectReplayed(actorProbe, Seq(27L))
      expectRecoverySuccess(actorProbe, 27)
      getMetadata(pid).futureValue shouldBe metadataAsMap(13)
    }

    "support the replay-only-last query when the latest event is deleted" in new Setup(this) {
      journal ! replayMessagesReq(-1, Long.MaxValue, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 27, None)
      expectRecoverySuccess(actorProbe, 27)
    }

    "support the replay-only-last query below the highest sequence number" in new Setup(this) {
      journal ! replayMessagesReq(-1, 10, Long.MaxValue)
      answerProbe(coldJournalProbe, pid, 27, Some(event(27, Instant.now(), None)))
      coldJournalProbe.expectMessageType[TestProbeJournal.ReadHighestSeqNr].promise.success(27)
      coldJournalProbe.asserting[TestProbeJournal.ReplayMessages] { replay =>
        replay.fromSequenceNr shouldBe -1
        replay.toSequenceNr shouldBe 10
        replay.max shouldBe 1
        replay.promise.success(Seq(event(10, Instant.now(), None)))
      }
      expectReplayed(actorProbe, Seq(10L))
      expectRecoverySuccess(actorProbe, 27)
    }

    "replay nothing when max is 0" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, 0)
      answerProbe(coldJournalProbe, pid, 27, Some(event(27, Instant.now(), None)))
      expectRecoverySuccess(actorProbe, 27)
    }

    "detect competing writes while replaying" in new Setup(this) {
      journal ! replayMessagesReq(1, 10, 10)
      answerProbe(coldJournalProbe, pid, 30, Some(event(30, Instant.now(), None)))
      LoggingTestKit
        .error(s"Detected competing write for [$pid], stopping per-pid actor (expected=30, actual=32)")
        .expect {
          // another writer wrote 31 and 32 since we located the events
          answerReplay(coldJournalProbe, pid, 1, 10, 10, 32, events(1L to 10L, None))
        }
      expectReplayed(actorProbe, 1L to 10L)
      actorProbe.expectMsgType[JournalProtocol.ReplayMessagesFailure]
    }

    "serve replays after a competing write from a new per-pid actor" in new Setup(this) {
      journal ! replayMessagesReq(1, 10, 10)
      answerProbe(coldJournalProbe, pid, 30, Some(event(30, Instant.now(), None)))
      LoggingTestKit.error(s"Detected competing write for [$pid]").expect {
        answerReplay(coldJournalProbe, pid, 1, 10, 10, 32, events(1L to 10L, None))
      }
      actorProbe.receiveN(11)

      val otherProbe = TestProbe()
      journal ! replayMessagesReq(31, Long.MaxValue, Long.MaxValue).copy(persistentActor = otherProbe.ref)
      answerProbe(coldJournalProbe, pid, 32, Some(event(32, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 31, 32, Long.MaxValue, 32, events(31L to 32L, None))
      expectReplayed(otherProbe, 31L to 32L)
      expectRecoverySuccess(otherProbe, 32)
    }

    "hand off a replay queued behind a competing write to a new per-pid actor" in new Setup(this) {
      journal ! replayMessagesReq(1, 10, 10)
      answerProbe(coldJournalProbe, pid, 30, Some(event(30, Instant.now(), None)))
      val read = coldJournalProbe.expectMessageType[TestProbeJournal.ReadHighestSeqNr]

      // queued behind the first replay
      val otherProbe = TestProbe()
      journal ! replayMessagesReq(31, Long.MaxValue, Long.MaxValue).copy(persistentActor = otherProbe.ref)
      otherProbe.expectNoMessage(100.millis)

      read.promise.success(32)
      LoggingTestKit.error(s"Detected competing write for [$pid]").expect {
        coldJournalProbe
          .expectMessageType[TestProbeJournal.ReplayMessages]
          .promise
          .success(events(1L to 10L, None))
      }
      actorProbe.receiveN(11)

      answerProbe(coldJournalProbe, pid, 32, Some(event(32, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 31, 32, Long.MaxValue, 32, events(31L to 32L, None))
      expectReplayed(otherProbe, 31L to 32L)
      expectRecoverySuccess(otherProbe, 32)
    }

    "delay simultaneous recoveries for the same pid" in new Setup(this) {
      journal ! replayMessagesReq(1, 10, 10)
      val otherProbe = TestProbe()
      journal ! replayMessagesReq(-1, Long.MaxValue, Long.MaxValue).copy(persistentActor = otherProbe.ref)
      val lastEvent = event(100, Instant.now(), None)

      answerProbe(coldJournalProbe, pid, 100, Some(lastEvent))
      answerReplay(coldJournalProbe, pid, 1, 10, 10, 100, events(1L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 100)
      otherProbe.expectNoMessage(10.millis)

      answerProbe(coldJournalProbe, pid, 100, Some(lastEvent))
      actorProbe.expectNoMessage(10.millis)
      otherProbe.expectMsgType[JournalProtocol.ReplayedMessage].persistent shouldBe lastEvent
      expectRecoverySuccess(otherProbe, 100)
    }

    "strip future metadata from the events" in new Setup(this) {
      journal ! replayMessagesReq(4, Long.MaxValue, Long.MaxValue)
      val withFutureMetadata = event(15, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 3, 1 -> 30))))
      answerProbe(coldJournalProbe, pid, 15, Some(withFutureMetadata))
      answerReplay(
        coldJournalProbe,
        pid,
        4,
        Long.MaxValue,
        Long.MaxValue,
        15,
        events(4L to 14L, None) :+ withFutureMetadata)
      expectReplayed(actorProbe, 4L to 15L)
      expectRecoverySuccess(actorProbe, 15)

      journalId match {
        case 0 => getMetadata(pid).futureValue shouldBe Map.empty
        case 1 => getMetadata(pid).futureValue shouldBe Map(0 -> 3L)
      }
    }
  }
}

class SingleJournalReplaySpec extends SingleJournalReplaySpecBase(ReplaySpec.OneJournalConfig, 0)

class ShiftedSingleJournalReplaySpec extends SingleJournalReplaySpecBase(ReplaySpec.ShiftedOneJournalConfig, 1)

class TwoJournalReplaySpec
    extends ScalaTestWithActorTestKit(ReplaySpec.TwoJournalsConfig)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing
    with TestData
    with JournalAnswers {
  import ProbeOps._
  import ReplaySpec._

  implicit val classicSystem: akka.actor.ActorSystem = system.classicSystem
  val journal = Persistence(system).journalFor("akka.persistence.multi-journal")
  val coldJournalProbe = TestProbeJournal.getProbe("replay-spec-cold-journal")
  val lukewarmJournalProbe = TestProbeJournal.getProbe("replay-spec-lukewarm-journal")

  def getMetadata(pid: String): Future[Map[Int, Long]] = {
    val promise = Promise[Map[Int, Long]]()
    journal ! MultiJournal.GetMetadata(pid, promise)
    promise.future
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    getMetadata(nextPid()).futureValue shouldBe Map.empty
  }

  override def afterEach(): Unit = {
    super.afterEach()
    coldJournalProbe.expectNoMessage(10.millis)
    lukewarmJournalProbe.expectNoMessage(10.millis)
  }

  "MultiJournal (two journals, events only in cold journal)" should {
    "report failed replays" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      coldJournalProbe.asserting[TestProbeJournal.ReadHighestSeqNr] { read =>
        read.promise.failure(new RuntimeException("journal go boom"))
      }
      actorProbe.expectMsgType[JournalProtocol.ReplayMessagesFailure].cause.getMessage shouldBe "journal go boom"
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (no snapshot) [no events in either journal]" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      answerProbe(coldJournalProbe, pid, 0, None)
      expectRecoverySuccess(actorProbe, 0)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "proxy replay (no snapshot) [events in cold journal]" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      answerProbe(coldJournalProbe, pid, 10, Some(event(10, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 1, 10, Long.MaxValue, 10, events(1L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 10)
      getMetadata(pid).futureValue shouldBe Map(0 -> 10L)
    }

    "proxy replay (from snapshot) [no events since snapshot]" in new Setup(this) {
      journal ! replayMessagesReq(43, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      answerProbe(coldJournalProbe, pid, 42, Some(event(42, Instant.now(), None)))
      expectRecoverySuccess(actorProbe, 42)
      getMetadata(pid).futureValue shouldBe Map(0 -> 42L)
    }

    "support the replay-only-last query" in new Setup(this) {
      journal ! replayMessagesReq(-1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      answerProbe(coldJournalProbe, pid, 27, Some(event(27, Instant.now(), None)))
      expectReplayed(actorProbe, Seq(27L))
      expectRecoverySuccess(actorProbe, 27)
      getMetadata(pid).futureValue shouldBe Map(0 -> 27L)
    }
  }

  "MultiJournal (history shifts from cold to lukewarm journal)" should {
    "replay across the journal boundary, oldest journal first, delivering events as they arrive" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      // delivered before the lukewarm journal has answered
      expectReplayed(actorProbe, 1L to 5L)
      answerReplay(
        lukewarmJournalProbe,
        pid,
        6,
        10,
        Long.MaxValue,
        10,
        events(6L to 10L, Some(MultiJournalMetadata(Map(0 -> 5)))))
      expectReplayed(actorProbe, 6L to 10L)
      expectRecoverySuccess(actorProbe, 10)
      getMetadata(pid).futureValue shouldBe Map(0 -> 5L)
    }

    "replay from a snapshot before the journal boundary" in new Setup(this) {
      journal ! replayMessagesReq(4, Long.MaxValue, Long.MaxValue)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(coldJournalProbe, pid, 4, 5, Long.MaxValue, 5, events(4L to 5L, None))
      answerReplay(
        lukewarmJournalProbe,
        pid,
        6,
        Long.MaxValue,
        Long.MaxValue,
        10,
        events(6L to 10L, Some(MultiJournalMetadata(Map(0 -> 5)))))
      expectReplayed(actorProbe, 4L to 10L)
      expectRecoverySuccess(actorProbe, 10)
    }

    "avoid the cold journal when recovery starts after the journal boundary" in new Setup(this) {
      journal ! replayMessagesReq(8, Long.MaxValue, Long.MaxValue)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(
        lukewarmJournalProbe,
        pid,
        8,
        Long.MaxValue,
        Long.MaxValue,
        10,
        events(8L to 10L, Some(MultiJournalMetadata(Map(0 -> 5)))))
      expectReplayed(actorProbe, 8L to 10L)
      expectRecoverySuccess(actorProbe, 10)
    }

    "support bounded replays across the journal boundary" in new Setup(this) {
      journal ! replayMessagesReq(3, 8, 6)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(coldJournalProbe, pid, 3, 5, 6, 5, events(3L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, 8, 3, 10, events(6L to 8L, Some(MultiJournalMetadata(Map(0 -> 5)))))
      expectReplayed(actorProbe, 3L to 8L)
      expectRecoverySuccess(actorProbe, 10)
    }

    "stop replaying once max events have been delivered" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, 4)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(coldJournalProbe, pid, 1, 5, 4, 5, events(1L to 4L, None))
      expectReplayed(actorProbe, 1L to 4L)
      expectRecoverySuccess(actorProbe, 10)
    }

    "support replay-only-last from the lukewarm journal" in new Setup(this) {
      journal ! replayMessagesReq(-1, Long.MaxValue, Long.MaxValue)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      expectReplayed(actorProbe, Seq(10L))
      expectRecoverySuccess(actorProbe, 10)
      getMetadata(pid).futureValue shouldBe Map(0 -> 5L)
    }

    "support replay-only-last from the cold journal, below the highest sequence number" in new Setup(this) {
      journal ! replayMessagesReq(-1, 3, Long.MaxValue)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      coldJournalProbe.expectMessageType[TestProbeJournal.ReadHighestSeqNr].promise.success(5)
      coldJournalProbe.asserting[TestProbeJournal.ReplayMessages] { replay =>
        replay.fromSequenceNr shouldBe -1
        replay.toSequenceNr shouldBe 3
        replay.promise.success(Seq(event(3, Instant.now(), None)))
      }
      expectReplayed(actorProbe, Seq(3L))
      expectRecoverySuccess(actorProbe, 10)
    }

    "replay lukewarm events when the start of history is deleted/expired and the cold journal has no events" in new Setup(
      this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 5, Some(event(5, Instant.now(), Some(MultiJournalMetadata.Empty))))
      // the metadata says the cold journal has no events, so it isn't asked
      answerReplay(lukewarmJournalProbe, pid, 1, Long.MaxValue, Long.MaxValue, 5, events(3L to 5L, None))
      expectReplayed(actorProbe, 3L to 5L)
      expectRecoverySuccess(actorProbe, 5)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "locate events in the cold journal when the latest lukewarm event has no metadata" in new Setup(this) {
      // e.g. written by the plain journal after a rollback
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 12, Some(event(12, Instant.now(), None)))
      answerProbe(coldJournalProbe, pid, 5, Some(event(5, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, Long.MaxValue, Long.MaxValue, 12, events(6L to 12L, None))
      expectReplayed(actorProbe, 1L to 12L)
      expectRecoverySuccess(actorProbe, 12)
      getMetadata(pid).futureValue shouldBe Map(0 -> 5L)
    }

    "locate events in the cold journal when the latest lukewarm event is deleted" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 12, None)
      answerProbe(coldJournalProbe, pid, 5, Some(event(5, Instant.now(), None)))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, Long.MaxValue, Long.MaxValue, 12, events(6L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 12)
    }

    "fail recovery when an older journal has higher sequence numbers than the newest" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(lukewarmJournalProbe, pid, 3, Some(event(3, Instant.now(), None)))
      LoggingTestKit.error(s"Inconsistent sequence numbers across journals for [$pid]").expect {
        answerProbe(coldJournalProbe, pid, 5, Some(event(5, Instant.now(), None)))
      }
      actorProbe.expectMsgType[JournalProtocol.ReplayMessagesFailure]
    }
  }
}

class ThreeJournalReplaySpec
    extends ScalaTestWithActorTestKit(ReplaySpec.ThreeJournalConfig)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing
    with TestData
    with JournalAnswers {
  import ReplaySpec._

  implicit val classicSystem: akka.actor.ActorSystem = system.classicSystem
  val journal = Persistence(system).journalFor("akka.persistence.multi-journal")
  val coldJournalProbe = TestProbeJournal.getProbe("replay-spec-cold-journal")
  val lukewarmJournalProbe = TestProbeJournal.getProbe("replay-spec-lukewarm-journal")
  val hotJournalProbe = TestProbeJournal.getProbe("replay-spec-hot-journal")

  private val coldMeta = Some(MultiJournalMetadata(Map(0 -> 5L)))
  private val hotMeta = Some(MultiJournalMetadata(Map(0 -> 5L, 1 -> 10L)))

  def getMetadata(pid: String): Future[Map[Int, Long]] = {
    val promise = Promise[Map[Int, Long]]()
    journal ! MultiJournal.GetMetadata(pid, promise)
    promise.future
  }

  override def afterEach(): Unit = {
    super.afterEach()
    coldJournalProbe.expectNoMessage(10.millis)
    lukewarmJournalProbe.expectNoMessage(10.millis)
    hotJournalProbe.expectNoMessage(10.millis)
  }

  "MultiJournal (history shifts across three journals)" should {
    "replay across both journal boundaries" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 15, Some(event(15, Instant.now(), hotMeta)))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, 10, Long.MaxValue, 10, events(6L to 10L, coldMeta))
      answerReplay(hotJournalProbe, pid, 11, Long.MaxValue, Long.MaxValue, 15, events(11L to 15L, hotMeta))
      expectReplayed(actorProbe, 1L to 15L)
      expectRecoverySuccess(actorProbe, 15)
      getMetadata(pid).futureValue shouldBe Map(0 -> 5L, 1 -> 10L)
    }

    "replay from a snapshot before both journal boundaries" in new Setup(this) {
      journal ! replayMessagesReq(4, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 15, Some(event(15, Instant.now(), hotMeta)))
      answerReplay(coldJournalProbe, pid, 4, 5, Long.MaxValue, 5, events(4L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, 10, Long.MaxValue, 10, events(6L to 10L, coldMeta))
      answerReplay(hotJournalProbe, pid, 11, Long.MaxValue, Long.MaxValue, 15, events(11L to 15L, hotMeta))
      expectReplayed(actorProbe, 4L to 15L)
      expectRecoverySuccess(actorProbe, 15)
    }

    "use metadata to replay only from the relevant journal" in new Setup(this) {
      journal ! replayMessagesReq(7, 9, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 15, Some(event(15, Instant.now(), hotMeta)))
      answerReplay(lukewarmJournalProbe, pid, 7, 9, Long.MaxValue, 10, events(7L to 9L, coldMeta))
      expectReplayed(actorProbe, 7L to 9L)
      expectRecoverySuccess(actorProbe, 15)
    }

    "replay hot events when the start of history is deleted/expired and the cooler journals have no events" in new Setup(
      this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 5, Some(event(5, Instant.now(), Some(MultiJournalMetadata.Empty))))
      answerReplay(hotJournalProbe, pid, 1, Long.MaxValue, Long.MaxValue, 5, events(3L to 5L, None))
      expectReplayed(actorProbe, 3L to 5L)
      expectRecoverySuccess(actorProbe, 5)
      getMetadata(pid).futureValue shouldBe Map.empty
    }

    "skip the lukewarm journal when it has no events" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      // pid was idle while the lukewarm journal was hot
      val meta = Some(MultiJournalMetadata(Map(0 -> 5L, 1 -> 5L)))
      answerProbe(hotJournalProbe, pid, 10, Some(event(10, Instant.now(), meta)))
      // even if the cold journal had events beyond 5 (e.g. copied there), the replay stops at 5
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 7, events(1L to 5L, None))
      answerReplay(hotJournalProbe, pid, 6, Long.MaxValue, Long.MaxValue, 10, events(6L to 10L, meta))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 10)
      getMetadata(pid).futureValue shouldBe Map(0 -> 5L, 1 -> 5L)
    }

    // Long.MaxValue means unbounded, so is passed on as is
    def remainingAfter(max: Long, delivered: Int): Long = if (max == Long.MaxValue) max else max - delivered

    // replaying 3 to 13: events 3-5 are in cold, 6-10 in lukewarm, 11-13 (of 15) in hot
    Seq(2L, 4L, 8L, 11L, Long.MaxValue).foreach { max =>
      s"limit bounded replays across both journal boundaries to max [$max]" in new Setup(this) {
        journal ! replayMessagesReq(3, 13, max)
        answerProbe(hotJournalProbe, pid, 15, Some(event(15, Instant.now(), hotMeta)))

        val cold = (3L to 5L).take(max.min(Int.MaxValue).toInt)
        answerReplay(coldJournalProbe, pid, 3, 5, max, 5, events(cold, None))
        var left = remainingAfter(max, cold.size)
        if (left > 0) {
          val lukewarm = (6L to 10L).take(left.min(Int.MaxValue).toInt)
          answerReplay(lukewarmJournalProbe, pid, 6, 10, left, 10, events(lukewarm, coldMeta))
          left = remainingAfter(left, lukewarm.size)
        }
        if (left > 0) {
          val hot = (11L to 13L).take(left.min(Int.MaxValue).toInt)
          answerReplay(hotJournalProbe, pid, 11, 13, left, 15, events(hot, hotMeta))
        }

        expectReplayed(actorProbe, (3L to 13L).take(max.min(Int.MaxValue).toInt))
        expectRecoverySuccess(actorProbe, 15)
      }
    }
  }
}

class ReadOnlyTailSpec
    extends ScalaTestWithActorTestKit(ReplaySpec.ThreeJournalReadOnlyTailConfig)
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with LogCapturing
    with TestData
    with JournalAnswers {
  import ProbeOps._
  import ReplaySpec._

  implicit val classicSystem: akka.actor.ActorSystem = system.classicSystem
  val journal = Persistence(system).journalFor("akka.persistence.multi-journal")
  val coldJournalProbe = TestProbeJournal.getProbe("replay-spec-cold-journal")
  val lukewarmJournalProbe = TestProbeJournal.getProbe("replay-spec-lukewarm-journal")
  val hotJournalProbe = TestProbeJournal.getProbe("replay-spec-hot-journal")

  override def afterEach(): Unit = {
    super.afterEach()
    coldJournalProbe.expectNoMessage(10.millis)
    lukewarmJournalProbe.expectNoMessage(10.millis)
    hotJournalProbe.expectNoMessage(10.millis)
  }

  def write(setup: Setup, seqNr: Long): Unit =
    journal ! JournalProtocol.WriteMessages(
      Seq(AtomicWrite(setup.event(seqNr, Instant.now(), None))),
      setup.actorProbe.ref,
      1)

  private def expectWrite(
      journalProbe: TypedTestProbe[TestProbeJournal.Invocation],
      seqNr: Long,
      metadata: MultiJournalMetadata): Unit = {
    journalProbe.asserting[TestProbeJournal.WriteMessages] { w =>
      val written = w.messages.flatMap(_.payload)
      written.map(_.sequenceNr) shouldBe Seq(seqNr)
      written.head.metadata shouldBe Some(metadata)
      w.promise.success(Nil)
    }
  }

  "MultiJournal with a read-only newest journal" should {
    "write new events to the newest writable journal" in new Setup(this) {
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 0, None)
      answerProbe(
        lukewarmJournalProbe,
        pid,
        10,
        Some(event(10, Instant.now(), Some(MultiJournalMetadata(Map(0 -> 5))))))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, Long.MaxValue, Long.MaxValue, 10, events(6L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 10)

      write(this, 11)
      expectWrite(lukewarmJournalProbe, 11, MultiJournalMetadata(Map(0 -> 5L)))
      actorProbe.expectMsg(JournalProtocol.WriteMessagesSuccessful)
    }

    "write new events for a new persistence ID to the newest writable journal" in new Setup(this) {
      write(this, 1)
      answerProbe(hotJournalProbe, pid, 0, None)
      answerProbe(lukewarmJournalProbe, pid, 0, None)
      answerProbe(coldJournalProbe, pid, 0, None)
      expectWrite(lukewarmJournalProbe, 1, MultiJournalMetadata.Empty)
      actorProbe.expectMsg(JournalProtocol.WriteMessagesSuccessful)
    }

    "keep writing to the read-only journal for a persistence ID which already has events there" in new Setup(this) {
      // written by a node which no longer has the journal as read-only
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      val hotMeta = Some(MultiJournalMetadata(Map(0 -> 5L, 1 -> 10L)))
      answerProbe(hotJournalProbe, pid, 12, Some(event(12, Instant.now(), hotMeta)))
      answerReplay(coldJournalProbe, pid, 1, 5, Long.MaxValue, 5, events(1L to 5L, None))
      answerReplay(lukewarmJournalProbe, pid, 6, 10, Long.MaxValue, 10, events(6L to 10L, None))
      answerReplay(hotJournalProbe, pid, 11, Long.MaxValue, Long.MaxValue, 12, events(11L to 12L, hotMeta))
      expectReplayed(actorProbe, 1L to 12L)
      expectRecoverySuccess(actorProbe, 12)

      write(this, 13)
      expectWrite(hotJournalProbe, 13, MultiJournalMetadata(Map(0 -> 5L, 1 -> 10L)))
      actorProbe.expectMsg(JournalProtocol.WriteMessagesSuccessful)
    }

    "locate the events again on replay, rather than writing where a cached layout says" in new Setup(this) {
      // first incarnation: events only in the lukewarm journal
      journal ! replayMessagesReq(1, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 0, None)
      answerProbe(lukewarmJournalProbe, pid, 10, Some(event(10, Instant.now(), Some(MultiJournalMetadata.Empty))))
      answerReplay(lukewarmJournalProbe, pid, 1, Long.MaxValue, Long.MaxValue, 10, events(1L to 10L, None))
      expectReplayed(actorProbe, 1L to 10L)
      expectRecoverySuccess(actorProbe, 10)

      // meanwhile, on a node without the read-only tail, events 11 and 12 went to the hot journal
      val hotMeta = Some(MultiJournalMetadata(Map(1 -> 10L)))
      journal ! replayMessagesReq(11, Long.MaxValue, Long.MaxValue)
      answerProbe(hotJournalProbe, pid, 12, Some(event(12, Instant.now(), hotMeta)))
      answerReplay(hotJournalProbe, pid, 11, Long.MaxValue, Long.MaxValue, 12, events(11L to 12L, hotMeta))
      expectReplayed(actorProbe, 11L to 12L)
      expectRecoverySuccess(actorProbe, 12)

      write(this, 13)
      expectWrite(hotJournalProbe, 13, MultiJournalMetadata(Map(1 -> 10L)))
      actorProbe.expectMsg(JournalProtocol.WriteMessagesSuccessful)
    }
  }
}
