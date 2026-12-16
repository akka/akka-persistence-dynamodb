/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal.query.scaladsl

import java.time.Instant

import scala.concurrent.Future
import scala.jdk.CollectionConverters.ListHasAsScala

import akka.actor.ExtendedActorSystem
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.query.PersistenceQuery
import akka.persistence.query.ReadJournalProvider
import akka.persistence.query.javadsl.{ ReadJournal => JavaReadJournal }
import akka.persistence.query.scaladsl.{ ReadJournal => ScalaReadJournal }
import akka.persistence.query.typed.scaladsl.EventTimestampQuery
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

object TimestampOfSpec {
  // each journal answers with the epoch second (sequence number + timestamp-offset) for its events, and fails for the
  // sequence numbers in failing
  val Config: Config = ConfigFactory
    .parseString(s"""
      timestamp-cold {
        class = "akka.persistence.multijournal.query.scaladsl.FakeTimestampReadJournalProvider"
        events = [1, 4, 5, 7]
        failing = [3]
        timestamp-offset = 0
      }
      timestamp-mid {
        class = "akka.persistence.multijournal.query.scaladsl.FakeTimestampReadJournalProvider"
        events = []
        failing = [5]
        timestamp-offset = 100
      }
      timestamp-hot {
        class = "akka.persistence.multijournal.query.scaladsl.FakeTimestampReadJournalProvider"
        events = [2, 3, 4, 5]
        failing = [7]
        timestamp-offset = 1000
      }

      timestamp-multi = $${akka.persistence.multi-journal.query}
      timestamp-multi.read-journals {
        0 = "timestamp-cold"
        1 = "timestamp-mid"
        2 = "timestamp-hot"
      }
      """)
    .withFallback(ConfigFactory.load())
    .resolve()

  final class TimestampFailed extends RuntimeException("timestampOf failed")
}

final class FakeTimestampReadJournalProvider(system: ExtendedActorSystem, config: Config, configPath: String)
    extends ReadJournalProvider {
  private val scalaInstance =
    new FakeTimestampReadJournal(
      config.getLongList("events").asScala.map(_.longValue).toSet,
      config.getLongList("failing").asScala.map(_.longValue).toSet,
      config.getLong("timestamp-offset"))

  override def scaladslReadJournal(): ScalaReadJournal = scalaInstance
  override def javadslReadJournal(): JavaReadJournal = new JavaReadJournal {}
}

final class FakeTimestampReadJournal(events: Set[Long], failing: Set[Long], timestampOffset: Long)
    extends ScalaReadJournal
    with EventTimestampQuery {
  import TimestampOfSpec._

  override def timestampOf(persistenceId: String, sequenceNr: Long): Future[Option[Instant]] =
    if (failing(sequenceNr)) Future.failed(new TimestampFailed)
    else if (events(sequenceNr)) Future.successful(Some(Instant.ofEpochSecond(sequenceNr + timestampOffset)))
    else Future.successful(None)
}

class TimestampOfSpec extends ScalaTestWithActorTestKit(TimestampOfSpec.Config) with AnyWordSpecLike with LogCapturing {
  import TimestampOfSpec._

  private lazy val query = PersistenceQuery(system).readJournalFor[MultiJournalReadJournal]("timestamp-multi")

  "timestampOf on a multi-journal read journal" should {
    "answer from the journal that has the event" in {
      query.timestampOf("entity|id", 1).futureValue shouldBe Some(Instant.ofEpochSecond(1))
      query.timestampOf("entity|id", 2).futureValue shouldBe Some(Instant.ofEpochSecond(1002))
    }

    "answer None when no journal has the event" in {
      query.timestampOf("entity|id", 8).futureValue shouldBe None
    }

    "answer with the coldest copy of an event in more than one journal, and warn that the copies differ" in {
      LoggingTestKit.warn("was in multiple journals with different timestamps").expect {
        query.timestampOf("entity|id", 4).futureValue shouldBe Some(Instant.ofEpochSecond(4))
      }
    }

    "fail when the coldest journal fails, even if a hotter journal has the event" in {
      query.timestampOf("entity|id", 3).failed.futureValue shouldBe a[TimestampFailed]
    }

    "fail when a middle journal fails, even if colder and hotter journals have the event" in {
      query.timestampOf("entity|id", 5).failed.futureValue shouldBe a[TimestampFailed]
    }

    "fail when the hottest journal fails, even if a colder journal has the event" in {
      query.timestampOf("entity|id", 7).failed.futureValue shouldBe a[TimestampFailed]
    }
  }
}
