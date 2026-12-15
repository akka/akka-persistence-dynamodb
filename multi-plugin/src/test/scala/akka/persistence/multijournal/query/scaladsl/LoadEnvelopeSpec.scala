/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal.query.scaladsl

import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.Future
import scala.jdk.CollectionConverters.CollectionHasAsScala
import scala.jdk.CollectionConverters.ListHasAsScala

import akka.actor.ExtendedActorSystem
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.query.NoOffset
import akka.persistence.query.PersistenceQuery
import akka.persistence.query.ReadJournalProvider
import akka.persistence.query.javadsl.{ ReadJournal => JavaReadJournal }
import akka.persistence.query.scaladsl.{ ReadJournal => ScalaReadJournal }
import akka.persistence.query.typed.EventEnvelope
import akka.persistence.query.typed.scaladsl.LoadEventQuery
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

object LoadEnvelopeSpec {
  val Config: Config = ConfigFactory
    .parseString(s"""
      load-cold {
        class = "akka.persistence.multijournal.query.scaladsl.RecordingLoadReadJournalProvider"
        events = [1, 2, 3]
      }
      load-hot {
        class = "akka.persistence.multijournal.query.scaladsl.RecordingLoadReadJournalProvider"
        events = [4, 5]
        # sequence numbers for which the lookup fails with something other than not-found
        failing = [6]
      }

      load-multi = $${akka.persistence.multi-journal.query}
      load-multi.read-journals {
        0 = "load-cold"
        1 = "load-hot"
      }
      """)
    .withFallback(ConfigFactory.load())
    .resolve()

  /** (config path of the read journal, sequence number) of each lookup, in the order they were started */
  val lookups = new ConcurrentLinkedQueue[(String, Long)]

  final class LookupFailed extends RuntimeException("lookup failed")
}

final class RecordingLoadReadJournalProvider(system: ExtendedActorSystem, config: Config, configPath: String)
    extends ReadJournalProvider {
  private val scalaInstance =
    new RecordingLoadReadJournal(
      configPath,
      config.getLongList("events").asScala.map(_.longValue).toSet,
      if (config.hasPath("failing")) config.getLongList("failing").asScala.map(_.longValue).toSet else Set.empty)

  override def scaladslReadJournal(): ScalaReadJournal = scalaInstance
  override def javadslReadJournal(): JavaReadJournal = new JavaReadJournal {}
}

final class RecordingLoadReadJournal(configPath: String, events: Set[Long], failing: Set[Long])
    extends ScalaReadJournal
    with LoadEventQuery {
  import LoadEnvelopeSpec._

  override def loadEnvelope[Event](persistenceId: String, sequenceNr: Long): Future[EventEnvelope[Event]] = {
    lookups.add(configPath -> sequenceNr)
    if (failing(sequenceNr)) Future.failed(new LookupFailed)
    else if (events(sequenceNr))
      Future.successful(
        EventEnvelope(
          NoOffset,
          persistenceId,
          sequenceNr,
          s"$configPath-$sequenceNr".asInstanceOf[Event],
          sequenceNr,
          "entity",
          slice = 0))
    else Future.failed(new NoSuchElementException)
  }
}

class LoadEnvelopeSpec
    extends ScalaTestWithActorTestKit(LoadEnvelopeSpec.Config)
    with AnyWordSpecLike
    with LogCapturing {
  import LoadEnvelopeSpec._

  private lazy val query = PersistenceQuery(system).readJournalFor[MultiJournalReadJournal]("load-multi")

  "loadEnvelope on a multi-journal read journal" should {
    "only look in the hottest journal when it has the event" in {
      lookups.clear()
      query.loadEnvelope[String]("entity|id", 4).futureValue.event shouldBe "load-hot-4"
      lookups.asScala.toSeq shouldBe Seq("load-hot" -> 4L)
    }

    "look in cooler journals, hottest first, when hotter ones don't have the event" in {
      lookups.clear()
      query.loadEnvelope[String]("entity|id", 2).futureValue.event shouldBe "load-cold-2"
      lookups.asScala.toSeq shouldBe Seq("load-hot" -> 2L, "load-cold" -> 2L)
    }

    "fail with NoSuchElementException when no journal has the event" in {
      lookups.clear()
      query.loadEnvelope[String]("entity|id", 7).failed.futureValue shouldBe a[NoSuchElementException]
      lookups.asScala.toSeq shouldBe Seq("load-hot" -> 7L, "load-cold" -> 7L)
    }

    "pass through a failure other than not-found without looking in cooler journals" in {
      lookups.clear()
      query.loadEnvelope[String]("entity|id", 6).failed.futureValue shouldBe a[LookupFailed]
      lookups.asScala.toSeq shouldBe Seq("load-hot" -> 6L)
    }
  }
}
