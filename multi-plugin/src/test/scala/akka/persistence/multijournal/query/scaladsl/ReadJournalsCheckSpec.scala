/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal.query.scaladsl

import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.LoggingTestKit
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.query.PersistenceQuery
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.wordspec.AnyWordSpecLike

object ReadJournalsCheckSpec {
  private def plugin(name: String, table: Option[String] = None): String =
    s"""
    |$name {
    |  ${table.fold("")(t => s"journal.table = \"$t\"")}
    |  query {
    |    class = "akka.persistence.multijournal.query.scaladsl.RecordingLoadReadJournalProvider"
    |    events = [1]
    |  }
    |}
    |""".stripMargin

  private def multi(name: String, journals: Seq[String], readJournals: Seq[String]): String = {
    def keyed(paths: Seq[String]) = paths.zipWithIndex.map { case (p, i) => s"""$i = "$p"""" }.mkString("\n")
    s"""
    |$name = $${akka.persistence.multi-journal}
    |$name.journals {
    |${keyed(journals)}
    |}
    |$name.query.read-journals {
    |${keyed(readJournals)}
    |}
    |""".stripMargin
  }

  val Config: Config = ConfigFactory
    .parseString(
      Seq(
        plugin("cold"),
        plugin("hot"),
        plugin("copied-cold", table = Some("cold_table")),
        plugin("other-cold", table = Some("cold_table")),
        multi("matching", Seq("cold.journal", "hot.journal"), Seq("cold.query", "hot.query")),
        multi("same-table", Seq("copied-cold.journal", "hot.journal"), Seq("other-cold.query", "hot.query")),
        multi("missing-newest", Seq("cold.journal", "hot.journal"), Seq("cold.query")),
        multi("extra", Seq("cold.journal"), Seq("cold.query", "hot.query")),
        multi("swapped", Seq("cold.journal", "hot.journal"), Seq("hot.query", "cold.query")),
        // not nested in a multi-journal plugin, so there are no journals to check against
        s"""
        |standalone = $${akka.persistence.multi-journal.query}
        |standalone.read-journals.0 = "cold.query"
        |""".stripMargin).mkString("\n"))
    .withFallback(ConfigFactory.load())
    .resolve()
}

class ReadJournalsCheckSpec
    extends ScalaTestWithActorTestKit(ReadJournalsCheckSpec.Config)
    with AnyWordSpecLike
    with LogCapturing {

  private def start(plugin: String): Unit =
    PersistenceQuery(system).readJournalFor[MultiJournalReadJournal](plugin)

  private def expectWarning(plugin: String, fragment: String): Unit =
    LoggingTestKit.warn(fragment).expect(start(plugin))

  private def expectNoWarning(plugin: String): Unit =
    LoggingTestKit.warn("read-journals").withOccurrences(0).expect(start(plugin))

  "A multi-journal read journal" should {
    "not warn when each read journal reads the journal with the same key" in {
      expectNoWarning("matching.query")
    }

    "not warn when a read journal is configured under another plugin with the same table" in {
      expectNoWarning("same-table.query")
    }

    "warn when a journal has no read journal" in {
      expectWarning("missing-newest.query", "journal [1] (hot.journal) has no read-journal")
    }

    "warn when a read journal has no journal" in {
      expectWarning("extra.query", "read-journal [1] (hot.query) has no journal")
    }

    "warn when a read journal reads a different journal than the one with its key" in {
      expectWarning(
        "swapped.query",
        "read-journal [0] (hot.query) does not appear to read the events of journal [0] (cold.journal)")
    }

    "warn when there are no journals to check against" in {
      expectWarning("standalone", "so its read-journals cannot be checked against them")
    }
  }
}
