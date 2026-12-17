/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

/** The multi-journal plugin, also allowing [[TestProbeJournal]] as an underlying journal */
final class TestMultiJournal(config: Config, cfgPath: String) extends MultiJournal(config, cfgPath) {
  override protected def allowedJournals: Set[String] = super.allowedJournals + classOf[TestProbeJournal].getName
}

object TestMultiJournal {

  /** Use [[TestMultiJournal]] for `akka.persistence.multi-journal` and plugins configured from it */
  val Config: Config =
    ConfigFactory.parseString(s"""akka.persistence.multi-journal.class = "${classOf[TestMultiJournal].getName}"""")
}
