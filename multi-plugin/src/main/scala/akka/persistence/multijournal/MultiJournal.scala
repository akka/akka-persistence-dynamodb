/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.multijournal

import java.time.Instant
import java.util.concurrent.ThreadLocalRandom

import scala.collection.immutable.SortedMap
import scala.collection.mutable
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.SetHasAsScala
import scala.jdk.DurationConverters._
import scala.util.Failure
import scala.util.Success
import scala.util.Try
import scala.util.control.NoStackTrace
import scala.util.control.NonFatal

import com.typesafe.config.Config

import akka.actor.Actor
import akka.actor.ActorLogging
import akka.actor.ActorRef
import akka.actor.CoordinatedShutdown
import akka.actor.PoisonPill
import akka.actor.Props
import akka.actor.ReceiveTimeout
import akka.actor.StashFactory
import akka.annotation.InternalApi
import akka.dispatch.DequeBasedMessageQueueSemantics
import akka.dispatch.Envelope
import akka.dispatch.RequiresMessageQueue
import akka.event.Logging
import akka.persistence.AtomicWrite
import akka.persistence.CompositeMetadata
import akka.persistence.DeleteMessagesFailure
import akka.persistence.DeleteMessagesSuccess
import akka.persistence.JournalProtocol
import akka.persistence.PersistentImpl
import akka.persistence.PersistentRepr
import akka.persistence.journal.AsyncReplay
import akka.persistence.journal.AsyncWriteJournal

@InternalApi
private[multijournal] object MultiJournal {
  // At this point, this plugin only supports being used with DynamoDB
  val AllowedJournals: Set[String] = Set("akka.persistence.dynamodb.journal.DynamoDBJournal")

  private final class PerPidHandle(val ref: ActorRef, var lastAccess: Instant)

  def perPidHandle(
      pid: String,
      idleTimeout: FiniteDuration,
      journals: Map[Int, ActorRef],
      defaultWriteJournalId: Int): Props =
    Props(new PerPidActor(pid, idleTimeout, journals, defaultWriteJournalId))

  /**
   * Where the events for one persistence ID are.
   *
   * @param writeJournalId
   *   the journal new events are written to: the newest journal holding events for the persistence ID, but never older
   *   than the default write journal (journals newer than that are the read-only tail)
   * @param metadata
   *   the highest sequence number in each journal older than the write journal; this is stored with each written event
   * @param highestSeqNr
   *   the highest sequence number in any journal
   */
  private final case class EntityLayout(writeJournalId: Int, metadata: MultiJournalMetadata, highestSeqNr: Long) {

    /** The highest sequence number in the given journal or any older journal */
    def upperBound(journalId: Int): Long =
      if (journalId >= writeJournalId) highestSeqNr
      else
        metadata.get(journalId).getOrElse {
          // a journal newer than the newest one in the metadata has no events, so carries its predecessor's value;
          // a journal older than the oldest one in the metadata has no events
          if (!metadata.isEmpty && journalId > metadata.lastJournalId) metadata.maxSeqNrKnown.get else 0L
        }

    def lowerBound(journalId: Int): Long = if (journalId <= 0) 0L else upperBound(journalId - 1)

    def hasEvents(journalId: Int): Boolean = upperBound(journalId) > lowerBound(journalId)

    /** The configured journals which hold events, oldest first */
    def journalsWithEvents(journalIds: Range): Vector[Int] =
      journalIds.iterator.filter(id => id <= writeJournalId && hasEvents(id)).toVector

    /** The journal holding the given sequence number, if any */
    def journalFor(seqNr: Long, journalIds: Range): Option[Int] =
      if (seqNr < 1 || seqNr > highestSeqNr) None
      else journalsWithEvents(journalIds).find(id => upperBound(id) >= seqNr)

    def legs(fromSequenceNr: Long, toSequenceNr: Long, journalIds: Range): Vector[ReplayLeg] =
      journalsWithEvents(journalIds).flatMap { id =>
        val from = math.max(fromSequenceNr, lowerBound(id) + 1)
        val to = math.min(toSequenceNr, upperBound(id))
        if (from <= to) Some(ReplayLeg(id, from, to)) else None
      }
  }

  private final case class ReplayLeg(journalId: Int, fromSequenceNr: Long, toSequenceNr: Long)

  private final class PerPidActor(
      val pid: String,
      idleTimeout: FiniteDuration,
      val journals: Map[Int, ActorRef],
      val defaultWriteJournalId: Int)
      extends Actor
      with ActorLogging
      with RequiresMessageQueue[DequeBasedMessageQueueSemantics]
      with StashFactory {
    // assumed that journals is non-empty, gapless, and all actors in it are actual tell-able actors
    // spawners of this actor need to validate that
    val maxJournalId: Int = journals.keys.max
    val minJournalId: Int = journals.keys.min
    val journalIds: Range = minJournalId to maxJournalId

    context.setReceiveTimeout(idleTimeout)

    override def postStop(): Unit = {
      if (pendingPromises.nonEmpty) {
        pendingPromises.foreach(_.tryFailure(PerPidActorStopping))
      }

      super.postStop()
    }

    val generalBehavior: Receive = {
      case GetMetadata(`pid`, promise) =>
        // NB: does not attempt to reconcile or retrieve metadata: solely for introspection in tests
        if (currentAction.isEmpty) {
          promise.trySuccess(layout.fold(Map.empty[Int, Long])(_.metadata.toMap))
        } else {
          waitingForMetadata = waitingForMetadata.incl(promise)
        }

      case ReceiveTimeout =>
        val idleSince = Instant.now().minus(javaIdleTimeout)
        log.debug("Per-pid actor for [{}] idle since [{}]", pid, idleSince)
        context.parent ! PerPidActorIdleSince(pid, idleSince, self)

      case cmd: PerPidCommand if draining =>
        // our parent will hand this to the next per-pid actor
        val promise = cmd.promiseForFailure
        pendingPromises = pendingPromises.excl(promise)
        if (!promise.isCompleted) context.parent ! DeferredByDrain(pid, cmd)

      case r @ ReplayMessages(_, _, _, _, maxSeqNrPromise) =>
        pendingPromises = pendingPromises.incl(maxSeqNrPromise)
        if (currentAction.isEmpty) {
          // A replay always locates the events afresh: the persistent actor may have written elsewhere (e.g. on another
          // node) since we cached the layout, and a write after this replay must go where the latest events are
          layout = None
          startLocating(r)
        } else {
          // A later replay supersedes a queued one (its persistent actor has restarted again). The replay runs after
          // the writes and deletes which arrived before it, or it could miss events which are about to be written.
          pending = pending.filter {
            case queued: ReplayMessages =>
              fail(queued.maxSeqNrPromise, OperationSuperseded)
              false
            case _ => true
          } :+ r
        }

      case d @ DeleteMessagesTo(toSequenceNr, donePromise) =>
        if (currentAction.isEmpty) {
          pendingPromises = pendingPromises.incl(donePromise)
          startWrite(d)
        } else {
          // Merge only with a delete at the end of the queue: moving a delete ahead of a queued write could delete
          // less than requested, since the journals cap a delete at the highest sequence number written so far
          pending.lastOption match {
            case Some(DeleteMessagesTo(target, otherDonePromise)) if target >= toSequenceNr =>
              donePromise.completeWith(otherDonePromise.future)

            case Some(DeleteMessagesTo(_, otherDonePromise)) =>
              otherDonePromise.completeWith(donePromise.future)
              pendingPromises = pendingPromises.excl(otherDonePromise).incl(donePromise)
              pending = pending.init :+ d

            case _ =>
              pendingPromises = pendingPromises.incl(donePromise)
              pending = pending :+ d
          }
        }

      case w @ WriteMessages(_, promise) =>
        pendingPromises = pendingPromises.incl(promise)
        if (currentAction.isEmpty) startWrite(w)
        else pending = pending :+ w

      case _: JournalProtocol.Response =>
      // late replies from a journal, e.g. the per-message failures after a WriteMessagesFailed

      case ootb =>
        log.info(
          "Out-of-the-blue message for per-pid actor [{}]: message class={}, sender={}",
          pid,
          ootb.getClass.getName,
          sender())
    }

    def receive: Receive = generalBehavior

    def transitionTo(next: Option[CurrentAction]): Unit = {
      val nextBehavior = next match {
        case None =>
          if (waitingForMetadata.nonEmpty) {
            val metaMap = layout.fold(Map.empty[Int, Long])(_.metadata.toMap)
            waitingForMetadata.foreach(_.trySuccess(metaMap))
            waitingForMetadata = Set.empty
          }

          if (pending.nonEmpty) {
            // the first of these becomes the current action and the rest are queued again, in the same order
            val stash = createStash()
            stash.prepend(pending.map(m => Envelope(m, ActorRef.noSender, context.system)))
            stash.unstashAll()
          }
          pending = Vector.empty
          PartialFunction.empty

        case Some(action) =>
          action.behavior(this)
      }
      currentAction = next
      context.become(nextBehavior.orElse(generalBehavior))
    }

    // these vars may be accessed by the current-action behaviors
    /** Promises we have received but not completed... must fail them if the actor stops */
    var pendingPromises: Set[Promise[_]] = Set.empty
    var layout: Option[EntityLayout] = None
    var waitingForMetadata: Set[Promise[Map[Int, Long]]] = Set.empty
    val instanceId: Int = ThreadLocalRandom.current().nextInt()
    var draining: Boolean = false

    def drainThenStop(): Unit = {
      // once our parent gets this, it will stop sending us messages (potentially starting a new per-pid actor)
      context.parent ! PerPidActorRequestsStop(pid, self)
      draining = true
      transitionTo(None)
    }

    private var currentAction: Option[CurrentAction] = None
    private val javaIdleTimeout = idleTimeout.toJava
    // replays, writes and deletes waiting for the current action, run in arrival order
    private var pending: Vector[PerPidCommand] = Vector.empty

    def succeed[T](promise: Promise[T], value: T): Unit = {
      promise.trySuccess(value)
      pendingPromises = pendingPromises.excl(promise)
    }

    def fail(promise: Promise[_], ex: Throwable): Unit = {
      promise.tryFailure(ex)
      pendingPromises = pendingPromises.excl(promise)
    }

    def failAndTransition(promise: Promise[_], ex: Throwable): Unit = {
      fail(promise, ex)
      layout = None
      transitionTo(None)
    }

    def failAndDrain(promise: Promise[_], ex: Throwable): Unit = {
      fail(promise, ex)
      layout = None
      drainThenStop()
    }

    def probe(journalId: Int): Unit =
      journals(journalId) ! JournalProtocol.ReplayMessages(-1, Long.MaxValue, 1, pid, self)

    def startLocating(cmd: PerPidCommand): Unit = {
      probe(maxJournalId)
      transitionTo(Some(new Locating(cmd, maxJournalId, SortedMap.empty, None)))
    }

    def startWrite(cmd: WriteOp): Unit =
      layout match {
        case None    => startLocating(cmd)
        case Some(l) => transitionTo(nextAction(cmd, l, None))
      }

    /**
     * What to do for the command once the layout is known.
     *
     * @param latestEvent
     *   the latest event in the newest journal holding events, if the layout was just located
     */
    def nextAction(cmd: PerPidCommand, l: EntityLayout, latestEvent: Option[PersistentRepr]): Option[CurrentAction] =
      cmd match {
        case w: WriteMessages => Some(new WritingEvents(w, l))

        case d @ DeleteMessagesTo(toSequenceNr, promise) =>
          val targets = l.journalsWithEvents(journalIds).filter(id => l.lowerBound(id) < toSequenceNr)
          if (targets.isEmpty) {
            // no-op: we don't have any events up to toSequenceNr
            succeed(promise, ())
            None
          } else Some(new DeletingEvents(d, targets))

        case r: ReplayMessages =>
          val highest = l.highestSeqNr
          if (r.toSequenceNr <= 0 || r.max <= 0) {
            succeed(r.maxSeqNrPromise, highest)
            None
          } else if (r.isReplayOnlyLast) {
            if (r.toSequenceNr >= highest) {
              // the latest event is the one we found when locating (none if it was deleted)
              latestEvent.foreach(repr => r.callback(stripMultiJournalMetadata(repr)._1))
              succeed(r.maxSeqNrPromise, highest)
              None
            } else
              l.journalFor(r.toSequenceNr, journalIds) match {
                case Some(journalId) =>
                  journals(journalId) ! JournalProtocol.ReplayMessages(-1, r.toSequenceNr, 1, pid, self)
                  Some(new ReplayingLast(r, highest))

                case None =>
                  succeed(r.maxSeqNrPromise, highest)
                  None
              }
          } else {
            val legs = l.legs(math.max(r.fromSequenceNr, 1L), r.toSequenceNr, journalIds)
            if (legs.isEmpty) {
              succeed(r.maxSeqNrPromise, highest)
              None
            } else Some(ReplayingLegs.start(this, r, l, legs, r.max))
          }
      }
  }

  private def stripMultiJournalMetadata(repr: PersistentRepr): (PersistentRepr, Option[MultiJournalMetadata]) = {
    def withoutMetadata: PersistentRepr =
      PersistentImpl(
        payload = repr.payload,
        sequenceNr = repr.sequenceNr,
        persistenceId = repr.persistenceId,
        manifest = repr.manifest,
        deleted = repr.deleted,
        sender = repr.sender,
        writerUuid = repr.writerUuid,
        timestamp = repr.timestamp,
        metadata = None)

    repr.metadata match {
      case None => repr -> None
      case current @ Some(meta) =>
        meta match {
          case multi: MultiJournalMetadata => withoutMetadata -> Some(multi)
          case composite: CompositeMetadata =>
            CompositeMetadata.extract[MultiJournalMetadata](current) match {
              case m @ Some(meta) =>
                CompositeMetadata.construct(composite.entries.filterNot(_ == meta)) match {
                  case None               => withoutMetadata -> m
                  case Some(strippedMeta) => repr.withMetadata(strippedMeta) -> m
                }

              case None => repr -> None
            }
          case _ => repr -> None
        }
    }
  }

  private[multijournal] final case class GetMetadata(pid: String, promise: Promise[Map[Int, Long]])

  private final case class PerPidActorIdleSince(pid: String, time: Instant, actor: ActorRef)

  private sealed trait PerPidCommand {
    def promiseForFailure: Promise[Nothing]
  }

  private final case class ReplayMessages(
      fromSequenceNr: Long,
      toSequenceNr: Long,
      max: Long,
      callback: PersistentRepr => Unit,
      maxSeqNrPromise: Promise[Long])
      extends PerPidCommand {
    def isMaxSeqNrQuery: Boolean = toSequenceNr == 0
    def isReplayOnlyLast: Boolean = fromSequenceNr == -1
    def promiseForFailure: Promise[Nothing] = maxSeqNrPromise.asInstanceOf[Promise[Nothing]]
  }

  private sealed trait WriteOp extends PerPidCommand

  private final case class DeleteMessagesTo(toSequenceNr: Long, promise: Promise[Unit]) extends WriteOp {
    def promiseForFailure: Promise[Nothing] = promise.asInstanceOf[Promise[Nothing]]
  }

  private final case class WriteMessages(messages: Seq[AtomicWrite], promise: Promise[Seq[Try[Unit]]]) extends WriteOp {
    def promiseForFailure: Promise[Nothing] = promise.asInstanceOf[Promise[Nothing]]
  }

  private sealed trait CurrentAction {

    /** Only safe to call within the actor thread */
    def behavior(actor: PerPidActor): Actor.Receive
  }

  /**
   * Walks from the newest journal to older ones, asking each for its latest event, until finding an event with metadata
   * (which describes all older journals) or reaching the oldest journal. Events without metadata (e.g. written by the
   * plain journal, before this plugin was used or after a rollback) just mean that the walk continues.
   *
   * @param highs
   *   the highest sequence number of each journal visited so far which has events
   * @param newest
   *   the newest journal with events found so far, with its highest sequence number and latest (non-deleted) event
   */
  private final class Locating(
      cmd: PerPidCommand,
      journalId: Int,
      highs: SortedMap[Int, Long],
      newest: Option[(Int, Long, Option[PersistentRepr])])
      extends CurrentAction {
    def behavior(actor: PerPidActor): Actor.Receive = {
      var latest: Option[PersistentRepr] = None

      {
        case JournalProtocol.ReplayMessagesFailure(cause) =>
          actor.failAndTransition(cmd.promiseForFailure, cause)

        case JournalProtocol.ReplayedMessage(repr) =>
          if (latest.isEmpty) latest = Some(repr)
          else protocolViolation(actor, "received more messages from the journal than requested")

        case JournalProtocol.RecoverySuccess(0) if latest.nonEmpty =>
          protocolViolation(actor, "received messages from the journal but highestSeqNr was 0")

        case JournalProtocol.RecoverySuccess(highestSeqNr) =>
          val nextNewest =
            if (newest.isEmpty && highestSeqNr > 0) Some((journalId, highestSeqNr, latest)) else newest
          val nextHighs = if (highestSeqNr > 0) highs.updated(journalId, highestSeqNr) else highs
          val metadata = latest.flatMap(stripMultiJournalMetadata(_)._2)

          if (metadata.nonEmpty || journalId == actor.minJournalId) {
            located(actor, metadata, nextHighs, nextNewest)
          } else {
            actor.probe(journalId - 1)
            actor.transitionTo(Some(new Locating(cmd, journalId - 1, nextHighs, nextNewest)))
          }
      }
    }

    private def located(
        actor: PerPidActor,
        metadataFromEvent: Option[MultiJournalMetadata],
        highs: SortedMap[Int, Long],
        newest: Option[(Int, Long, Option[PersistentRepr])]): Unit = {
      val writeJournalId = newest.fold(actor.defaultWriteJournalId)(n => math.max(n._1, actor.defaultWriteJournalId))
      // metadata on an event in this journal describes the older journals
      val olderJournals = metadataFromEvent.fold(Map.empty[Int, Long])(_.toMap.filter(_._1 < journalId))
      val highestSeqNr = newest.fold(0L)(_._2)
      // the newest journal with events must hold the highest sequence number, or we would reuse sequence numbers
      Try(MultiJournalMetadata(olderJournals ++ highs.filter(_._1 < writeJournalId)))
        .filter(_.maxSeqNrKnown.forall(_ <= highestSeqNr)) match {
        case Success(metadata) =>
          val l = EntityLayout(writeJournalId, metadata, highestSeqNr)
          actor.layout = Some(l)
          actor.transitionTo(actor.nextAction(cmd, l, newest.flatMap(_._3)))

        case Failure(_) =>
          actor.log.error(
            "Inconsistent sequence numbers across journals for [{}]: metadata [{}], highest per journal [{}]",
            actor.pid,
            olderJournals,
            highs)
          actor.failAndTransition(cmd.promiseForFailure, InconsistentJournals)
      }
    }

    private def protocolViolation(actor: PerPidActor, detail: String): Unit = {
      actor.log.error("JournalProtocol violation: Per-pid actor for [{}] {}", actor.pid, detail)
      actor.failAndTransition(cmd.promiseForFailure, JournalProtocolViolation)
    }
  }

  /** Replays the journals holding the requested events, oldest first, passing each event on as it arrives */
  private final class ReplayingLegs(cmd: ReplayMessages, layout: EntityLayout, legs: Vector[ReplayLeg], remaining: Long)
      extends CurrentAction {
    def behavior(actor: PerPidActor): Actor.Receive = {
      val leg = legs.head
      var left = remaining
      var lastSeqNr = leg.fromSequenceNr - 1

      {
        case JournalProtocol.ReplayMessagesFailure(cause) =>
          actor.failAndTransition(promise, cause)

        case JournalProtocol.ReplayedMessage(repr) =>
          if (repr.sequenceNr <= lastSeqNr || repr.sequenceNr > leg.toSequenceNr || left <= 0) {
            actor.log.error(
              "JournalProtocol violation: Per-pid actor for [{}] received an unexpected event [{}] from journal [{}]",
              actor.pid,
              repr.sequenceNr,
              leg.journalId)
            actor.failAndTransition(promise, JournalProtocolViolation)
          } else {
            lastSeqNr = repr.sequenceNr
            if (left != Long.MaxValue) left -= 1 // Long.MaxValue means unbounded
            cmd.callback(stripMultiJournalMetadata(repr)._1)
          }

        case JournalProtocol.RecoverySuccess(highestSeqNr) =>
          if (leg.journalId == layout.writeJournalId && highestSeqNr > layout.highestSeqNr) {
            actor.log.error(
              "Detected competing write for [{}], stopping per-pid actor (expected={}, actual={})",
              actor.pid,
              layout.highestSeqNr,
              highestSeqNr)
            actor.failAndDrain(promise, PerPidActorStopping)
          } else if (legs.size == 1 || left <= 0) {
            actor.succeed(promise, layout.highestSeqNr)
            actor.transitionTo(None)
          } else {
            actor.transitionTo(Some(ReplayingLegs.start(actor, cmd, layout, legs.tail, left)))
          }
      }
    }

    private def promise = cmd.maxSeqNrPromise
  }

  private object ReplayingLegs {
    def start(
        actor: PerPidActor,
        cmd: ReplayMessages,
        layout: EntityLayout,
        legs: Vector[ReplayLeg],
        remaining: Long): ReplayingLegs = {
      val leg = legs.head
      actor.journals(leg.journalId) ! JournalProtocol.ReplayMessages(
        leg.fromSequenceNr,
        leg.toSequenceNr,
        remaining,
        actor.pid,
        actor.self)
      new ReplayingLegs(cmd, layout, legs, remaining)
    }
  }

  /** Replay-only-last below the highest sequence number: asks the journal holding toSequenceNr */
  private final class ReplayingLast(cmd: ReplayMessages, highestSeqNr: Long) extends CurrentAction {
    def behavior(actor: PerPidActor): Actor.Receive = {
      var latest: Option[PersistentRepr] = None

      {
        case JournalProtocol.ReplayMessagesFailure(cause) =>
          actor.failAndTransition(cmd.maxSeqNrPromise, cause)

        case JournalProtocol.ReplayedMessage(repr) =>
          if (latest.isEmpty && repr.sequenceNr <= cmd.toSequenceNr) latest = Some(repr)
          else {
            actor.log.error(
              "JournalProtocol violation: Per-pid actor for [{}] received more messages from the journal than requested",
              actor.pid)
            actor.failAndTransition(cmd.maxSeqNrPromise, JournalProtocolViolation)
          }

        case JournalProtocol.RecoverySuccess(_) =>
          latest.foreach(repr => cmd.callback(stripMultiJournalMetadata(repr)._1))
          actor.succeed(cmd.maxSeqNrPromise, highestSeqNr)
          actor.transitionTo(None)
      }
    }
  }

  private final class DeletingEvents(_cmd: DeleteMessagesTo, journalIds: Seq[Int]) extends CurrentAction {
    def behavior(actor: PerPidActor): Actor.Receive = {
      actor.journals(journalIds.head) ! JournalProtocol.DeleteMessagesTo(actor.pid, _cmd.toSequenceNr, actor.self)

      {
        case DeleteMessagesFailure(cause, _) =>
          actor.fail(_cmd.promise, cause)
          actor.transitionTo(None)

        case _: DeleteMessagesSuccess =>
          if (journalIds.size == 1) {
            actor.succeed(_cmd.promise, ())
            actor.transitionTo(None)
          } else actor.transitionTo(Some(new DeletingEvents(_cmd, journalIds.tail)))
      }
    }
  }

  private final class WritingEvents(_cmd: WriteMessages, layout: EntityLayout) extends CurrentAction {
    def behavior(actor: PerPidActor): Actor.Receive = {
      val metadata = layout.metadata
      // The metadata describes the older journals, so the oldest journal gets none. Its events then stay readable
      // without this plugin, e.g. by nodes which haven't been updated yet when adding the multi-journal.
      val attachMetadata = layout.writeJournalId > actor.minJournalId
      val messagesWithMeta =
        _cmd.messages.map { write =>
          val payload = write.payload.map { repr =>
            if (!attachMetadata) stripMultiJournalMetadata(repr)._1
            else
              repr.metadata match {
                case None | Some(_: MultiJournalMetadata) => repr.withMetadata(metadata)
                case Some(CompositeMetadata(entries)) =>
                  CompositeMetadata
                    .construct(metadata +: entries.filter(!_.isInstanceOf[MultiJournalMetadata]))
                    .fold(repr)(repr.withMetadata)

                case Some(otherMeta) =>
                  repr.withMetadata(new CompositeMetadata(Seq(metadata, otherMeta)))
              }
          }
          AtomicWrite(payload)
        }
      actor
        .journals(layout.writeJournalId) ! JournalProtocol.WriteMessages(messagesWithMeta, actor.self, actor.instanceId)
      var promiseResponse: List[Try[Unit]] = Nil
      val remaining = mutable.ListBuffer.from(messagesWithMeta.map(_.payload.size))

      def ack(result: Try[Unit]): Unit =
        if (remaining.head == 1) {
          // Last response for this atomic write... either all succeeded or all failed
          promiseResponse = result :: promiseResponse
          remaining.dropInPlace(1)

          if (remaining.isEmpty) {
            val results = promiseResponse.reverse
            actor.layout = if (results.forall(_.isSuccess)) {
              val highest = _cmd.messages.iterator.map(_.highestSequenceNr).max
              Some(layout.copy(highestSeqNr = math.max(layout.highestSeqNr, highest)))
            } else None // not worth working out which sequence numbers were written
            actor.succeed(_cmd.promise, results)
            actor.transitionTo(None)
          }
        } else {
          remaining.update(0, remaining.head - 1)
        }

      {
        case JournalProtocol.WriteMessagesSuccessful =>

        case JournalProtocol.WriteMessagesFailed(cause, _) =>
          actor.fail(_cmd.promise, cause)
          actor.layout = None
          actor.transitionTo(None)

        case JournalProtocol.WriteMessageSuccess(_, instanceId) if actor.instanceId == instanceId =>
          ack(SuccessUnit)

        case JournalProtocol.WriteMessageRejected(_, cause, instanceId) if actor.instanceId == instanceId =>
          ack(Failure(cause))

        case _: JournalProtocol.WriteMessageSuccess | _: JournalProtocol.WriteMessageRejected |
            _: JournalProtocol.WriteMessageFailure =>
        // no-op
      }
    }
  }

  private final case class PerPidActorStopped(persistenceId: String, actor: ActorRef)
  private final case class JournalStopped(id: Int)

  private final class UnderlyingJournalStopped(id: Int, path: String)
      extends IllegalStateException(
        s"Journal [$id] ($path) of the multi-journal has stopped, so the multi-journal fails every operation until the " +
        "actor system is restarted")
      with NoStackTrace
  private final case class PerPidActorRequestsStop(persistenceId: String, actor: ActorRef)
  private final case class DeferredByDrain(persistenceId: String, cmd: PerPidCommand)

  private val SuccessUnit = Success(())
  private val JournalProtocolViolation = new IllegalStateException("JournalProtocol violation detected")
    with NoStackTrace
  private val PerPidActorStopping = new RuntimeException("Per-pid actor is stopping") with NoStackTrace
  private val OperationSuperseded = new RuntimeException("Operation superseded") with NoStackTrace
  private val InconsistentJournals = new IllegalStateException(
    "Sequence numbers in the journals are inconsistent for this persistence ID") with NoStackTrace
}

/**
 * INTERNAL API
 *
 * Not final only so that tests can allow other underlying journals: see [[allowedJournals]].
 */
@InternalApi
private[multijournal] class MultiJournal(config: Config, cfgPath: String) extends AsyncWriteJournal with AsyncReplay {
  import MultiJournal._

  private val log = Logging(context.system, classOf[MultiJournal])

  /** The classes of the journals this can be used with; overridden in tests */
  protected def allowedJournals: Set[String] = AllowedJournals

  private val perPidIdleTimeout = config.getDuration("metadata-cache-lifetime").toScala

  private def spawnJournals(): Map[Int, ActorRef] = {
    val cfg = config.getObject("journals")
    val (minJournal, maxJournal) = cfg.keySet.asScala.foldLeft(Int.MaxValue -> -1) {
      case ((minJournalId, maxJournalId), candidate) =>
        val kOpt = candidate.toIntOption
        require(kOpt.exists(_ >= 0), s"Journal keys must be non-negative integers, got [$candidate]")

        val cfgVal = cfg.get(candidate)
        cfgVal.unwrapped match {
          case _: String =>
            val k = kOpt.get
            minJournalId.min(k) -> maxJournalId.max(k)

          case _ =>
            throw new IllegalArgumentException(s"Journal values must be strings, got [$cfgVal] for key $candidate")
        }
    }
    require(maxJournal >= minJournal, "At least one journal must be specified")

    val overallConfig = context.system.settings.config
    val pluginConfig = config

    val journals = (minJournal to maxJournal).iterator.map { key =>
      val path = pluginConfig.getString(s"journals.$key")
      require(overallConfig.hasPath(path), s"Journal values must be valid config paths, got [$path] for $key")

      val actor = persistence.journalFor(path)
      val config = persistence.configFor(actor)
      require(
        allowedJournals(config.getString("class")),
        s"Journal class [${config.getString("class")}] for key $key (path=$path) is not supported by multi-journal")

      key -> actor
    }.toMap

    journals.foreach { case (id, journal) =>
      context.watchWith(journal, JournalStopped(id))
    }
    journals
  }

  private val journals =
    try { spawnJournals() }
    catch { case NonFatal(ex) => log.error(ex, "Startup failed"); throw ex }

  // journals newer than this are the read-only tail: they only receive writes for persistence IDs which already have
  // events in them
  private val defaultWriteJournalId: Int = {
    val readOnlyTail = config.getInt("read-only-tail")
    val (minJournalId, maxJournalId) = (journals.keys.min, journals.keys.max)
    require(
      readOnlyTail >= 0 && readOnlyTail <= maxJournalId - minJournalId,
      s"read-only-tail must be between 0 and the number of journals minus 1, was [$readOnlyTail]")
    if (readOnlyTail > 0)
      log.info(
        "Journals [{}] are read-only: new events go to journal [{}] unless a persistence ID already has events in a newer journal",
        ((maxJournalId - readOnlyTail + 1) to maxJournalId).mkString(", "),
        maxJournalId - readOnlyTail)
    maxJournalId - readOnlyTail
  }

  private val coordinatedShutdown = CoordinatedShutdown(context.system)

  override def receivePluginInternal: Receive = {
    case DeferredByDrain(pid, cmd) =>
      commandToPid(pid, cmd)

    case gm @ GetMetadata(pid, promise) =>
      perPidActors.get(pid) match {
        case None => promise.trySuccess(Map.empty)
        case Some(handle) =>
          handle.lastAccess = Instant.now()
          handle.ref ! gm
      }

    case PerPidActorIdleSince(pid, time, actor) =>
      perPidActors.get(pid) match {
        case Some(handle) if handle.ref == actor =>
          if (handle.lastAccess.isBefore(time)) {
            // ensures that a subsequent command will go to a new per-pid actor
            perPidActors.remove(pid)
            handle.ref ! PoisonPill
          }
        // else, a message was forwarded concurrently with the timeout firing, it will fire again

        case _ =>
      }

    case PerPidActorRequestsStop(persistenceId, actor) =>
      perPidActors.get(persistenceId).filter(_.ref == actor).foreach { _ =>
        perPidActors.remove(persistenceId)
      }
      actor ! PoisonPill

    case PerPidActorStopped(pid, actor) =>
      perPidActors.get(pid).filter(_.ref == actor).foreach { _ =>
        perPidActors.remove(pid)
      }

    case JournalStopped(id) =>
      if (journalStopped.isEmpty) {
        val path = config.getString(s"journals.$id")
        val cause = new UnderlyingJournalStopped(id, path)
        // Akka Persistence never recreates a stopped journal plugin, so fail every operation from now on rather than
        // leaving them without a reply (writes would wait forever)
        if (coordinatedShutdown.shutdownReason().isEmpty)
          log.error(
            "Journal [{}] ({}) stopped: the multi-journal will fail every operation until the actor system is restarted",
            id,
            path)
        journalStopped = Some(cause)
        // their pending operations fail as they stop
        perPidActors.valuesIterator.foreach(handle => context.stop(handle.ref))
        perPidActors.clear()
      }
  }

  override def asyncWriteMessages(messages: Seq[AtomicWrite]): Future[Seq[Try[Unit]]] =
    if (messages.isEmpty) Future.successful(Nil)
    else {
      if (messages.size > 1 && messages.iterator.map(_.persistenceId).toSet.size > 1) {
        Future.failed(
          new IllegalArgumentException("Multiple persistence IDs per WriteMessages is not supported") with NoStackTrace)
      } else {
        val promise = Promise[Seq[Try[Unit]]]()
        commandToPid(messages.head.persistenceId, WriteMessages(messages, promise))
        promise.future
      }
    }

  override def asyncDeleteMessagesTo(persistenceId: String, toSequenceNr: Long): Future[Unit] = {
    val promise = Promise[Unit]()
    commandToPid(persistenceId, DeleteMessagesTo(toSequenceNr, promise))
    promise.future
  }

  override def replayMessages(persistenceId: String, fromSequenceNr: Long, toSequenceNr: Long, max: Long)(
      recoveryCallback: PersistentRepr => Unit): Future[Long] = {
    val promise = Promise[Long]()
    commandToPid(persistenceId, ReplayMessages(fromSequenceNr, toSequenceNr, max, recoveryCallback, promise))
    promise.future
  }

  override def asyncReplayMessages(persistenceId: String, fromSequenceNr: Long, toSequenceNr: Long, max: Long)(
      recoveryCallback: PersistentRepr => Unit): Future[Unit] = throw new IllegalStateException(
    "asyncReplayMessages is not supposed to be called when implementing AsyncReplay.  This is a bug, please report")

  override def asyncReadHighestSequenceNr(persistenceId: String, fromSequenceNr: Long): Future[Long] =
    throw new IllegalStateException(
      "asyncReadHighestSequenceNr is not supposed to be called when implementing AsyncReplay.  This is a bug, please report")

  private def commandToPid(persistenceId: String, cmd: PerPidCommand): Unit = journalStopped match {
    case Some(cause) => cmd.promiseForFailure.tryFailure(cause)
    case None        => toPerPidActor(persistenceId, cmd)
  }

  private def toPerPidActor(persistenceId: String, cmd: PerPidCommand): Unit = {
    val actor = perPidActors.get(persistenceId) match {
      case Some(handle) =>
        handle.lastAccess = Instant.now()
        handle.ref

      case None =>
        val handle =
          new PerPidHandle(
            context.actorOf(perPidHandle(persistenceId, perPidIdleTimeout, journals, defaultWriteJournalId)),
            Instant.now())
        perPidActors.update(persistenceId, handle)
        context.watchWith(handle.ref, PerPidActorStopped(persistenceId, handle.ref))
        handle.ref
    }
    actor ! cmd
  }

  private val perPidActors = mutable.Map.empty[String, PerPidHandle]

  /** Set when an underlying journal has stopped: every operation then fails with it */
  private var journalStopped: Option[Throwable] = None
}
