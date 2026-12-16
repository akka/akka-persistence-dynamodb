/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.journal

import java.time.Instant
import java.util.concurrent.CompletionException

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.util.Failure
import scala.util.Success
import scala.util.Try
import scala.util.control.NonFatal

import akka.Done
import akka.actor.ActorRef
import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.adapter._
import akka.annotation.InternalApi
import akka.event.Logging
import akka.persistence.AtomicWrite
import akka.persistence.PersistentRepr
import akka.persistence.SerializedEvent
import akka.persistence.dynamodb.DynamoDBSettings
import akka.persistence.dynamodb.InstrumentationProvider
import akka.persistence.dynamodb.internal.InstantFactory
import akka.persistence.dynamodb.internal.JournalDao
import akka.persistence.dynamodb.internal.PubSub
import akka.persistence.dynamodb.internal.SerializedEventMetadata
import akka.persistence.dynamodb.internal.SerializedJournalItem
import akka.persistence.dynamodb.query.scaladsl.DynamoDBReadJournal
import akka.persistence.dynamodb.util.ClientProvider
import akka.persistence.journal.AsyncReplay
import akka.persistence.journal.AsyncWriteJournal
import akka.persistence.journal.Tagged
import akka.persistence.query.PersistenceQuery
import akka.persistence.typed.PersistenceId
import akka.serialization.Serialization
import akka.serialization.SerializationExtension
import akka.serialization.Serializers
import akka.stream.scaladsl.Sink
import com.typesafe.config.Config
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException

/**
 * INTERNAL API
 */
@InternalApi
private[dynamodb] object DynamoDBJournal {
  final case class WriteFinished(persistenceId: String, done: Future[_])

  def deserializeItem(serialization: Serialization, row: SerializedJournalItem): PersistentRepr = {
    if (row.payload.isEmpty)
      throw new IllegalStateException("Expected event payload to be loaded.")
    // note that FilteredPayload is not filtered out here, but that is handled by PersistentActor and EventSourcedBehavior
    val payload = serialization.deserialize(row.payload.get, row.serId, row.serManifest).get
    val repr = PersistentRepr(
      payload,
      row.seqNr,
      row.persistenceId,
      writerUuid = row.writerUuid,
      manifest = "", // classic event adapter not supported
      deleted = false,
      sender = ActorRef.noSender)

    val reprWithMeta = row.metadata match {
      case None => repr
      case Some(meta) =>
        repr.withMetadata(serialization.deserialize(meta.payload, meta.serId, meta.serManifest).get)
    }
    reprWithMeta
  }

  val FutureDone: Future[Done] = Future.successful(Done)
}

/**
 * INTERNAL API
 */
@InternalApi
private[dynamodb] final class DynamoDBJournal(config: Config, cfgPath: String)
    extends AsyncWriteJournal
    with AsyncReplay {
  import DynamoDBJournal._

  implicit val system: ActorSystem[_] = context.system.toTyped
  implicit val ec: ExecutionContext = context.dispatcher

  private val log = Logging(context.system, classOf[DynamoDBJournal])

  private val sharedConfigPath = cfgPath.replaceAll("""\.journal$""", "")
  private val serialization: Serialization = SerializationExtension(context.system)
  private val settings = DynamoDBSettings(context.system.settings.config.getConfig(sharedConfigPath))
  log.debug("DynamoDB journal starting up")
  private val instrumentation = InstrumentationProvider(system).instrumentation

  private val client = ClientProvider(system).clientFor(sharedConfigPath + ".client")
  private val journalDao = new JournalDao(system, settings, client)

  private val query = PersistenceQuery(system).readJournalFor[DynamoDBReadJournal](sharedConfigPath + ".query")

  private val pubSub: Option[PubSub] =
    if (settings.journalPublishEvents) Some(PubSub(system))
    else None

  // if there are pending writes when an actor restarts we must wait for
  // them to complete before we can read the highest sequence number or we will miss it
  private val writesInProgress = new java.util.HashMap[String, Future[Seq[Try[Unit]]]]()

  override def receivePluginInternal: Receive = { case WriteFinished(pid, f) =>
    writesInProgress.remove(pid, f)
  }

  override def asyncWriteMessages(messages: Seq[AtomicWrite]): Future[Seq[Try[Unit]]] = {
    def atomicWrite(atomicWrite: AtomicWrite, instrumentationContext: AnyRef): Future[Seq[Try[Unit]]] = {
      val serialized: Try[Seq[SerializedJournalItem]] = Try {
        atomicWrite.payload.map { pr =>
          val (event, tags) = pr.payload match {
            case Tagged(payload, tags) =>
              (payload.asInstanceOf[AnyRef], tags)
            case other =>
              (other.asInstanceOf[AnyRef], Set.empty[String])
          }

          val serializedEvent = event match {
            case s: SerializedEvent => s // already serialized
            case _ =>
              instrumentation.beforeSerializeEvent(pr.sequenceNr, instrumentationContext)
              val bytes = serialization.serialize(event).get
              val serializer = serialization.findSerializerFor(event)
              val manifest = Serializers.manifestFor(serializer, event)
              instrumentation.afterSerializeEvent(pr.sequenceNr, instrumentationContext)
              new SerializedEvent(bytes, serializer.identifier, manifest)
          }

          val metadata = pr.metadata.map { meta =>
            val m = meta.asInstanceOf[AnyRef]
            val serializedMeta = serialization.serialize(m).get
            val metaSerializer = serialization.findSerializerFor(m)
            val metaManifest = Serializers.manifestFor(metaSerializer, m)
            val id: Int = metaSerializer.identifier
            SerializedEventMetadata(id, metaManifest, serializedMeta)
          }

          // monotonically increasing, at least 1 microsecond more than previous timestamp
          val timestamp = InstantFactory.now()

          val ret = SerializedJournalItem(
            pr.persistenceId,
            pr.sequenceNr,
            timestamp,
            InstantFactory.EmptyTimestamp,
            Some(serializedEvent.bytes),
            serializedEvent.serializerId,
            serializedEvent.serializerManifest,
            pr.writerUuid,
            tags,
            metadata)

          if (settings.validateDeserialization) {
            try {
              deserializeItem(serialization, ret)
            } catch {
              case NonFatal(ex) =>
                throw new IllegalArgumentException(
                  s"Potential poison event of class [${event.getClass.getName}] was not deserializable: persistenceId [${pr.persistenceId}]",
                  ex)
            }
          }

          ret
        }
      }

      serialized match {
        case Success(writes) =>
          journalDao
            .writeEvents(writes)
            .map { _ =>
              pubSub.foreach { ps =>
                atomicWrite.payload.zip(writes).foreach { case (pr, serialized) =>
                  ps.publish(pr, serialized.writeTimestamp)
                }
              }
              Nil // successful writes
            }
            .recoverWith { case e: CompletionException =>
              e.getCause match {
                case error: ProvisionedThroughputExceededException => // reject retryable errors
                  Future.successful(atomicWrite.payload.map(_ => Failure(error)))
                case error => // otherwise journal failure
                  Future.failed(error)
              }
            }

        case Failure(exc) =>
          Future.failed(exc)
      }
    }

    val persistenceId = messages.head.persistenceId
    val numEvents =
      if (messages.size == 1) messages.head.size
      else messages.iterator.map(_.size).sum

    val context = instrumentation.writeEventsCalled(persistenceId, messages.head.lowestSequenceNr, numEvents)
    val writeResult: Future[Seq[Try[Unit]]] =
      if (numEvents == 1 || messages.size == 1)
        atomicWrite(messages.head, context)
      else {
        // persistAsync case
        // easiest to just group all into a single AtomicWrite
        val batch = AtomicWrite(messages.flatMap(_.payload))
        atomicWrite(batch, context)
      }

    writesInProgress.put(persistenceId, writeResult)
    writeResult.onComplete { _ =>
      self ! WriteFinished(persistenceId, writeResult)
    }
    writeResult
  }

  override def asyncDeleteMessagesTo(persistenceId: String, toSequenceNr: Long): Future[Unit] = {
    val entityType = PersistenceId.extractEntityType(persistenceId)
    val timeToLiveSettings = settings.timeToLiveSettings.eventSourcedEntities.get(entityType)
    timeToLiveSettings.useTimeToLiveForDeletes match {
      case Some(timeToLive) =>
        val expiryTimestamp = Instant.now().plusSeconds(timeToLive.toSeconds)
        log.debug(
          "deleting events with time-to-live for persistence id [{}], to sequence number [{}], expiring at [{}]",
          persistenceId,
          toSequenceNr,
          expiryTimestamp)
        journalDao.updateEventExpiry(persistenceId, toSequenceNr, resetSequenceNumber = false, expiryTimestamp)
      case None =>
        log.debug("asyncDeleteMessagesTo persistenceId [{}], toSequenceNr [{}]", persistenceId, toSequenceNr)
        journalDao.deleteEventsTo(persistenceId, toSequenceNr, resetSequenceNumber = false)
    }
  }

  override def replayMessages(persistenceId: String, fromSequenceNr: Long, toSequenceNr: Long, max: Long)(
      recoveryCallback: PersistentRepr => Unit): Future[Long] = {
    if (log.isDebugEnabled) {
      log.debug(s"replayMessages [$persistenceId] [${if (fromSequenceNr == -1) "last" else fromSequenceNr}]")
    }

    val perItem = { (item: SerializedJournalItem, context: AnyRef) =>
      if (item.payload.isDefined) {
        instrumentation.beforeDeserializeEvent(context)
        val repr = deserializeItem(serialization, item)
        instrumentation.afterDeserializeEvent(context)
        recoveryCallback(repr)
      }
    }

    // EmptyTimestamp is from an item without a timestamp, see JournalDao.highestItemWithoutTimestamp
    def checkHighestTimestamp(highest: (Long, Instant)): Future[(Long, Instant)] = {
      val (seqNr, timestamp) = highest
      if (seqNr > 0 && timestamp == InstantFactory.EmptyTimestamp)
        Future.failed(JournalDao.highestItemWithoutTimestamp(persistenceId, seqNr))
      else Future.successful(highest)
    }

    val pendingWrite = Option(writesInProgress.get(persistenceId)) match {
      case Some(f) =>
        log.debug("Write in progress for [{}], deferring replayMessages until write completed", persistenceId)
        // we only want to make write - replay sequential, not fail if previous write failed
        f.recover { case _ => Done }(ExecutionContext.parasitic)
      case None => FutureDone
    }

    pendingWrite.flatMap { _ =>
      val highestSeqNrAndTimestamp = if (toSequenceNr <= 0 || max == 0) {
        // no replay
        journalDao.readHighestSequenceNrAndTimestamp(persistenceId)
      } else if (fromSequenceNr == -1) {
        // replay only the latest event (at or below toSequenceNr), but still report the highest sequence number
        val highestIfNotLatest =
          if (toSequenceNr == Long.MaxValue) None
          else Some(journalDao.readHighestSequenceNrAndTimestamp(persistenceId))

        query
          .internalLatestEventByPersistenceId(persistenceId, toSequenceNr)
          .flatMap { latest =>
            val latestSeqNrAndTimestamp = latest.fold(0L -> Instant.EPOCH) { case (item, context) =>
              perItem(item, context)
              item.seqNr -> item.writeTimestamp
            }
            highestIfNotLatest.getOrElse(checkHighestTimestamp(latestSeqNrAndTimestamp))
          }
      } else if (fromSequenceNr >= 0 && toSequenceNr == Long.MaxValue && max == Long.MaxValue) {
        // this is the normal case, highest sequence number from last event
        // note that in the case where the last event persisted saved a snapshot (thus recovery will be from 1 + that event's
        // sequenceNr), we actually do need to read from that event but not send it, otherwise we would report a highSeqNr of 0
        // event 0 does not normally ever get persisted, so we treat fromSequenceNr = 0 as if it were 1.
        val effectiveFrom = (fromSequenceNr - 1).max(1)
        val fromStream = query
          .internalCurrentEventsByPersistenceId(
            persistenceId,
            effectiveFrom,
            toSequenceNr,
            includeDeleted = true,
            payloadFromSeqNr = fromSequenceNr)
          .runWith(Sink.fold((0L, Instant.EPOCH)) { case (_, (item, context)) =>
            if (item.seqNr >= fromSequenceNr) { perItem(item, context) }
            (item.seqNr, item.writeTimestamp)
          })
          .flatMap(checkHighestTimestamp)(ExecutionContext.parasitic)

        if (fromSequenceNr == 1) fromStream
        else
          fromStream.flatMap {
            case (0L, _) =>
              // nothing replayed, but we could be starting from ahead of what we deleted to
              journalDao.readHighestSequenceNrAndTimestamp(persistenceId)

            case _ => fromStream
          }(ExecutionContext.parasitic)
      } else {
        // replay to custom sequence number
        val highestSeqNrAndTimestamp = journalDao.readHighestSequenceNrAndTimestamp(persistenceId)

        val effectiveToSequenceNr =
          if (max == Long.MaxValue) toSequenceNr
          else math.min(toSequenceNr, fromSequenceNr + max - 1)

        query
          .internalCurrentEventsByPersistenceId(
            persistenceId,
            fromSequenceNr,
            effectiveToSequenceNr,
            includeDeleted = false,
            payloadFromSeqNr = fromSequenceNr)
          .runWith(Sink
            .foreach { case (item, context) => perItem(item, context) })
          .flatMap(_ => highestSeqNrAndTimestamp)
      }

      highestSeqNrAndTimestamp.map { case (highestSeqNr, timestamp) =>
        val now = Instant.now()
        if (now.isBefore(timestamp)) {
          log.warning(
            "Detected clock skew when replaying events: persistence id [{}], highest seq nr [{}] written at [{}], current time is [{}]",
            persistenceId,
            highestSeqNr,
            timestamp,
            now)
        }
        highestSeqNr
      }
    }
  }

  override def asyncReplayMessages(persistenceId: String, fromSequenceNr: Long, toSequenceNr: Long, max: Long)(
      recoveryCallback: PersistentRepr => Unit): Future[Unit] = {
    throw new IllegalStateException(
      "asyncReplayMessages is not supposed to be called when implementing AsyncReplay. This is a bug, please report.")
  }

  override def asyncReadHighestSequenceNr(persistenceId: String, fromSequenceNr: Long): Future[Long] = {
    throw new IllegalStateException(
      "asyncReplayMessages is not supposed to be called when implementing AsyncReplay. This is a bug, please report.")
  }

}
