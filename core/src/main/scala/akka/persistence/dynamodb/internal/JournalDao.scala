/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.internal

import java.nio.ByteBuffer
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.util.concurrent.CompletionException
import java.util.Base64
import java.util.Locale
import java.util.{ HashMap => JHashMap }
import java.util.{ Map => JMap }
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.Duration
import scala.concurrent.duration.DurationLong
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.util.control.NonFatal

import akka.Done
import akka.actor.ClassicActorSystemProvider
import akka.actor.typed.ActorSystem
import akka.annotation.InternalApi
import akka.pattern.after
import akka.persistence.Persistence
import akka.persistence.dynamodb.DynamoDBSettings
import akka.persistence.typed.PersistenceId
import akka.serialization.SerializationExtension
import akka.serialization.Serializers
import akka.stream.scaladsl.Sink
import akka.stream.scaladsl.Source
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.core.SdkResponse
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.Delete
import software.amazon.awssdk.services.dynamodb.model.QueryRequest
import software.amazon.awssdk.services.dynamodb.model.ReturnConsumedCapacity
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest
import software.amazon.awssdk.services.dynamodb.model.Update
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse
import software.amazon.awssdk.services.dynamodb.model.TransactionInProgressException

/**
 * INTERNAL API
 */
@InternalApi private[akka] object JournalDao {
  private val log: Logger = LoggerFactory.getLogger(classOf[JournalDao])

  private val base64Encoder = Base64.getEncoder

  private final case class EventExpiry(seqNr: Long, expiry: Option[Long], expiryMarker: Option[Long])

  private final case class EventExpiryUpdate(seqNr: Long, marker: Boolean, expiry: Long)

  // An item without a timestamp is not an event. Earlier versions of the cleanup tool could write such items, for
  // example a tombstone above the highest event. Reads treat them as deleted. When one is the highest item above
  // sequence number 0, the next sequence number is not known, and reads of the highest sequence number fail.
  def highestItemWithoutTimestamp(persistenceId: String, seqNr: Long): IllegalStateException =
    new IllegalStateException(
      s"The highest journal item of persistenceId [$persistenceId], sequence number [$seqNr], has no timestamp. " +
      "It is not an event, so the highest sequence number is not known. Delete the item to continue from the " +
      s"highest event, or set the attribute [${JournalAttributes.Deleted}] to true and add the attribute " +
      s"[${JournalAttributes.Timestamp}] in epoch microseconds to keep the sequence number.")
}

/**
 * INTERNAL API
 */
@InternalApi private[akka] class JournalDao(
    system: ActorSystem[_],
    settings: DynamoDBSettings,
    client: DynamoDbAsyncClient) {
  import JournalDao._

  private val persistenceExt: Persistence = Persistence(system)
  private val serialization = SerializationExtension(system)
  private val fallbackStoreProvider = FallbackStoreProvider(system)

  private implicit val ec: ExecutionContext = system.executionContext

  private val dateHeaderLogCounter = new AtomicLong
  private val dateHeaderParser = DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss z", Locale.US)
  private val clockSkewToleranceMillis = settings.clockSkewSettings.warningTolerance.toMillis

  private def checkClockSkew(response: SdkResponse): Unit = {
    try {
      if (clockSkewToleranceMillis > 0 &&
        dateHeaderLogCounter.getAndIncrement() % 1000 == 0) {
        val dateHeaderOpt = response.sdkHttpResponse().firstMatchingHeader("Date")
        if (dateHeaderOpt.isPresent) {
          val dateHeader = dateHeaderOpt.get
          val awsInstant = Instant.from(dateHeaderParser.parse(dateHeader))
          val now = Instant.now()
          // The Date header only has precision of seconds so this is just a rough check
          if (math.abs(java.time.Duration.between(awsInstant, now).toMillis) >= clockSkewToleranceMillis) {
            log.warn(
              "Possible clock skew, make sure clock synchronization is installed. " +
              "Local time [{}] vs DynamoDB response time [{}]",
              now,
              awsInstant)
          }
        }
      }
    } catch {
      case NonFatal(exc) =>
        log.warn("check clock skew failed", exc)
    }

  }

  def writeEvents(events: Seq[SerializedJournalItem]): Future[Done] = {
    require(events.nonEmpty)

    // it's always the same persistenceId for all events
    val persistenceId = events.head.persistenceId
    val entityType = PersistenceId.extractEntityType(persistenceId)

    val timeToLiveSettings = settings.timeToLiveSettings.eventSourcedEntities.get(entityType)
    val ttlEnabled = timeToLiveSettings.eventTimeToLive.exists(_ > Duration.Zero)

    val estimatedTotalSize = events.foldLeft(0)(_ + _.estimatedDynamoSize(entityType, ttlEnabled))

    if (settings.journalFallbackSettings.isEnabled && estimatedTotalSize > settings.journalFallbackSettings.threshold) {
      val fallbackStore = fallbackStoreProvider.eventFallbackStoreFor(settings.journalFallbackSettings.plugin)
      implicit val mat: ActorSystem[_] = system

      Source(events)
        .mapAsync(settings.journalFallbackSettings.batchSize) { event =>
          fallbackStore
            .saveEvent(persistenceId, event.seqNr, event.serId, event.serManifest, event.payload.get)
            .map(_ -> event)(ExecutionContext.parasitic)
        }
        .runWith(Sink.seq)
        .flatMap { writtenEvents =>
          // All have been saved to S3, so we can save the breadcrumbs
          val withBreadcrumbs = writtenEvents.map { case (breadcrumb, evt) =>
            val bytes = serialization.serialize(breadcrumb).get
            val serializer = serialization.findSerializerFor(breadcrumb)
            val manifest = Serializers.manifestFor(serializer, breadcrumb)

            JournalItemWithBreadcrumb(
              persistenceId = persistenceId,
              seqNr = evt.seqNr,
              writeTimestamp = evt.writeTimestamp,
              readTimestamp = evt.readTimestamp,
              writerUuid = evt.writerUuid,
              tags = evt.tags,
              metadata = evt.metadata,
              breadcrumbSerId = serializer.identifier,
              breadcrumbSerManifest = manifest,
              breadcrumbPayload = Some(bytes))
          }

          writeItems(withBreadcrumbs)
        }

    } else writeItems(events)
  }

  private def writeItems(items: Seq[ItemInJournal]): Future[Done] = {
    require(items.nonEmpty)

    // always the same persistenceId
    val persistenceId = items.head.persistenceId
    val entityType = PersistenceId.extractEntityType(persistenceId)
    val slice = persistenceExt.sliceForPersistenceId(persistenceId)

    val timeToLiveSettings = settings.timeToLiveSettings.eventSourcedEntities.get(entityType)

    def putItemAttributes(item: ItemInJournal) = {
      import JournalAttributes._

      val attributes = new JHashMap[String, AttributeValue]
      attributes.put(Pid, AttributeValue.fromS(persistenceId))
      attributes.put(SeqNr, AttributeValue.fromN(item.seqNr.toString))
      attributes.put(EntityTypeSlice, AttributeValue.fromS(s"$entityType-$slice"))

      val timestampMicros = InstantFactory.toEpochMicros(item.writeTimestamp)
      attributes.put(Timestamp, AttributeValue.fromN(timestampMicros.toString))
      attributes.put(Writer, AttributeValue.fromS(item.writerUuid))

      if (item.tags.nonEmpty) { // empty sets not supported by DynamoDB
        attributes.put(Tags, AttributeValue.fromSs(item.tags.toSeq.asJava))
      }

      item.metadata.foreach { meta =>
        attributes.put(MetaSerId, AttributeValue.fromN(meta.serId.toString))
        attributes.put(MetaSerManifest, AttributeValue.fromS(meta.serManifest))
        attributes.put(MetaPayload, AttributeValue.fromB(SdkBytes.fromByteArray(meta.payload)))
      }

      timeToLiveSettings.eventTimeToLive.foreach { timeToLive =>
        val expiryTimestamp = item.writeTimestamp.plusSeconds(timeToLive.toSeconds)
        attributes.put(Expiry, AttributeValue.fromN(expiryTimestamp.getEpochSecond.toString))
      }

      item match {
        case sji: SerializedJournalItem =>
          attributes.put(EventSerId, AttributeValue.fromN(sji.serId.toString))
          attributes.put(EventSerManifest, AttributeValue.fromS(sji.serManifest))
          attributes.put(EventPayload, AttributeValue.fromB(SdkBytes.fromByteArray(sji.payload.get)))

        case jiwb: JournalItemWithBreadcrumb =>
          attributes.put(BreadcrumbSerId, AttributeValue.fromN(jiwb.breadcrumbSerId.toString))
          attributes.put(BreadcrumbSerManifest, AttributeValue.fromS(jiwb.breadcrumbSerManifest))
          attributes.put(BreadcrumbPayload, AttributeValue.fromB(SdkBytes.fromByteArray(jiwb.breadcrumbPayload.get)))
      }

      attributes
    }

    val totalItems = items.size

    if (totalItems == 1) {
      val item = items.head
      val timestampSeconds = item.writeTimestamp.getEpochSecond.toString
      val result = client.putItem { putItemBuilder =>
        putItemBuilder
          .tableName(settings.journalTable)
          .item(putItemAttributes(item))
          .expressionAttributeValues(
            JMap.of(
              JournalAttributes.ColonWriter,
              AttributeValue.fromS(item.writerUuid),
              ":now",
              AttributeValue.fromN(timestampSeconds)))
          .conditionExpression(
            JournalAttributes.UniqueEventWithExpiry
          ) // enforces uniqueness of (Pid, SeqNr), allowing retries
          .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
      }.asScala

      if (log.isDebugEnabled) {
        result.foreach { response =>
          val logBase =
            item match {
              case sji: SerializedJournalItem      => "Wrote [1] events "
              case jiwb: JournalItemWithBreadcrumb => "Wrote [1] events with breadcrumbs "
            }
          log.debug(
            logBase + s"for persistenceId [$persistenceId] consumed [${response.consumedCapacity.capacityUnits}] WCU")
        }
      }

      result
        .map { response =>
          checkClockSkew(response)
          Done
        }(ExecutionContext.parasitic)
        .recoverWith { case c: CompletionException =>
          Future.failed(c.getCause)
        }(ExecutionContext.parasitic)
    } else {
      val timestampSeconds = items.head.writeTimestamp.getEpochSecond.toString
      val writeItems = items.map { item =>
        TransactWriteItem
          .builder()
          .put { putBuilder =>
            putBuilder
              .tableName(settings.journalTable)
              .item(putItemAttributes(item))
              .expressionAttributeValues(
                JMap.of(
                  JournalAttributes.ColonWriter,
                  AttributeValue.fromS(item.writerUuid),
                  ":now",
                  AttributeValue.fromN(timestampSeconds)))
              .conditionExpression(JournalAttributes.UniqueEventWithExpiry)
              .build
          }
          .build
      }.asJava

      val token = {
        val firstItem = items.head
        val uuid = UUID.fromString(firstItem.writerUuid)
        val seqNr = firstItem.seqNr
        val bb = ByteBuffer.allocate(24)
        bb.asLongBuffer().put(uuid.getMostSignificantBits).put(uuid.getLeastSignificantBits).put(seqNr)

        new String(base64Encoder.encode(bb.array))
      }

      val req = TransactWriteItemsRequest
        .builder()
        .clientRequestToken(token)
        .transactItems(writeItems)
        .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
        .build

      val result = retryTransactionWriteItems(req)

      if (log.isDebugEnabled) {
        result.foreach { response =>
          val logBase =
            items.head match {
              case sji: SerializedJournalItem      => s"Wrote [$totalItems] events "
              case jiwb: JournalItemWithBreadcrumb => s"Wrote [$totalItems] events with breadcrumbs "
            }

          val capacityConsumed = response.consumedCapacity.iterator.asScala.map(_.capacityUnits.doubleValue).sum

          log.debug(logBase + s"for persistenceId [$persistenceId] consumed [$capacityConsumed] WCU")
        }
      }

      result
        .map { response =>
          checkClockSkew(response)
          Done
        }(ExecutionContext.parasitic)
        .recoverWith { case c: CompletionException =>
          Future.failed(c.getCause)
        }(ExecutionContext.parasitic)
    }
  }

  def retryTransactionWriteItems(req: TransactWriteItemsRequest): Future[TransactWriteItemsResponse] = {
    // A TransactWriteItems failing with a TransactionInProgressException indicates that another transaction
    // with the same ID is currently running, which can happen in the case of retries.  If a transaction is running
    // for 5 seconds on the server side, the server can perform "inline recovery".
    //
    // This can manifest if the initial transactional write times out due to an aggressive (sub-5s) timeout.
    // The retry (if attempted within 5s of the initial transaction) will fail and all retries might fail with this
    // causing the overall request.
    //
    // AWS normally recommends lengthening the client API call timeouts so that at least one retry is not attempted until
    // after the 5 seconds have passed, but users of this plugin might prefer to have a short timeout for typical
    // non-transactional writes or to not have an overly long backoff.
    //
    // Solution here is to retry the transactional writes at our level and delay them by enough to give the transaction
    // a chance to succeed.
    def attempt(remainingNanos: Long, startNanos: Long): Future[TransactWriteItemsResponse] = {
      implicit val ec: ExecutionContext = system.executionContext

      val fut = client.transactWriteItems(req).asScala
      fut.recoverWith {
        case e if e.getCause().isInstanceOf[TransactionInProgressException] =>
          delayOnTIPE(remainingNanos, startNanos, fut)

        case _: TransactionInProgressException =>
          delayOnTIPE(remainingNanos, startNanos, fut)
      }
    }

    def delayOnTIPE(
        remainingNanos: Long,
        startNanos: Long,
        fut: Future[TransactWriteItemsResponse]): Future[TransactWriteItemsResponse] = {
      implicit val sys: ClassicActorSystemProvider = system

      if (remainingNanos > 0) {
        val now = System.nanoTime()
        val elapsed = now - startNanos
        val minusElapsed = remainingNanos - elapsed
        // don't delay for the full 5 seconds, since the transaction might succeed
        // in this case the 10-minute idempotency period for the token applies
        val delayNanos = (minusElapsed / 4).max(0)
        val nextRemaining = (minusElapsed - delayNanos).max(0)
        if (delayNanos > 0)
          after(delayNanos.nanos) {
            attempt(nextRemaining, System.nanoTime())
          }
        else attempt(nextRemaining, System.nanoTime())
      } else fut // give up
    }

    attempt(5L * 1024 * 1024 * 1024, System.nanoTime())
  }

  def readHighestSequenceNr(persistenceId: String): Future[Long] = {
    readHighestSequenceNrAndTimestamp(persistenceId).map(_._1)(ExecutionContext.parasitic)
  }

  def readHighestSequenceNrAndTimestamp(persistenceId: String): Future[(Long, Instant)] = {
    import JournalAttributes._

    val attributeValues = Map(":pid" -> AttributeValue.fromS(persistenceId))

    val entityType = PersistenceId.extractEntityType(persistenceId)
    val timeToLiveSettings = settings.timeToLiveSettings.eventSourcedEntities.get(entityType)

    val checkExpiry = timeToLiveSettings.checkExpiry
    val now = if (checkExpiry) System.currentTimeMillis / 1000 else 0

    val request = QueryRequest.builder
      .tableName(settings.journalTable)
      .consistentRead(true)
      .keyConditionExpression(s"$Pid = :pid")
      .expressionAttributeValues(attributeValues.asJava)
      .projectionExpression(s"$SeqNr, $Timestamp, $Expiry")
      .scanIndexForward(false) // get last item (highest sequence nr)
      .build()

    val result =
      FirstUnexpiredItem(client, request, attributeValues, checkExpiry, now, settings.querySettings.bufferSize).map {
        _.fold((0L, Instant.EPOCH)) { item =>
          val seqNr = item.get(SeqNr).n().toLong
          Option(item.get(Timestamp)) match {
            case Some(timestamp)    => (seqNr, InstantFactory.fromEpochMicros(timestamp.n().toLong))
            case None if seqNr <= 0 => (0L, Instant.EPOCH)
            case None               => throw highestItemWithoutTimestamp(persistenceId, seqNr)
          }
        }
      }

    if (log.isDebugEnabled)
      result.foreach { case (seqNr, timestamp) =>
        log.debug("Highest sequence nr for persistenceId [{}]: [{}] (written at [{}])", persistenceId, seqNr, timestamp)
      }

    result
      .recoverWith { case c: CompletionException =>
        Future.failed(c.getCause)
      }(ExecutionContext.parasitic)
  }

  private def readLowestSequenceNr(persistenceId: String): Future[Long] =
    readStoredSequenceNr(persistenceId, lowest = true)

  // unlike readHighestSequenceNr, this includes items whose expiry has passed
  private def readHighestStoredSequenceNr(persistenceId: String): Future[Long] =
    readStoredSequenceNr(persistenceId, lowest = false)

  private def readStoredSequenceNr(persistenceId: String, lowest: Boolean): Future[Long] = {
    import JournalAttributes._

    val attributeValues = Map(":pid" -> AttributeValue.fromS(persistenceId)).asJava

    val request = QueryRequest.builder
      .tableName(settings.journalTable)
      .consistentRead(true)
      .keyConditionExpression(s"$Pid = :pid")
      .expressionAttributeValues(attributeValues)
      .projectionExpression(s"$SeqNr")
      .scanIndexForward(lowest) // get first item (lowest or highest sequence nr)
      .limit(1)
      .build()

    val result = client.query(request).asScala.map { response =>
      response.items().asScala.headOption.fold(0L) { item =>
        item.get(SeqNr).n().toLong
      }
    }

    if (log.isDebugEnabled)
      result.foreach { seqNr =>
        val which = if (lowest) "Lowest" else "Highest stored"
        log.debug("{} sequence nr for persistenceId [{}]: [{}]", which, persistenceId, seqNr)
      }

    result
      .recoverWith { case c: CompletionException =>
        Future.failed(c.getCause)
      }(ExecutionContext.parasitic)
  }

  def deleteEventsTo(persistenceId: String, toSequenceNr: Long, resetSequenceNumber: Boolean): Future[Unit] = {
    import JournalAttributes._

    def pk(pid: String, seqNr: Long): JHashMap[String, AttributeValue] = {
      val m = new JHashMap[String, AttributeValue]
      m.put(Pid, AttributeValue.fromS(pid))
      m.put(SeqNr, AttributeValue.fromN(seqNr.toString))
      m
    }

    def deleteBatch(from: Long, to: Long, lastBatch: Boolean, keepTombstone: Boolean): Future[Unit] = {
      val result = {
        val toSeqNr = if (lastBatch && keepTombstone) to - 1 else to
        val deleteItems =
          (from to toSeqNr).map { seqNr =>
            TransactWriteItem
              .builder()
              .delete(Delete.builder().tableName(settings.journalTable).key(pk(persistenceId, seqNr)).build())
              .build()
          }

        val writeItems =
          if (lastBatch && keepTombstone) {
            // update last item instead of deleting, keeping it as a tombstone to keep track of latest seqNr even
            // though all events have been deleted
            // the update creates the item when it is missing, for example removed by Time to Live, so set a
            // timestamp, see highestItemWithoutTimestamp
            val timestamp = AttributeValue.fromN(InstantFactory.toEpochMicros(InstantFactory.now()).toString)
            val deleteMarker =
              TransactWriteItem
                .builder()
                .update(Update
                  .builder()
                  .tableName(settings.journalTable)
                  .key(pk(persistenceId, to))
                  .updateExpression(
                    s"SET $Deleted = :del, $Timestamp = if_not_exists($Timestamp, :ts) REMOVE $EventPayload, $EventSerId, $EventSerManifest, $Writer, $MetaPayload, $MetaSerId, $MetaSerManifest")
                  .expressionAttributeValues(Map(":del" -> AttributeValue.fromBool(true), ":ts" -> timestamp).asJava)
                  .build())
                .build()
            deleteItems :+ deleteMarker
          } else
            deleteItems

        val req = TransactWriteItemsRequest
          .builder()
          .clientRequestToken(UUID.randomUUID().toString)
          .transactItems(writeItems.asJava)
          .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
          .build()

        retryTransactionWriteItems(req)
      }

      if (log.isDebugEnabled()) {
        result.foreach { response =>
          log.debug(
            "Deleted events from [{}] to [{}] for persistenceId [{}], consumed [{}] WCU",
            from,
            to,
            persistenceId,
            response.consumedCapacity.iterator.asScala.map(_.capacityUnits.doubleValue()).sum)
        }
      }
      result
        .map(_ => ())(ExecutionContext.parasitic)
        .recoverWith { case c: CompletionException =>
          Future.failed(c.getCause)
        }(ExecutionContext.parasitic)
    }

    def deleteInBatches(from: Long, maxTo: Long, keepTombstone: Boolean): Future[Unit] = {
      if (from + TransactionBatchSize > maxTo) {
        deleteBatch(from, maxTo, lastBatch = true, keepTombstone)
      } else {
        val to = from + TransactionBatchSize - 1
        deleteBatch(from, to, lastBatch = false, keepTombstone).flatMap(_ =>
          deleteInBatches(to + 1, maxTo, keepTombstone))
      }
    }

    val lowestSequenceNrForDelete = readLowestSequenceNr(persistenceId)
    val highestSeqNrForDelete =
      readHighestSequenceNr(persistenceId).map(_.min(toSequenceNr))(ExecutionContext.parasitic)

    val result =
      for {
        fromSeqNr <- lowestSequenceNrForDelete
        toSeqNr <- highestSeqNrForDelete
        // with check-expiry, the highest is 0 when all events have expired, but the expired items are still stored
        expiredToSeqNr <-
          if (toSequenceNr == Long.MaxValue && toSeqNr <= 0) readHighestStoredSequenceNr(persistenceId)
          else Future.successful(0L)
        _ <-
          if (expiredToSeqNr > 0) {
            // the expiry already gave up the sequence number, so delete all items and keep no tombstone
            log.debug(
              "All events have expired for persistenceId [{}], deleting stored events to sequence nr [{}]",
              persistenceId,
              expiredToSeqNr)
            deleteInBatches(fromSeqNr, expiredToSeqNr, keepTombstone = false)
          } else if (toSeqNr <= 0 || toSeqNr < fromSeqNr) {
            // nothing to do (and no tombstone to write) when there are no events for the pid or the events up to
            // toSequenceNr have already been deleted
            log.debug(
              "No events to delete for persistenceId [{}], lowest sequence nr [{}], to sequence nr [{}]",
              persistenceId,
              fromSeqNr,
              toSeqNr)
            Future.unit
          } else
            deleteInBatches(fromSeqNr, toSeqNr, keepTombstone = !resetSequenceNumber)
      } yield ()

    result
      .recoverWith { case c: CompletionException =>
        Future.failed(c.getCause)
      }(ExecutionContext.parasitic)
  }

  def updateEventExpiry(
      persistenceId: String,
      toSequenceNr: Long,
      resetSequenceNumber: Boolean,
      expiryTimestamp: Instant): Future[Unit] = {
    import JournalAttributes._

    def pk(pid: String, seqNr: Long): JHashMap[String, AttributeValue] = {
      val m = new JHashMap[String, AttributeValue]
      m.put(Pid, AttributeValue.fromS(pid))
      m.put(SeqNr, AttributeValue.fromN(seqNr.toString))
      m
    }

    // An expiry is not moved to a later time. An event that counts as deleted because its expiry, or expiry marker,
    // has passed keeps that time, so that it is not visible again.
    def expiryUpdate(item: EventExpiry, marker: Boolean): Option[EventExpiryUpdate] = {
      val newExpiry =
        (item.expiry ++ item.expiryMarker).foldLeft(expiryTimestamp.getEpochSecond)((a, b) => math.min(a, b))
      val alreadySet =
        if (marker) item.expiryMarker.contains(newExpiry) && item.expiry.isEmpty
        else item.expiry.contains(newExpiry) && item.expiryMarker.isEmpty
      if (alreadySet) None else Some(EventExpiryUpdate(item.seqNr, marker, newExpiry))
    }

    def updateBatch(batch: Seq[EventExpiryUpdate]): Future[Unit] = {
      val result = {
        val expireItems =
          batch.map { update =>
            val updateExpression =
              if (update.marker) s"SET $ExpiryMarker = :expiry REMOVE $Expiry"
              else s"SET $Expiry = :expiry REMOVE $ExpiryMarker"

            val itemUpdate = Update.builder
              .tableName(settings.journalTable)
              .key(pk(persistenceId, update.seqNr))
              .updateExpression(updateExpression)
              .expressionAttributeValues(Map(":expiry" -> AttributeValue.fromN(update.expiry.toString)).asJava)
            // Time to Live can remove the highest item between the query and this write. Without the condition, the
            // update creates the item again without a timestamp, see highestItemWithoutTimestamp. With it, the call
            // fails, and a new call sets the marker on the item that is the highest then.
            if (update.marker) itemUpdate.conditionExpression(s"attribute_exists($SeqNr)")

            TransactWriteItem.builder.update(itemUpdate.build()).build()
          }

        val request = TransactWriteItemsRequest
          .builder()
          .clientRequestToken(UUID.randomUUID().toString)
          .transactItems(expireItems.asJava)
          .returnConsumedCapacity(ReturnConsumedCapacity.TOTAL)
          .build()

        retryTransactionWriteItems(request)
      }

      if (log.isDebugEnabled()) {
        result.foreach { response =>
          log.debug(
            "Updated expiry of events for persistenceId [{}], for sequence numbers [{}] to [{}], expiring at [{}] or earlier, consumed [{}] WCU",
            persistenceId,
            batch.head.seqNr,
            batch.last.seqNr,
            expiryTimestamp,
            response.consumedCapacity.iterator.asScala.map(_.capacityUnits.doubleValue()).sum)
        }
      }
      result
        .map(_ => ())(ExecutionContext.parasitic)
        .recoverWith { case c: CompletionException =>
          Future.failed(c.getCause)
        }(ExecutionContext.parasitic)
    }

    // Returns the number of updated items. The items are streamed, so that one page of the query and one batch are
    // held in memory.
    def updateInBatches(toSeqNr: Long, markLastItem: Boolean): Future[Int] = {
      implicit val mat: ActorSystem[_] = system

      val request = QueryRequest.builder
        .tableName(settings.journalTable)
        .consistentRead(true)
        .keyConditionExpression(s"$Pid = :pid AND $SeqNr <= :to")
        .expressionAttributeValues(
          Map(":pid" -> AttributeValue.fromS(persistenceId), ":to" -> AttributeValue.fromN(toSeqNr.toString)).asJava)
        .projectionExpression(s"$SeqNr, $Expiry, $ExpiryMarker")
        .build()

      Source
        .fromPublisher(client.queryPaginator(request))
        .mapConcat(_.items.iterator.asScala)
        .map { item =>
          Option(
            EventExpiry(
              seqNr = item.get(SeqNr).n().toLong,
              expiry = Option(item.get(Expiry)).map(_.n().toLong),
              expiryMarker = Option(item.get(ExpiryMarker)).map(_.n().toLong)))
        }
        // None marks the end, which concat only emits after the query has completed successfully
        .concat(Source.single(None))
        // hold back one item, to know if it is the last item
        .statefulMap(() => Option.empty[EventExpiry])(
          (previous, next) => (next, previous.flatMap(expiryUpdate(_, marker = markLastItem && next.isEmpty))),
          _ => None)
        .collect { case Some(update) => update }
        .grouped(TransactionBatchSize)
        .mapAsync(1)(batch => updateBatch(batch).map(_ => batch.size)(ExecutionContext.parasitic))
        .runFold(0)(_ + _)
    }

    val result =
      readHighestSequenceNr(persistenceId).flatMap { highestSeqNr =>
        val toSeqNr = math.min(highestSeqNr, toSequenceNr)
        // When not resetting the sequence number, the highest item gets an expiry marker instead of an expiry, which
        // keeps track of the highest sequence number after the events have expired. Time to Live does not remove an
        // item with a marker. Below the highest, the later events keep track of it.
        val markLastItem = !resetSequenceNumber && toSeqNr == highestSeqNr
        // the highest is 0 when there are no events, or when all events have expired (check-expiry)
        val updatedCount =
          if (toSeqNr <= 0) Future.successful(0)
          else updateInBatches(toSeqNr, markLastItem)
        updatedCount.map { count =>
          if (count == 0)
            log.debug(
              "No expiry of events to update for persistenceId [{}], to sequence nr [{}]",
              persistenceId,
              toSeqNr)
        }
      }

    result
      .recoverWith { case c: CompletionException =>
        Future.failed(c.getCause)
      }(ExecutionContext.parasitic)
  }

  // TransactWriteItems has a limit of 100
  val TransactionBatchSize = 100

  if (settings.journalFallbackSettings.isEnabled && settings.journalFallbackSettings.eager) {
    fallbackStoreProvider.eventFallbackStoreFor(settings.journalFallbackSettings.plugin)
  }
}
