/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.journal

import java.time.Instant
import java.util.UUID

import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.MapHasAsJava
import scala.jdk.FutureConverters.CompletionStageOps
import scala.util.Random

import akka.Done
import akka.actor.ActorRef
import akka.actor.ClassicActorSystemProvider
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.{ TestProbe => TypedTestProbe }
import akka.actor.typed.{ ActorRef => TypedActorRef }
import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.adapter._
import akka.persistence.AtomicWrite
import akka.persistence.CapabilityFlag
import akka.persistence.DeleteMessagesSuccess
import akka.persistence.JournalProtocol.DeleteMessagesTo
import akka.persistence.JournalProtocol.RecoverySuccess
import akka.persistence.JournalProtocol.ReplayMessages
import akka.persistence.JournalProtocol.ReplayedMessage
import akka.persistence.JournalProtocol.WriteMessages
import akka.persistence.JournalProtocol.WriteMessageSuccess
import akka.persistence.JournalProtocol.WriteMessagesSuccessful
import akka.persistence.PersistentRepr
import akka.persistence.dynamodb.InstrumentationProvider
import akka.persistence.dynamodb.TestConfig
import akka.persistence.dynamodb.TestData
import akka.persistence.dynamodb.TestDbLifecycle
import akka.persistence.dynamodb.TestInstrumentation
import akka.persistence.dynamodb.TestInstrumentationProtocol
import akka.persistence.dynamodb.internal.FallbackStoreProvider
import akka.persistence.dynamodb.internal.InMemFallbackStore
import akka.persistence.dynamodb.internal.InstantFactory
import akka.persistence.dynamodb.util.ClientProvider
import akka.persistence.dynamodb.UnluckyString
import akka.persistence.journal.JournalSpec
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.persistence.typed.scaladsl.Effect
import akka.serialization.SerializationExtension
import akka.serialization.Serializers
import akka.stream.testkit.TestSubscriber
import akka.stream.testkit.scaladsl.TestSink
import akka.testkit.TestProbe
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.scalatest.Inspectors
import org.scalatest.OptionValues
import org.scalatest.concurrent.Eventually
import org.scalatest.wordspec.AnyWordSpecLike
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest
import software.amazon.awssdk.services.dynamodb.model.IdempotentParameterMismatchException

object DynamoDBJournalSpec {
  val config = DynamoDBJournalSpec.testConfig()

  def configWithMeta =
    ConfigFactory
      .parseString("""akka.persistence.dynamodb.with-meta = true""")
      .withFallback(DynamoDBJournalSpec.testConfig())

  def configWithTTLForDeletes: Config =
    ConfigFactory
      .parseString("""
        akka.persistence.dynamodb.time-to-live {
          event-sourced-entities {
            "*" {
              # check expiry by default and set zero TTL for testing as if deleted immediately
              use-time-to-live-for-deletes = 0 seconds
            }
          }
        }
      """)
      .withFallback(DynamoDBJournalSpec.testConfig())

  def configWithEventTTL: Config =
    ConfigFactory
      .parseString("""
        akka.persistence.dynamodb.time-to-live {
          event-sourced-entities {
            "*" {
              event-time-to-live = 1 hour
            }
          }
        }
      """)
      .withFallback(DynamoDBJournalSpec.testConfig())

  def testConfig(): Config = {
    ConfigFactory
      .parseString(s"""
      # allow java serialization when testing
      akka.actor.allow-java-serialization = on
      akka.actor.warn-about-java-serializer-usage = off
      ${JournalInstrumentation.config}
      """)
      .withFallback(TestConfig.config)
  }

  def configWithSmallFallback: Config =
    ConfigFactory
      .parseString("""
      fallback-plugin {
        class = "akka.persistence.dynamodb.internal.InMemFallbackStore"
      }

      akka.persistence.dynamodb.journal.fallback-store {
        plugin = "fallback-plugin"
        threshold = 4 KiB
      }
      """)
      .withFallback(TestConfig.config)

  def configWithEagerFallback: Config =
    ConfigFactory
      .parseString("akka.persistence.dynamodb.journal.fallback-store.eager = on")
      .withFallback(configWithSmallFallback)

  class JournalInstrumentation(system: ClassicActorSystemProvider) extends TestInstrumentation(system) {
    override def bySliceQueryCalled(entityType: String, slice: Int, correlationId: String): AnyRef =
      shouldNotBeCalled("By-slice query")

    override def loadEventCalled(persistenceId: String, sequenceNumber: Long): AnyRef =
      shouldNotBeCalled("Load event")

    override def pubsubEventDropped(entityType: String, persistenceId: String, sequenceNumber: Long): Unit =
      shouldNotBeCalled("Pubsub event dropped")
  }

  object JournalInstrumentation {
    val jiFqcn = classOf[JournalInstrumentation].getName
    val config =
      s"""akka.persistence.dynamodb.instrumentation-class = "$jiFqcn""""
  }
}

abstract class DynamoDBJournalBaseSpec(config: Config)
    extends JournalSpec(config)
    with LogCapturing
    with TestDbLifecycle
    with TestData
    with Eventually {

  import DynamoDBJournalSpec._
  import akka.persistence.JournalProtocol._

  val entityType = nextEntityType()

  override protected def supportsRejectingNonSerializableObjects: CapabilityFlag = CapabilityFlag.off()
  override protected def supportsReplayOnlyLast: CapabilityFlag = CapabilityFlag.on()

  override protected def beforeEach(): Unit = {
    instrumentation.resetProbe()
    super.beforeEach()
  }

  override def typedSystem: ActorSystem[_] = system.toTyped

  // always eventually consistent reads with dynamodb-local, wait for writes to be seen (this does assume
  // reads are at least monotonic)
  override def writeMessages(fromSnr: Int, toSnr: Int, pid: String, sender: ActorRef, writerUuid: String): Unit = {
    eventuallyConsistentWrite(fromSnr, toSnr, pid, sender, writerUuid)
    eventually(timeout(3.seconds), interval(100.millis)) {
      val probe = TestProbe()
      journal ! ReplayMessages(fromSnr, toSnr, (1 + toSnr - fromSnr), pid, probe.ref)
      (fromSnr to toSnr).foreach { expectedSeqNr =>
        try probe.expectMsgPF() {
          case ReplayedMessage(persistent) =>
            persistent.payload shouldBe s"a-$expectedSeqNr"
            persistent.sequenceNr shouldBe expectedSeqNr
            persistent.persistenceId shouldBe pid
            persistent.writerUuid shouldBe writerUuid

          case ReplayMessagesFailure(cause) =>
            val unwrappedCause = cause match {
              case ee: java.util.concurrent.ExecutionException => ee.getCause
              case _                                           => cause
            }
            fail(s"replay failed: ${cause.getMessage}", unwrappedCause)

        } catch {
          case ex: Throwable if ex.isInstanceOf[Exception] || ex.isInstanceOf[AssertionError] =>
            fail(s"expectedSeqNr: ${expectedSeqNr} failed validation", ex)
        }
      }
      probe.expectMsg(RecoverySuccess(toSnr))
    }
  }

  def eventuallyConsistentWrite(fromSnr: Int, toSnr: Int, pid: String, sender: ActorRef, writerUuid: String): Unit = {
    if (toSnr >= fromSnr) {
      val probe = TestProbe()
      tryWriteMessages(fromSnr, toSnr, pid, sender, writerUuid, probe.ref)

      probe.expectMsg(WriteMessagesSuccessful)
      (fromSnr to toSnr).foreach { expectedSeqNr =>
        try probe.expectMsgPF() { case WriteMessageSuccess(persistent, _) =>
          persistent.payload shouldBe s"a-$expectedSeqNr"
          persistent.sequenceNr shouldBe expectedSeqNr
          persistent.persistenceId shouldBe pid
          persistent.sender shouldBe sender
          persistent.writerUuid shouldBe writerUuid
        } catch {
          case ex @ (_: Exception | _: AssertionError) =>
            fail(s"expectedSeqNr: ${expectedSeqNr} failed validation", ex)
        }
      }
    }
  }

  def tryWriteMessages(
      fromSeqNr: Int,
      toSeqNr: Int,
      pid: String,
      sender: ActorRef,
      writerUuid: String,
      probeRef: ActorRef): Unit = {
    def repr(seqNr: Long) = PersistentRepr(
      payload = s"a-$seqNr",
      sequenceNr = seqNr,
      persistenceId = pid,
      sender = sender,
      writerUuid = writerUuid)

    // unlike the 2.10.13 persistence TCK, only one atomic write (matching the behavior of persistAll)
    val write = {
      assume(supportsAtomicPersistAllOfSeveralEvents)
      AtomicWrite((fromSeqNr to toSeqNr).map { i => repr(i) })
    }

    journal ! WriteMessages(Seq(write), probeRef, actorInstanceId)
  }

  def instrumentation: JournalInstrumentation =
    InstrumentationProvider(typedSystem).instrumentation.asInstanceOf[JournalInstrumentation]

  "A journal" should {
    "fail conflicting writes (single-single)" in {
      // ignore the writes done in beforeEach by using a new pid
      val pid = nextPersistenceId(entityType).id
      writeMessages(1, 1, pid, ActorRef.noSender, writerUuid)

      // retry of possibly-successful write is not a conflict
      writeMessages(1, 1, pid, ActorRef.noSender, writerUuid)
      val otherUuid = UUID.randomUUID().toString

      val probe = TestProbe()
      tryWriteMessages(1, 1, pid, ActorRef.noSender, otherUuid, probe.ref)

      probe.expectMsgPF() { case WriteMessagesFailed(cause, _) =>
        cause shouldBe a[ConditionalCheckFailedException]
      }
      probe.expectMsgPF() { case WriteMessageFailure(repr, cause, `actorInstanceId`) =>
        repr.sequenceNr shouldBe 1
        repr.persistenceId shouldBe pid
        cause shouldBe a[ConditionalCheckFailedException]
      }
    }

    "fail conflicting writes (single-multi)" in {
      // ignore writes from beforeEach by using a new pid
      val pid = nextPersistenceId(entityType).id
      writeMessages(1, 1, pid, ActorRef.noSender, writerUuid)

      val otherUuid = UUID.randomUUID().toString

      val probe = TestProbe()
      tryWriteMessages(1, 5, pid, ActorRef.noSender, otherUuid, probe.ref)

      probe.expectMsgPF() {
        case WriteMessagesFailed(cause: TransactionCanceledException, _) =>
          cause.cancellationReasons().asScala.map(_.code) should contain("ConditionalCheckFailed")

        case WriteMessagesFailed(cause, _) =>
          cause shouldBe a[TransactionCanceledException]
      }

      (1 to 5).foreach { expectedSeqNr =>
        try probe.expectMsgPF() {
          case WriteMessageFailure(repr, cause: TransactionCanceledException, `actorInstanceId`) =>
            repr.sequenceNr shouldBe expectedSeqNr
            repr.persistenceId shouldBe pid
            cause.cancellationReasons().asScala.map(_.code) should contain("ConditionalCheckFailed")

          case WriteMessageFailure(repr, cause, `actorInstanceId`) =>
            repr.sequenceNr shouldBe expectedSeqNr
            repr.persistenceId shouldBe pid
            cause shouldBe a[TransactionCanceledException]
        } catch {
          case ex @ (_: Exception | _: AssertionError) =>
            fail(s"expectedSeqNr: ${expectedSeqNr} failed validation", ex)
        }
      }
    }

    "fail conflicting writes (multi-single)" in {
      // ignore writes from beforeEach by using a new pid
      // also use a new uuid since that+seqNr is used for the request token
      val pid = nextPersistenceId(entityType).id
      val writerUuid = UUID.randomUUID().toString
      writeMessages(1, 5, pid, ActorRef.noSender, writerUuid)

      {
        val probe = TestProbe()
        // same UUID & same starting seqNr: same client request, but timestamp
        // change means DDB rejects
        tryWriteMessages(1, 5, pid, ActorRef.noSender, writerUuid, probe.ref)

        probe.expectMsgPF() { case WriteMessagesFailed(cause, _) =>
          cause shouldBe an[IdempotentParameterMismatchException]
        }
      }

      val otherUuid = UUID.randomUUID().toString

      val probe = TestProbe()
      tryWriteMessages(1, 1, pid, ActorRef.noSender, otherUuid, probe.ref)

      probe.expectMsgPF() { case WriteMessagesFailed(cause, _) =>
        cause shouldBe a[ConditionalCheckFailedException]
      }
      probe.expectMsgPF() { case WriteMessageFailure(repr, cause, `actorInstanceId`) =>
        repr.sequenceNr shouldBe 1
        repr.persistenceId shouldBe pid
        cause shouldBe a[ConditionalCheckFailedException]
      }
    }

    "fail conflicting writes (multi-multi)" in {
      // ignore writes from beforeEach by using a new pid
      // also use a new uuid since that+seqNr is used for the request token
      val pid = nextPersistenceId(entityType).id
      val writerUuid = UUID.randomUUID().toString
      writeMessages(1, 5, pid, ActorRef.noSender, writerUuid)

      val otherUuid = UUID.randomUUID().toString

      val probe = TestProbe()
      tryWriteMessages(1, 5, pid, ActorRef.noSender, otherUuid, probe.ref)

      probe.expectMsgPF() {
        case WriteMessagesFailed(cause: TransactionCanceledException, _) =>
          cause.cancellationReasons().asScala.map(_.code) should contain("ConditionalCheckFailed")

        case WriteMessagesFailed(cause, _) =>
          cause shouldBe a[TransactionCanceledException]
      }

      (1 to 5).foreach { expectedSeqNr =>
        try probe.expectMsgPF() {
          case WriteMessageFailure(repr, cause: TransactionCanceledException, `actorInstanceId`) =>
            repr.sequenceNr shouldBe expectedSeqNr
            repr.persistenceId shouldBe pid
            cause.cancellationReasons().asScala.map(_.code) should contain("ConditionalCheckFailed")

          case WriteMessageFailure(repr, cause, `actorInstanceId`) =>
            repr.sequenceNr shouldBe expectedSeqNr
            repr.persistenceId shouldBe pid
            cause shouldBe a[TransactionCanceledException]
        } catch {
          case ex @ (_: Exception | _: AssertionError) =>
            fail(s"expectedSeqNr: ${expectedSeqNr} failed validation", ex)
        }
      }
    }
  }
}

class DynamoDBJournalSpec extends DynamoDBJournalBaseSpec(DynamoDBJournalSpec.config) with TestData {
  import TestInstrumentationProtocol._

  "A journal" should {
    "instrument writes" in {
      instrumentation.resetProbe()
      // not reading, so writeMessages would clutter things
      eventuallyConsistentWrite(6, 8, pid, ActorRef.noSender, writerUuid)
      val wec = instrumentation.probe.expectMessageType[WriteEventsCalled]
      wec.persistenceId shouldBe pid
      wec.firstSequenceNr shouldBe 6
      wec.count shouldBe 3
      (6 to 8).foreach { i =>
        wec.probe.expectMessage(BeforeSerializeEvent(i))
        wec.probe.expectMessage(AfterSerializeEvent(i))
      }
      wec.probe.expectNoMessage(30.millis)
      instrumentation.probe.expectNoMessage(10.millis)
    }

    "instrument replay" in {
      instrumentation.resetProbe()
      val probe = TestProbe()
      journal ! ReplayMessages(1, 5, max = 5, pid, probe.ref)
      val ebpic = instrumentation.probe.expectMessageType[EventsByPersistenceIdCalled]
      ebpic.persistenceId shouldBe pid
      ebpic.correlationId shouldBe ""
      ebpic.fromSequenceNumber shouldBe 1
      ebpic.toSequenceNumber shouldBe 5
      (1 to 5).foreach { i =>
        val qre = ebpic.probe.expectMessageType[QueryReceivedEvent]
        qre.persistenceId shouldBe pid
        qre.sequenceNumber shouldBe i
        qre.probe.expectMessage(BeforeDeserializeEvent)
        qre.probe.expectMessage(AfterDeserializeEvent)
      }
      ebpic.probe.expectNoMessage(30.millis)
      instrumentation.probe.expectNoMessage(10.millis)
    }

    "instrument replay-only-last" in {
      instrumentation.resetProbe()
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      val ebpic = instrumentation.probe.expectMessageType[EventsByPersistenceIdCalled]
      ebpic.persistenceId shouldBe pid
      ebpic.correlationId shouldBe ""
      // the requested range: the latest event at or below toSequenceNr
      ebpic.fromSequenceNumber shouldBe -1
      ebpic.toSequenceNumber shouldBe Long.MaxValue
      val qre = ebpic.probe.expectMessageType[QueryReceivedEvent]
      qre.persistenceId shouldBe pid
      qre.sequenceNumber shouldBe 5
      qre.probe.expectMessage(BeforeDeserializeEvent)
      qre.probe.expectMessage(AfterDeserializeEvent)
      ebpic.probe.expectNoMessage(30.millis)
      instrumentation.probe.expectNoMessage(10.millis)
    }

    "replay-last with a partial-delete" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, 3, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(3))
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsgPF() { case ReplayedMessage(persistent) =>
        persistent.sequenceNr shouldBe 5
      }
      probe.expectMsg(RecoverySuccess(5))
    }

    "include metadata when replaying only the latest event" in {
      val pid = nextPersistenceId(entityType).id
      val writerUuid = UUID.randomUUID().toString
      writeMessages(1, 2, pid, ActorRef.noSender, writerUuid)

      val writeProbe = TestProbe()
      val repr = PersistentRepr(payload = "a-3", sequenceNr = 3, persistenceId = pid, writerUuid = writerUuid)
        .withMetadata("meta-3")
      journal ! WriteMessages(Seq(AtomicWrite(repr)), writeProbe.ref, actorInstanceId)
      writeProbe.expectMsg(WriteMessagesSuccessful)
      writeProbe.expectMsgType[WriteMessageSuccess]

      val replayProbe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, replayProbe.ref)
      replayProbe.expectMsgPF() { case ReplayedMessage(persistent) =>
        persistent.sequenceNr shouldBe 3
        persistent.metadata shouldBe Some("meta-3")
      }
      replayProbe.expectMsg(RecoverySuccess(3))
    }

    "replay nothing when fromSequenceNr is -1 and there are no events" in {
      val pid = nextPersistenceId(entityType).id
      instrumentation.resetProbe()
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
      // still instrumented, even though nothing was found
      val ebpic = instrumentation.probe.expectMessageType[EventsByPersistenceIdCalled]
      ebpic.persistenceId shouldBe pid
      ebpic.probe.expectNoMessage(30.millis)
      instrumentation.probe.expectNoMessage(10.millis)
    }

    "replay only the latest event at or below toSequenceNr when fromSequenceNr is -1, but report the highest seqNr" in {
      val probe = TestProbe()
      journal ! ReplayMessages(-1, 3, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(3))
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay nothing when fromSequenceNr is -1 and the latest event at or below toSequenceNr is deleted" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, 3, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(3))
      journal ! ReplayMessages(-1, 3, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
      journal ! ReplayMessages(-1, 2, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay nothing but report the highest seqNr when max is 0" in {
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, 0, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
      journal ! ReplayMessages(1, Long.MaxValue, 0, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay nothing but report the highest seqNr when fromSequenceNr is -1 and the latest event is deleted" in {
      val pid = nextPersistenceId(entityType).id
      val writerUuid = UUID.randomUUID().toString
      writeMessages(1, 3, pid, ActorRef.noSender, writerUuid)

      val deleteProbe = TestProbe()
      journal ! DeleteMessagesTo(pid, 3, deleteProbe.ref)
      deleteProbe.expectMsgType[DeleteMessagesSuccess]

      val replayProbe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, replayProbe.ref)
      // the tombstone keeps the highest seqNr, but has no payload (or metadata)
      replayProbe.expectMsg(RecoverySuccess(3))
    }

    "replay all events when fromSequenceNr is 0" in {
      val pid = nextPersistenceId(entityType).id
      val writerUuid = UUID.randomUUID().toString
      writeMessages(1, 3, pid, ActorRef.noSender, writerUuid)

      val probe = TestProbe()
      journal ! ReplayMessages(0, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      (1 to 3).foreach { expectedSeqNr =>
        probe.expectMsgPF() { case ReplayedMessage(persistent) =>
          persistent.sequenceNr shouldBe expectedSeqNr
        }
      }
      probe.expectMsg(RecoverySuccess(3))
    }

    "replay no events and report correct highSequenceNr when replaying from snapshot" in {
      // 5 events persisted already for pid, imagine that we snapshotted
      instrumentation.resetProbe()
      val probe = TestProbe()
      journal ! ReplayMessages(6, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
      val ebpic = instrumentation.probe.expectMessageType[EventsByPersistenceIdCalled]
      ebpic.persistenceId shouldBe pid
      ebpic.correlationId shouldBe ""
      ebpic.fromSequenceNumber shouldBe 5 // trying to pick up event which triggered snapshot
      ebpic.toSequenceNumber shouldBe Long.MaxValue
      val qre = ebpic.probe.expectMessageType[QueryReceivedEvent]
      qre.persistenceId shouldBe pid
      qre.sequenceNumber shouldBe 5
      // but no deserialization happens because we're just checking for event existence
      qre.probe.expectNoMessage(30.millis)
      ebpic.probe.expectNoMessage(20.millis)
      instrumentation.probe.expectNoMessage(10.millis)
    }

    "not advance highestSeqNr when deleting" in {
      val probe = TestProbe()
      // ask to delete ahead of highest persisted seqNr
      journal ! DeleteMessagesTo(pid, 10, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(10))
      journal ! ReplayMessages(6, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay no events and report the highest seqNr when replaying from a snapshot whose event was deleted" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, 5, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(5))
      journal ! ReplayMessages(6, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay no events and report the highest seqNr when replaying from beyond the highest seqNr" in {
      val probe = TestProbe()
      journal ! ReplayMessages(8, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "not write a tombstone when deleting events for a persistenceId with no events" in {
      val emptyPid = nextPersistenceId(entityType).id
      val probe = TestProbe()
      journal ! DeleteMessagesTo(emptyPid, 3, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(3))
      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, emptyPid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, emptyPid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
    }

    "not write a tombstone when deleting to below an earlier delete" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, 4, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(4))
      journal ! DeleteMessagesTo(pid, 2, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(2))
      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(5))
      probe.expectMsg(RecoverySuccess(5))
    }
  }
}

class DynamoDBJournalWithMetaSpec extends DynamoDBJournalBaseSpec(DynamoDBJournalSpec.configWithMeta) {
  protected override def supportsMetadata: CapabilityFlag = CapabilityFlag.on()
}

class DynamoDBJournalWithTTLForDeletesSpec
    extends DynamoDBJournalBaseSpec(DynamoDBJournalSpec.configWithTTLForDeletes)
    with Inspectors
    with OptionValues {

  // run the deletion tests again, with expiry attribute checks

  "A journal with TTL settings" should {

    "not replay expired events that were deleted using time-to-live" in {
      import akka.persistence.dynamodb.internal.JournalAttributes._

      val receiverProbe = TestProbe()
      val receiverProbe2 = TestProbe()
      val cmd = DeleteMessagesTo(pid, 3, receiverProbe2.ref)
      val sub = TestProbe()

      subscribe[DeleteMessagesTo](sub.ref)
      journal ! cmd
      sub.expectMsg(cmd)
      receiverProbe2.expectMsg(DeleteMessagesSuccess(cmd.toSequenceNr))

      val now = System.currentTimeMillis / 1000
      val eventItems = getEventItemsFor(pid)
      eventItems.size shouldBe 5
      forAll(eventItems) { eventItem =>
        val seqNr = eventItem.get(SeqNr).fold(0L)(_.n.toLong)
        if (seqNr < 3) {
          eventItem.get(Expiry).value.n.toLong should (be <= now and be > now - 10) // within 10s
          eventItem.get(ExpiryMarker) shouldBe None
        } else if (seqNr == 3) { // expiry marker at 3
          eventItem.get(Expiry) shouldBe None
          eventItem.get(ExpiryMarker).value.n.toLong should (be <= now and be > now - 10) // within 10s
        } else {
          eventItem.get(Expiry) shouldBe None
          eventItem.get(ExpiryMarker) shouldBe None
        }
      }

      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, pid, receiverProbe.ref)
      List(4, 5).foreach { i =>
        receiverProbe.expectMsg(replayedMessage(i))
      }

      receiverProbe2.expectNoMessage(200.millis)
    }

    "not reset highestSequenceNr after events were deleted using time-to-live" in {
      import akka.persistence.dynamodb.internal.JournalAttributes._

      val receiverProbe = TestProbe()

      journal ! ReplayMessages(0, Long.MaxValue, Long.MaxValue, pid, receiverProbe.ref)
      (1 to 5).foreach { i =>
        receiverProbe.expectMsg(replayedMessage(i))
      }
      receiverProbe.expectMsg(RecoverySuccess(highestSequenceNr = 5L))

      journal ! DeleteMessagesTo(pid, 3L, receiverProbe.ref)
      receiverProbe.expectMsg(DeleteMessagesSuccess(3L))

      val now = System.currentTimeMillis / 1000
      val eventItems = getEventItemsFor(pid)
      eventItems.size shouldBe 5
      forAll(eventItems) { eventItem =>
        val seqNr = eventItem.get(SeqNr).fold(0L)(_.n.toLong)
        if (seqNr < 3) {
          eventItem.get(Expiry).value.n.toLong should (be <= now and be > now - 10) // within 10s
          eventItem.get(ExpiryMarker) shouldBe None
        } else if (seqNr == 3) { // expiry marker at 3
          eventItem.get(Expiry) shouldBe None
          eventItem.get(ExpiryMarker).value.n.toLong should (be <= now and be > now - 10) // within 10s
        } else {
          eventItem.get(Expiry) shouldBe None
          eventItem.get(ExpiryMarker) shouldBe None
        }
      }

      journal ! ReplayMessages(0, Long.MaxValue, Long.MaxValue, pid, receiverProbe.ref)
      (4 to 5).foreach { i =>
        receiverProbe.expectMsg(replayedMessage(i))
      }
      receiverProbe.expectMsg(RecoverySuccess(highestSequenceNr = 5L))
    }

    "not reset highestSequenceNr after journal cleanup with events deleted using time-to-live" in {
      import akka.persistence.dynamodb.internal.JournalAttributes._

      val receiverProbe = TestProbe()

      journal ! ReplayMessages(0, Long.MaxValue, Long.MaxValue, pid, receiverProbe.ref)
      (1 to 5).foreach { i =>
        receiverProbe.expectMsg(replayedMessage(i))
      }
      receiverProbe.expectMsg(RecoverySuccess(highestSequenceNr = 5L))

      journal ! DeleteMessagesTo(pid, Long.MaxValue, receiverProbe.ref)
      receiverProbe.expectMsg(DeleteMessagesSuccess(Long.MaxValue))

      val now = System.currentTimeMillis / 1000
      val eventItems = getEventItemsFor(pid)
      eventItems.size shouldBe 5
      forAll(eventItems) { eventItem =>
        val seqNr = eventItem.get(SeqNr).fold(0L)(_.n.toLong)
        if (seqNr < 5) {
          eventItem.get(Expiry).value.n.toLong should (be <= now and be > now - 10) // within 10s
          eventItem.get(ExpiryMarker) shouldBe None
        } else { // expiry marker at last event
          eventItem.get(Expiry) shouldBe None
          eventItem.get(ExpiryMarker).value.n.toLong should (be <= now and be > now - 10) // within 10s
        }
      }

      journal ! ReplayMessages(0, Long.MaxValue, Long.MaxValue, pid, receiverProbe.ref)
      receiverProbe.expectMsg(RecoverySuccess(highestSequenceNr = 5L))
    }

    "not advance highestSeqNr when deleting" in {
      val probe = TestProbe()
      // ask to delete ahead of highest persisted seqNr
      journal ! DeleteMessagesTo(pid, 10, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(10))
      journal ! ReplayMessages(6, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "not write a tombstone when deleting events for a persistenceId with no events" in {
      val emptyPid = s"Empty|${UUID.randomUUID()}"
      val probe = TestProbe()
      journal ! DeleteMessagesTo(emptyPid, 3, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(3))
      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, emptyPid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, emptyPid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
    }

    "replay nothing for replay-only-last when the latest event was deleted using time-to-live" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, Long.MaxValue, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(Long.MaxValue))
      // the latest event now has an (immediate) expiry marker, but is still stored
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }

    "replay only the latest event not deleted using time-to-live for replay-only-last" in {
      val probe = TestProbe()
      journal ! DeleteMessagesTo(pid, 3, probe.ref)
      probe.expectMsg(DeleteMessagesSuccess(3))

      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(5))
      probe.expectMsg(RecoverySuccess(5))

      journal ! ReplayMessages(-1, 4, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(4))
      probe.expectMsg(RecoverySuccess(5))

      // expiry marker at 3
      journal ! ReplayMessages(-1, 3, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(5))
    }
  }
}

class DynamoDBJournalWithEventTTLSpec
    extends DynamoDBJournalBaseSpec(DynamoDBJournalSpec.configWithEventTTL)
    with Inspectors
    with OptionValues {

  // check persisted events all have expiry set

  override protected def beforeEach(): Unit = {
    import akka.persistence.dynamodb.internal.JournalAttributes._
    super.beforeEach() // test events written
    val expected = System.currentTimeMillis / 1000 + 1.hour.toSeconds
    val eventItems = getEventItemsFor(pid)
    eventItems.size shouldBe 5
    forAll(eventItems) { eventItem =>
      eventItem.get(Expiry).value.n.toLong should (be <= expected and be > expected - 10) // within 10s
      eventItem.get(ExpiryMarker) shouldBe None
    }
  }

  // as if expired, but not yet removed by DynamoDB
  private def expireEvents(seqNrs: Long*): Unit = {
    import akka.persistence.dynamodb.internal.JournalAttributes._
    val expired = (System.currentTimeMillis / 1000 - 10).toString
    seqNrs.foreach { seqNr =>
      val request = UpdateItemRequest.builder
        .tableName(settings.journalTable)
        .key(Map(Pid -> AttributeValue.fromS(pid), SeqNr -> AttributeValue.fromN(seqNr.toString)).asJava)
        .updateExpression(s"SET $Expiry = :expiry")
        .expressionAttributeValues(Map(":expiry" -> AttributeValue.fromN(expired)).asJava)
        .build()
      Await.result(client.updateItem(request).asScala, 10.seconds)
    }
  }

  "A journal with event time-to-live" should {
    "replay the latest unexpired event for replay-only-last when the latest event has expired" in {
      expireEvents(5)
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(4))
      probe.expectMsg(RecoverySuccess(4))

      // agrees with a full replay
      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      (1 to 4).foreach { i =>
        probe.expectMsg(replayedMessage(i))
      }
      probe.expectMsg(RecoverySuccess(4))
    }

    "replay the latest unexpired event for replay-only-last when several of the latest events have expired" in {
      expireEvents(4, 5)
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(3))
      probe.expectMsg(RecoverySuccess(3))
    }

    "replay nothing for replay-only-last when all events have expired" in {
      expireEvents(1L to 5L: _*)
      val probe = TestProbe()
      journal ! ReplayMessages(-1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(0))
    }

    "report the latest unexpired seqNr as the highest when the latest event has expired" in {
      expireEvents(5)
      val probe = TestProbe()

      // replay-only-last below the highest
      journal ! ReplayMessages(-1, 3, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(replayedMessage(3))
      probe.expectMsg(RecoverySuccess(4))

      // no replay
      journal ! ReplayMessages(1, Long.MaxValue, 0, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(4))

      // replay of a range
      journal ! ReplayMessages(1, 3, Long.MaxValue, pid, probe.ref)
      (1 to 3).foreach { i =>
        probe.expectMsg(replayedMessage(i))
      }
      probe.expectMsg(RecoverySuccess(4))

      // replay from beyond the highest (e.g. from a snapshot)
      journal ! ReplayMessages(6, Long.MaxValue, Long.MaxValue, pid, probe.ref)
      probe.expectMsg(RecoverySuccess(4))
    }
  }
}

class DynamoDBJournalWithFallbackSpec
    extends ScalaTestWithActorTestKit(DynamoDBJournalSpec.configWithSmallFallback)
    with AnyWordSpecLike
    with TestData
    with TestDbLifecycle
    with LogCapturing {
  import InMemFallbackStore._
  import akka.persistence.dynamodb.internal.JournalAttributes._

  def typedSystem: ActorSystem[_] = testKit.system

  class Setup {
    val entityType = nextEntityType()
    val persistenceId = nextPersistenceId(entityType)
    val journal = persistenceExt.journalFor("akka.persistence.dynamodb.journal")
    val slice = persistenceExt.sliceForPersistenceId(persistenceId.id)
    val writerUuid = UUID.randomUUID()
  }

  "A DynamoDB journal with fallback enabled" should {

    "not eagerly initialize the fallback store when eager = off" in new Setup {
      FallbackStoreProvider(system).getFallbackStore(
        system.settings.config.getString("akka.persistence.dynamodb.journal.fallback-store.plugin")) shouldBe empty
    }

    "not interact with the fallback store for small events" in withFallbackStoreProbe { (fallbackStore, invocations) =>
      new Setup {
        val probe = TypedTestProbe[Any]()
        val classicProbeRef = probe.ref.toClassic

        journal.tell(
          WriteMessages(Seq(AtomicWrite(Seq(PersistentRepr("event", 1, persistenceId.id)))), classicProbeRef, 1),
          classicProbeRef)

        probe.expectMessageType[WriteMessagesSuccessful.type]
        invocations.expectNoMessage(10.millis)
      }
    }

    "save a large event to the fallback store and save the breadcrumb" in withFallbackStoreProbe {
      (fallbackStore, invocations) =>
        new Setup {
          val probe = TypedTestProbe[Any]()
          val classicProbeRef = probe.ref.toClassic

          val bigArr = Random.nextBytes(3072)

          journal.tell(
            WriteMessages(Seq(AtomicWrite(Seq(PersistentRepr(bigArr, 1, persistenceId.id)))), classicProbeRef, 1),
            classicProbeRef)

          val saveEvent = invocations.expectNext().asInstanceOf[SaveEvent]
          saveEvent.persistenceId shouldBe persistenceId.id
          saveEvent.seqNr shouldBe 1
          saveEvent.serId shouldBe 4 // ByteArraySerializer
          saveEvent.serManifest shouldBe "" // (ByteArraySerializer.includeManifest = false)
          (saveEvent.payload should contain).theSameElementsInOrderAs(bigArr)

          probe.expectMessageType[WriteMessagesSuccessful.type]

          val maybeEvents = getEventItemsFor(persistenceId.id)
          maybeEvents shouldNot be(empty)
          maybeEvents.flatMap(_.get(EventPayload)) should be(empty)
          maybeEvents.foreach { evt =>
            new String(evt.get(BreadcrumbPayload).get.b.asByteArray) shouldBe "breadcrumb"
          }
        }
    }

    "follow the breadcrumb to an event" in withFallbackStoreProbe { (fallbackStore, invocations) =>
      new Setup {
        val probe = TypedTestProbe[Any]()
        val classicProbeRef = probe.ref.toClassic

        val arr = Random.nextBytes(8)

        Await.result(
          fallbackStore
            .saveEvent(persistenceId.id, 1, 4, "", arr)
            .flatMap { breadcrumb =>
              breadcrumb shouldBe "breadcrumb"

              putBreadcrumbItem(persistenceId.id, entityType, slice, writerUuid, seqNr = 1)
                .map { _ =>
                  invocations.expectNext(10.millis)
                }(system.executionContext)
            }(system.executionContext),
          1.second) shouldBe a[SaveEvent]

        journal.tell(ReplayMessages(1, 10, 10, persistenceId.id, classicProbeRef), classicProbeRef)

        invocations.requestNext() shouldBe ToBreadcrumb("breadcrumb")
        val loadInvocation = invocations.requestNext(10.millis).asInstanceOf[LoadEvent]
        loadInvocation.breadcrumb shouldBe "breadcrumb"
        loadInvocation.persistenceId shouldBe persistenceId.id
        loadInvocation.seqNr shouldBe 1
        loadInvocation.includePayload shouldBe true

        val result = probe.expectMessageType[ReplayedMessage]
        (result.persistent.payload.asInstanceOf[Array[Byte]] should contain).theSameElementsInOrderAs(arr)
        result.persistent.persistenceId shouldBe persistenceId.id
        result.persistent.sequenceNr shouldBe 1
      }
    }

    "not read the fallback store for the event before a replay from a snapshot" in withFallbackStoreProbe {
      (_, invocations) =>
        new Setup {
          val probe = TypedTestProbe[Any]()
          val classicProbeRef = probe.ref.toClassic

          // a breadcrumb whose event is missing from the fallback store: reading it would fail the recovery
          Await.result(putBreadcrumbItem(persistenceId.id, entityType, slice, writerUuid, seqNr = 1), 3.seconds)

          // recovery from a snapshot at seqNr 1
          journal.tell(
            ReplayMessages(2, Long.MaxValue, Long.MaxValue, persistenceId.id, classicProbeRef),
            classicProbeRef)

          probe.expectMessage(RecoverySuccess(1))
          invocations.expectNoMessage(100.millis)
        }
    }
  }

  private def putBreadcrumbItem(
      persistenceId: String,
      entityType: String,
      slice: Int,
      writerUuid: UUID,
      seqNr: Long): Future[PutItemResponse] = {
    val ddbClient = ClientProvider(system).clientFor("akka.persistence.dynamodb.client")
    val serialization = SerializationExtension(system)

    val breadcrumb = "breadcrumb"
    val serializer = serialization.findSerializerFor(breadcrumb)
    val bytes = serializer.toBinary(breadcrumb)
    val manifest = Serializers.manifestFor(serializer, breadcrumb)

    val attributes = new java.util.HashMap[String, AttributeValue]
    attributes.put(Pid, AttributeValue.fromS(persistenceId))
    attributes.put(SeqNr, AttributeValue.fromN(seqNr.toString))
    attributes.put(EntityTypeSlice, AttributeValue.fromS(s"$entityType-$slice"))
    attributes.put(Timestamp, AttributeValue.fromN(InstantFactory.toEpochMicros(Instant.now()).toString))
    attributes.put(Writer, AttributeValue.fromS(writerUuid.toString))
    attributes.put(BreadcrumbSerId, AttributeValue.fromN(serializer.identifier.toString))
    attributes.put(BreadcrumbSerManifest, AttributeValue.fromS(manifest))
    attributes.put(BreadcrumbPayload, AttributeValue.fromB(SdkBytes.fromByteArray(bytes)))

    ddbClient.putItem(PutItemRequest.builder.tableName(settings.journalTable).item(attributes).build).asScala
  }

  private def withFallbackStoreProbe(
      test: (InMemFallbackStore, TestSubscriber.Probe[InMemFallbackStore.Invocation]) => Unit): Unit = {

    val fallbackStore =
      FallbackStoreProvider(testKit.system).eventFallbackStoreFor("fallback-plugin").asInstanceOf[InMemFallbackStore]

    val invocationsProbe = fallbackStore.invocationStream.runWith(TestSink()(testKit.system))

    invocationsProbe.ensureSubscription()
    invocationsProbe.request(1)
    test(fallbackStore, invocationsProbe)
    invocationsProbe.cancel()
  }
}

class DynamoDBJournalWithEagerFallbackSpec
    extends ScalaTestWithActorTestKit(DynamoDBJournalSpec.configWithEagerFallback)
    with AnyWordSpecLike
    with TestData
    with TestDbLifecycle
    with LogCapturing {

  def typedSystem: ActorSystem[_] = testKit.system

  class Setup {
    val journal = persistenceExt.journalFor("akka.persistence.dynamodb.journal")
  }

  "A DynamoDB journal with fallback enabled" should {

    "eagerly initialize the fallback store when eager = on" in new Setup {
      val cfg = system.settings.config.getConfig("akka.persistence.dynamodb.journal.fallback-store")
      val plugin = cfg.getString("plugin")

      eventually {
        FallbackStoreProvider(system).getFallbackStore(plugin) shouldNot be(empty)
      }
    }
  }
}

class DynamoDBPoisonEventSpec
    extends ScalaTestWithActorTestKit(DynamoDBJournalSpec.config)
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with LogCapturing {

  def typedSystem: ActorSystem[_] = testKit.system

  class Setup {
    val persistenceId = nextPersistenceId(nextEntityType())

    def testBehavior(ref: TypedActorRef[Done]) = EventSourcedBehavior[String, UnluckyString, String](
      persistenceId = persistenceId,
      commandHandler = (_, str) => Effect.persist(UnluckyString(str)).thenRun(_ => ref ! Done),
      eventHandler = (state, evt) => if (state.isEmpty) evt.string else s"$state|${evt.string}",
      emptyState = "")

    val journal = persistenceExt.journalFor("akka.persistence.dynamodb.journal")
    val probe = testKit.createTestProbe[Any]()
    val classicProbeRef = probe.ref.toClassic
  }

  "A DynamoDB journal" should {
    "reject writes of events that cannot be deserialized" in new Setup {
      val persistentActor = testKit.spawn(testBehavior(probe.ref.narrow))
      persistentActor ! "hi"
      probe.expectMessage(Done)
      persistentActor ! "1234567"
      probe.expectNoMessage()
      probe.expectTerminated(persistentActor)

      journal.tell(ReplayMessages(1, 10, 10, persistenceId.id, classicProbeRef), classicProbeRef)
      val firstReplayed = probe.expectMessageType[ReplayedMessage]
      firstReplayed.persistent.sequenceNr shouldBe 1
      firstReplayed.persistent.payload shouldBe UnluckyString("hi")
      probe.expectMessage(RecoverySuccess(1))
    }
  }
}
