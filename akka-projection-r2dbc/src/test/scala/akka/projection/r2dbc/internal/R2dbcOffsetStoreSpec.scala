/*
 * Copyright (C) 2025 Lightbend Inc. <https://akka.io>
 */

package akka.projection.r2dbc.internal

import java.time.Clock
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

import scala.collection.immutable
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._

import akka.Done
import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.persistence.Persistence
import akka.persistence.query.TimestampOffset
import akka.persistence.query.UpdatedDurableState
import akka.persistence.query.typed.EventEnvelope
import akka.projection.ProjectionId
import akka.projection.internal.ManagementState
import akka.projection.internal.OffsetSerialization
import akka.projection.r2dbc.R2dbcProjectionSettings
import akka.projection.r2dbc.internal.R2dbcOffsetStore.LatestBySlice
import akka.projection.r2dbc.internal.R2dbcOffsetStore.Record
import akka.projection.r2dbc.internal.R2dbcOffsetStore.RecordWithProjectionKey
import akka.projection.r2dbc.internal.R2dbcOffsetStore.Validation
import com.typesafe.config.ConfigFactory
import io.r2dbc.spi.Connection
import org.scalatest.wordspec.AnyWordSpecLike

object R2dbcOffsetStoreSpec {
  val config = {
    val default = ConfigFactory.load()

    ConfigFactory.parseString("""
      akka.loglevel = DEBUG
    """).withFallback(default)
  }

  sealed trait ByPidCommand

  final case class LoadTimestampOffset(promise: Promise[Option[Record]]) extends ByPidCommand

  class ProbeStubOffsetStoreDao(testKit: ActorTestKit) extends OffsetStoreDao {
    import testKit.system

    val probesByPid = new ConcurrentHashMap[String, TestProbe[ByPidCommand]]()

    def initializeProbes(pid: Option[String]): Unit = {
      pid.foreach { p => probesByPid.putIfAbsent(p, TestProbe()) }
    }

    override def readTimestampOffset(slice: Int): Future[immutable.IndexedSeq[RecordWithProjectionKey]] = ???

    override def readTimestampOffset(slice: Int, pid: String): Future[Option[Record]] = {
      val reified = LoadTimestampOffset(Promise())
      initializeProbes(Some(pid))
      probesByPid.get(pid).ref ! reified
      reified.promise.future
    }

    override def readTimestampOffsetInTx(connection: Connection, slice: Int, pid: String): Future[Option[Record]] = ???

    override def readPrimitiveOffset(): Future[immutable.IndexedSeq[OffsetSerialization.SingleOffset]] = ???

    override def insertTimestampOffsetInTx(
        connection: Connection,
        records: immutable.IndexedSeq[Record]): Future[Long] = ???

    override def updatePrimitiveOffsetInTx(
        connection: Connection,
        timestamp: Instant,
        storageRepresentation: OffsetSerialization.StorageRepresentation): Future[Done] = ???

    override def deleteOldTimestampOffset(slice: Int, until: Instant): Future[Long] = ???

    override def deleteNewTimestampOffsetsInTx(connection: Connection, timestamp: Instant): Future[Long] = ???

    override def adoptTimestampOffsets(latestBySlice: Seq[LatestBySlice]): Future[Long] = ???

    override def clearTimestampOffset(): Future[Long] = ???

    override def clearPrimitiveOffset(): Future[Long] = ???

    override def readManagementState(): Future[Option[ManagementState]] = managementStateNotImplemented

    override def updateManagementState(paused: Boolean, timestamp: Instant): Future[Long] =
      managementStateNotImplemented

    def sliceFor(pid: String): Int = persistenceExt.sliceForPersistenceId(pid)

    private val persistenceExt = Persistence(system)

    private def managementStateNotImplemented: Nothing =
      throw new NotImplementedError("Management state not tested in this spec, only in the integration test")
  }

  val projectionId = ProjectionId.of("some-projection", "some-key")

  def uuid(): String = UUID.randomUUID().toString

  val baseSettings = R2dbcProjectionSettings(config.getConfig("akka.projection.r2dbc"))
    .withAcceptSequenceNumberResetAfter(3600.seconds)
}

class R2dbcOffsetStoreSpec
    extends ScalaTestWithActorTestKit(R2dbcOffsetStoreSpec.config)
    with AnyWordSpecLike
    with LogCapturing {
  import R2dbcOffsetStoreSpec._

  implicit val ec: ExecutionContext = system.executionContext

  private def createOffsetStore(
      settings: R2dbcProjectionSettings = baseSettings): (R2dbcOffsetStore, ProbeStubOffsetStoreDao) = {
    val dao = new ProbeStubOffsetStoreDao(testKit)
    val offsetStore = new R2dbcOffsetStore(projectionId, uuid(), None, system, settings, null, dao, Clock.systemUTC())
    (offsetStore, dao)
  }

  "An R2dbcOffsetStore" should {
    "not load when validating in-flight pid unless sequence number reset is possible" in {
      val startTime = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val t0 = startTime.minusSeconds(3610)
      val offset0 = TimestampOffset(t0, Map("p1" -> 1L))
      val env0 = EventEnvelope(offset0, "p1", 1, "e1", t0.toEpochMilli, "", dao.sliceFor("p1"))
      val offset1 = TimestampOffset(t0.plusMillis(100), Map("p1" -> 2L))
      val env1 = EventEnvelope(offset1, "p1", 2, "e2", offset1.timestamp.toEpochMilli, "", dao.sliceFor("p1"))
      val t1 = startTime.minusSeconds(5)
      val offset2 = TimestampOffset(t1, Map("p1" -> 1L)) // sequence number reset
      val env2 = EventEnvelope(offset2, "p1", 1, "e1a", offset2.timestamp.toEpochMilli, "", dao.sliceFor("p1"))
      dao.initializeProbes(Some("p1"))

      val validation1 = offsetStore.validate(env0)
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset].promise.success(None)
      // offset store state does not have a seqNr for p1
      validation1.futureValue shouldBe Validation.Accepted
      offsetStore.addInflight(env0)

      val validation2 = offsetStore.validate(env1)
      validation2.futureValue shouldBe Validation.Accepted // no load attempted
      dao.probesByPid.get("p1").expectNoMessage(30.millis)
      offsetStore.addInflight(env1)

      // duplicate while in-flight also does not trigger a load
      val validationDup = offsetStore.validate(env1)
      validationDup.futureValue shouldBe Validation.Duplicate
      dao.probesByPid.get("p1").expectNoMessage(30.millis)

      // no offset save to remove from inflight and update state
      val validation3 = offsetStore.validate(env2) // reset the sequence number
      // since no save (which would update state and clear inflight) happened, there shouldn't actually be a record
      // for p1 in the offset store, but assume that there now is.
      dao.probesByPid
        .get("p1")
        .expectMessageType[LoadTimestampOffset]
        .promise
        .success(Some(Record(env1.slice, env1.persistenceId, env1.sequenceNr, Instant.ofEpochMilli(env1.timestamp))))
      validation3.futureValue shouldBe Validation.Accepted
    }

    "not load when validating in-flight seqNr 1 if sequence number reset is disabled" in {
      val t0 = Instant.now()
      val settingsNoReset = R2dbcProjectionSettings(config.getConfig("akka.projection.r2dbc"))
      val (offsetStore, dao) = createOffsetStore(settings = settingsNoReset)

      val env0 =
        EventEnvelope(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1, "e1", t0.toEpochMilli, "", dao.sliceFor("p1"))
      val env1 = EventEnvelope(
        TimestampOffset(t0.plusMillis(100), Map("p1" -> 1L)),
        "p1",
        1,
        "e1-dup",
        t0.plusMillis(100).toEpochMilli,
        "",
        dao.sliceFor("p1"))
      dao.initializeProbes(Some("p1"))

      val validation1 = offsetStore.validate(env0)
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset].promise.success(None)
      validation1.futureValue shouldBe Validation.Accepted
      offsetStore.addInflight(env0)

      val validation2 = offsetStore.validate(env1)
      validation2.futureValue shouldBe Validation.Duplicate // no load attempted when reset is disabled
      dao.probesByPid.get("p1").expectNoMessage(30.millis)
    }

    "load only once in validateAll for multiple envelopes of the same uncached pid" in {
      val t0 = Instant.now()
      val settingsNoReset = R2dbcProjectionSettings(config.getConfig("akka.projection.r2dbc"))
      val (offsetStore, dao) = createOffsetStore(settings = settingsNoReset)

      val env1 =
        EventEnvelope(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1, "e1", t0.toEpochMilli, "", dao.sliceFor("p1"))
      val env2 =
        EventEnvelope(
          TimestampOffset(t0.plusMillis(10), Map("p1" -> 2L)),
          "p1",
          2,
          "e2",
          t0.plusMillis(10).toEpochMilli,
          "",
          dao.sliceFor("p1"))
      val env3 =
        EventEnvelope(
          TimestampOffset(t0.plusMillis(20), Map("p1" -> 3L)),
          "p1",
          3,
          "e3",
          t0.plusMillis(20).toEpochMilli,
          "",
          dao.sliceFor("p1"))
      dao.initializeProbes(Some("p1"))

      val validationFut = offsetStore.validateAll(Vector(env1, env2, env3))
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset].promise.success(None)

      validationFut.futureValue shouldBe Vector(
        env1 -> Validation.Accepted,
        env2 -> Validation.Accepted,
        env3 -> Validation.Accepted)
      dao.probesByPid.get("p1").expectNoMessage(30.millis)
    }

    "not load when validating in-flight durable state pid" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val chg1 = new UpdatedDurableState("p1", 1L, "v1", TimestampOffset(t0, Map("p1" -> 1L)), t0.toEpochMilli)
      val chg3 =
        new UpdatedDurableState(
          "p1",
          3L,
          "v3",
          TimestampOffset(t0.plusMillis(10), Map("p1" -> 3L)),
          t0.plusMillis(10).toEpochMilli)
      val chg2Dup =
        new UpdatedDurableState(
          "p1",
          2L,
          "v2",
          TimestampOffset(t0.plusMillis(5), Map("p1" -> 2L)),
          t0.plusMillis(5).toEpochMilli)
      dao.initializeProbes(Some("p1"))

      val val1 = offsetStore.validate(chg1)
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset].promise.success(None)
      val1.futureValue shouldBe Validation.Accepted
      offsetStore.addInflight(chg1)

      val val3 = offsetStore.validate(chg3)
      val3.futureValue shouldBe Validation.Accepted
      offsetStore.addInflight(chg3)

      val val2 = offsetStore.validate(chg2Dup)
      val2.futureValue shouldBe Validation.Duplicate
      dao.probesByPid.get("p1").expectNoMessage(30.millis)
    }
  }
}
