/*
 * Copyright (C) 2025 Lightbend Inc. <https://akka.io>
 */

package akka.projection.r2dbc.internal

import java.lang.reflect.InvocationHandler
import java.lang.reflect.Method
import java.lang.reflect.Proxy
import java.time.Clock
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.immutable
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._
import scala.util.Failure
import scala.util.Success

import akka.Done
import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.persistence.Persistence
import akka.persistence.query.TimestampOffset
import akka.persistence.query.UpdatedDurableState
import akka.persistence.query.typed.EventEnvelope
import akka.persistence.r2dbc.internal.R2dbcExecutor
import akka.projection.BySlicesSourceProvider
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
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryMetadata
import org.reactivestreams.Publisher
import org.reactivestreams.Subscriber
import org.reactivestreams.Subscription
import org.scalatest.wordspec.AnyWordSpecLike
import org.slf4j.LoggerFactory

object R2dbcOffsetStoreSpec {
  val config = {
    val default = ConfigFactory.load()

    ConfigFactory.parseString("""
      akka.loglevel = DEBUG
    """).withFallback(default)
  }

  sealed trait ByPidCommand

  final case class LoadTimestampOffset(promise: Promise[Option[Record]]) extends ByPidCommand
  final case class LoadTimestampOffsetInTx(promise: Promise[Option[Record]]) extends ByPidCommand
  final case class InsertTimestampOffset(seqNr: Long, timestamp: Instant, promise: Promise[Long]) extends ByPidCommand

  private def publisherOf[T](future: Future[Option[T]])(implicit ec: ExecutionContext): Publisher[T] =
    new Publisher[T] {
      override def subscribe(s: Subscriber[_ >: T]): Unit = {
        s.onSubscribe(new Subscription {
          private val requested = new AtomicBoolean(false)
          @volatile private var cancelled = false

          override def request(n: Long): Unit = {
            if (n <= 0) {
              s.onError(new IllegalArgumentException("Demand must be positive"))
            } else if (requested.compareAndSet(false, true)) {
              future.onComplete {
                case Success(Some(v)) =>
                  if (!cancelled) {
                    s.onNext(v)
                    if (!cancelled) s.onComplete()
                  }
                case Success(None) =>
                  if (!cancelled) s.onComplete()
                case Failure(ex) =>
                  if (!cancelled) s.onError(ex)
              }
            }
          }

          override def cancel(): Unit = cancelled = true
        })
      }
    }

  class StubR2dbcExecutorFactory(testKit: ActorTestKit) {
    import testKit.system
    private implicit val ec: ExecutionContext = system.executionContext

    private val commitPromises = new ConcurrentLinkedQueue[Promise[Done]]()

    /** Enqueue a promise that will control the next commitTransaction() call. */
    def enqueueCommitPromise(): Promise[Done] = {
      val p = Promise[Done]()
      commitPromises.add(p)
      p
    }

    def newStubConnection(): Connection = {
      var autoCommit = true
      Proxy
        .newProxyInstance(
          classOf[Connection].getClassLoader,
          Array(classOf[Connection]),
          new InvocationHandler {
            override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = {
              method.getName match {
                case "beginTransaction" =>
                  autoCommit = false
                  publisherOf[Void](Future.successful(None))
                case "commitTransaction" =>
                  autoCommit = true
                  val p = commitPromises.poll()
                  val fut =
                    if (p != null) p.future.map(_ => Option.empty[Void])
                    else Future.successful(Option.empty[Void])
                  publisherOf[Void](fut)
                case "rollbackTransaction" =>
                  autoCommit = true
                  publisherOf[Void](Future.successful(None))
                case "setAutoCommit" =>
                  autoCommit = args(0).asInstanceOf[java.lang.Boolean].booleanValue()
                  publisherOf[Void](Future.successful(None))
                case "isAutoCommit" =>
                  java.lang.Boolean.valueOf(autoCommit)
                case "close" =>
                  publisherOf[Void](Future.successful(None))
                case "validate" =>
                  publisherOf[java.lang.Boolean](Future.successful(Some(java.lang.Boolean.TRUE)))
                case "toString" =>
                  "StubConnection"
                case other =>
                  throw new UnsupportedOperationException(s"Unexpected Connection method: $other")
              }
            }
          })
        .asInstanceOf[Connection]
    }

    val connectionFactory: ConnectionFactory = new ConnectionFactory {
      override def create(): Publisher[_ <: Connection] =
        publisherOf(Future.successful(Some(newStubConnection())))

      override def getMetadata: ConnectionFactoryMetadata = () => "stub"
    }

    val executor: R2dbcExecutor =
      new R2dbcExecutor(
        connectionFactory,
        LoggerFactory.getLogger(classOf[R2dbcOffsetStoreSpec]),
        logDbCallsExceeding = -1.millis,
        closeCallsExceeding = None,
        closeQueriesExceeding = None)(ec, system)
  }

  class ProbeStubOffsetStoreDao(testKit: ActorTestKit) extends OffsetStoreDao {
    import testKit.system

    implicit val ec: ExecutionContext = system.executionContext

    val probesByPid = new ConcurrentHashMap[String, TestProbe[ByPidCommand]]()

    def initializeProbes(pid: Option[String]): Unit = {
      pid.foreach { p => probesByPid.putIfAbsent(p, TestProbe()) }
    }

    override def readTimestampOffset(slice: Int): Future[immutable.IndexedSeq[RecordWithProjectionKey]] =
      Future.successful(Vector.empty)

    override def readTimestampOffset(slice: Int, pid: String): Future[Option[Record]] = {
      val reified = LoadTimestampOffset(Promise())
      initializeProbes(Some(pid))
      probesByPid.get(pid).ref ! reified
      reified.promise.future
    }

    override def readTimestampOffsetInTx(connection: Connection, slice: Int, pid: String): Future[Option[Record]] = {
      val reified = LoadTimestampOffsetInTx(Promise())
      initializeProbes(Some(pid))
      probesByPid.get(pid).ref ! reified
      reified.promise.future
    }

    override def readPrimitiveOffset(): Future[immutable.IndexedSeq[OffsetSerialization.SingleOffset]] = ???

    override def insertTimestampOffsetInTx(
        connection: Connection,
        records: immutable.IndexedSeq[Record]): Future[Long] = {
      records.iterator.foreach { r =>
        initializeProbes(Some(r.pid))
      }

      Future
        .reduceLeft(records.map { r =>
          val reified = InsertTimestampOffset(r.seqNr, r.timestamp, Promise())
          probesByPid.get(r.pid).ref ! reified
          reified.promise.future
        })(_ + _)
    }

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
      settings: R2dbcProjectionSettings = baseSettings,
      executorFactory: StubR2dbcExecutorFactory = new StubR2dbcExecutorFactory(testKit),
      sourceProvider: Option[BySlicesSourceProvider] = None): (R2dbcOffsetStore, ProbeStubOffsetStoreDao) = {
    val dao = new ProbeStubOffsetStoreDao(testKit)
    val offsetStore =
      new R2dbcOffsetStore(
        projectionId,
        uuid(),
        sourceProvider,
        system,
        settings,
        executorFactory.executor,
        dao,
        Clock.systemUTC())
    (offsetStore, dao)
  }

  "An R2dbcOffsetStore" should {
    "overlap load of different pid with save and merge without retrying I/O" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val offset0 = TimestampOffset(t0, Map("p1" -> 21L))
      Seq("p1", "p2", "p3").foreach(pid => dao.initializeProbes(Some(pid)))

      val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(offset0, "p1", 21))
      val loadFromSave = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx]

      // loads of p2 (will return Some) and p3 (will return None) start immediately without waiting for save of p1
      val loadP2Future = offsetStore.load("p2")
      val loadP3Future = offsetStore.load("p3")
      val p2LoadCmd = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset]
      val p3LoadCmd = dao.probesByPid.get("p3").expectMessageType[LoadTimestampOffset]

      // complete save of p1 first (saveCounter advances 0 -> 1)
      loadFromSave.promise.success(Some(Record(dao.sliceFor("p1"), "p1", 20, t0.minusSeconds(10))))
      val insertOffset = dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset]
      insertOffset.seqNr shouldBe 21
      insertOffset.promise.success(1L)
      saveFuture.futureValue shouldBe Done

      // complete p2 (Some) and p3 (None) loads after the single intervening save: neither retries DB read
      p2LoadCmd.promise.success(Some(Record(dao.sliceFor("p2"), "p2", 123, t0.minusSeconds(87654))))
      val loadedP2State = loadP2Future.futureValue
      loadedP2State.byPid("p1").seqNr shouldBe 21
      loadedP2State.byPid("p2").seqNr shouldBe 123
      dao.probesByPid.get("p2").expectNoMessage(30.millis)

      p3LoadCmd.promise.success(None)
      val loadedP3State = loadP3Future.futureValue
      loadedP3State.byPid("p1").seqNr shouldBe 21
      (loadedP3State.byPid shouldNot contain).key("p3")
      dao.probesByPid.get("p3").expectNoMessage(30.millis)
    }

    "return newly saved record without retrying I/O when load overlaps with a single save of the same pid" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val offset0 = TimestampOffset(t0, Map("p1" -> 42L))
      dao.initializeProbes(Some("p1"))

      val loadFuture = offsetStore.load("p1")
      val loadCmd = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset]

      val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(offset0, "p1", 42))
      val loadFromSave = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx]
      loadFromSave.promise.success(Some(Record(dao.sliceFor("p1"), "p1", 41, t0.minusMillis(100))))
      val insertOffset = dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset]
      insertOffset.seqNr shouldBe 42
      insertOffset.promise.success(1L)
      saveFuture.futureValue shouldBe Done

      // load returns older record read before save committed; keeps newer record from state without retrying
      loadCmd.promise.success(Some(Record(dao.sliceFor("p1"), "p1", 41, t0.minusMillis(100))))
      loadFuture.futureValue.byPid("p1").seqNr shouldBe 42L
      dao.probesByPid.get("p1").expectNoMessage(30.millis)
    }

    "serialize multiple concurrent saves in arrival order without failing" in {
      val t0 = Instant.now()
      val executorFactory = new StubR2dbcExecutorFactory(testKit)
      val (offsetStore, dao) = createOffsetStore(executorFactory = executorFactory)

      Seq("p1", "p2", "p3").foreach(pid => dao.initializeProbes(Some(pid)))

      val save1 = offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1L))
      val save2 = offsetStore.saveOffsetInTx(
        executorFactory.newStubConnection(),
        OffsetPidSeqNr(TimestampOffset(t0.plusMillis(10), Map("p2" -> 1L)), "p2", 1L))
      val save3 = offsetStore.saveOffsetsInTx(
        executorFactory.newStubConnection(),
        Vector(OffsetPidSeqNr(TimestampOffset(t0.plusMillis(20), Map("p3" -> 1L)), "p3", 1L)))

      // Only save1 is active; save2 and save3 wait in arrival order
      val load1 = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx]
      dao.probesByPid.get("p2").expectNoMessage(30.millis)
      dao.probesByPid.get("p3").expectNoMessage(30.millis)

      load1.promise.success(None)
      dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset].promise.success(1L)
      save1.futureValue shouldBe Done

      // Now save2 runs while save3 still waits
      val load2 = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffsetInTx]
      dao.probesByPid.get("p3").expectNoMessage(30.millis)
      load2.promise.success(None)
      dao.probesByPid.get("p2").expectMessageType[InsertTimestampOffset].promise.success(1L)
      save2.futureValue shouldBe Done

      // Now save3 runs
      val load3 = dao.probesByPid.get("p3").expectMessageType[LoadTimestampOffsetInTx]
      load3.promise.success(None)
      dao.probesByPid.get("p3").expectMessageType[InsertTimestampOffset].promise.success(1L)
      save3.futureValue shouldBe Done

      val finalState = offsetStore.getState()
      finalState.byPid.keySet shouldBe Set("p1", "p2", "p3")
      finalState.saveCounter shouldBe 3L
    }

    "CAS retry loads if multiple saves are performed in time to load from DB" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val offset0 = TimestampOffset(t0, Map("p1" -> 7L))
      val offset1 = TimestampOffset(t0.plusMillis(22), Map("p1" -> 8L))
      val offset2 = TimestampOffset(t0.plusMillis(35), Map("p1" -> 9L))
      val p2Record = Record(dao.sliceFor("p2"), "p2", 57, t0.minusSeconds(100))
      Seq("p1", "p2", "p3").foreach { pid =>
        dao.initializeProbes(Some(pid))
      }

      val saveFuture1 = offsetStore.saveOffset(OffsetPidSeqNr(offset0, "p1", 7))
      val loadFromSave = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx]
      loadFromSave.promise.success(Some(Record(dao.sliceFor("p1"), "p1", 6, t0.minusSeconds(5))))
      dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset].promise.success(1L)
      saveFuture1.futureValue shouldBe Done

      // Start loads for p2 (will return Some) and p3 (will return None) at saveCounter == 1
      val loadP2Future = offsetStore.load("p2")
      val loadP3Future = offsetStore.load("p3")
      var loadP2Cmd = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset]
      var loadP3Cmd = dao.probesByPid.get("p3").expectMessageType[LoadTimestampOffset]

      val saveFuture2 = offsetStore.saveOffset(OffsetPidSeqNr(offset1, "p1", 8))
      val secondSaveInsert = dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset]
      secondSaveInsert.seqNr shouldBe 8
      secondSaveInsert.promise.success(1L)
      saveFuture2.futureValue shouldBe Done

      val saveFuture3 = offsetStore.saveOffset(OffsetPidSeqNr(offset2, "p1", 9))
      dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset].promise.success(1L)
      saveFuture3.futureValue shouldBe Done

      // Complete both loads after 2 intervening saves: both Some and None must reload from DAO
      loadP2Cmd.promise.success(Some(p2Record))
      loadP2Cmd = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset]
      loadP2Cmd.promise.success(Some(p2Record))
      loadP2Future.futureValue.byPid("p2").seqNr shouldBe 57

      loadP3Cmd.promise.success(None)
      loadP3Cmd = dao.probesByPid.get("p3").expectMessageType[LoadTimestampOffset]
      loadP3Cmd.promise.success(None)
      (loadP3Future.futureValue.byPid shouldNot contain).key("p3")
    }

    "CAS retry load if an intervening save evicts a pid from its own batch" in {
      val t0 = Instant.now()
      val executorFactory = new StubR2dbcExecutorFactory(testKit)
      val (offsetStore, dao) = createOffsetStore(executorFactory = executorFactory)

      val xPid = "p1"
      val targetSlice = dao.sliceFor(xPid)
      val yPid = Iterator.from(2).map(i => s"p$i").find(dao.sliceFor(_) == targetSlice).get
      Seq(xPid, yPid).foreach(pid => dao.initializeProbes(Some(pid)))

      // Start load for xPid before the save
      val loadFuture = offsetStore.load(xPid)
      val firstLoadCmd = dao.probesByPid.get(xPid).expectMessageType[LoadTimestampOffset]

      // Save xPid->5 (older than timeWindow) and yPid->1 in the same slice with xPid not inflight,
      // so eviction in this save removes xPid from state and advances saveCounter by 2
      val oldTs = t0.minus(baseSettings.timeWindow).minusSeconds(60)
      val saveFuture = offsetStore.saveOffsetsInTx(
        executorFactory.newStubConnection(),
        Vector(
          OffsetPidSeqNr(TimestampOffset(oldTs, Map(xPid -> 5L)), xPid, 5L),
          OffsetPidSeqNr(TimestampOffset(t0, Map(yPid -> 1L)), yPid, 1L)))
      dao.probesByPid.get(xPid).expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      dao.probesByPid.get(yPid).expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      dao.probesByPid.get(xPid).expectMessageType[InsertTimestampOffset].promise.success(1L)
      dao.probesByPid.get(yPid).expectMessageType[InsertTimestampOffset].promise.success(1L)
      saveFuture.futureValue shouldBe Done

      (offsetStore.getState().byPid shouldNot contain).key(xPid)
      offsetStore.getState().saveCounter shouldBe 2L

      // The stale pre-save read returns xPid->4; because saveCounter advanced by 2, it must reload from DAO
      firstLoadCmd.promise.success(Some(Record(targetSlice, xPid, 4L, oldTs.minusSeconds(10))))
      val retryLoadCmd = dao.probesByPid.get(xPid).expectMessageType[LoadTimestampOffset]
      retryLoadCmd.promise.success(Some(Record(targetSlice, xPid, 5L, oldTs)))

      loadFuture.futureValue.byPid(xPid).seqNr shouldBe 5L
    }

    "merge concurrent loads of 2 pids without retrying I/O" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val p1Record = Record(dao.sliceFor("p1"), "p1", 82, t0)
      val p2Record = Record(dao.sliceFor("p2"), "p2", 77, t0.plusSeconds(1))
      Seq("p1", "p2").foreach { pid =>
        dao.initializeProbes(Some(pid))
      }

      val p1Load = offsetStore.load("p1")
      val p2Load = offsetStore.load("p2")
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffset].promise.success(Some(p1Record))
      dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset].promise.success(Some(p2Record))

      dao.probesByPid.get("p1").expectNoMessage(30.millis)
      dao.probesByPid.get("p2").expectNoMessage(30.millis)

      p1Load
        .zip(p2Load)
        .map {
          case (state1, state2) => state1.byPid.size + state2.byPid.size
        }
        .futureValue shouldBe 3 // one of the states has both pids
    }

    "not retry DB I/O in save when concurrent loads update state during rawLoad and insert" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      Seq("p1", "p2", "p3").foreach(pid => dao.initializeProbes(Some(pid)))

      val p2Load = offsetStore.load("p2")
      val p3Load = offsetStore.load("p3")
      val p2Cmd = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset]
      val p3Cmd = dao.probesByPid.get("p3").expectMessageType[LoadTimestampOffset]

      // Now start saving p1 -> 2 (existing record p1 -> 1 in DB will exercise rawLoad's state merge)
      val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0, Map("p1" -> 2L)), "p1", 2L))
      val p1LoadInTx = dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx]

      // Complete p2 load while rawLoad(conn, Set("p1")) is in flight -> mutates state
      p2Cmd.promise.success(Some(Record(dao.sliceFor("p2"), "p2", 10L, t0.minusSeconds(10))))
      p2Load.futureValue.byPid("p2").seqNr shouldBe 10L

      // Complete rawLoad with Some(p1->1) -> must merge with p2 in memory without re-querying p1
      p1LoadInTx.promise.success(Some(Record(dao.sliceFor("p1"), "p1", 1L, t0.minusSeconds(20))))
      val p1Insert = dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset]
      p1Insert.seqNr shouldBe 2L
      offsetStore.getState().byPid("p1").seqNr shouldBe 1L
      offsetStore.getState().byPid("p2").seqNr shouldBe 10L

      // Complete p3 load while insertTimestampOffsetInTx is in flight -> mutates state again
      p3Cmd.promise.success(Some(Record(dao.sliceFor("p3"), "p3", 20L, t0.minusSeconds(5))))
      p3Load.futureValue.byPid("p3").seqNr shouldBe 20L

      // Complete insert -> post-insert CAS must merge in memory without re-querying p1
      p1Insert.promise.success(1L)
      saveFuture.futureValue shouldBe Done

      dao.probesByPid.get("p1").expectNoMessage(30.millis)
      val finalState = offsetStore.getState()
      finalState.byPid("p1").seqNr shouldBe 2L
      finalState.byPid("p2").seqNr shouldBe 10L
      finalState.byPid("p3").seqNr shouldBe 20L
      finalState.saveCounter shouldBe 1L
    }

    "carry saveCounter monotonically across startup readOffset" in {
      val t0 = Instant.now()
      val singleSliceProvider = new BySlicesSourceProvider {
        override def minSlice: Int = 0
        override def maxSlice: Int = 0
      }
      val (offsetStore, dao) =
        createOffsetStore(settings = baseSettings.withOffsetTable(""), sourceProvider = Some(singleSliceProvider))
      try {
        dao.initializeProbes(Some("p1"))
        val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1L))
        dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
        dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset].promise.success(1L)
        saveFuture.futureValue shouldBe Done
        offsetStore.getState().saveCounter shouldBe 1L

        offsetStore.readOffset[TimestampOffset](startup = true).futureValue shouldBe None
        offsetStore.getState().saveCounter shouldBe 3L
      } finally {
        offsetStore.stop()
      }
    }

    "merge concurrent load completing mid-saveOffsetsInTx without failing" in {
      val t0 = Instant.now()
      val executorFactory = new StubR2dbcExecutorFactory(testKit)
      val (offsetStore, dao) = createOffsetStore(executorFactory = executorFactory)

      Seq("p1", "p2").foreach(pid => dao.initializeProbes(Some(pid)))

      val p2Load = offsetStore.load("p2")
      val p2Cmd = dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffset]

      val saveFuture = offsetStore.saveOffsetsInTx(
        executorFactory.newStubConnection(),
        Vector(OffsetPidSeqNr(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1L)))
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      val p1Insert = dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset]

      // Concurrent load updates state between rawLoad and applySavedTimestampOffsets
      p2Cmd.promise.success(Some(Record(dao.sliceFor("p2"), "p2", 10L, t0.minusSeconds(5))))
      p2Load.futureValue.byPid("p2").seqNr shouldBe 10L

      p1Insert.promise.success(1L)
      saveFuture.futureValue shouldBe Done

      val finalState = offsetStore.getState()
      finalState.byPid("p1").seqNr shouldBe 1L
      finalState.byPid("p2").seqNr shouldBe 10L
      finalState.saveCounter shouldBe 1L
    }

    "preserve state on failed insert without stopping" in {
      val t0 = Instant.now()
      val (offsetStore, dao) = createOffsetStore()

      val offset0 = TimestampOffset(t0, Map("p1" -> 777L))
      val slice1 = dao.sliceFor("p1")
      val recordP1N1 = Record(slice1, "p1", 776, offset0.timestamp.minusSeconds(400))
      Seq("p1", "p2").foreach(pid => dao.initializeProbes(Some(pid)))

      val firstLoadFuture = offsetStore.load("p1")
      val p1Probe = dao.probesByPid.get("p1")
      p1Probe.expectMessageType[LoadTimestampOffset].promise.success(Some(recordP1N1))
      firstLoadFuture.futureValue.byPid.get("p1").map(_.seqNr) should contain(776L)

      val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(offset0, "p1", 777))
      // p1 is already cached, so save goes straight to insert
      val insertOffset = p1Probe.expectMessageType[InsertTimestampOffset]
      insertOffset.seqNr shouldBe 777

      // A queued second save unblocks after the first save fails
      val secondSaveFuture =
        offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0.plusMillis(10), Map("p2" -> 1L)), "p2", 1L))
      dao.probesByPid.get("p2").expectNoMessage(30.millis)

      insertOffset.promise.failure(new RuntimeException("DB failure"))
      (the[RuntimeException] thrownBy saveFuture.futureValue).getMessage should include("DB failure")

      // R2DBC insert failure rolls back atomically; previously committed p1=776 remains intact
      offsetStore.getState().byPid.get("p1").map(_.seqNr) should contain(776L)
      offsetStore.getState().saveCounter shouldBe 0L

      dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      dao.probesByPid.get("p2").expectMessageType[InsertTimestampOffset].promise.success(1L)
      secondSaveFuture.futureValue shouldBe Done
      offsetStore.getState().byPid.get("p2").map(_.seqNr) should contain(1L)

      assert(!offsetStore.isStopped(), "offset store should not be stopped")
    }

    "not update state until transaction commits, and preserve state on failed commit" in {
      val t0 = Instant.now()
      val executorFactory = new StubR2dbcExecutorFactory(testKit)
      val (offsetStore, dao) = createOffsetStore(executorFactory = executorFactory)

      Seq("p1", "p2").foreach(pid => dao.initializeProbes(Some(pid)))

      val commitPromise = executorFactory.enqueueCommitPromise()
      val saveFuture = offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0, Map("p1" -> 1L)), "p1", 1L))
      dao.probesByPid.get("p1").expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      dao.probesByPid.get("p1").expectMessageType[InsertTimestampOffset].promise.success(1L)

      val queuedSave =
        offsetStore.saveOffset(OffsetPidSeqNr(TimestampOffset(t0.plusMillis(10), Map("p2" -> 1L)), "p2", 1L))
      // Commit has not completed yet: state must not expose uncommitted p1 and queued save must wait
      dao.probesByPid.get("p2").expectNoMessage(30.millis)
      (offsetStore.getState().byPid shouldNot contain).key("p1")

      // Fail commit -> rollback; p1 must stay absent from state, and queued save must proceed
      commitPromise.failure(new RuntimeException("Commit failed"))
      (the[RuntimeException] thrownBy saveFuture.futureValue).getMessage should include("Commit failed")
      (offsetStore.getState().byPid shouldNot contain).key("p1")
      offsetStore.getState().saveCounter shouldBe 0L

      dao.probesByPid.get("p2").expectMessageType[LoadTimestampOffsetInTx].promise.success(None)
      dao.probesByPid.get("p2").expectMessageType[InsertTimestampOffset].promise.success(1L)
      queuedSave.futureValue shouldBe Done
      offsetStore.getState().byPid("p2").seqNr shouldBe 1L
      assert(!offsetStore.isStopped(), "offset store should not be stopped")
    }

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
