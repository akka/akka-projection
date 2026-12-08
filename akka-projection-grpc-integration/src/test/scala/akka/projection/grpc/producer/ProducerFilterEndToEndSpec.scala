/*
 * Copyright (C) 2009-2025 Lightbend Inc. <https://akka.io>
 */

package akka.projection.grpc.producer

import java.util.concurrent.Executor

import akka.Done
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.testkit.typed.scaladsl.TestProbe
import akka.actor.typed.ActorRef
import akka.actor.typed.ActorSystem
import akka.actor.typed.Behavior
import akka.grpc.GrpcClientSettings
import akka.grpc.scaladsl.ServiceHandler
import akka.http.scaladsl.Http
import akka.persistence.query.Offset
import akka.persistence.query.typed.EventEnvelope
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.Effect
import akka.persistence.typed.scaladsl.EventSourcedBehavior
import akka.projection.ProjectionBehavior
import akka.projection.ProjectionContext
import akka.projection.ProjectionId
import akka.projection.eventsourced.scaladsl.EventSourcedProvider
import akka.projection.grpc.TestContainerConf
import akka.projection.grpc.TestData
import akka.projection.grpc.TestDbLifecycle
import akka.projection.grpc.consumer.GrpcQuerySettings
import akka.projection.grpc.consumer.scaladsl.GrpcReadJournal
import akka.projection.grpc.producer.scaladsl.EventProducer
import akka.projection.grpc.producer.scaladsl.EventProducer.EventProducerSource
import akka.projection.grpc.producer.scaladsl.EventProducer.Transformation
import akka.projection.r2dbc.scaladsl.R2dbcProjection
import akka.projection.scaladsl.SourceProvider
import akka.stream.scaladsl.FlowWithContext
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import io.grpc.CallCredentials
import io.grpc.Metadata
import org.scalatest.BeforeAndAfter
import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AnyWordSpecLike

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.DurationInt

object ProducerFilterEndToEndSpec {

  val config: Config = ConfigFactory
    .parseString(s"""
    akka.actor.allow-java-serialization = on
    akka.http.server.preview.enable-http2 = on
    akka.persistence.r2dbc.journal.publish-events = false
    akka.persistence.r2dbc {
      query {
        refresh-interval = 500 millis
        # reducing this to have quicker test, triggers backtracking earlier
        backtracking.behind-current-time = 3 seconds
      }
    }
    akka.projection.grpc {
      producer {
        query-plugin-id = "akka.persistence.r2dbc.query"
      }
    }
    akka.actor.testkit.typed.filter-leeway = 10s
    """)

  private case class Processed(envelope: EventEnvelope[String])

  object TestEntity {
    case class Command(text: String, replyTo: ActorRef[Done])
    def apply(entityType: String, id: String): Behavior[Command] =
      EventSourcedBehavior[Command, String, Set[String]](
        PersistenceId(entityType, id),
        Set.empty[String], {
          case (_, Command(text, replyTo)) =>
            Effect.persist(text).thenRun(_ => replyTo ! Done)
        },
        (state, event) => state + event)
        .withTaggerForState((state, _) =>
          if (state.exists(_.contains("replicate-it"))) Set("replicate-it") else Set.empty)
  }

  /** The header that the consumer uses to tell the producer which entity ids it is allowed to see */
  private val EntityPrefixHeader = "entity-prefix"

  private class EntityPrefixCallCredentials(prefix: String) extends CallCredentials {
    override def applyRequestMetadata(
        requestInfo: CallCredentials.RequestInfo,
        appExecutor: Executor,
        applier: CallCredentials.MetadataApplier): Unit = {
      val metadata = new Metadata()
      metadata.put(Metadata.Key.of(EntityPrefixHeader, Metadata.ASCII_STRING_MARSHALLER), prefix)
      applier.apply(metadata)
    }
  }

}

class ProducerFilterEndToEndSpec(testContainerConf: TestContainerConf)
    extends ScalaTestWithActorTestKit(ProducerFilterEndToEndSpec.config.withFallback(testContainerConf.config))
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with BeforeAndAfterAll
    with BeforeAndAfter
    with LogCapturing {

  def this() = this(new TestContainerConf)

  import ProducerFilterEndToEndSpec._

  override def typedSystem: ActorSystem[_] = testKit.system
  private implicit val ec: ExecutionContext = typedSystem.executionContext

  private var producerBinding: Option[Http.ServerBinding] = None
  private var consumerProjection: Option[ActorRef[ProjectionBehavior.Command]] = None

  after {
    consumerProjection.foreach(testKit.stop(_))
    consumerProjection = None
    producerBinding.foreach(_.unbind().futureValue)
    producerBinding = None
  }

  /** Starts the producer on a free port, and returns the port that was chosen. */
  private def startProducer(eps: EventProducerSource): Int = {
    val handler = EventProducer.grpcServiceHandler(eps)
    val binding =
      Http()(system)
        .newServerAt("127.0.0.1", 0)
        .bind(ServiceHandler.concatOrNotFound(typedSystem, handler))
        .map(_.addToCoordinatedShutdown(3.seconds))
        .futureValue
    producerBinding = Some(binding)
    binding.localAddress.getPort
  }

  private def grpcJournalSource(
      grpcPort: Int,
      streamId: String,
      callCredentials: Option[CallCredentials] = None): SourceProvider[Offset, EventEnvelope[String]] = {
    val clientSettings = GrpcClientSettings
      .connectToServiceAt("127.0.0.1", grpcPort)
      .withTls(false)
    EventSourcedProvider.eventsBySlices[String](
      system,
      GrpcReadJournal(
        GrpcQuerySettings(streamId),
        callCredentials.fold(clientSettings)(clientSettings.withCallCredentials),
        protobufDescriptors = Nil),
      streamId,
      // just the one consumer for now
      0,
      1023)
  }

  /** Starts a projection, and returns a probe that receives each envelope that the projection processes. */
  private def spawnProjection(
      sourceProvider: SourceProvider[Offset, EventEnvelope[String]],
      projectionId: ProjectionId): TestProbe[Processed] = {
    val projectionProbe = createTestProbe[Processed]()
    consumerProjection = Some(
      spawn(
        ProjectionBehavior(R2dbcProjection.atLeastOnceFlow(
          projectionId,
          settings = None,
          sourceProvider = sourceProvider,
          handler = FlowWithContext[EventEnvelope[String], ProjectionContext].map { envelope =>
            projectionProbe.ref ! Processed(envelope)
            Done
          }))))
    projectionProbe
  }

  private def persist(entity: ActorRef[TestEntity.Command], text: String): Unit = {
    val ackProbe = createTestProbe[Done]()
    entity.tell(TestEntity.Command(text, ackProbe.ref))
    ackProbe.receiveMessage()
  }

  "A projection with a producer filter" must {

    "filter events according to the producer filter" in {
      val entityType = "ProducerFilterTestEntity"
      val streamId = "producer-filter-e2e-test"

      note("Start an event producer service")
      val eps = EventProducerSource(entityType, streamId, Transformation.identity, EventProducerSettings(system))
        .withProducerFilter[String](envelope => envelope.tags.contains("replicate-it"))
      val grpcPort = startProducer(eps)

      note("Start a consumer")
      val projectionProbe =
        spawnProjection(grpcJournalSource(grpcPort, streamId), ProjectionId("producer-filter-e2e-projection", "0-1023"))

      note("Persist events that don't match the producer filter")
      val entity1 = testKit.spawn(TestEntity(entityType, "one"))
      persist(entity1, "a")
      persist(entity1, "b")

      projectionProbe.expectNoMessage()

      note("Persist an event that does match the producer filter")
      persist(entity1, "c-replicate-it")

      val replicatedEvents = projectionProbe.receiveMessages(3, 5.seconds) // behind-current-time + some more time
      replicatedEvents.map(_.envelope.event) shouldBe Seq("a", "b", "c-replicate-it")
      replicatedEvents.head.envelope.tags shouldBe Set.empty
      replicatedEvents.last.envelope.tags shouldBe Set("replicate-it")
    }

    "filter events according to the consumer metadata" in {
      val entityType = "ProducerFilterAuthTestEntity"
      val streamId = "producer-filter-auth-e2e-test"

      note("Start an event producer service that only allows consumers to see entity ids with the prefix they pass")
      val eps = EventProducerSource(entityType, streamId, Transformation.identity, EventProducerSettings(system))
        .withProducerEventFilter[String] { producerEvent =>
          producerEvent.consumerMetadata.getText(EntityPrefixHeader).exists { prefix =>
            PersistenceId.extractEntityId(producerEvent.event.persistenceId).startsWith(prefix)
          }
        }
      val grpcPort = startProducer(eps)

      note("Start a consumer that is only allowed to see entity ids starting with alice")
      val projectionProbe =
        spawnProjection(
          grpcJournalSource(grpcPort, streamId, Some(new EntityPrefixCallCredentials("alice"))),
          ProjectionId("producer-filter-auth-e2e-projection", "0-1023"))

      note("Persist events for entities that the consumer is, and is not, allowed to see")
      val alice = testKit.spawn(TestEntity(entityType, "alice-1"))
      val bob = testKit.spawn(TestEntity(entityType, "bob-1"))
      persist(bob, "b1")
      persist(alice, "a1")
      persist(bob, "b2")
      persist(alice, "a2")

      val events = projectionProbe.receiveMessages(2, 10.seconds)
      events.map(_.envelope.event) shouldBe Seq("a1", "a2")
      events.map(e => PersistenceId.extractEntityId(e.envelope.persistenceId)).toSet shouldBe Set("alice-1")

      note("Ensure the other entity's events don't arrive later, eg via backtracking")
      projectionProbe.expectNoMessage(5.seconds)
    }

  }

}
