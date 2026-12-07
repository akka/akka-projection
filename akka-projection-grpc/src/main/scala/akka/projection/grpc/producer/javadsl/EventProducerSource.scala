/*
 * Copyright (C) 2022-2025 Lightbend Inc. <https://akka.io>
 */

package akka.projection.grpc.producer.javadsl

import java.util.Optional
import java.util.function.{ Function => JFunction }
import java.util.function.Predicate
import akka.grpc.internal.JavaMetadataImpl
import akka.grpc.scaladsl.MetadataBuilder
import akka.annotation.InternalApi
import akka.persistence.query.typed.EventEnvelope
import akka.projection.grpc.internal.TopicMatcher
import akka.projection.grpc.producer.EventProducerSettings
import akka.projection.grpc.replication.internal.EventOriginFilter

import scala.jdk.OptionConverters._

object EventProducerSource {

  private def producerEventFilterFor(producerFilter: Predicate[EventEnvelope[Any]]): Predicate[ProducerEvent[Any]] =
    producerEvent => producerFilter.test(producerEvent.event)

  /**
   * INTERNAL API
   */
  @InternalApi
  private[akka] def fromScala(
      source: akka.projection.grpc.producer.scaladsl.EventProducer.EventProducerSource): EventProducerSource =
    new EventProducerSource(
      source.entityType,
      source.streamId,
      source.transformation.toJava,
      source.settings,
      source.transformSnapshot.map[JFunction[Any, Any]](_.apply).toJava,
      source.replicatedEventOriginFilter,
      (producerEvent: ProducerEvent[Any]) =>
        source.producerEventFilter(
          akka.projection.grpc.producer.scaladsl
            .ProducerEvent(producerEvent.event, producerEvent.consumerMetadata.asScala)))
}

/**
 * @param entityType The internal entity type name
 * @param streamId The public, logical, stream id that consumers use to consume this source
 * @param transformation Transformations for turning the internal events to public message types
 * @param settings The event producer settings used (can be shared for multiple sources)
 */
final class EventProducerSource private (
    val entityType: String,
    val streamId: String,
    val transformation: Transformation,
    val settings: EventProducerSettings,
    val transformSnapshot: Optional[JFunction[Any, Any]],
    @InternalApi
    private[akka] val replicatedEventOriginFilter: Option[EventOriginFilter],
    val producerEventFilter: Predicate[ProducerEvent[Any]]) {

  @deprecated(
    "Use the constructor without producerFilter and then withProducerEventFilter or withProducerFilter",
    "1.7.3")
  def this(
      entityType: String,
      streamId: String,
      transformation: Transformation,
      settings: EventProducerSettings,
      producerFilter: Predicate[EventEnvelope[Any]],
      transformSnapshot: Optional[JFunction[Any, Any]],
      replicatedEventOriginFilter: Option[EventOriginFilter]) =
    this(
      entityType,
      streamId,
      transformation,
      settings,
      transformSnapshot,
      replicatedEventOriginFilter,
      EventProducerSource.producerEventFilterFor(producerFilter))

  /**
   * The `producerEventFilter` adapted to filter on the envelope only. The consumer metadata passed to the
   * `producerEventFilter` is empty.
   */
  @deprecated("Use producerEventFilter instead", "1.7.3")
  def producerFilter: Predicate[EventEnvelope[Any]] =
    envelope => producerEventFilter.test(ProducerEvent.create(envelope, new JavaMetadataImpl(MetadataBuilder.empty)))

  // FIXME replace constructor overloads with "create" factories instead?
  def this(
      entityType: String,
      streamId: String,
      transformation: Transformation,
      settings: EventProducerSettings,
      transformSnapshot: Optional[JFunction[Any, Any]]) =
    this(entityType, streamId, transformation, settings, transformSnapshot, None, _ => true)

  def this(entityType: String, streamId: String, transformation: Transformation, settings: EventProducerSettings) =
    this(entityType, streamId, transformation, settings, Optional.empty[JFunction[Any, Any]](), None, _ => true)

  @deprecated(
    "Use the constructor without producerFilter and then withProducerEventFilter or withProducerFilter",
    "1.7.3")
  def this(
      entityType: String,
      streamId: String,
      transformation: Transformation,
      settings: EventProducerSettings,
      producerFilter: Predicate[EventEnvelope[Any]]) =
    this(
      entityType,
      streamId,
      transformation,
      settings,
      Optional.empty[JFunction[Any, Any]](),
      None,
      EventProducerSource.producerEventFilterFor(producerFilter))

  /**
   * Filter events matching the predicate, for example based on tags.
   */
  def withProducerFilter[Event](producerFilter: Predicate[EventEnvelope[Event]]): EventProducerSource = {
    copy(producerEventFilter =
      EventProducerSource.producerEventFilterFor(producerFilter.asInstanceOf[Predicate[EventEnvelope[Any]]]))
  }

  /**
   * Filter events matching the predicate, for example based on tags or on the gRPC metadata of the consumer,
   * which can be used for authorization.
   */
  def withProducerEventFilter[Event](producerEventFilter: Predicate[ProducerEvent[Event]]): EventProducerSource =
    copy(producerEventFilter = producerEventFilter.asInstanceOf[Predicate[ProducerEvent[Any]]])

  /**
   * Filter events matching the topic expression according to MQTT specification, including wildcards.
   * The topic of an event is defined by a tag with certain prefix, see `topic-tag-prefix` configuration.
   */
  def withTopicProducerFilter(topicExpression: String): EventProducerSource = {
    val topicMatcher = TopicMatcher(topicExpression)
    withProducerFilter[Any](topicMatcher.matches(_, settings.topicTagPrefix))
  }

  /**
   * Use snapshots as starting points and thereby reducing number of events that have to be loaded.
   * This can be useful if the consumer start from zero without any previously processed
   * offset or if it has been disconnected for a long while and its offset is far behind.
   *
   * First it loads all snapshots with timestamps greater than or equal to the offset timestamp. There is at most one
   * snapshot per persistenceId. The snapshots are transformed to events with the given `transformSnapshot` function.
   *
   * After emitting the snapshot events the ordinary events with sequence numbers after the snapshots are emitted.
   *
   * Important note: This should not be used together with [[EventProducerPush]]. In that case `SourceProvider` with
   * `eventsBySlicesStartingFromSnapshots` should be used instead.
   */
  def withStartingFromSnapshots[Snapshot, Event](transformSnapshot: JFunction[Snapshot, Event]): EventProducerSource =
    copy(transformSnapshot = Optional.of(transformSnapshot.asInstanceOf[JFunction[Any, Any]]))

  /** INTERNAL API */
  @InternalApi
  private[akka] def withReplicationOriginFilter(eventOriginFilter: EventOriginFilter): EventProducerSource =
    copy(replicatedEventOriginFilter = Some(eventOriginFilter))

  private def copy(
      entityType: String = entityType,
      streamId: String = streamId,
      transformation: Transformation = transformation,
      settings: EventProducerSettings = settings,
      transformSnapshot: Optional[JFunction[Any, Any]] = transformSnapshot,
      replicatedEventOriginFilter: Option[EventOriginFilter] = replicatedEventOriginFilter,
      producerEventFilter: Predicate[ProducerEvent[Any]] = producerEventFilter): EventProducerSource =
    new EventProducerSource(
      entityType,
      streamId,
      transformation,
      settings,
      transformSnapshot,
      replicatedEventOriginFilter,
      producerEventFilter)

  def asScala: akka.projection.grpc.producer.scaladsl.EventProducer.EventProducerSource = {
    val scalaEventProducer =
      akka.projection.grpc.producer.scaladsl.EventProducer
        .EventProducerSource(entityType, streamId, transformation.delegate, settings)
        .withProducerEventFilter[Any] { producerEvent =>
          producerEventFilter.test(
            ProducerEvent.create(producerEvent.event, new JavaMetadataImpl(producerEvent.consumerMetadata)))
        }
    val s1 =
      if (transformSnapshot.isPresent) scalaEventProducer.withStartingFromSnapshots(transformSnapshot.get.apply(_))
      else scalaEventProducer

    replicatedEventOriginFilter.fold(s1)(s1.withReplicatedEventOriginFilter)
  }
}
