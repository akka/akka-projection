/*
 * Copyright (C) 2009-2025 Lightbend Inc. <https://akka.io>
 */

package akka.projection.grpc.producer.scaladsl

import java.util.Objects

import akka.grpc.scaladsl.Metadata
import akka.persistence.query.typed.EventEnvelope

object ProducerEvent {

  /**
   * Create a `ProducerEvent` for an event and the metadata of the consumer's gRPC request.
   */
  def apply[Event](event: EventEnvelope[Event], consumerMetadata: Metadata): ProducerEvent[Event] =
    new ProducerEvent(event, consumerMetadata)
}

/**
 * An event from the producer, together with the gRPC metadata of the consumer request that the event is
 * being streamed to. Can be used by producer filters to make decisions based on the consumer, for example
 * for authorization.
 *
 * Not a case class, to allow for evolution without breaking binary compatibility.
 *
 * @param event            The event envelope
 * @param consumerMetadata The gRPC metadata of the consumer request. This is only populated when the consumer is a
 *                         gRPC client that is pulling events from the producer. When events are pushed by the producer
 *                         to the consumer (`EventProducerPush`), there is no consumer request and the metadata is
 *                         empty. In that case the producer is created for a specific consumer, so consumer specific
 *                         filtering doesn't need to identify the consumer from metadata.
 */
final class ProducerEvent[Event] private (val event: EventEnvelope[Event], val consumerMetadata: Metadata) {

  /**
   * Replace the event envelope.
   */
  def withEvent[E](event: EventEnvelope[E]): ProducerEvent[E] =
    new ProducerEvent(event, consumerMetadata)

  /**
   * Replace the consumer metadata.
   */
  def withConsumerMetadata(consumerMetadata: Metadata): ProducerEvent[Event] =
    new ProducerEvent(event, consumerMetadata)

  override def equals(other: Any): Boolean = other match {
    case that: ProducerEvent[_] => event == that.event && consumerMetadata == that.consumerMetadata
    case _                      => false
  }

  override def hashCode(): Int = Objects.hash(event, consumerMetadata)

  override def toString: String = s"ProducerEvent($event, $consumerMetadata)"
}
