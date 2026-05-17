package messaging

import org.testcontainers.containers.KafkaContainer
import zio._
import zio.kafka.consumer._
import zio.kafka.producer._

object KafkaProducerLayer {
  val layer: ZLayer[KafkaContainer, Throwable, Producer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        bootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")
        _ <- ZIO.logInfo(s"Kafka producer connecting to: $bootstrap")
        producer <- Producer.make(ProducerSettings(List(bootstrap)))
      } yield producer
    }
}

object KafkaConsumerLayer {
  val layer: ZLayer[KafkaContainer, Throwable, Consumer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        bootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")
        consumer <- Consumer.make(
          ConsumerSettings(List(bootstrap))
            .withGroupId("app-consumer")
            .withOffsetRetrieval(Consumer.OffsetRetrieval.Auto(Consumer.AutoOffsetStrategy.Earliest))
        )
      } yield consumer
    }
}
