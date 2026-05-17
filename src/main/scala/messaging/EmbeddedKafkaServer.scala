package messaging

import io.github.embeddedkafka.{EmbeddedKafka, EmbeddedKafkaConfig}
import zio._

object EmbeddedKafkaServer {

  val layer: ZLayer[Any, Throwable, EmbeddedKafkaConfig] =
    ZLayer.scoped {
      ZIO.acquireRelease(
        ZIO.attempt {
          implicit val config: EmbeddedKafkaConfig = EmbeddedKafkaConfig(kafkaPort = 9092, zooKeeperPort = 2181)
          EmbeddedKafka.start()
          config
        }
      )(_ => ZIO.succeed(EmbeddedKafka.stop()))
    }
}
