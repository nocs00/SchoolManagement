package messaging

import org.testcontainers.kafka.KafkaContainer
import zio._

object KafkaServer {

  val containerLayer: ZLayer[Any, Throwable, KafkaContainer] =
    ZLayer.scoped {
      ZIO.acquireRelease(
        ZIO.attempt {
          import scala.sys.process._
          import scala.util.Try
          // Kill leftover containers from previous crashed runs
          Try("docker ps -q --filter label=app=something-kafka".!!.trim).toOption
            .filter(_.nonEmpty)
            .foreach(_.split("\n").foreach(id => s"docker rm -f $id".!))

          val container = new KafkaContainer("apache/kafka:3.8.0")
          container.withLabel("app", "something-kafka")
          container.start()
          container
        }
      )(c => ZIO.succeed(c.stop()))
    }
}
