package messaging

import org.apache.kafka.clients.producer.ProducerRecord
import org.testcontainers.containers.KafkaContainer
import zio._
import zio.kafka.producer._
import zio.kafka.serde._

object DummyVisitsProducer {

  val topic = "visits"

  val producerLayer: ZLayer[KafkaContainer, Throwable, Producer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        bootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")
        _ <- ZIO.logInfo(s"Kafka producer connecting to: $bootstrap")
        producer <- Producer.make(ProducerSettings(List(bootstrap)))
      } yield producer
    }

  private val fmt = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  def run: RIO[Producer, Unit] =
    (for {
      pupilId <- Random.nextIntBetween(1, 6)
      action <- Random.nextBoolean.map(if (_) "ENTER" else "LEAVE")
      msg = s"""{"pupilId":$pupilId,"action":"$action","eventTs":"${fmt.format(java.time.LocalDateTime.now())}"}"""
      _ <- Producer.produce(
        new ProducerRecord(topic, s"$pupilId", msg),
        Serde.string,
        Serde.string
      )
    } yield ()).repeat(Schedule.fixed(500.millis)).unit
}
