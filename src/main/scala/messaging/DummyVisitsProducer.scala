package messaging

import org.apache.kafka.clients.producer.ProducerRecord
import org.testcontainers.kafka.KafkaContainer
import zio._
import zio.kafka.producer._
import zio.kafka.serde._

object DummyVisitsProducer {

  val topic = "visits"

  val producerLayer: ZLayer[KafkaContainer, Throwable, Producer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        producer <- Producer.make(ProducerSettings(List(kafka.getBootstrapServers)))
      } yield producer
    }

  def run: RIO[Producer, Unit] =
    (for {
      pupilId <- Random.nextIntBetween(1, 6)
      action <- Random.nextBoolean.map(if (_) "ENTER" else "LEAVE")
      msg = s"""{"pupilId":$pupilId,"action":"$action","timestamp":"${java.time.Instant.now()}"}"""
      _ <- Producer.produce(
        new ProducerRecord(topic, s"$pupilId", msg),
        Serde.string,
        Serde.string
      )
    } yield ()).repeat(Schedule.fixed(500.millis)).unit
}
