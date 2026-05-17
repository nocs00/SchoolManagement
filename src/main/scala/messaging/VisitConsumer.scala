package messaging

import api.GraphqlApi.{VisitEvent, toVisitView}
import org.testcontainers.kafka.KafkaContainer
import repo.VisitRepo
import zio._
import zio.kafka.consumer._
import zio.kafka.serde._

object VisitConsumer {

  private def parseField(json: String, field: String): Option[String] = {
    val pattern = s""""$field"\\s*:\\s*"?([^",}]+)"?""".r
    pattern.findFirstMatchIn(json).map(_.group(1))
  }

  def consume(visitRepo: VisitRepo, visitHub: Hub[VisitEvent]): RIO[Consumer, Unit] =
    Consumer
      .plainStream(Subscription.topics(DummyVisitsProducer.topic), Serde.string, Serde.string)
      .mapZIO { record =>
        val action = parseField(record.value, "action")
        val pupilId = parseField(record.value, "pupilId").flatMap(_.toIntOption)
        (pupilId, action) match {
          case (Some(id), Some("ENTER")) =>
            visitRepo.enter(id).flatMap(v => visitHub.publish(VisitEvent("ENTERED", toVisitView(v), id)).unit)
          case (Some(id), Some("LEAVE")) =>
            visitRepo.leave(id).flatMap(v => visitHub.publish(VisitEvent("LEFT", toVisitView(v), id)).unit)
          case _ => ZIO.unit
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"Consumer error: ${e.getMessage}"))

  val consumerLayer: ZLayer[KafkaContainer, Throwable, Consumer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        consumer <- Consumer.make(
          ConsumerSettings(List(kafka.getBootstrapServers))
            .withGroupId("visit-consumer")
        )
      } yield consumer
    }
}
