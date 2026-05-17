package messaging

import api.GraphqlApi.{VisitEvent, toVisitView}
import org.testcontainers.containers.KafkaContainer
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
        ZIO.logInfo(s"[VisitConsumer] Received: ${record.value}") *> {
          val action = parseField(record.value, "action")
          val pupilId = parseField(record.value, "pupilId").flatMap(_.toIntOption)
          val eventTs = parseField(record.value, "eventTs")
            .flatMap(s => scala.util.Try(java.time.LocalDateTime.parse(s.replace(" ", "T"))).toOption)
            .getOrElse(java.time.LocalDateTime.now())
          (pupilId, action) match {
            case (Some(id), Some("ENTER")) =>
              visitRepo.enter(id, eventTs).flatMap(v => visitHub.publish(VisitEvent("ENTERED", toVisitView(v), id)).unit)
            case (Some(id), Some("LEAVE")) =>
              visitRepo.leave(id, eventTs).flatMap(v => visitHub.publish(VisitEvent("LEFT", toVisitView(v), id)).unit)
            case _ =>
              ZIO.logWarning(s"[VisitConsumer] Unrecognized message: ${record.value}")
          }
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"[VisitConsumer] Error: ${e.getMessage}"))

  val consumerLayer: ZLayer[KafkaContainer, Throwable, Consumer] =
    ZLayer.scoped {
      for {
        kafka <- ZIO.service[KafkaContainer]
        bootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")
        consumer <- Consumer.make(
          ConsumerSettings(List(bootstrap))
            .withGroupId("visit-consumer")
            .withOffsetRetrieval(Consumer.OffsetRetrieval.Auto(Consumer.AutoOffsetStrategy.Earliest))
        )
      } yield consumer
    }
}
