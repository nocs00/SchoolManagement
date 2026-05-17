package messaging

import api.GraphqlApi.{VisitEvent, toVisitView}
import repo.VisitRepo
import zio._
import zio.kafka.consumer._
import zio.kafka.serde._

import java.util.regex.Pattern

object VisitConsumer {

  private def parseField(json: String, field: String): Option[String] = {
    val p = Pattern.compile("\"" + field + "\"\\s*:\\s*\"?([^\",}]+)\"?")
    val m = p.matcher(json)
    if (m.find()) Some(m.group(1)) else None
  }

  def consume(visitRepo: VisitRepo, visitHub: Hub[VisitEvent]): RIO[Consumer, Unit] =
    Consumer
      .plainStream(Subscription.topics(Topics.visits), Serde.string, Serde.string)
      .mapZIO { record =>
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
          case _ => ZIO.unit
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"[VisitConsumer] Error: ${e.getMessage}"))
}
