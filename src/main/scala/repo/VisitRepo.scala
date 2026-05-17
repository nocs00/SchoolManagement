package repo

import model._
import zio._

import java.time.LocalDateTime

trait VisitRepo {
  def findByPupilId(pupilId: Int, limit: Int, offset: Int): Task[List[Visit]]
  def enter(pupilId: Int, eventTs: LocalDateTime): Task[Visit]
  def leave(pupilId: Int, eventTs: LocalDateTime): Task[Visit]
}

object VisitRepo {
  def findByPupilId(pupilId: Int, limit: Int, offset: Int): RIO[VisitRepo, List[Visit]] =
    ZIO.serviceWithZIO[VisitRepo](_.findByPupilId(pupilId, limit, offset))

  def enter(pupilId: Int, eventTs: LocalDateTime): RIO[VisitRepo, Visit] =
    ZIO.serviceWithZIO[VisitRepo](_.enter(pupilId, eventTs))

  def leave(pupilId: Int, eventTs: LocalDateTime): RIO[VisitRepo, Visit] =
    ZIO.serviceWithZIO[VisitRepo](_.leave(pupilId, eventTs))
}
