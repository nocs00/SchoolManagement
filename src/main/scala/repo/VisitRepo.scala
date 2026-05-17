package repo

import model._
import zio._

trait VisitRepo {
  def findByPupilId(pupilId: Int, limit: Int, offset: Int): Task[List[Visit]]
  def enter(pupilId: Int): Task[Visit]
  def leave(pupilId: Int): Task[Visit]
}

object VisitRepo {
  def findByPupilId(pupilId: Int, limit: Int, offset: Int): RIO[VisitRepo, List[Visit]] =
    ZIO.serviceWithZIO[VisitRepo](_.findByPupilId(pupilId, limit, offset))

  def enter(pupilId: Int): RIO[VisitRepo, Visit] =
    ZIO.serviceWithZIO[VisitRepo](_.enter(pupilId))

  def leave(pupilId: Int): RIO[VisitRepo, Visit] =
    ZIO.serviceWithZIO[VisitRepo](_.leave(pupilId))
}
