package repo

import api.GraphqlApi.{VisitStatsGlobal, VisitStatsPerPupil}
import cats.implicits._
import doobie._
import doobie.implicits._
import doobie.implicits.javatimedrivernative._
import zio._
import zio.interop.catz._

trait StatsRepo {
  def getGlobalStats: Task[List[VisitStatsGlobal]]
  def getPerPupilStats(pupilId: Int): Task[List[VisitStatsPerPupil]]
  def getAllPerPupilStats: Task[List[VisitStatsPerPupil]]
}

class StatsRepoLive(xa: Transactor[Task]) extends StatsRepo {

  def getGlobalStats: Task[List[VisitStatsGlobal]] =
    sql"SELECT minute_bucket, visit_count FROM visit_stats_global ORDER BY minute_bucket DESC LIMIT 20"
      .query[VisitStatsGlobal].to[List].transact(xa)

  def getPerPupilStats(pupilId: Int): Task[List[VisitStatsPerPupil]] =
    sql"SELECT pupil_id, minute_bucket, visit_count FROM visit_stats_per_pupil WHERE pupil_id = $pupilId ORDER BY minute_bucket DESC LIMIT 20"
      .query[VisitStatsPerPupil].to[List].transact(xa)

  def getAllPerPupilStats: Task[List[VisitStatsPerPupil]] =
    sql"SELECT pupil_id, minute_bucket, visit_count FROM visit_stats_per_pupil ORDER BY minute_bucket DESC LIMIT 50"
      .query[VisitStatsPerPupil].to[List].transact(xa)
}

object StatsRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, StatsRepo] =
    ZLayer.fromFunction(new StatsRepoLive(_))
}
