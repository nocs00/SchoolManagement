package repo

import cats.implicits._
import doobie._
import doobie.implicits._
import doobie.implicits.javatimedrivernative._
import model._
import zio._
import zio.interop.catz._

import java.time.{LocalDate, LocalDateTime}

private[repo] case class VisitRow(id: Int, pupilId: Int, date: LocalDate, enteredAt: Option[LocalDateTime], leftAt: Option[LocalDateTime])

class VisitRepoLive(xa: Transactor[Task]) extends VisitRepo {

  private def toVisit(r: VisitRow): Visit = Visit(r.id, r.pupilId, r.date, r.enteredAt, r.leftAt)

  def findByPupilId(pupilId: Int, limit: Int, offset: Int): Task[List[Visit]] =
    sql"SELECT id, pupil_id, date, entered_at, left_at FROM visits WHERE pupil_id = $pupilId ORDER BY date DESC, entered_at DESC LIMIT $limit OFFSET $offset"
      .query[VisitRow].to[List].transact(xa).map(_.map(toVisit))

  def enter(pupilId: Int): Task[Visit] = {
    val now = LocalDateTime.now()
    val today = now.toLocalDate
    sql"INSERT INTO visits (pupil_id, date, entered_at) VALUES ($pupilId, $today, $now)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => Visit(id, pupilId, today, Some(now), None))
  }

  def leave(pupilId: Int): Task[Visit] = {
    val now = LocalDateTime.now()
    val today = now.toLocalDate
    (for {
      // Find today's open visit (entered but not left)
      existing <- sql"SELECT id, pupil_id, date, entered_at, left_at FROM visits WHERE pupil_id = $pupilId AND left_at IS NULL AND date = $today ORDER BY entered_at DESC LIMIT 1"
        .query[VisitRow].option
      visit <- existing match {
        case Some(v) =>
          sql"UPDATE visits SET left_at = $now WHERE id = ${v.id}".update.run >>
            sql"SELECT id, pupil_id, date, entered_at, left_at FROM visits WHERE id = ${v.id}".query[VisitRow].unique
        case None =>
          // No open visit today — create a leave-only record
          sql"INSERT INTO visits (pupil_id, date, left_at) VALUES ($pupilId, $today, $now)"
            .update.withUniqueGeneratedKeys[Int]("id")
            .flatMap(id => sql"SELECT id, pupil_id, date, entered_at, left_at FROM visits WHERE id = $id".query[VisitRow].unique)
      }
    } yield toVisit(visit)).transact(xa)
  }
}

object VisitRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, VisitRepo] =
    ZLayer.fromFunction(new VisitRepoLive(_))
}
