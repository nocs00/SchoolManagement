package repo

import cats.implicits._
import doobie._
import doobie.implicits._
import doobie.implicits.javatimedrivernative._
import model._
import zio._
import zio.interop.catz._

import java.time.{LocalDate, LocalDateTime}

private[repo] case class MentorRow(id: Int, name: String, lastName: String, email: String, licenceNr: String, schoolId: Int)

class MentorRepoLive(xa: Transactor[Task]) extends MentorRepo {

  private def toMentor(r: MentorRow): Mentor =
    Mentor(r.id, r.name, r.lastName, s"${r.name} ${r.lastName}", r.email, r.licenceNr, r.schoolId)

  def findById(id: Int): Task[Option[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors WHERE id = $id"
      .query[MentorRow].option.transact(xa).map(_.map(toMentor))

  def findByIds(ids: List[Int]): Task[List[Mentor]] = {
    import doobie.Fragments
    val q = fr"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors WHERE" ++ Fragments.in(fr"id", ids.toNel.get)
    q.query[MentorRow].to[List].transact(xa).map(_.map(toMentor))
  }

  def findAll: Task[List[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors"
      .query[MentorRow].to[List].transact(xa).map(_.map(toMentor))

  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int, createdAt: LocalDateTime): Task[Mentor] =
    sql"INSERT INTO mentors (name, last_name, email, licence_nr, school_id, created_at) VALUES ($name, $lastName, $email, $licenceNr, $schoolId, $createdAt)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => Mentor(id, name, lastName, s"$name $lastName", email, licenceNr, schoolId))

  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors WHERE created_at >= $after ORDER BY created_at DESC LIMIT $limit"
      .query[MentorRow].to[List].transact(xa).map(_.map(toMentor))

  def findQuitAfter(after: LocalDateTime, limit: Int): Task[List[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors WHERE date_quit >= $after ORDER BY date_quit DESC LIMIT $limit"
      .query[MentorRow].to[List].transact(xa).map(_.map(toMentor))

  def countCreatedAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM mentors WHERE created_at >= $after"
      .query[Long].unique.transact(xa)

  def countQuitAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM mentors WHERE date_quit >= $after"
      .query[Long].unique.transact(xa)

  def quit(id: Int): Task[Unit] =
    sql"UPDATE mentors SET date_quit = ${LocalDateTime.now()} WHERE id = $id".update.run.transact(xa).unit
}

object MentorRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, MentorRepo] =
    ZLayer.fromFunction(new MentorRepoLive(_))
}
