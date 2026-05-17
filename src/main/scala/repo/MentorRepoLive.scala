package repo

import doobie._
import doobie.implicits._
import model._
import zio._
import zio.interop.catz._

private[repo] case class MentorRow(id: Int, name: String, lastName: String, email: String, licenceNr: String, schoolId: Int)

class MentorRepoLive(xa: Transactor[Task]) extends MentorRepo {

  private def toMentor(r: MentorRow): Mentor =
    Mentor(r.id, r.name, r.lastName, s"${r.name} ${r.lastName}", r.email, r.licenceNr, r.schoolId)

  def findById(id: Int): Task[Option[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors WHERE id = $id"
      .query[MentorRow].option.transact(xa).map(_.map(toMentor))

  def findAll: Task[List[Mentor]] =
    sql"SELECT id, name, last_name, email, licence_nr, school_id FROM mentors"
      .query[MentorRow].to[List].transact(xa).map(_.map(toMentor))

  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int): Task[Mentor] =
    sql"INSERT INTO mentors (name, last_name, email, licence_nr, school_id) VALUES ($name, $lastName, $email, $licenceNr, $schoolId)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => Mentor(id, name, lastName, s"$name $lastName", email, licenceNr, schoolId))
}

object MentorRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, MentorRepo] =
    ZLayer.fromFunction(new MentorRepoLive(_))
}
