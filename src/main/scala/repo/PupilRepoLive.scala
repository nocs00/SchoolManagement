package repo

import cats.implicits._
import doobie._
import doobie.implicits._
import doobie.implicits.javatimedrivernative._
import model._
import zio._
import zio.interop.catz._

import java.time.{LocalDate, LocalDateTime}

private[repo] case class PupilRow(id: Int, name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, dateQuit: Option[LocalDateTime], mentorId: Option[Int])

class PupilRepoLive(xa: Transactor[Task]) extends PupilRepo {

  private def toPupil(r: PupilRow): Pupil =
    Pupil(r.id, r.name, r.lastName, s"${r.name} ${r.lastName}", r.email, r.schoolId, r.dateJoined, r.dateQuit, r.mentorId)

  def findAll(filter: Option[PupilFilter], pagination: Pagination): Task[PaginatedPupils] = {
    val nameFilter = filter.flatMap(_.nameContains).map(s => s"%${s.toLowerCase}%")
    val emailFilter = filter.flatMap(_.emailContains).map(s => s"%${s.toLowerCase}%")
    val schoolFilter = filter.flatMap(_.schoolId)
    val mentorFilter = filter.flatMap(_.mentorId)

    val where = Fragment.const("WHERE 1=1") ++
      nameFilter.fold(Fragment.empty)(n => fr"AND LOWER(name || ' ' || last_name) LIKE $n") ++
      emailFilter.fold(Fragment.empty)(e => fr"AND LOWER(email) LIKE $e") ++
      schoolFilter.fold(Fragment.empty)(s => fr"AND school_id = $s") ++
      mentorFilter.fold(Fragment.empty)(m => fr"AND mentor_id = $m")

    val countQuery = (fr"SELECT COUNT(*) FROM pupils" ++ where).query[Int].unique
    val dataQuery = (fr"SELECT id, name, last_name, email, school_id, date_joined, date_quit, mentor_id FROM pupils" ++ where ++
      fr"LIMIT ${pagination.limit} OFFSET ${pagination.offset}").query[PupilRow].to[List]

    for {
      total <- countQuery.transact(xa)
      rows <- dataQuery.transact(xa)
    } yield PaginatedPupils(rows.map(toPupil), total, pagination.offset + pagination.limit < total)
  }

  def findById(id: Int): Task[Option[Pupil]] =
    sql"SELECT id, name, last_name, email, school_id, date_joined, date_quit, mentor_id FROM pupils WHERE id = $id"
      .query[PupilRow].option.transact(xa).map(_.map(toPupil))

  def create(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int], createdAt: LocalDateTime): Task[Pupil] =
    sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id, created_at) VALUES ($name, $lastName, $email, $schoolId, $dateJoined, $mentorId, $createdAt)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => Pupil(id, name, lastName, s"$name $lastName", email, schoolId, dateJoined, None, mentorId))

  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String], schoolId: Option[Int], dateQuit: Option[LocalDateTime], mentorId: Option[Int]): Task[Option[Pupil]] =
    (for {
      _ <- name.traverse_(n => sql"UPDATE pupils SET name = $n WHERE id = $id".update.run)
      _ <- lastName.traverse_(l => sql"UPDATE pupils SET last_name = $l WHERE id = $id".update.run)
      _ <- email.traverse_(e => sql"UPDATE pupils SET email = $e WHERE id = $id".update.run)
      _ <- schoolId.traverse_(s => sql"UPDATE pupils SET school_id = $s WHERE id = $id".update.run)
      _ <- dateQuit.traverse_(d => sql"UPDATE pupils SET date_quit = $d WHERE id = $id".update.run)
      _ <- mentorId.traverse_(m => sql"UPDATE pupils SET mentor_id = $m WHERE id = $id".update.run)
      pupil <- sql"SELECT id, name, last_name, email, school_id, date_joined, date_quit, mentor_id FROM pupils WHERE id = $id".query[PupilRow].option
    } yield pupil.map(toPupil)).transact(xa)

  def delete(id: Int): Task[Boolean] =
    sql"DELETE FROM pupils WHERE id = $id".update.run.transact(xa).map(_ > 0)

  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[Pupil]] =
    sql"SELECT id, name, last_name, email, school_id, date_joined, date_quit, mentor_id FROM pupils WHERE created_at >= $after ORDER BY created_at DESC LIMIT $limit"
      .query[PupilRow].to[List].transact(xa).map(_.map(toPupil))

  def findQuitAfter(after: LocalDateTime, limit: Int): Task[List[Pupil]] =
    sql"SELECT id, name, last_name, email, school_id, date_joined, date_quit, mentor_id FROM pupils WHERE date_quit >= $after ORDER BY date_quit DESC LIMIT $limit"
      .query[PupilRow].to[List].transact(xa).map(_.map(toPupil))

  def countCreatedAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM pupils WHERE created_at >= $after"
      .query[Long].unique.transact(xa)

  def countQuitAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM pupils WHERE date_quit >= $after"
      .query[Long].unique.transact(xa)
}

object PupilRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, PupilRepo] =
    ZLayer.fromFunction(new PupilRepoLive(_))
}
