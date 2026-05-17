package repo

import cats.implicits._
import doobie._
import doobie.implicits._
import doobie.implicits.javatimedrivernative._
import model._
import zio._
import zio.interop.catz._

import java.time.{LocalDate, LocalDateTime}

class SchoolRepoLive(xa: Transactor[Task]) extends SchoolRepo {

  def findById(id: Int): Task[Option[School]] =
    sql"SELECT id, name, email, code FROM schools WHERE id = $id"
      .query[School].option.transact(xa)

  def findByIds(ids: List[Int]): Task[List[School]] = {
    import doobie.Fragments
    val q = fr"SELECT id, name, email, code FROM schools WHERE" ++ Fragments.in(fr"id", ids.toNel.get)
    q.query[School].to[List].transact(xa)
  }

  def findAll: Task[List[School]] =
    sql"SELECT id, name, email, code FROM schools"
      .query[School].to[List].transact(xa)

  def create(name: String, email: String, code: String, createdAt: LocalDateTime): Task[School] =
    sql"INSERT INTO schools (name, email, code, created_at) VALUES ($name, $email, $code, $createdAt)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => School(id, name, email, code))

  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[School]] =
    sql"SELECT id, name, email, code FROM schools WHERE created_at >= $after ORDER BY created_at DESC LIMIT $limit"
      .query[School].to[List].transact(xa)

  def countCreatedAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM schools WHERE created_at >= $after"
      .query[Long].unique.transact(xa)

  def findClosedAfter(after: LocalDateTime, limit: Int): Task[List[School]] =
    sql"SELECT id, name, email, code FROM schools WHERE date_closed >= $after ORDER BY date_closed DESC LIMIT $limit"
      .query[School].to[List].transact(xa)

  def countClosedAfter(after: LocalDateTime): Task[Long] =
    sql"SELECT COUNT(*) FROM schools WHERE date_closed >= $after"
      .query[Long].unique.transact(xa)

  def close(id: Int): Task[Unit] =
    sql"UPDATE schools SET date_closed = ${LocalDateTime.now()} WHERE id = $id".update.run.transact(xa).unit
}

object SchoolRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, SchoolRepo] =
    ZLayer.fromFunction(new SchoolRepoLive(_))
}
