package repo

import doobie._
import doobie.implicits._
import model._
import zio._
import zio.interop.catz._

class SchoolRepoLive(xa: Transactor[Task]) extends SchoolRepo {

  def findById(id: Int): Task[Option[School]] =
    sql"SELECT id, name, email, code FROM schools WHERE id = $id"
      .query[School].option.transact(xa)

  def findAll: Task[List[School]] =
    sql"SELECT id, name, email, code FROM schools"
      .query[School].to[List].transact(xa)

  def create(name: String, email: String, code: String): Task[School] =
    sql"INSERT INTO schools (name, email, code) VALUES ($name, $email, $code)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => School(id, name, email, code))
}

object SchoolRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, SchoolRepo] =
    ZLayer.fromFunction(new SchoolRepoLive(_))
}
