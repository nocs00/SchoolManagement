package repo

import cats.implicits._
import doobie._
import doobie.implicits._
import model._
import zio._
import zio.interop.catz._

private[repo] case class UserRow(id: Int, name: String, lastName: String, email: String)

class UserRepoLive(xa: Transactor[Task]) extends UserRepo {

  private def toUser(r: UserRow): User = User(r.id, r.name, r.lastName, r.email, s"${r.name} ${r.lastName}")

  def findAll(filter: Option[UserFilter], pagination: Pagination): Task[PaginatedUsers] = {
    val nameFilter = filter.flatMap(_.nameContains).map(s => s"%${s.toLowerCase}%")
    val emailFilter = filter.flatMap(_.emailContains).map(s => s"%${s.toLowerCase}%")

    val where = Fragment.const("WHERE 1=1") ++
      nameFilter.fold(Fragment.empty)(n => fr"AND LOWER(name || ' ' || last_name) LIKE $n") ++
      emailFilter.fold(Fragment.empty)(e => fr"AND LOWER(email) LIKE $e")

    val countQuery = (fr"SELECT COUNT(*) FROM users" ++ where).query[Int].unique
    val dataQuery = (fr"SELECT id, name, last_name, email FROM users" ++ where ++
      fr"LIMIT ${pagination.limit} OFFSET ${pagination.offset}").query[UserRow].to[List]

    for {
      total <- countQuery.transact(xa)
      rows <- dataQuery.transact(xa)
    } yield PaginatedUsers(rows.map(toUser), total, pagination.offset + pagination.limit < total)
  }

  def findById(id: Int): Task[Option[User]] =
    sql"SELECT id, name, last_name, email FROM users WHERE id = $id"
      .query[UserRow].option.transact(xa).map(_.map(toUser))

  def create(name: String, lastName: String, email: String): Task[User] =
    sql"INSERT INTO users (name, last_name, email) VALUES ($name, $lastName, $email)"
      .update.withUniqueGeneratedKeys[Int]("id").transact(xa)
      .map(id => User(id, name, lastName, email, s"$name $lastName"))

  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String]): Task[Option[User]] =
    (for {
      _ <- name.traverse_(n => sql"UPDATE users SET name = $n WHERE id = $id".update.run)
      _ <- lastName.traverse_(l => sql"UPDATE users SET last_name = $l WHERE id = $id".update.run)
      _ <- email.traverse_(e => sql"UPDATE users SET email = $e WHERE id = $id".update.run)
      user <- sql"SELECT id, name, last_name, email FROM users WHERE id = $id".query[UserRow].option
    } yield user.map(toUser)).transact(xa)

  def delete(id: Int): Task[Boolean] =
    sql"DELETE FROM users WHERE id = $id".update.run.transact(xa).map(_ > 0)
}

object UserRepoLive {
  val layer: ZLayer[Transactor[Task], Nothing, UserRepo] =
    ZLayer.fromFunction(new UserRepoLive(_))
}
