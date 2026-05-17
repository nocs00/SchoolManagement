package repo

import model._
import zio._

trait UserRepo {
  def findAll(filter: Option[UserFilter], pagination: Pagination): Task[PaginatedUsers]
  def findById(id: Int): Task[Option[User]]
  def create(name: String, lastName: String, email: String): Task[User]
  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String]): Task[Option[User]]
  def delete(id: Int): Task[Boolean]
}

object UserRepo {
  def findAll(filter: Option[UserFilter], pagination: Pagination): RIO[UserRepo, PaginatedUsers] =
    ZIO.serviceWithZIO[UserRepo](_.findAll(filter, pagination))

  def findById(id: Int): RIO[UserRepo, Option[User]] =
    ZIO.serviceWithZIO[UserRepo](_.findById(id))

  def create(name: String, lastName: String, email: String): RIO[UserRepo, User] =
    ZIO.serviceWithZIO[UserRepo](_.create(name, lastName, email))

  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String]): RIO[UserRepo, Option[User]] =
    ZIO.serviceWithZIO[UserRepo](_.update(id, name, lastName, email))

  def delete(id: Int): RIO[UserRepo, Boolean] =
    ZIO.serviceWithZIO[UserRepo](_.delete(id))
}
