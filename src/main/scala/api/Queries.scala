package api

import model._
import repo.UserRepo
import zio._

case class UsersArgs(filter: Option[UserFilter] = None, pagination: Option[Pagination] = None)
case class UserArgs(id: Int)

case class Queries(
  users: UsersArgs => Task[PaginatedUsers],
  user: UserArgs => Task[Option[User]]
)

object Queries {
  def make(repo: UserRepo): Queries = Queries(
    users = args => repo.findAll(args.filter, args.pagination.getOrElse(Pagination())),
    user = args => repo.findById(args.id)
  )
}
