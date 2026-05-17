package api

import model._
import repo.UserRepo
import zio._

case class CreateUserArgs(name: String, lastName: String, email: String)
case class UpdateUserArgs(id: Int, name: Option[String] = None, lastName: Option[String] = None, email: Option[String] = None)
case class DeleteUserArgs(id: Int)

case class Mutations(
  createUser: CreateUserArgs => Task[User],
  updateUser: UpdateUserArgs => Task[Option[User]],
  deleteUser: DeleteUserArgs => Task[Boolean]
)

object Mutations {
  def make(repo: UserRepo, hub: Hub[UserEvent]): Mutations = Mutations(
    createUser = args => for {
      user <- repo.create(args.name, args.lastName, args.email)
      _ <- hub.publish(UserEvent("CREATED", user))
    } yield user,
    updateUser = args => for {
      user <- repo.update(args.id, args.name, args.lastName, args.email)
      _ <- ZIO.foreachDiscard(user)(u => hub.publish(UserEvent("UPDATED", u)))
    } yield user,
    deleteUser = args => for {
      existing <- repo.findById(args.id)
      deleted <- repo.delete(args.id)
      _ <- ZIO.foreachDiscard(existing.filter(_ => deleted))(u => hub.publish(UserEvent("DELETED", u)))
    } yield deleted
  )
}
