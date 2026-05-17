package repo

import model._
import zio._

trait SchoolRepo {
  def findById(id: Int): Task[Option[School]]
  def findAll: Task[List[School]]
  def create(name: String, email: String, code: String): Task[School]
}

object SchoolRepo {
  def findById(id: Int): RIO[SchoolRepo, Option[School]] =
    ZIO.serviceWithZIO[SchoolRepo](_.findById(id))

  def findAll: RIO[SchoolRepo, List[School]] =
    ZIO.serviceWithZIO[SchoolRepo](_.findAll)

  def create(name: String, email: String, code: String): RIO[SchoolRepo, School] =
    ZIO.serviceWithZIO[SchoolRepo](_.create(name, email, code))
}
