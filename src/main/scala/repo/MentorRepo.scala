package repo

import model._
import zio._

trait MentorRepo {
  def findById(id: Int): Task[Option[Mentor]]
  def findAll: Task[List[Mentor]]
  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int): Task[Mentor]
}

object MentorRepo {
  def findById(id: Int): RIO[MentorRepo, Option[Mentor]] =
    ZIO.serviceWithZIO[MentorRepo](_.findById(id))

  def findAll: RIO[MentorRepo, List[Mentor]] =
    ZIO.serviceWithZIO[MentorRepo](_.findAll)

  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int): RIO[MentorRepo, Mentor] =
    ZIO.serviceWithZIO[MentorRepo](_.create(name, lastName, email, licenceNr, schoolId))
}
