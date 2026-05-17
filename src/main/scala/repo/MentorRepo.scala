package repo

import model._
import zio._

import java.time.{LocalDate, LocalDateTime}

trait MentorRepo {
  def findById(id: Int): Task[Option[Mentor]]
  def findByIds(ids: List[Int]): Task[List[Mentor]]
  def findAll: Task[List[Mentor]]
  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int, createdAt: LocalDateTime): Task[Mentor]
  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[Mentor]]
  def findQuitAfter(after: LocalDateTime, limit: Int): Task[List[Mentor]]
  def countCreatedAfter(after: LocalDateTime): Task[Long]
  def countQuitAfter(after: LocalDateTime): Task[Long]
  def quit(id: Int): Task[Unit]
}

object MentorRepo {
  def findById(id: Int): RIO[MentorRepo, Option[Mentor]] =
    ZIO.serviceWithZIO[MentorRepo](_.findById(id))

  def findAll: RIO[MentorRepo, List[Mentor]] =
    ZIO.serviceWithZIO[MentorRepo](_.findAll)

  def create(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int, createdAt: LocalDateTime): RIO[MentorRepo, Mentor] =
    ZIO.serviceWithZIO[MentorRepo](_.create(name, lastName, email, licenceNr, schoolId, createdAt))
}
