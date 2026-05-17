package repo

import model._
import zio._

import java.time.{LocalDate, LocalDateTime}

trait PupilRepo {
  def findAll(filter: Option[PupilFilter], pagination: Pagination): Task[PaginatedPupils]
  def findById(id: Int): Task[Option[Pupil]]
  def create(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int], createdAt: LocalDateTime): Task[Pupil]
  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String], schoolId: Option[Int], dateQuit: Option[LocalDateTime], mentorId: Option[Int]): Task[Option[Pupil]]
  def delete(id: Int): Task[Boolean]
  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[Pupil]]
  def findQuitAfter(after: LocalDateTime, limit: Int): Task[List[Pupil]]
  def countCreatedAfter(after: LocalDateTime): Task[Long]
  def countQuitAfter(after: LocalDateTime): Task[Long]
}

object PupilRepo {
  def findAll(filter: Option[PupilFilter], pagination: Pagination): RIO[PupilRepo, PaginatedPupils] =
    ZIO.serviceWithZIO[PupilRepo](_.findAll(filter, pagination))

  def findById(id: Int): RIO[PupilRepo, Option[Pupil]] =
    ZIO.serviceWithZIO[PupilRepo](_.findById(id))

  def create(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int], createdAt: LocalDateTime): RIO[PupilRepo, Pupil] =
    ZIO.serviceWithZIO[PupilRepo](_.create(name, lastName, email, schoolId, dateJoined, mentorId, createdAt))

  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String], schoolId: Option[Int], dateQuit: Option[LocalDateTime], mentorId: Option[Int]): RIO[PupilRepo, Option[Pupil]] =
    ZIO.serviceWithZIO[PupilRepo](_.update(id, name, lastName, email, schoolId, dateQuit, mentorId))

  def delete(id: Int): RIO[PupilRepo, Boolean] =
    ZIO.serviceWithZIO[PupilRepo](_.delete(id))
}
