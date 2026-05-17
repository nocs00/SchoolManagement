package repo

import model._
import zio._

import java.time.LocalDate

trait PupilRepo {
  def findAll(filter: Option[PupilFilter], pagination: Pagination): Task[PaginatedPupils]
  def findById(id: Int): Task[Option[Pupil]]
  def create(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int]): Task[Pupil]
  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String], schoolId: Option[Int], dateQuit: Option[LocalDate], mentorId: Option[Int]): Task[Option[Pupil]]
  def delete(id: Int): Task[Boolean]
}

object PupilRepo {
  def findAll(filter: Option[PupilFilter], pagination: Pagination): RIO[PupilRepo, PaginatedPupils] =
    ZIO.serviceWithZIO[PupilRepo](_.findAll(filter, pagination))

  def findById(id: Int): RIO[PupilRepo, Option[Pupil]] =
    ZIO.serviceWithZIO[PupilRepo](_.findById(id))

  def create(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int]): RIO[PupilRepo, Pupil] =
    ZIO.serviceWithZIO[PupilRepo](_.create(name, lastName, email, schoolId, dateJoined, mentorId))

  def update(id: Int, name: Option[String], lastName: Option[String], email: Option[String], schoolId: Option[Int], dateQuit: Option[LocalDate], mentorId: Option[Int]): RIO[PupilRepo, Option[Pupil]] =
    ZIO.serviceWithZIO[PupilRepo](_.update(id, name, lastName, email, schoolId, dateQuit, mentorId))

  def delete(id: Int): RIO[PupilRepo, Boolean] =
    ZIO.serviceWithZIO[PupilRepo](_.delete(id))
}
