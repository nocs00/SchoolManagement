package repo

import model._
import zio._

import java.time.{LocalDate, LocalDateTime}

trait SchoolRepo {
  def findById(id: Int): Task[Option[School]]
  def findByIds(ids: List[Int]): Task[List[School]]
  def findAll: Task[List[School]]
  def create(name: String, email: String, code: String, createdAt: LocalDateTime): Task[School]
  def findCreatedAfter(after: LocalDateTime, limit: Int): Task[List[School]]
  def findClosedAfter(after: LocalDateTime, limit: Int): Task[List[School]]
  def countCreatedAfter(after: LocalDateTime): Task[Long]
  def countClosedAfter(after: LocalDateTime): Task[Long]
  def close(id: Int): Task[Unit]
}

object SchoolRepo {
  def findById(id: Int): RIO[SchoolRepo, Option[School]] =
    ZIO.serviceWithZIO[SchoolRepo](_.findById(id))

  def findAll: RIO[SchoolRepo, List[School]] =
    ZIO.serviceWithZIO[SchoolRepo](_.findAll)

  def create(name: String, email: String, code: String, createdAt: LocalDateTime): RIO[SchoolRepo, School] =
    ZIO.serviceWithZIO[SchoolRepo](_.create(name, email, code, createdAt))
}
