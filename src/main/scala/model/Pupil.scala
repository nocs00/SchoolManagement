package model

import java.time.{LocalDate, LocalDateTime}

case class School(id: Int, name: String, email: String, code: String)
case class Mentor(id: Int, name: String, lastName: String, fullName: String, email: String, licenceNr: String, schoolId: Int)

case class Pupil(
  id: Int,
  name: String,
  lastName: String,
  fullName: String,
  email: String,
  schoolId: Int,
  dateJoined: LocalDate,
  dateQuit: Option[LocalDateTime],
  mentorId: Option[Int]
)

case class PupilFilter(
  nameContains: Option[String] = None,
  emailContains: Option[String] = None,
  schoolId: Option[Int] = None,
  mentorId: Option[Int] = None
)

case class Pagination(offset: Int = 0, limit: Int = 10)
case class PaginatedPupils(data: List[Pupil], total: Int, hasMore: Boolean)
