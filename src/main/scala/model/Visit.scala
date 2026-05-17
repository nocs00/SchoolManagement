package model

import java.time.{LocalDate, LocalDateTime}

case class Visit(
  id: Int,
  pupilId: Int,
  date: LocalDate,
  enteredAt: Option[LocalDateTime],
  leftAt: Option[LocalDateTime],
  eventTs: LocalDateTime
)
