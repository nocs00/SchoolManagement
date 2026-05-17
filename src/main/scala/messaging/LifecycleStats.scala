package messaging

import zio._
import java.util.concurrent.atomic.AtomicLong

class LifecycleStats {
  val schoolsCreated = new AtomicLong(0)
  val schoolsClosed = new AtomicLong(0)
  val mentorsCreated = new AtomicLong(0)
  val mentorsQuit = new AtomicLong(0)
  val pupilsCreated = new AtomicLong(0)
  val pupilsQuit = new AtomicLong(0)

  def snapshot: LifecycleStats.Snapshot = LifecycleStats.Snapshot(
    schoolsCreated.get(), schoolsClosed.get(),
    mentorsCreated.get(), mentorsQuit.get(),
    pupilsCreated.get(), pupilsQuit.get()
  )
}

object LifecycleStats {
  case class Snapshot(
    schoolsCreated: Long, schoolsClosed: Long,
    mentorsCreated: Long, mentorsQuit: Long,
    pupilsCreated: Long, pupilsQuit: Long
  )

  val layer: ZLayer[Any, Nothing, LifecycleStats] =
    ZLayer.succeed(new LifecycleStats)
}
