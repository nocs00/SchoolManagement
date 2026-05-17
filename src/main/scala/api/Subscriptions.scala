package api

import model._
import zio._
import zio.stream._

case class UserEvent(action: String, user: User)

case class Subscriptions(
  userEvents: ZStream[Any, Nothing, UserEvent]
)

object Subscriptions {
  def make(hub: Hub[UserEvent]): Subscriptions = Subscriptions(
    userEvents = ZStream.fromHub(hub)
  )
}
