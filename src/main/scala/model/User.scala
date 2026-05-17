package model

case class User(id: Int, name: String, lastName: String, email: String, fullName: String)

case class UserFilter(nameContains: Option[String] = None, emailContains: Option[String] = None)
case class Pagination(offset: Int = 0, limit: Int = 10)
case class PaginatedUsers(data: List[User], total: Int, hasMore: Boolean)
