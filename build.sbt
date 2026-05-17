ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "Something",
    fork := true,
    javaOptions ++= Seq(
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
      "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
      "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
    ),
    libraryDependencies ++= Seq(
      "com.github.ghostdogpr" %% "caliban-quick" % "2.9.0",
      "org.tpolecat" %% "doobie-core" % "1.0.0-RC6",
      "org.tpolecat" %% "doobie-hikari" % "1.0.0-RC6",
      "com.h2database" % "h2" % "2.2.224",
      "dev.zio" %% "zio-interop-cats" % "23.1.0.3",
      "dev.zio" %% "zio-kafka" % "2.9.0",
      "org.testcontainers" % "kafka" % "1.20.4",
      "org.testcontainers" % "clickhouse" % "1.20.4",
      "com.clickhouse" % "clickhouse-jdbc" % "0.6.5" classifier "http" exclude("org.apache.httpcomponents.client5", "httpclient5") exclude("org.apache.httpcomponents.core5", "httpcore5"),
      "org.apache.spark" %% "spark-sql" % "3.5.4" exclude("org.slf4j", "slf4j-log4j12"),
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.4",
      "com.typesafe" % "config" % "1.4.3",
      "com.github.jwt-scala" %% "jwt-circe" % "10.0.1",
      // Test
      "dev.zio" %% "zio-test" % "2.1.12" % Test,
      "dev.zio" %% "zio-test-sbt" % "2.1.12" % Test
    ),
    testFrameworks += new TestFramework("zio.test.sbt.ZTestFramework"),
    libraryDependencySchemes += "com.github.luben" % "zstd-jni" % VersionScheme.Always
  )
