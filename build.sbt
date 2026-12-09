name := "halallens-spark-cleaning"
version := "0.1.0"
scalaVersion := "2.13.18"

val sparkVersion = "3.4.4"

libraryDependencies ++= Seq(
  "org.apache.spark"  %% "spark-sql"              % sparkVersion,
  "org.apache.spark"  %% "spark-sql-kafka-0-10"   % sparkVersion,
  "com.typesafe"       % "config"                 % "1.4.3",
  "org.scalatest"     %% "scalatest"              % "3.2.19" % Test
)

fork := true
javaOptions ++= Seq(
  "-Dfile.encoding=UTF-8",
  "-Dsun.stdout.encoding=UTF-8",
  "-Dsun.stderr.encoding=UTF-8",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)