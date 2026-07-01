name := "sparkflow-dataops"

version := "1.0.0"

scalaVersion := "2.12.18"

organization := "com.sparkflowops"

libraryDependencies ++= Seq(
  // Spark Core
  "org.apache.spark" %% "spark-core" % "3.5.0" % "provided",
  "org.apache.spark" %% "spark-sql" % "3.5.0" % "provided",
  "org.apache.spark" %% "spark-streaming" % "3.5.0" % "provided",
  
  // Delta Lake
  "io.delta" %% "delta-spark" % "3.0.0",
  
  // Configuration
  "com.typesafe" % "config" % "1.4.3",
  
  // Logging
  "org.slf4j" % "slf4j-api" % "2.0.9",
  "ch.qos.logback" % "logback-classic" % "1.4.11",
  
  // JSON Processing (pinned to the version Spark 3.5.0 ships internally —
  // a newer json4s on the classpath evicts Spark's own copy and breaks
  // FunctionRegistry init at runtime with NoClassDefFoundError)
  "org.json4s" %% "json4s-jackson" % "3.7.0-M11",
  
  // Testing
  "org.scalatest" %% "scalatest" % "3.2.17" % Test,
  "org.scalatestplus" %% "mockito-4-11" % "3.2.17.0" % Test
)

// Assembly settings for fat JAR
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", xs @ _*) => MergeStrategy.concat
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case "reference.conf" => MergeStrategy.concat
  case x => MergeStrategy.first
}

assembly / assemblyJarName := s"${name.value}-${version.value}.jar"

// Compiler options
scalacOptions ++= Seq(
  "-encoding", "UTF-8",
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xlint"
)

// Test options
Test / parallelExecution := false
Test / fork := true

// Spark needs these JVM module-opens on Java 11+ for its reflective access
// to internals (Platform/Unsafe, NIO buffers). spark-submit sets these
// automatically; a bare forked sbt-test JVM does not, which otherwise
// surfaces as unrelated-looking NPEs/None.get deep in Delta Lake's
// LogStore resolution.
Test / javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

