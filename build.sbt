ThisBuild / organization := "edu.najah.bigdata"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "smart-iot-monitoring",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.6" % Provided,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.6" % Provided,
      "org.mongodb.spark" % "mongo-spark-connector_2.12" % "10.7.0" % Provided,
      "org.apache.kafka" % "kafka-clients" % "3.7.2",
      "org.mongodb" % "mongodb-driver-sync" % "5.2.1",
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.2",
      "org.slf4j" % "slf4j-simple" % "2.0.16"
    ),
    assembly / mainClass := Some("edu.najah.iot.SensorSimulator"),
    assembly / assemblyJarName := s"${name.value}-assembly-${version.value}.jar",
    assembly / test := {},
    assembly / assemblyMergeStrategy := {
      case "reference.conf" => MergeStrategy.concat
      case "META-INF/services/org.apache.spark.sql.sources.DataSourceRegister" => MergeStrategy.concat
      case "META-INF/services/org.apache.spark.sql.sources.StreamSinkProvider" => MergeStrategy.concat
      case "META-INF/services/org.apache.spark.sql.sources.StreamSourceProvider" => MergeStrategy.concat
      case PathList("META-INF", _ @ _*) => MergeStrategy.discard
      case _ => MergeStrategy.first
    }
  )
