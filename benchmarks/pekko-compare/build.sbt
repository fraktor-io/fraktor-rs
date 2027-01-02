// SPDX-License-Identifier: Apache-2.0

import java.nio.file.Files

import fraktor.bench.build.DependencyAudit

// Apache Pekko v2.0.0 runs its own tests on this LTS release (`scala3NextVersion`).
scalaVersion := "3.9.0"
name := "pekko-compare"
organization := "io.fraktor"
publish / skip := true

scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Werror", "-Wunused:all")

libraryDependencies ++= Seq(
  "org.apache.pekko" %% "pekko-actor" % "2.0.0",
  "org.apache.pekko" %% "pekko-actor-typed" % "2.0.0",
  "org.apache.pekko" %% "pekko-stream" % "2.0.0",
  "org.scalatest" %% "scalatest-funsuite" % "3.2.20" % Test,
)

// The harness calls `getrusage` through the foreign function API, and the JDK is part of every figure.
initialize := {
  initialize.value
  val java = sys.props("java.specification.version")
  require(java == "25", s"run sbt on JDK 25 (`sbt --java-home <path>`), not on JDK $java")
}

val dependencyAuditCheck = taskKey[Unit]("Checks every resolved artifact against dependencies.lock and the license allowlist")
val dependencyAuditUpdate = taskKey[Unit]("Writes dependencies.lock from the resolved artifacts")
val writeRuntimeClasspath = taskKey[Unit]("Writes the class path of the benchmark to target/runtime.classpath")

val resolvedArtifacts = Def.task {
  for {
    configuration <- update.value.configurations
    module <- configuration.modules
    (_, file) <- module.artifacts
  } yield {
    val id = module.module
    DependencyAudit.Resolved(s"${id.organization}:${id.name}", id.revision, module.licenses, file.toPath)
  }
}

dependencyAuditCheck := Def.uncached {
  val rows = DependencyAudit.check(resolvedArtifacts.value, Files.readString(file("dependencies.lock").toPath))
  streams.value.log.info(s"$rows artifacts match dependencies.lock and the license allowlist")
}

dependencyAuditUpdate := Def.uncached {
  Files.writeString(file("dependencies.lock").toPath, DependencyAudit.lock(resolvedArtifacts.value))
  ()
}

writeRuntimeClasspath := Def.uncached {
  val converter = fileConverter.value
  val entries = (Runtime / fullClasspathAsJars).value.map(entry => converter.toPath(entry.data).toAbsolutePath)
  Files.writeString(file("target/runtime.classpath").toPath, entries.mkString(java.io.File.pathSeparator))
  ()
}

// Nothing is compiled, tested or measured with an artifact that the audit has not seen.
Compile / compile := (Compile / compile).dependsOn(dependencyAuditCheck).value

// The tests cover the audit itself.
Test / unmanagedSources += baseDirectory.value / "project" / "DependencyAudit.scala"
Test / fork := true
Test / javaOptions ++= Seq("--enable-native-access=ALL-UNNAMED", "-Xmx512m", "-XX:+UseG1GC")
