// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.build

import java.nio.file.{ Files, Path }
import java.security.MessageDigest
import java.util.HexFormat

/** Pins the name, version, content and license of every artifact the build resolves. */
object DependencyAudit {

  /** An artifact as the resolver reports it. `licenses` holds the name and URL of each license in its POM. */
  final case class Resolved(module: String, version: String, licenses: Seq[(String, Option[String])], file: Path)

  private val Allowed = Set("Apache-2.0", "MIT", "BSD-2-Clause", "BSD-3-Clause", "Unicode-3.0", "MPL-2.0")

  /** Licenses that one module alone may carry. */
  private val Exceptions = Set("org.reactivestreams:reactive-streams" -> "MIT-0")

  /** The SPDX identifier of each exact pair of name and URL (without its scheme) that a POM may state. */
  private val Spdx = Map(
    ("Apache-2.0", "www.apache.org/licenses/LICENSE-2.0") -> "Apache-2.0",
    ("Apache-2.0", "www.apache.org/licenses/LICENSE-2.0.html") -> "Apache-2.0",
    ("Apache-2.0", "spdx.org/licenses/Apache-2.0.html") -> "Apache-2.0",
    ("Apache-2.0", "github.com/sbt/sbt/blob/develop/LICENSE") -> "Apache-2.0",
    ("Apache License, Version 2.0", "www.apache.org/licenses/LICENSE-2.0.txt") -> "Apache-2.0",
    ("The Apache Software License, Version 2.0", "www.apache.org/licenses/LICENSE-2.0.txt") -> "Apache-2.0",
    ("the Apache License, ASL Version 2.0", "www.apache.org/licenses/LICENSE-2.0") -> "Apache-2.0",
    ("BSD 2-Clause License", "opensource.org/licenses/BSD-2-Clause") -> "BSD-2-Clause",
    ("BSD 3-clause", "opensource.org/licenses/BSD-3-Clause") -> "BSD-3-Clause",
    ("The BSD License", "opensource.org/licenses/BSD-3-Clause") -> "BSD-3-Clause",
    ("The MIT License", "jsoup.org/license") -> "MIT",
    ("MIT", "opensource.org/license/mit") -> "MIT",
    ("MIT License", "www.opensource.org/licenses/mit-license.php") -> "MIT",
    ("MIT-0", "spdx.org/licenses/MIT-0.html") -> "MIT-0"
  )

  /** The license to use `module` under, or why there is none. With several licenses the user may choose. */
  def license(module: String, stated: Seq[(String, Option[String])]): Either[String, String] = {
    val known = stated.flatMap { case (name, url) => Spdx.get((name, url.fold("")(_.replaceFirst("^https?://", "")))) }
    known
      .find(spdx => Allowed(spdx) || Exceptions(module -> spdx))
      .toRight(s"$module: no approved license in ${stated.mkString("[", ", ", "]")}")
  }

  def lock(artifacts: Seq[Resolved]): String = {
    val (refused, rows) = artifacts
      .map(artifact => license(artifact.module, artifact.licenses).map(row(artifact, _)))
      .partitionMap(identity)
    if (refused.nonEmpty) fail("license check", refused)
    Header + rows.distinct.sorted.mkString("", "\n", "\n")
  }

  /** Compares the artifacts with the lock file and returns their number. */
  def check(artifacts: Seq[Resolved], locked: String): Int = {
    def rows(text: String) = text.linesIterator.filterNot(_.startsWith("#")).toSet
    val (resolved, expected) = (rows(lock(artifacts)), rows(locked))
    val differences = (resolved -- expected).map("resolved, but not locked: " + _) ++
      (expected -- resolved).map("locked, but not resolved: " + _)
    if (differences.nonEmpty) fail("dependencies.lock", differences.toSeq)
    resolved.size
  }

  private val Header =
    "# Module, version, file, SHA-256 and SPDX license of every resolved artifact.\n" +
      "# Written by `sbt dependencyAuditUpdate`; review each changed row.\n"

  private def row(artifact: Resolved, spdx: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(artifact.file))
    val sha256 = HexFormat.of().formatHex(digest)
    s"${artifact.module} ${artifact.version} ${artifact.file.getFileName} $sha256 $spdx"
  }

  private def fail(check: String, reasons: Seq[String]): Nothing =
    throw new IllegalStateException(reasons.distinct.sorted.mkString(s"$check failed:\n  ", "\n  ", ""))
}
