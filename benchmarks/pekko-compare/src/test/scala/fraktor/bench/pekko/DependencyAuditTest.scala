// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.nio.file.{ Files, Path }

import fraktor.bench.build.DependencyAudit
import fraktor.bench.build.DependencyAudit.Resolved
import org.scalatest.funsuite.AnyFunSuite

final class DependencyAuditTest extends AnyFunSuite:
  private val apache = Seq("Apache-2.0" -> Some("https://www.apache.org/licenses/LICENSE-2.0"))
  private val mit0 = Seq("MIT-0" -> Some("https://spdx.org/licenses/MIT-0.html"))

  private def jar(content: String): Path = Files.writeString(Files.createTempFile("audit", ".jar"), content)

  test("an approved license passes") {
    assert(DependencyAudit.license("a:b", apache) == Right("Apache-2.0"))
  }

  test("MIT-0 passes for reactive-streams only") {
    assert(DependencyAudit.license("org.reactivestreams:reactive-streams", mit0) == Right("MIT-0"))
    assert(DependencyAudit.license("a:b", mit0).isLeft)
  }

  private val refused = Seq(
    Seq("GPL-2.0-with-classpath-exception" -> Some("http://openjdk.java.net/legal/gplv2+ce.html")),
    Seq("LGPL-2.1" -> Some("https://www.gnu.org/licenses/lgpl-2.1.html")),
    Seq("AGPL-3.0" -> Some("https://www.gnu.org/licenses/agpl-3.0.html")),
    Seq("BUSL-1.1" -> Some("https://spdx.org/licenses/BUSL-1.1.html")),
    Seq("Apache-2.0" -> Some("https://example.com/other-terms")),
    Seq("Apache-2.0" -> None),
    Seq.empty,
  )
  for stated <- refused do
    test(s"the license ${stated.mkString} is refused") {
      val artifact = Resolved("a:b", "1", stated, jar("x"))
      val message = intercept[IllegalStateException](DependencyAudit.lock(Seq(artifact))).getMessage
      assert(message.startsWith("license check failed:\n  a:b: no approved license in ["))
    }

  test("the lock holds the version and the content of every artifact") {
    val artifact = Resolved("a:b", "1", apache, jar("x"))
    val lock = DependencyAudit.lock(Seq(artifact, artifact))
    assert(DependencyAudit.check(Seq(artifact), lock) == 1)

    def difference(resolved: Resolved*): String =
      intercept[IllegalStateException](DependencyAudit.check(resolved, lock)).getMessage
    assert(difference().contains("locked, but not resolved: a:b 1 "))
    assert(difference(artifact.copy(version = "2")).contains("resolved, but not locked: a:b 2 "))
    Files.writeString(artifact.file, "y")
    assert(difference(artifact).contains("resolved, but not locked: a:b 1 "))
  }
