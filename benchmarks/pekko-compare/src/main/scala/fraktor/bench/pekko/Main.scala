// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

/** Which API of the actors a trial measures, and how to start its backend. */
enum Suite(val id: String, val start: FiniteDuration => Backend):
  case Classic extends Suite("classic", ClassicBackend(_))
  case Typed extends Suite("typed", TypedBackend(_))

/** Runs one trial in this process and prints it as the last line of standard output. */
object Main:
  private val Timeout = 30.seconds

  /** Ends a trial that hangs in spite of the timeout of every reply. It is longer than two of these timeouts in a
    * row, so that a missing reply is reported as such.
    */
  private val StallLimit = 90.seconds

  /** What to run: the trial, how much of it, and with which API, or `None` when `args` ask for nothing valid. */
  def parse(args: Seq[String], plan: Plan = Plan.Full, suite: Suite = Suite.Classic): Option[(String, Plan, Suite)] =
    args match
      case "--smoke" +: rest       => parse(rest, Plan.Smoke, suite)
      case "--suite" +: id +: rest => Suite.values.find(_.id == id).flatMap(parse(rest, plan, _))
      case Seq(name) if !name.startsWith("--") => Some((name, plan, suite))
      case _                                   => None

  def main(args: Array[String]): Unit =
    parse(args.toSeq) match
      case Some((name, plan, suite)) =>
        val watchdog = Watchdog(StallLimit)
        watchdog.start: () =>
          System.err.println(s"the trial made no progress for $StallLimit")
          Runtime.getRuntime.halt(1)
        try println(Trial.run(name, plan, Timeout, () => watchdog.progress(), () => suite.start(Timeout)).json)
        catch
          case failure: Exception =>
            System.err.println(failure)
            sys.exit(1)
      case None =>
        System.err.println(
          s"usage: [--smoke] [--suite ${Suite.values.map(_.id).mkString("|")}] " +
            s"<${Scenario.values.map(_.id).mkString("|")}|resources>")
        sys.exit(2)
