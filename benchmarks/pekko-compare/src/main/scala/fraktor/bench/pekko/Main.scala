// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

/** What a trial measures. `Trial.run` starts it. */
enum Suite(val id: String):
  case Classic extends Suite("classic")
  case Typed extends Suite("typed")
  case Stream extends Suite("stream")

  /** The latency of single requests. */
  case Tail extends Suite("tail")

  /** The memory of idle actors. `ColdStart` has a main method of its own, so that no other class is loaded first. */
  case Cold extends Suite("cold")

  /** The scenarios, each of which has a trial of its own. */
  def scenarios: Seq[String] = this match
    case Classic | Typed => Scenario.values.toSeq.map(_.id)
    case Stream          => Workload.values.toSeq.map(_.id)
    case Tail            => Load.values.toSeq.map(_.id)
    case Cold            => Density.names

  /** The scenarios that the `resources` trial runs. */
  def mixed: Seq[String] = this match
    case Classic | Typed => Seq(Scenario.PingPong, Scenario.TellThroughput).map(_.id)
    case Stream          => scenarios
    case Tail | Cold     => Seq.empty

  /** What the `resources` trial holds idle. */
  def held: String = this match
    case Classic | Typed | Tail | Cold => "actors"
    case Stream                        => "streams"

/** Runs one trial in this process and prints it as the last line of standard output. */
object Main:
  private val Timeout = 30.seconds

  /** Ends a trial that hangs in spite of the timeout of every reply. It is longer than two of these timeouts in a
    * row, so that a missing reply is reported as such.
    */
  private val StallLimit = 90.seconds

  /** What to run: the trial, how much of it, and of which suite, or `None` when `args` ask for nothing valid. */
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
        try println(Trial.run(suite, name, plan, Timeout, () => watchdog.progress()).json)
        catch
          case failure: Exception =>
            System.err.println(failure)
            sys.exit(1)
      case None =>
        System.err.println(
          s"usage: [--smoke] [--suite ${Suite.values.map(_.id).mkString("|")}] " +
            "<name>, where <name> is resources or a scenario: " +
            Suite.values.map(suite => suite.scenarios.mkString(s"${suite.id}: ", "|", "")).mkString(", "))
        sys.exit(2)
