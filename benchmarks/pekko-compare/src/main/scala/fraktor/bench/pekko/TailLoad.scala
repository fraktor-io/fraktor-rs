// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.ArrayDeque
import java.util.concurrent.BlockingQueue

import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration

import org.apache.pekko.actor.{ Actor, ActorRef, ActorSystem, Props }

/** What a request carries, and for how long its response stays in use. `words` is the number of 64-bit words in the
  * payload of a request and of its response, both allocated for it alone. The handler keeps the latest `retained`
  * responses, as a session or a cache would.
  */
enum Load(val id: String, val words: Int, val retained: Int):
  case Steady extends Load("tail_steady", 0, 0)
  case AllocHeavy extends Load("tail_alloc_heavy", 512, 4_096)

  /** A new payload for the request `index`. */
  def payload(index: Int): Array[Long] =
    val payload = new Array[Long](words)
    var word = 0
    while word < words do
      payload(word) = index.toLong + word
      word += 1
    payload

  /** The sum of the indices of `requests` responses and of the words in them. */
  def checksum(requests: Long): Long =
    requests * (requests - 1) / 2 * (1 + words) + requests * (words.toLong * (words + 1) / 2)

/** `due` is the moment at which the request had to be sent, in the time of `System.nanoTime`. */
final class Request(val index: Int, val due: Long, val payload: Array[Long])
private final class Response(val index: Int, val due: Long, val payload: Array[Long])

/** Starts a new recording of `requests` requests. */
private final case class Begin(requests: Int, ready: BlockingQueue[Unit])

/** Asks for the recording of everything sent before. */
private final case class Finish(reply: BlockingQueue[Recording])

/** The latencies in nanoseconds, by the index of the request. */
final case class Recording(latencies: Array[Long], count: Long, checksum: Long):
  /** Checks that each request was answered once, with the payload that belongs to it. */
  def check(load: Load): Array[Long] =
    val requests = latencies.length
    if count != requests then throw ScenarioFailure(s"${load.id}: $count responses instead of $requests")
    val missing = latencies.indexOf(Recording.Missing)
    if missing >= 0 then throw ScenarioFailure(s"${load.id}: no response to request $missing")
    val expected = load.checksum(requests)
    if checksum != expected then throw ScenarioFailure(s"${load.id}: checksum $checksum instead of $expected")
    latencies

object Recording:
  /** A latency that was never recorded. */
  val Missing: Long = Long.MaxValue

/** Computes the payload of the response, or returns `None` to lose the request. */
type Answer = Request => Option[Array[Long]]

object Answer:
  val Correct: Answer = request =>
    val payload = new Array[Long](request.payload.length)
    var word = 0
    while word < payload.length do
      payload(word) = request.payload(word) + 1
      word += 1
    Some(payload)

private final class Handler(recorder: ActorRef, load: Load, answer: Answer) extends Actor:
  private val kept = ArrayDeque[Array[Long]]()

  override def receive: Receive = {
    case request: Request =>
      answer(request).foreach: payload =>
        kept.addLast(payload)
        if kept.size > load.retained then kept.removeFirst(): Unit
        recorder.tell(Response(request.index, request.due, payload), ActorRef.noSender)
    case finish: Finish => recorder.tell(finish, ActorRef.noSender)
  }

private final class Recorder extends Actor:
  private var latencies = Array.empty[Long]
  private var count = 0L
  private var checksum = 0L

  override def receive: Receive = {
    case response: Response =>
      val latency = System.nanoTime() - response.due
      count += 1
      checksum += response.index
      var word = 0
      while word < response.payload.length do
        checksum += response.payload(word)
        word += 1
      latencies(response.index) = latency
    case Begin(requests, ready) =>
      latencies = Array.fill(requests)(Recording.Missing)
      count = 0
      checksum = 0
      ready.put(())
    case Finish(reply) =>
      reply.put(Recording(latencies, count, checksum))
      latencies = Array.empty
  }

/** What a run of requests showed. `start` is the moment at which the first was due. */
final case class Run(recording: Recording, start: Long, wall: Long)

/** The two actors of a tail trial, on one dispatcher thread as in every other suite. */
final class TailLoad(load: Load, timeout: FiniteDuration, answer: Answer = Answer.Correct):
  private val system = ActorSystem("CompareTail", Backend.config(extension = None))
  private val recorder = system.actorOf(Props(Recorder()))
  private val handler = system.actorOf(Props(Handler(recorder, load, answer)))

  /** Sends one request every `interval`, whether or not the earlier ones are answered. */
  def run(requests: Int, interval: FiniteDuration): Run =
    val ready = replies[Unit]()
    recorder.tell(Begin(requests, ready), ActorRef.noSender)
    awaitReply(ready, "begin", timeout)
    val step = interval.toNanos
    val start = System.nanoTime()
    var index = 0
    while index < requests do
      val due = start + index * step
      while System.nanoTime() - due < 0 do Thread.onSpinWait()
      handler.tell(Request(index, due, load.payload(index)), ActorRef.noSender)
      index += 1
    val reply = replies[Recording]()
    handler.tell(Finish(reply), ActorRef.noSender)
    Run(awaitReply(reply, "finish", timeout), start, System.nanoTime() - start)

  def shutdown(): Unit = Await.result(system.terminate(), timeout): Unit
