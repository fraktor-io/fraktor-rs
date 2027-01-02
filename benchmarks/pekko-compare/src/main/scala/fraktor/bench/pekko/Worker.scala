// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

/** What the actor of every scenario does, whichever API runs it. It adds up what it receives, so that no message can
  * be skipped unnoticed.
  */
class Worker(init: ActorInit):
  private var count = 0L
  private var checksum = 0L
  private var stopping = false

  protected def record(value: Long): Unit =
    count += 1
    checksum += value

  /** Does the work and returns whether the actor has to stop. */
  def receive(work: Work): Boolean =
    work match
      case Work.Tell(value) =>
        record(value)
        init.batch.foreach(batch => if count == batch.size then batch.complete.put(snapshot()))
      case Work.Snapshot(reply) => reply.put(snapshot())
      case Work.Probe(value, reply) =>
        record(value)
        reply.put(Receipt(init.id, tally))
      case Work.Ping(sequence, rounds, initiator, responder, complete) =>
        record(sequence)
        initiator.send(Work.Pong(sequence, rounds, initiator, responder, complete))
      case Work.Pong(sequence, rounds, initiator, responder, complete) =>
        record(sequence)
        if sequence + 1 == rounds then complete.put(snapshot())
        else responder.send(Work.Ping(sequence + 1, rounds, initiator, responder, complete))
      case Work.Stop => stopping = true
    stopping

  /** To be called when the actor has stopped. */
  def stopped(): Unit =
    if stopping then init.stopped.put(Receipt(init.id, tally))

  private def tally: Tally = Tally(count, checksum)

  private def snapshot(): Tally =
    val current = tally
    count = 0
    checksum = 0
    current
