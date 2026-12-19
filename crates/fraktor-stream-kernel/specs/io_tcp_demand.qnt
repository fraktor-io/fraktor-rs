// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 TcpStages.scala. Each downstream pull permits one chunk.
// The port drains events through None. A deferred ack can flush the next
// write, but only the last ack permits half-close. No Drop or nested callback
// is required to advance the connection.
module io_tcp_demand {
  type Output = {
    bound: bool, buffered: bool, finished: bool, resumes: int, polls: int, chunks: List[List[int]],
    writes: List[List[int]], closes: List[str]
  }
  var st: Output

  action init = st' = {
    bound: false, buffered: false, finished: false, resumes: 0, polls: 0, chunks: [], writes: [], closes: []
  }
  action connected = all {
    not(st.bound),
    st' = { ...st, bound: true },
  }
  action pull = all {
    st.bound, st.resumes == st.chunks.length(), st.resumes < 2,
    st' = { ...st, resumes: st.resumes + 1 },
  }
  action pollEmpty = all {
    st.bound, st.polls == 0,
    st' = { ...st, polls: 1 },
  }
  action receivePrefix = all {
    st.resumes == 1, st.chunks == [],
    st' = { ...st, polls: st.polls + 2, chunks: [[97, 98]] },
  }
  action pushFirst = all {
    st.bound, st.writes == [],
    st' = { ...st, writes: [[120]] },
  }
  action bufferSecond = all {
    st.writes == [[120]],
    not(st.buffered),
    st' = { ...st, buffered: true },
  }
  action upstreamFinish = all {
    st.buffered, not(st.finished),
    st' = { ...st, finished: true },
  }
  action receiveSuffixAndAck = all {
    st.resumes == 2, st.chunks.length() == 1, st.buffered, st.finished,
    st' = { ...st, buffered: false, polls: st.polls + 3, chunks: st.chunks.append([99]), writes: st.writes.append([121]) },
  }
  action writeAck = all {
    st.writes.length() == 2, st.closes == [],
    st' = { ...st, polls: st.polls + 2, closes: ["ConfirmedClose"] },
  }
  action step = any {
    connected, pull, pollEmpty, receivePrefix, pushFirst, bufferSecond,
    upstreamFinish, receiveSuffixAndAck, writeAck,
  }
  val invariant = and {
    st.chunks.length() <= st.resumes,
    st.resumes <= st.chunks.length() + 1,
    st.closes == [] or st.writes == [[120], [121]],
  }
  run partialReadsTest =
    init.then(connected).then(pollEmpty).then(pull).then(receivePrefix)
      .then(pushFirst).then(bufferSecond).then(upstreamFinish)
      .then(pull).then(receiveSuffixAndAck).then(writeAck)
}
