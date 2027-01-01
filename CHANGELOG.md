# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow [Semantic Versioning](https://semver.org/).

Each entry is tagged so the version impact is clear:

- `[bugfix]` - corrects wrong behavior. Bump the patch version.
- `[feature]` - adds new, backward-compatible capability. Bump the minor version.
- `[docs]` - documentation only, no code change. No release needed (or patch).
- `[bc-break]` - changes existing behavior in a way that can break callers. Bump the major version.

Note on flags: a `[bc-break]` that only corrects an evident bug is treated as a
`[bugfix]`, not a real break, even though observable behavior changes.

A released section is not rewritten: it records what that release shipped. A correction to one is a `[docs]` entry
of the next release that names the release and the entry it corrects.

## [2.52.33] - 2027-01-01

### Fixed

- `[bugfix]` A `connect()` made while your `connectionListener` still waited at the `Closed` of a lost connection did
  not dial (#506). It waited for the listener and then failed with the error that had closed the connection, `Reconnect
  is disabled` say, so a supervisor that connected again from `Closed` and then awaited something in the listener (an
  alert, a log write) stayed `Closed`. It happened with reconnect off, with the reconnect attempts used up, and with the
  login refused at the reconnect, also when that reconnect was the one a refused `connect()` handed over to. `Closed` is
  now announced once the reconnect is over, and such a `connect()` dials at once and has its own outcome.

### Upgrade notes

- A call that waited for a reconnect that gave up gets its error without waiting for your `Closed` listener. So a poll
  with a short timeout can now throw `Reconnect attempts exhausted` where it returned nothing behind a slow listener.
- A `connect()` that your `Closed` listener awaits after a lost connection now connects, where it was refused. After a
  refused first `connect()` it is still refused, also when that one had handed over to the reconnect; there the message
  is now `connect() cannot be re-entered from a connection/error listener ...`.

### Testing & CI

- `[docs]` New `ConnectFromAClosedListenerTest` (32 cases, #506): a `connect()` that the listener queues or awaits
  after a lost connection, by what noticed the loss; the calls that waited for the reconnect, or whose read met the
  loss; and a later reconnect that the first listener returns into. `ConnectBehindASlowListenerTest` grew by 2 cases, a
  reconnect that a refused `connect()` handed over to and that gave up. One case of
  `OperationReadReconnectLifecycleTest`, a poll that timed out behind a `Closed` listener, cannot happen any more and is
  gone.

## [2.52.32] - 2027-01-01

### Fixed

- `[bugfix]` A `connect()` made while your `connectionListener` still waited over the `connect()` before it did not keep
  its own outcome (#504). When the listener returned, the first `connect()` finished the second one with its own result:
  a `connect()` that had joined the second one failed, although the connection opened, and the next `connect()` dialled
  beside it, so that the server got more connections than it should. With reconnect off, the client could end `Closed`
  in front of a healthy server. It took a listener that awaits at the `Closed` of a refused `connect()`, or at a
  `Connected` while a `disconnect()` closed that connection.

### Testing & CI

- `[docs]` New `ConnectBehindASlowListenerTest` (11 cases, #504): the `connect()` behind a listener that still waits,
  for eight ways the first `connect()` can end; a `connect()` from the second one's listener, which stays refused; a
  `disconnect()` of a `connect()` that has handed over to a reconnect; and a `connect()` that a `Closed` listener queued
  after the transport threw, which connects. `ZeroReconnectAttemptsTest` lost the 2 cases that needed this fault to set
  their scene.

## [2.52.31] - 2027-01-01

### Fixed

- `[bugfix]` With reconnect off (`reconnectEnabled: false` or `maxReconnectAttempts: 0`), the `connectionListener` could
  hear `Closed` up to four times for one connection (#498). A read or a write that failed after the connection had ended
  closed it again: the read of a fatal `-ERR` behind a handler's `publish()`, say, or a `publish()`, `request()`,
  `subscribe()` or `flush()` whose write still waited on a full socket. A supervisor that connected and subscribed again
  at each `Closed` could end up with two subscriptions, and each message was then handled twice. A `connect()` made
  meanwhile could join the second close and fail. Such a call now fails as it would on its own and closes nothing.
- `[bugfix]` A `disconnect()` or `drain()` did not announce its `Closed` when the connection had been opened by a
  `connect()` behind a `disconnect()` that nobody waited for (#498): `$client->disconnect(); $client->connect()->await();`
  on a client that was not connected yet, with reconnect on or off. It does now.

### Upgrade notes

- A `flush()`, an `rtt()` or a poll whose read fails after the connection has ended now gets `Reconnect is disabled`, as
  it does when it is the first to fail, where it got `Connection closed before the server answered the PING` or
  `Connection is not open`.

### Testing & CI

- `[docs]` New `OneClosedPerConnectionTest` (16 cases, #498): a fatal `-ERR` behind a handler's `publish()`, and a read
  whose EOF comes second, over TCP and TLS; the loss and the close of a connection that overtook a `disconnect()`.
  `ZeroReconnectAttemptsTest` grew by 14 cases: writes that fail after the connection has ended, a `connect()` right
  behind one, and two connections whose end an earlier close must not hide.

## [2.52.30] - 2027-01-01

### Fixed

- `[bugfix]` Messages were lost when the server closed the connection and a listener or the logger then awaited something
  (#494), an async log write say. The reconnect called your `Disconnected` listener first, and read what the server had
  sent after it. Meanwhile a `drainSubscription()` with `waitForReconnect: false`, or whose budget the listener outlasted,
  gave the messages up, and so did a `drain()` behind another call that had found the close: up to all of them, and
  nothing reported it. The reconnect now reads first, and calls your listeners and the logger after that.
- `[bugfix]` With `waitForReconnect: false`, a `drain()` right behind an awaited `publish()` that had found the close lost
  what the reconnect had not read yet, without a report and whatever the listeners did (#494): 288 of 300 messages of 1 kB
  with a `readChunkSizeBytes` of 4,096. It now reports all of them as discarded.
- `[bugfix]` The number of discarded messages was too high when the `errorListener` awaited (#494). While it did, messages
  that were already counted were handed over all the same, or counted again by another call: 1,197 for 600 messages with
  `drainSubscription()` and `drain()` at once. Each message is now handed over or counted, once.

### Upgrade notes

- `Disconnected` comes once the last messages of the lost connection are read. A `disconnect()` made while they are read,
  or a `drain()` with `waitForReconnect: false`, ends with `Closed` alone.
- An `-ERR` in front of the close can now be reported behind the "drain deadline exceeded" count of a `drain()` that gave
  up, or behind the `Closed` of a `disconnect()` made at that moment.
- When the connection ends for good, operations that still wait fail before your `errorListener` hears how many messages
  were discarded, not after.
- A transport of your own that implements `PeerCloseAwareTransportInterface` but does not wake a `readLine()` that waits
  delays `Disconnected` by up to `requestTimeoutMs`.

### Testing & CI

- `[docs]` New `ListenerThatAwaitsBehindACloseTest` (42 cases, #494): 300 unread messages, the close, and a listener or a
  logger that awaits, over TCP and TLS. In `DrainOfAClosedConnectionTest` the `-ERR` now comes behind the drain's count, and
  the test of that has a new name, `testAReconnectThatADrainGaveUpOnReportsTheErrAndDoesNotDial`.
- `[docs]` `testADeadlineDuringTheFlushCountsWhatTheRunsHoldBeforeTheyAreAsked` could fail about once in 1000 runs, and
  often passed with either of the two wrong drains it is there to catch (#491). The drain's seal and its flush each have
  a timer that ends at the drain's deadline. When the flush's fired first, both wrong drains could pass. When it also
  fired a moment before the deadline, the run was asked in time and handed its two messages over, which is correct, and
  the test failed. The test now blocks the event loop past the budget once the flush's `PING` is written, so the seal is
  always first. The client is unchanged.
- `[docs]` The README said that a poll of a `subscribeQueue()` queue does not meet an overflow. It can, though
  seldom (#496). The shared reply inbox is now listed among the inboxes exempt from the pending bound, and a new test
  in `PendingBoundPerReadTest` fails without that exemption. The client is unchanged.

## [2.52.29] - 2027-01-01

### Fixed

- `[bugfix]` A subscription lost small messages although its handler kept up (#490). One read brings up to 128 KiB, more
  messages than `maxPendingMessagesPerSubscription` (1,024) when they are small, and what was above that was dropped
  before the handler got the first one: 2,952 of 5,000 messages of 20 bytes that had waited for 100 ms. Service endpoints
  lost requests this way, and push consumers with `ack_policy: none` lost messages. A message is now dropped only when
  the subscription's queue was full before the read that brought it.
- `[bugfix]` The queue of `subscribeQueue()` lost the same messages, while its `droppedCount()` stayed at 0 (#490). It
  keeps them now, and so it does with what a lost connection left unread.

### Upgrade notes

- A subscription's queue can hold what one read brings on top of `maxPendingMessagesPerSubscription`. A subscriber that
  has fallen behind still loses messages, by its `slowConsumerPolicy`.
- With a small bound and `DropOldest`, a program could get only the newest message of each read. It now gets all of them.

### Testing & CI

- `[docs]` New `PendingBoundPerReadTest` (26 cases, #490). 81 cases and an integration test made an overflow out of one
  read. They now queue the first messages as an earlier read leaves them (`queueByHand()` in
  `tests/Support/DispatchesByHand.php`), keep the handler busy, or build the `SubscriptionQueue` by hand, with the same
  assertions. So do 17 cases of what is exempt from the bound, which one read no longer puts to the test.

## [2.52.28] - 2027-01-01

### Fixed

- `[bugfix]` Messages and publishes were lost when the server closed the connection while another fiber's read waited on
  the socket, that of a `processIncoming()` loop say (#489). The bytes that read waited for hid the close. A
  `publish()`, a `request()` or a `subscribe()` then wrote into the closed socket: the publish resolved and never
  arrived, and most of the unread messages were lost, over TLS and `wss://` all of them. `drain()` and
  `drainSubscription()` waited a moment for the read since 2.52.26, and lost what stood behind the first 15 or so reads.
  Nothing reported any of it. The client now finds the close although a read waits, reconnects, and hands over all the
  messages.
- `[bugfix]` A `drainSubscription()` with `waitForReconnect: false` lost its messages when another call had just found
  the close (#489). It removed its subscription before the reconnect had read them.

### Upgrade notes

- `drain()` beside such a read now reconnects when it finds the server gone, as it does without one. Your
  `connectionListener` hears `Disconnected` and `Reconnected` before `Closed`, and the handlers' acks arrive. When the
  server does not come back, the drain takes its whole budget (`requestTimeoutMs`).
- With reconnect off, a `publish()` beside such a read now fails with `Reconnect is disabled`, where it resolved with
  its message lost. The connection is closed by then. What the loop has not handed over is reported to the
  `errorListener`: `Connection closed: N parsed inbound message(s) were discarded undelivered`.
- During a `drain()` a `publish()` goes out at once again. The two turns of the event loop that it waited since
  2.52.26 are gone.
- A transport of your own that implements `PeerCloseAwareTransportInterface` has to wake a `readLine()` that waits when
  `peerClosed()` takes bytes or finds the close. One that answers `false` while a read waits still works. Beside such a
  read it loses what 2.52.25 lost, since `drain()` and `drainSubscription()` no longer wait for the read.

### Testing & CI

- `[docs]` New `CloseBesideAReadLoopTest` (44 cases, #489): a loop of reads, 300 unread messages and the close, and then
  publishes, `drain()` or `drainSubscription()`, over TCP and TLS. `PeerClosedBeforeWriteTest` grew from 75 to 89 cases:
  what a check does to a read that waits. `DrainOfAClosedConnectionTest` has 74 cases now. `LateReadTransport` passes
  `peerClosed()` on while a read waits, and `CountingCancellation` counts its subscriptions.

## [2.52.27] - 2027-01-01

### Fixed

- `[bugfix]` A `LameDuck` listener that called `drain()` or `drainSubscription()` lost messages without a report (#488):
  those that the same read had brought behind the server's lame duck notice, 88 of 400 waiting messages of 1 kB. One
  reader was enough, and on a plain subscription they were gone for good. All of them are handed over now.
- `[bugfix]` Messages of one subscription could reach their handler out of order (#488). It took a `LameDuck` or
  `DiscoveredServers` listener that read, with `flush()` say, or that waited while a second fiber read. It also took no
  listener at all: two fibers that read, and a server's `PING` whose `PONG` the socket did not take at once, which
  happens when other fibers publish a lot. In that case a `drain()` beside a loop of reads could lose messages as well. A
  read now queues everything it brought before it waits for anything or calls a listener.
- `[bugfix]` One `INFO` can bring both `DiscoveredServers` and `LameDuck`. When the listener closed the connection on the
  first, it still heard the second, behind the `Closed` (#488). It no longer does.

### Upgrade notes

- The `connectionListener` hears `DiscoveredServers` and `LameDuck` slightly later: once everything that the same read
  brought is queued and the server's `PING`s in it are answered.
- `maxPendingMessagesPerSubscription` does not count for messages read while an earlier read still waits to answer a
  `PING`, or for a listener, unless a handler of that subscription is running or has failed. Two reads' messages can
  stand in the queue then, and the bound would drop messages although the handler keeps up.

### Testing & CI

- `[docs]` New `ChunkDispatchOrderTest` (#488). 30 tests in `MuxInboxDropWakeupTest`, `RefusedPullTest` and
  `RefusedDirectGetBatchTest` held a dispatch up in the middle of a chunk, which no longer happens: they now dispatch the
  chunk themselves (`tests/Support/DispatchesByHand.php`), with the same assertions.

## [2.52.26] - 2027-01-01

### Fixed

- `[bugfix]` `drain()` and `drainSubscription()` lost messages when the server closed the connection while another
  fiber's read waited on the socket, that of a `processIncoming()` loop say (#485). Over TLS and `wss://` none of the
  unread messages was handed over. Over TCP and `ws://` it was what one read takes, 128 KiB at most by default. Nothing
  reported the rest. Both calls now let that read run before they look for the close, and the messages are handed
  over. Beside a loop of such reads whose handlers await nothing, what stands behind the first 15 or so reads
  (`readChunkSizeBytes` each, so about 2 MB by default) can still be lost. Over `ws://` and `wss://` that takes in
  each WebSocket frame those reads do not bring to its end. On the `stream_select` driver such a loss over TLS or
  `wss://` comes with an exception from the event loop, `stream_select(): SSL operation failed`.
- `[bugfix]` A `publish()` or an `ack()` made during a `drain()` could resolve with its message lost when the server had
  closed the connection behind something such a read still had to take, a `PING` say (#485). It now lets the read run as
  well, finds the close and fails.
- `[bugfix]` `drain()` lost the waiting messages without a report when the client may not reconnect, or not wait for it,
  and its `errorListener` took longer than `requestTimeoutMs` to hear of the close (#485). It now reads them first and
  counts them: `drain deadline exceeded: N buffered message(s) were not delivered before close`.

### Upgrade notes

- On a client that may not reconnect, or not wait for it, the `errorListener` now hears an `-ERR` the server sent in
  front of its close before it hears of the close. It was the other way round.
- While another fiber's read waits on the socket, a `publish()` during a `drain()` goes out up to two turns of the event
  loop later than before. Publishes keep their order, and the drain waits for them before it closes the connection.
  Large ones that the socket does not take at once can still fail when you do not await them. A `request()` or a
  JetStream publish made right behind a `publish()` that you do not await can reach the server first: await the
  `publish()` where the order counts.

### Documentation

- `[docs]` The README of 2.52.24 and 2.52.25 said that `drain()` hands over the messages when another fiber's read
  waits on the socket as the close comes, and that `drainSubscription()` hands over what the server had sent. Neither
  held over TLS and `wss://`, nor over TCP and `ws://` for more than one read takes (#485). Both hold from this
  release on, within the limits the README now names.

### Testing & CI

- `[docs]` `DrainOfAClosedConnectionTest` grew from 44 to 70 cases (#485): both calls beside a waiting read, over TCP
  and TLS, with more than one read takes, and what the wait must not change on a healthy connection. New
  `tests/Support/LateReadTransport.php` hands a read's bytes on one turn of the event loop late, as the ext-ev driver
  does.

## [2.52.25] - 2027-01-01

### Fixed

- `[bugfix]` `subscribe()`, `unsubscribe()`, `flush()`, `rtt()`, the heartbeat and the answer to a server's `PING` wrote
  into a connection the server had already closed, and the messages that still waited unread in the socket could be lost
  without a word (#482): part of a large backlog over plain TCP, and over TLS and `wss://` all of it once a second write
  followed. Nothing is written into a closed connection any more, and none of these calls fails for that: the next read,
  publish or request finds the close, as before, and the reconnect subscribes again. `flush()` and `rtt()` still fail,
  since the server did not answer them.
  - Several `subscribe()` calls made at once on such a connection now all return at once. The second one used to start
    the reconnect and wait for it: when the server did not come back it failed with a `TimeoutException` after
    `requestTimeoutMs`, and with `waitForReconnect: false` it failed with `Connection is not open`.
  - Where only the heartbeat reads and more than `readChunkSizeBytes` (128 KiB) is unread, the reconnect comes later:
    with 400 KB unread and a ping interval of 1 s, 3 s after the close instead of 2 s. With reconnect off the heartbeat
    gives the connection up before it has read all of such a backlog: of those 400 KB about 257 KB are handed over and
    the rest is reported as discarded, where before 126 KB were handed over and the rest was lost without a word.

## [2.52.24] - 2026-12-31

### Fixed

- `[bugfix]` `drain()` on a connection the server had already closed handed over none of the messages that still waited
  unread in the socket, and did not say so (#477). Core messages were gone, and JetStream messages came again after
  their `ack_wait`. `drain()` now looks for the close before it writes anything, reconnects within its budget, and
  drains the new connection: the messages are handed over, and their acks go out. A client that may not reconnect, or
  not wait for it, gets the messages without a connection, and an `ack()` made there fails.
- `[bugfix]` `drainSubscription()` lost such messages over TLS and `wss://`, and over plain TCP when two ran at once
  (#477). It now looks for the close as well, and an UNSUB whose write fails starts the reconnect.
- `[bugfix]` A `publish()` or an `ack()` made while `drain()` holds the connection threw the transport's own error when
  its write failed (#480): Amp's `StreamException`, say, which `catch (NatsThrowable)` does not catch. It now fails with
  a `ConnectionException`, `Connection lost during the drain: the publish was not sent`, with that error as its previous
  one.
- `[bugfix]` After a reconnect to nats-server 2.12 or later, a handler that waited for a reply, an `ackSync()` say, timed
  out when its message had come from the previous connection (#477): the handler ran inside the reconnect that its
  request waited for, and the reconnect took that much longer. Such messages are now handed over once the reconnect is
  over.
- `[bugfix]` A `publish()` or an `ack()` made after a read had met the server's close, while the `errorListener` that hears
  of it still ran, resolved with its message lost (#477): the connection counted as open, and the socket still took the
  write. It now goes out on the new connection, or fails when the client does not reconnect.
- `[bugfix]` A loop of `processIncoming()` beside a `drain()` whose connection was gone kept the event loop from running
  any timer, so a handler that waited never went on and the drain never ended (#477).

### Upgrade notes

- With messages waiting and a server that does not come back, `drain()` now takes up to `requestTimeoutMs`. It used to
  return at once, with the messages lost. It hands over the first one and reports the others: `drain deadline exceeded:
  N buffered message(s) were not delivered before close`. A `Disconnected` listener that takes longer than
  `requestTimeoutMs` has the same effect.
- The `connectionListener` can hear `Disconnected` and `Reconnected` before the `Closed` of a `drain()`.
- Code that catches `Amp\ByteStream\StreamException` or `TransportClosedException` around a publish in a handler that
  runs during a `drain()` no longer catches this failure: catch `ConnectionException` or `NatsThrowable`. The old error
  is `getPrevious()`.
- A transport of your own that implements `Transport\PeerCloseAwareTransportInterface`: let `peerClosed()` go on answering
  true once a read has met the close, until `close()`. Without that, a publish made in between is lost, as before.

### Testing & CI

- `[docs]` `testAnOmittedWireHeartbeatAlsoDisablesTheLocalMissTimer` and
  `testTheWireExpiryFitsTheRemainingBudgetWithoutTheOldCutoff` could fail on a busy machine (#479). Each set the timer
  that releases the reconnect before it issued the pull, so a pause between the two sent the pull too early. The pull
  now goes first. The heartbeat test could send too late as well: it now asks for a 500 ms heartbeat with nothing
  answering, which gives its send 1 s of room instead of 0.2 s. The client is unchanged.

## [2.52.23] - 2026-12-31

### Fixed

- `[bugfix]` A request, a JetStream call, a fetch or a pull whose write failed on the new connection too threw that
  write's error and left the connection Open on the dead socket (#471): Amp's `StreamException`, which
  `catch (NatsThrowable)` does not catch, or a `TransportClosedException`. The call now fails with a
  `ConnectionException`, `Connection lost again: the write failed on the new connection too`, with that error as its
  previous one, and the client reconnects without waiting for the next call.
- `[bugfix]` An Object Store `put()`, `putStream()`, `putFast()`, `putStreamFast()` or `delete()` that was stored could
  be reported as failed, or fail before it wrote anything, when the purge of the old chunks or the lookup of the
  previous revision failed that way (#471). Both are best-effort again (#325). A failed `put()` could also end in an
  `UnhandledFutureError` thrown out of the event loop.
- `[bugfix]` A `publish()` or an `ack()` whose connection was replaced while its first write failed no longer fails when
  its write on the new connection fails too: the frame waits in the reconnect buffer (#471). Nor is it lost without an
  error any more when the server has closed that new connection and nothing has read the close yet.

### Upgrade notes

- Code that catches `Amp\ByteStream\StreamException` or `TransportClosedException` around these calls no longer
  catches this failure: catch `ConnectionException` or `NatsThrowable`. The old error is `getPrevious()`.
- When the meta record of an upload fails this way, the new chunks are no longer purged: a `ConnectionException` leaves
  open whether the record was stored, as for every other lost connection. Chunks that no record names can stay in the
  bucket.

## [2.52.22] - 2026-12-31

### Fixed

- `[bugfix]` A push consumer lost most of the messages it had been sent ahead when the server went away while a handler
  blocked PHP (#472). With 300 messages of 1 KB waiting, 6 to 247 were handled in most runs, and the rest came again
  only after their `ack_wait`. The reconnect closed the old socket with the messages still in it. It now reads them
  first, and hands them over. The same goes for core subscriptions, whose messages were gone for good.
- `[bugfix]` An `ack()`, a `nak()` or a `publish()` after a handler that had blocked PHP for more than about 4 minutes
  was lost without an error, with no restart involved (#472). The server gives up on such a client: it sends
  `-ERR 'Stale Connection'` and closes. That line hid the close from the check made before a write, and so did any
  unread message, or a `+OK` with `verbose` on. The check now sees a close behind anything, up to 4 MiB of it. The frame
  goes out on the next connection, and the `-ERR` goes to the `errorListener`. This ends the known limit in 2.52.21's
  entry.
- `[bugfix]` A reconnect could lose the last messages of a subscription with `unsubscribe($sid, $max)`, without an error
  (#472). The max counts messages as they are received. When it had been reached while some of them were still queued,
  say behind a handler that waited for a `flush()`, the reconnect removed the subscription together with its queue. It
  still does not subscribe it again, but keeps it until those messages are handed over.

### Upgrade notes

- With reconnect off, or `maxReconnectAttempts: 0`, a write behind unread messages and a close now fails with
  `Reconnect is disabled` and closes the connection. It used to resolve with its frame lost, and a later read still got
  the messages. They are now reported to the `errorListener` instead (`Connection closed: N parsed inbound message(s)
  were discarded undelivered`), since a handler could not ack them any more.
- After a reconnect a subscription can be handed more than `maxPendingMessagesPerSubscription` messages at once: what a
  lost connection left unread, at most 4 MiB, is not dropped for that bound. The queue of a `subscribeQueue()` keeps the
  bound, and drops, reports and counts what exceeds it, as on an open connection.
- A custom transport that implements `PeerCloseAwareTransportInterface` as documented up to 2.52.21 stays correct. To
  get the same protection, let `peerClosed()` answer true whatever stands unread in front of the close. `readLine()`
  must then return what is left, and fail with a `TransportClosedException` without waiting.

### Testing & CI

- `[docs]` New `LostConnectionLastFramesTest` (24 cases, #472): what a server left unread in front of its close is
  handed over once and in order, or reported, and the writes behind it arrive. `PeerClosedBeforeWriteTest` has 74 cases
  (71 before), and the ones that pinned the old limit now expect the close to be seen.
  `tests/Support/PeerClosingTransport.php` can leave chunks, or a failing read, in front of its close.
- `[docs]` `testAPlainAckWhoseWriteMeetsTheDeadSocketReachesTheRestoredServer` could fail on a busy machine (#475). The
  server can answer a `flush()` before it has recorded the `ack()` sent in front of it, and the test looked at the
  consumer once. It now asks until the ack is recorded, for 5 s at most. The client is unchanged.

## [2.52.21] - 2026-12-31

### Fixed

- `[bugfix]` An `ack()`, a `nak()` or a `publish()` was lost without an error when the server restarted while nothing
  read the connection, although 2.28.0 (#252) was to end that (#469). The check made before such a write missed the
  server's close when anything was unread in front of it. That is the normal state of an idle connection: nats-server
  sends its first `PING` about 2 s after the connect, and a heartbeat's `PONG` can stay behind it. So since 2.28.0 the
  check has missed a stop from about 2 s after the connect on, and over TLS and WebSocket every clean stop, because the
  `close_notify` or the Close frame is always in front. An unread `PING`, `PONG` or `INFO` no longer hides the close.
  The frame goes out on the next connection, and with reconnect off the write fails with `Reconnect is disabled`.
- `[bugfix]` Over TLS, a close without a `close_notify` counted as "nothing left to read" while the rest of a message was
  still in OpenSSL's buffer, and a write then gave that message up with the connection (#469). It is now read first.
- Known limit: a close behind an unread delivery or `-ERR` is still found only by the next read, and a frame written
  before that is lost (#472). The same holds for a `+OK`, which the server sends with `verbose` on.

### Testing & CI

- `[docs]` `PeerClosedBeforeWriteTest` grew from 18 to 71 cases (#469): what may and what may not stand in front of a
  close over TCP, TLS and WebSocket, and that no byte the check takes is lost, reordered or kept for another
  connection. `tests/Support/LoopbackNatsServer.php` also records the `PONG`s it receives.

## [2.52.20] - 2026-12-31

### Fixed

- `[bugfix]` A server `PING` whose `PONG` the socket would not take failed the call whose read brought it with Amp's
  `StreamException`, which `catch (NatsThrowable)` does not catch (#470). The first call after a server restart meets
  this on a connection that sat idle for a few seconds: `request()`, `requestMany()`, `flush()`, `rtt()`, a Key/Value
  `get()` or a JetStream `publish()`. The call now fails with a `ConnectionException`, `Connection lost: the socket did
  not take the PONG`, with the socket's error as its previous one.
- `[bugfix]` Under `resendJetStreamPublishOnReconnect`, a JetStream `publish()` with a `msgId` failed that way instead
  of going out again. It is now written once more on the new connection (#470).
- `[bugfix]` `requestMany()` and `fetchBatch()` (and so `fetchNext()`) lost the replies or messages they had received
  when that happened, and `request()` lost a reply that came in the same read as the `PING`. They now return them (#470).

### Upgrade notes

- Code that catches `Amp\ByteStream\StreamException` around these calls no longer catches this failure: catch
  `ConnectionException` or `NatsThrowable`. What the transport's write threw, a `TransportClosedException` from your own
  transport included, is now `getPrevious()`.
- A failed `PONG` that a request goes on past, because its reply is in or its publish goes out again, goes to the
  `errorListener` and the logger.
- A publish that goes out again waits for the reconnect within its own timeout, and throws a `TimeoutException` when
  that runs out first.

## [2.52.19] - 2026-12-30

### Fixed

- `[bugfix]` A `watch()` or an ordered consumer whose stream was deleted and made again under the same name, as a
  memory bucket is after a restart of its server, lost what was written to the new one, without an error (#464). With
  nats-server 2.11 and later it handed nothing over until the new stream reached the old sequence. A recreate that
  would start by sequence now asks for `STREAM.INFO` first, and on another stream starts by time, just after the last
  message handed over. This ends the known limit in 2.52.18's entry. It is one more request for each such recreate. A
  user without permission for it gets one report per consumer on the `errorListener`, and the consumer is made as
  before. Where the account maps the API subjects, that refusal is taken for no answer, and each such recreate waits
  for three request timeouts. A stream whose creation time did not change and that has passed the old sequence before
  the consumer is back is still not noticed.
- `[bugfix]` A handler could wait forever, and with it the read that delivered its message, when a request it made read
  a heartbeat that had its consumer made again. 2.52.18 brought this.

### Testing & CI

- `[docs]` Two unit tests of `diagnoseNoResponders()` could fail on a busy machine (#465). The reconnect polls 5 ms
  for the server's answers, and the diagnosis looks at the connection every 20 ms, so the look could come before the
  question was written on the new connection. The tests now end that poll with an empty read. The client is
  unchanged.

## [2.52.18] - 2026-12-29

### Fixed

- `[bugfix]` A `watch()` with default options, and any ordered consumer with `deliver_policy: new`, lost updates
  without an error when the server lost its consumer before the first one was handed over, at a server restart for
  example (#462). The consumer was made again as `new`, which skips what was published since. It now starts where
  the first one began.
- `[bugfix]` When an ordered consumer or a watch was made again while messages of the old consumer were still
  arriving, it could hand messages over twice (an updates-only one could lose them instead), and call the handler
  while the previous call still ran (#462). The new consumer is now made once the handler has returned, and starts
  behind what was handed over.
- `[bugfix]` The handler could still be called after `stopOrderedConsumer()` when the stop came while the consumer
  was being made again (#462).
- Known limit: a stream that is deleted and made again under the same name is not noticed (#464). With nats-server
  2.11 and later this now also holds for a `new` consumer that has handed nothing over, which recovered before
  because it asked for `new` again.

## [2.52.17] - 2026-12-29

### Fixed

- `[bugfix]` A handler that awaited `Service::drain()` while `$client->drain()` was under way held both up for the whole
  request timeout (10 s by default), and what was queued behind it was discarded, with a `drain deadline exceeded`
  report (#453). 2.52.14 brought this. It affected handlers of other subscriptions, such as a control message that shuts
  the instance down, and handlers of pull consumers. The two drains no longer wait for each other, and the service's
  `drain()` answers the requests that are waiting before it returns.
- `[bugfix]` `Service::run()` returned at once when an endpoint handler had awaited the service's `drain()` and then
  cancelled `run()`, and a `disconnect()` after it discarded the requests still queued behind other handlers (#453).
  `run()`, or whichever `drain()` comes next, now waits for them, within one request timeout. A `stop()` in between
  still ends the service at once.

### Testing & CI

- `[docs]` The full Infection run on `main` skipped about 60% of its mutants and still passed, because its score leaves
  skipped mutants out (#455). Infection `^0.35.9` (was `^0.33`) no longer skips a mutant only because the tests that
  cover its line take longer together than the time budget: it runs the fastest first and stops when the time is up.
  With `--only-covering-test-cases` it runs only the tests that reach the line, and it runs 16 mutants at a time. The
  first full run with these settings skipped 9%. The full run now also fails when more than 15% of its mutants are
  skipped (`INFECTION_MAX_SKIPPED`) or when Infection does not report how many were. The diff run gets the same
  version and options and still allows no skipped mutant. If you have Infection installed for a local run, install
  the new version.
- `[docs]` The comments in `infection.json5` and `scripts/run-mutation.sh` named an option that nothing passes and
  Infection no longer has (`--only-covered`), and called code that has unit tests integration-only (#456).

## [2.52.16] - 2026-12-29

### Fixed

- `[bugfix]` Ordered consumers and Key/Value and Object Store watches: a handler was called again while its last call
  still ran (#454). When one call took longer than two to three idle heartbeats (10 to 15 s with the default of 5 s),
  the watchdog took the consumer for a silent one, made it again and handed the next messages to the handler on top of
  the running call. The watchdog now does nothing while the handler runs and counts the silence from the end of the
  call, so a consumer that died meanwhile is made again two to three intervals after the handler returned. A push
  consumer you own, created with `idle_heartbeat`, was reported "not active" for the same reason.

### Upgrade notes

- A slow handler now holds back the next message. An application whose handler was called in parallel without knowing
  it gets through its messages later.
- A handler that never returns now stops its ordered consumer or watch, and nothing reports it: give the waits inside a
  handler a limit. `stopOrderedConsumer()` from another fiber and `disconnect()` still end it.

## [2.52.15] - 2026-12-29

### Fixed

- `[bugfix]` Ordered consumers: a `watch()` (Key/Value or Object Store) or a `subscribeOrderedConsumer()` could get
  stuck on a replay of more than 1024 messages (#446). Their inbox kept the per-subscription pending bound, so a
  replay larger than it lost the next message in order, the client made the consumer again, and the replay overflowed
  again. A handler that makes a request on the same client ran into it at almost every message: the watch moved on by
  a few entries a second and `onCaughtUp` did not fire. The inbox is now exempt from the bound, and the server's flow
  control bounds what waits for the handler. Push consumers you own keep the bound.

### Upgrade notes

- A `maxPendingMessagesPerSubscription` or a `slowConsumerPolicy` set on purpose no longer applies to ordered
  consumers and watches. What they can hold instead is what the server's flow control sends ahead of the handler, at
  most 32 MiB: in PHP about 40 MB for messages of 10 KB and about 100 MB for 250,000 messages of one byte. The server
  does not count the subject, so long keys come on top.
- Check `memory_limit` where a `watch()` or an ordered consumer replays a large stream and its handler makes requests
  on the same client, or another fiber reads from it meanwhile. Such a replay used to hold at most 1024 messages.
  With `memory_limit=128M`, a replay of several hundred thousand very small messages can now end the process with
  PHP's "Allowed memory size of 134217728 bytes exhausted", also where 2.52.14 got through or only crawled. Leave
  about 120 MB for it on top of what the application needs itself.
- With such a handler, one `processIncoming()` call can now take as long as the whole replay (100,000 keys with
  `$kv->get()`: 47 s), also when its cancellation has run out. `stopOrderedConsumer()` inside the handler ends it at
  once.

### Testing & CI

- `[docs]` The diff run of Infection (`INFECTION_DIFF_BASE=origin/main composer infection`) could pass without having
  run a single mutant (#449). Infection skips a mutant when the tests that cover its line take longer together than
  the time budget, and leaves it out of the score. The diff run now reads `infection-diff.json5`, with a budget of
  600 s instead of 20 s, and fails when a mutant is skipped all the same, naming each one. It takes longer than
  before, and it can now fail on survivors that it used to skip. The full run is unchanged.
- `[docs]` Wrong patterns for the version of a service, its name or an endpoint name could pass every unit test (#452),
  one of them letting the version `24.04.1` through. `ServiceTest` now has more versions that must be accepted or
  refused, more refused service and endpoint names, and accepted names with upper-case letters, digits, `_` and `-`.
  The patterns are unchanged.

## [2.52.14] - 2026-12-29

### Fixed

- `[bugfix]` A service that ended gracefully lost the requests it had already received (#447). `Service::drain()`, and
  `run()` when its timeout or cancellation ended it, answered only the request a handler was working on. The ones
  queued behind it were discarded: their senders got no reply and timed out. `drain()` now answers them all before it
  returns, within one request timeout for the whole call, and calls the `onDone()` handler after that. `run()` ends
  with a `drain()`. An endpoint handler may await the `drain()` of its own service; that call does not wait for the
  requests queued behind the handler. `stop()` is unchanged: it ends at once and discards what is waiting.

### Upgrade notes

- `run()` can now return up to one request timeout (`requestTimeoutMs`, 10 s by default) after its timeout or
  cancellation, while requests are waiting or the server does not answer. Where a supervisor kills the process some
  time after `SIGTERM`, give it longer than that, or set a shorter `requestTimeoutMs`. `Service::drain()` could
  already take that long when the server did not answer; now it also does while handlers are running.

## [2.52.13] - 2026-12-29

### Fixed

- `[bugfix]` Services: `new Service()` and `$client->service()` accept every SemVer 2.0.0 version, also one with both a
  pre-release and a build part (`1.2.3-rc.1+build.5`), which they refused (#448). They now refuse what they accepted
  although it is not SemVer: a leading zero in the version core or in a numeric pre-release identifier (`01.2.3`,
  `2026.01.05`, `1.2.3-01`), an empty identifier (`1.2.3-..`) and a trailing newline. A service name or an endpoint
  name with a trailing newline is refused too, by the constructor and by `addEndpoint()`; such a service name used to
  fail only in `start()`. The exception class and the messages are unchanged. Strictly a `[bc-break]` for a service with
  such a version or endpoint name (see the upgrade note), flagged `[bugfix]` per the note on flags: it corrects the
  documented semantic version and `^[A-Za-z0-9_-]+$` rule for names.

### Upgrade notes

- A service whose version has a leading zero, such as `2026.01.05` or `24.04.1`, now throws an
  `\InvalidArgumentException` when it is constructed. Write `2026.1.5` or `24.4.1`.
- So does a service whose version ends with a newline, as `file_get_contents()` returns it from a `VERSION` file:
  `trim()` it. `addEndpoint()` throws the same exception for an endpoint name that ends with one.
- A commit hash as the pre-release part can be a number with a leading zero, which SemVer does not allow
  (`1.4.0-0512345`). Put the hash in the build part: `1.4.0+0512345`.

## [2.52.12] - 2026-12-28

### Fixed

- `[bugfix]` Key-Value: a `sources` entry with a `filter_subject` and no `subject_transforms` of its own is now
  refused with a `JetStreamException` before anything is sent, by `create()`, `updateBucket()` and
  `createOrUpdateBucket()`; the message names `subject_transforms` (#441). The client added its own transform
  beside the filter, and the server takes one or the other: in one domain it refused the request with err_code
  10144, about transforms the caller never passed. For a source in another domain under another bucket name,
  nats-server 2.10 and 2.11 did not refuse it: `create()` succeeded, the bucket stayed empty, and now the call
  throws. Such an existing bucket is filled by `updateBucket()` with a transform of your own in place of the filter
  (measured on 2.10.29 and 2.11.17), while `create()` with it is refused with err_code 10058. Unchanged: a source
  in another domain with this bucket's own name keeps its `filter_subject`, and an empty or `null` one copies the
  whole bucket.

## [2.52.11] - 2026-12-28

### Fixed

- `[bugfix]` Object Store: on a cluster, `get()` and `getToCallback()` of an object read through a consumer (two or
  more chunks, and one chunk on a bucket without `allow_direct`) could fail at once with `JetStreamException` 503
  (#436). The client's server did not yet know who serves the pulls of the consumer the download had just made. A
  pull that meets no responder is now sent again to the same consumer, ten attempts in all with pauses of 30, 60, ...
  270 ms, counted anew after each pull that is served. A chunk a consumer sends a second time, as one whose server
  was killed can, is skipped by its stream sequence, so it reaches the callback once. A consumer that is really gone
  still ends the download with the 503, up to 1.35 s later than before.

### Documentation

- `[docs]` A third reason for the 503 of a pull, in note 5 of the batch fetch in the README and in the docblock of
  `diagnoseNoResponders()` (#436): on a cluster, a consumer made a moment ago can be unknown to the client's server.
  `fetchBatch()` is unchanged.
- `[docs]` The README of 2.52.8 named only the `JetStreamException` for a KeyValue `keys()`, `listKeys()`,
  `purgeDeletes()` or `history()` that loses its connection (#440). With `waitForReconnect: false`,
  `reconnectEnabled: false` or `maxReconnectAttempts: 0`, and when the reconnect gives up during the call, it is a
  `ConnectionException`, which code that catches only the `JetStreamException` misses. The README now says so. The
  calls are unchanged.
- `[docs]` The README now says how Object Store `updateMeta()` and `addLink()` fail while the bucket has no leader
  (#440): right after the leader's server died with a `TimeoutException` at the end of the request timeout, and with a
  503 once too many servers are down for a new leader. In `updateMeta()` the wait of every such call is new in 2.52.10,
  whose entry (#434) did not say it: up to 2.52.9 only the first one waited, and the next failed at once with a 503.

## [2.52.10] - 2026-12-28

### Fixed

- `[bugfix]` On a replicated bucket, a call that writes could be refused right after the write it depends on, because it
  read with Direct Get, which a replica that is a moment behind may answer (#434): `KeyValueBucket::createKey()` after a
  `delete()` or `purge()` of the key ("Key already exists"), `ObjectStoreBucket::updateMeta()` after a `put()` of the
  object (404 "Object not found") or for a rename onto a name that was just freed ("Cannot rename to an existing
  object"), and `addLink()` after a `put()` of its target ("Cannot link to"). `addLink()` could also store a link to a
  name that had just been deleted or renamed away. These calls now read from the stream's leader
  (`$JS.API.STREAM.MSG.GET.<stream>`), which takes no more requests than before. A user who may not publish to that
  subject, or whose account does not import it, keeps the read by Direct Get. A user who may not publish to it then
  sees one refused request for each such read, in the error listener and in the server's log: allow the subject to get
  the fix and to end them. On a bucket with `allow_direct: false`, `updateMeta()` and `addLink()` no longer take a meta
  record without a name for an object, as on every other bucket.

## [2.52.9] - 2026-12-28

### Fixed

- `[bugfix]` `KeyValueBucket`: a handle of a mirror bucket could read nothing (#435): `get()` and `getRevision()`
  returned `null`, `getAll()`, `keys()` and `history()` came back empty, `watch()` delivered nothing, and `createKey()`
  of a deleted key failed with "Key already exists". Two kinds of mirror did this: one whose origin is in the same
  JetStream domain, with no subject transform into the mirror's own prefix, and one whose origin is in another domain,
  with such a transform. The handle now reads under the origin's subjects for every mirror, and under the mirror's own
  prefix when the `dest` of one of its `subject_transforms` starts with `$KV.<bucket>.`. `subjectPrefix()` follows: a
  handle of the first kind now returns the origin's `$KV.<origin>.`, one of the second kind its own `$KV.<bucket>.`.
  Writes and the stream configs are unchanged.

### Documentation

- `[docs]` A mirror with a `filter_subject` or `subject_transforms` in the origin's JetStream domain also answers the
  origin's Direct Gets, from what the mirror stores, so the origin's own `get()` can return `null` for a key that
  exists (#435). The README now says so. The KeyValue mirror example made such a mirror, with a transform to its own
  prefix. If you have one, delete it and create it again without the transform, or as a bucket with `sources`, whose
  handle writes to that bucket and not to the origin.

## [2.52.8] - 2026-12-28

### Fixed

- `[bugfix]` `KeyValueBucket`: `keys()`, `listKeys()`, `purgeDeletes()` and `history()` could return records twice, or
  only some of them, as if the result were complete, when the connection was lost and the server went on after records
  that had not arrived, or when the cluster node that held the replay consumer restarted (#430). Such a call now
  throws a `JetStreamException` ("Key enumeration interrupted" or "Key history for "KEY" interrupted") and can be
  repeated; `purgeDeletes()` has purged nothing by then. A call that used to return a wrong list now throws.
- `[bugfix]` `KeyValueBucket::keys()` and `listKeys()` listed a key twice when it was written while the call ran, and
  listed a key that was deleted or purged while it ran (#430). Each live key is now listed once.

### Documentation

- `[docs]` The README and the docblocks did not say that a read right after an acknowledged write can be behind on a
  replicated bucket (#429). KeyValue `get()` and `getAll()`, Object Store `info()`, `get()`, `getToCallback()` and
  `list()`, `counterValue()` and the Direct Get methods may be answered by a replica that does not have the write yet:
  the answer is then `null`, a 404 or the older value, and `get()` of an object can fail with `Incomplete object
  download`. The README now says which calls these are, and how to read your own write from the leader. The client is
  unchanged.

## [2.52.7] - 2026-12-28

### Fixed

- `[bugfix]` `ObjectStoreBucket`: an upload (`put()`, `putStream()`, `putFast()`, `putStreamFast()`) or a `delete()`
  wrote its meta record over whatever the name held by then, and purged the chunks of the record it had read at its
  start. A rename of that name while the call ran left the renamed object without its bytes (`Incomplete object
  download`), and writes of one name at once left chunks behind that no record named; `addLink()` and
  `addBucketLink()` could replace an object stored after their check of the name (#424). Each of these calls now writes
  over the revision it read and, when the server refuses that, reads again and writes over the newer one; only the
  chunks of the record the accepted write replaced are purged. The last writer still wins, and an upload or a
  `delete()` does not fail because others write the name: the tenth write expects no revision and purges nothing. A
  link call can now be refused where it replaced an object that was stored while it ran ("Cannot create link"), and
  throws the server's error after 10 refused writes. On a replicated bucket a call whose write is refused with err_code
  10164 pauses before it tries again, longer after each refused write, so it can take up to 0.9 s longer when others
  write the same name.

### Testing & CI

- `[docs]` `TestResourceScopeTest::testTheDeadlineIsSharedAndFiresWithNothingElseOnTheLoop` could miss its 0.55 s
  bound on a busy machine or CI runner (#432). The class of the failure that `close()` throws is now loaded before the
  time is taken, the scope gets 1.0 s instead of 0.3 s, and the test accepts 0.98 to 1.5 s: one shared deadline ends at
  1.0 s, two would end at 2.0 s. The client is unchanged.

## [2.52.6] - 2026-12-27

### Fixed

- `[bugfix]` `KeyValueBucket::keys()`, `listKeys()`, `purgeDeletes()` and `history()` left the storage of their
  short-lived replay consumer to the server, so on a bucket with file storage each call wrote it to disk. The
  consumer now lives in the server's memory, and shows `mem_storage: true` in its stored config. A call can fail
  with its "stalled" error when that server restarts in the middle of it, and can be repeated. Object Store
  downloads are unchanged (#427).

## [2.52.5] - 2026-12-27

### Fixed

- `[bugfix]` `ObjectStoreBucket::updateMeta()` wrote the record it had read over whatever the name held by then. A
  `put()` of the same name in between lost its content and a `delete()` was undone, both calls reported success, and
  `get()` then failed with `Incomplete object download` (#422). Each write of `updateMeta()` now expects the revision
  it read. A re-tag is applied to the newer record (404 when the object was deleted), a rename onto a name taken in
  between is refused, and after 10 refused writes the server's error is thrown. On a replicated bucket a write
  refused with err_code 10164 is tried again after a pause that grows with each attempt, up to 0.9 s in one call. A
  rename can now fail where it used to report success: when the old name changes while it runs it throws err_code
  10071 (10164 on a replicated bucket), the old name keeps its newer record, the new name is left deleted, and the
  call can be repeated. A rename whose tombstone the user may not publish now takes the new name back too: it used to
  leave both names live on the same chunks. A rename while an upload or a `delete()` of the old name is running can
  still lose the renamed object (#424).

## [2.52.4] - 2026-12-27

### Fixed

- `[bugfix]` An ordered consumer started with `deliver_policy: by_start_time` stopped for good the first time it had to
  be recreated after a delivery: after a gap, a server restart or a deleted consumer. The recreate kept `opt_start_time`
  beside `by_start_sequence`, which the server refuses, and one error in the `errorListener` or the logger was the only
  sign. The recreate now leaves the start time out. A recreate before the first delivery still sends it (#421).

## [2.52.3] - 2026-12-27

### Fixed

- `[bugfix]` On a stream whose `consumer_limits.max_ack_pending` is set, the server gives that limit to every consumer
  that names none, and then refused this client's push consumers without acks for having one (400, err_code 10082). So
  KV `keys()`, `listKeys()`, `history()`, `purgeDeletes()` and `watch()`, Object Store `watch()`,
  `subscribeOrderedConsumer()`, and `subscribeEphemeralPushConsumer()` and `createEphemeralPushConsumer()` with
  `ack_policy: none` failed there. Such a consumer now asks for `max_ack_pending: -1` when the caller names no value,
  and a value the caller gives is sent as it is. Consumers with acks keep the stream's limit. These consumers now show
  `max_ack_pending: -1` in their stored config on every stream, where the field was absent before (#423).

### Testing & CI

- `[docs]` Two integration tests could read a consumer's pending count before the server had counted the messages:
  nats-server sends the PubAck first and counts afterwards (#413). `testAckSyncAndMessageMetadataOnPulledMessage`
  now makes its consumer after the two publishes and expects `numPending` to be exactly 1.
  `testTheReadersAnswerWhatTheServerReports` reads its consumer again, for up to 5 s, until the 3 pending messages are
  counted.
- `[docs]` The live test of a pull run ended by a terminal status (#211) sometimes handed over only `m-1` under load
  (#416). The run could close its inbox before the server had answered the run's last pull, and `m-2` then stayed in
  the stream. The test's transport now holds the `409 Consumer Deleted` back until `m-2` has arrived behind it. The
  client is unchanged.

## [2.52.2] - 2026-12-26

### Fixed

- `[bugfix]` `get()` and `getToCallback()` lost chunks on a slow link and failed with `Incomplete object download`.
  They asked for 64 chunks at a time, which the server sends at once. What had not arrived after 11 s, the client's
  window for a pull, was dropped. And nats-server closed the connection when one of its writes took 10 s
  (`write_deadline`). A download now starts with about 512 KiB and sizes each later pull by the speed of the one
  before it, up to 64 chunks (#410). The price on a fast link: an object of up to 64 chunks takes up to 5 pulls
  instead of one at chunk sizes up to the default 128 KiB, and up to 7 with larger chunks.

### Documentation

- `[docs]` The README's table of account imports named the wrong error for `get()` of an object of several chunks
  without `response: stream`: since 2.51.7 it is `Incomplete object download`, not a 503 (#410).

## [2.52.1] - 2026-12-26

### Fixed

- `[bugfix]` On a stream whose `consumer_limits.inactive_threshold` is below 5 minutes, the server refused every
  ephemeral push consumer of this client with err_code 10153, because the client asked for 5 minutes although the
  caller had named no threshold. So KV `keys()`, `listKeys()`, `history()`, `purgeDeletes()` and `watch()`, Object
  Store `watch()`, `subscribeOrderedConsumer()`, `subscribeEphemeralPushConsumer()` and
  `createEphemeralPushConsumer()` failed there. A create refused this way is now sent once more without the field, and
  the consumer gets the stream's limit. An `inactive_threshold` that the caller gives is sent as it is, and its refusal
  reaches the caller as before (#411).

### Testing & CI

- `[docs]` The two seeded tests of `ProtocolParserFuzzTest` now draw from a local `Randomizer` over `Mt19937` instead
  of `mt_srand()` and `mt_rand()` (#407). `composer fix` would have replaced those calls with `srand()` and
  `random_int()`, which ignores every seed, so each run would have had new input while the tests stayed green. The
  input is the same as before. The rest of the change is formatting: what `composer fix` then writes in six test files.

## [2.52.0] - 2026-12-25

### Fixed

- `[bugfix]` nats.go and the `nats` CLI refused to read or delete a link that `addLink()` or `addBucketLink()` had
  made ("object-store meta information invalid"): the link record had an empty `nuid`. Each link now gets a NUID of
  its own (#406).
- `[bugfix]` `get()` and `getToCallback()` still delivered the target of a link that nats.go or the `nats` CLI had
  deleted: its delete marker keeps the link, and these reads followed it before they looked at `deleted`. A deleted
  record now reads as `null`, also the one of a bucket link, where they threw (#406).

### Changed

- `[feature]` `addLink()` and `addBucketLink()` accept the name of a deleted object or link, as ADR-20 allows and
  nats.java and nats.js do. Before, they refused the name of every record that was not a link, also a deleted one. The
  name of a live object is still refused (#406).

### Upgrade notes

- Links that earlier releases made keep their empty `nuid`, and nats.go keeps refusing them. `addLink()` (or
  `addBucketLink()`) again with the same name and target repairs one; metadata that `updateMeta()` had put on the link
  is lost by that. This loop does it for a link in the bucket, a link into another bucket and a bucket link:

  ```php
  foreach ($store->list()->await() as $info) {
      if (!$info->isLink() || $info->nuid !== '') {
          continue;
      }

      $target = $info->link['name'] ?? null;
      $target === null
          ? $store->addBucketLink($info->name, $info->link['bucket'])->await()
          : $store->addLink($info->name, $target, $info->link['bucket'])->await();
  }
  ```

  `addLink()` refuses a target that is deleted, missing or itself a link, so the loop stops with that error at such a
  link. `delete()` it, or point it at a live object, and run the loop again.
- Releases up to 2.51.7 still read a link that nats.go or the CLI deleted, so upgrade the readers before links are
  deleted that way.
- Code that relied on the refusal for a deleted name has to ask `info()` first.

## [2.51.7] - 2026-12-25

### Fixed

- `[bugfix]` A download of an object of more than 64 chunks failed with `JetStream pull request ended with status 503`
  (#403) when one batch of 64 chunks took longer than 5 seconds: a slow `getToCallback()` callback, or `get()` and
  `getToCallback()` over a slow link, where the batch is still on the wire. The download consumer named no
  `inactive_threshold`, so the server deleted it after its default of 5 seconds. It now asks for 5 minutes, counted
  from the request for each batch. A bucket whose stream has a lower `consumer_limits.inactive_threshold` refuses that
  (err_code 10153); the consumer is then created without it and gets the stream's limit. The consumer of a process that
  dies during a download now stays for 5 minutes (or the stream's limit) instead of 5 seconds.

## [2.51.6] - 2026-12-25

### Fixed

- `[bugfix]` `ObjectStoreBucket::updateMeta()` built a new meta record from a few fields and published it over the old
  one (#404). A link (`addLink()`, `addBucketLink()`, or one nats.go made) that was renamed or re-tagged became an
  empty object: `get()` returned `""` instead of the target's content. An object lost its description, also on a plain
  rename; one that nats.go or the `nats` CLI had stored lost its headers too, and its chunk size was replaced with the
  chunk size of the handle that ran the call. `updateMeta()` now publishes the stored record back with a new `name`,
  `mtime` and, when given, `metadata`, and keeps the rest, also fields this client does not know.

### Upgrade notes

- A link that an earlier release's `updateMeta()` broke stays broken. `info()` shows it as not a link and not deleted,
  with an empty `digest` (an empty object has a digest, also one the `nats` CLI stored). To repair it, purge its meta
  record and link again, with `addBucketLink()` for a bucket link:

  ```php
  $js->purgeStream($store->streamName(), ['filter' => $store->metaPrefix() . strtr(base64_encode($name), '+/', '-_')])->await();
  $store->addLink($name, $target)->await();
  ```

  Descriptions and headers that were lost cannot be read back.

## [2.51.5] - 2026-12-25

### Fixed

- `[bugfix]` `ObjectInfo::$modified` was `0001-01-01T00:00:00Z` for every object that nats.go or the `nats` CLI had
  stored (#405): `info()`, `get()`, `getToCallback()`, `list()` and `watch()` read it from the `mtime` field of the meta
  record, where those clients write Go's zero time. ADR-20 takes the modification time from the server, so these reads
  now report the server's time of the stored meta record, in UTC and whole seconds as before. The record's `mtime` is
  used only when the message has no time. `mtime` is still written, and `put()`, `putStream()`, `putFast()`,
  `putStreamFast()`, `addLink()`, `addBucketLink()`, `updateMeta()` and `delete()` still return this client's clock.

### Upgrade notes

- `modified` of objects this client stored is now the server's time too when they are read back, so it can differ from
  what `put()` returned, by a second or by the difference between the two clocks. Code that compared the two to tell
  whether the object was uploaded again should compare `nuid`. `updateMeta()` keeps the `nuid`: to see a change of the
  metadata, compare the `revision` of two reads (what `put()` returns has none).

## [2.51.4] - 2026-12-21

### Fixed

- `[bugfix]` `KeyValueBucket::create()` of an existing mirror bucket failed with err_code 10058 ("stream name already
  in use with a different configuration") once the nats-server that holds it had restarted, at once in a cluster, and
  for a mirror bucket that nats.go or the `nats` CLI made, on any server (#401). `JetStreamContext::createStream()` and
  `addStream()` of an existing stream without subjects of its own (a plain mirror, a stream that only sources) failed
  the same way in the same cases. The client sent `"subjects":[]` for such a stream, and the server compares a create
  of an existing stream with the stored config as a whole, where an empty list is not the same as none: it keeps the
  empty list only in memory, its store and a cluster's assignment have no `subjects` key, and nats.go never sends one.
  A `STREAM.CREATE` whose `subjects` is empty now goes out without the key; when the server answers 10058, the same
  request is sent once more with `"subjects":[]` and nothing else changed, and its answer is the result, so a stream an
  earlier release made keeps working on a server that has not restarted since. Any other answer to the first request
  passes on as it is, and a create with subjects of its own is still one request. `updateStream()`, and through it the
  update legs of `createOrUpdateStream()`, `updateBucket()` and `createOrUpdateBucket()`, leaves an empty `subjects`
  list out, with no retry. The #394 and #399 corrections of `create()` run on top of it, so `create()` of an existing
  mirror bucket now sends one request for a bucket this release made, two for one 2.51.3 made, and five for one 2.51.2
  or earlier made, on a server that has not restarted since; after a restart, and in a cluster, it sends four (both
  forms, the lookup, then the create without the key and without the duplicate window, which the server drops from a
  mirror there). The README's "Changing a bucket's config" and "Mirrored and sourced KV buckets" sections and the
  docblocks say so.

### Upgrade notes

- An earlier release's `create()` of a mirror bucket, and its `createStream()` or `addStream()` of a stream without
  subjects, fail with err_code 10058 on a bucket or stream that this release made or updated (#401): this release sends
  no `subjects` key, and the earlier releases send `"subjects":[]`. That is what they already get after a restart of the
  server and in a cluster. Upgrade every service that creates such a bucket or stream.
- `nats kv add --mirror` of a mirror bucket that this release made now succeeds, on a server that has not restarted
  since. After a restart natscli refuses its own mirror buckets too ("bucket name already in use"), since the server
  drops a mirror's duplicate window there.

### Documentation

- `[docs]` 2.51.3's `[bugfix]` entry (#399) said that `create()` of a mirror or sourced bucket that nats.go, the `nats`
  CLI or infrastructure code made now works, and that nats.go's create of such a bucket this client made works too.
  For a mirror bucket neither held: the two still differed in `subjects` (nats.go sends no key, 2.51.3 sent
  `"subjects":[]`), so both directions were still refused with err_code 10058 until #401. They hold for sourced
  buckets, which have subjects of their own.

## [2.51.3] - 2026-12-21

### Fixed

- `[bugfix]` `KeyValueBucket::create()` of a mirror bucket (any server) or a sourced bucket (nats-server 2.14 and
  later) that nats.go, the `nats` CLI or infrastructure code made with the same settings failed with err_code 10058
  ("stream name already in use with a different configuration"), and nats.go's create of such a bucket this client
  made failed the same way (#399). nats.go's `CreateKeyValue` sends a duplicate window for every bucket, 2 minutes or
  the bucket's TTL when that is shorter, and this client sent none: the server fills in the same 2 minutes for a plain
  stream, but not for a mirror and, since 2.14, not for a stream with sources. A mirror or sourced bucket now gets
  nats.go's window unless the options give a `duplicate_window` (sent as given, 0 included); a plain bucket still gets
  none, since the server stores the same default and a server whose duplicate window limit is below 2 minutes keeps
  creating it. This also fixes `create()` of a sourced bucket that an earlier release made on nats-server 2.10 to 2.12
  (the server filled in 2 minutes there), which failed with 10058 on its own bucket once the server ran 2.14 or later.
  `updateBucket()` and `createOrUpdateBucket()` build the same config and send the same window. The #394 fallback of
  `create()` takes a second correction, so the mirror and sourced buckets earlier releases made without a window keep
  working: on 10058, when the options give no `duplicate_window` and the bucket's is missing or 0, the second
  `STREAM.CREATE` leaves the window out, and adds the bucket's description in the same request when the options give
  none and the bucket has one. It is still one retry with every correction that applies, no `STREAM.UPDATE`, and no
  field but the description taken from the bucket; a bucket with another window is still refused with 10058.
  `ObjectStoreBucket::create()` is unchanged (nats.go's `CreateObjectStore` sends no window). The README's "Changing a
  bucket's config" and "Mirrored and sourced KV buckets" sections and the docblocks say so.

### Upgrade notes

- An earlier release's `create()` of a mirror bucket this release made now fails with err_code 10058, and so does its
  `create()` of a sourced bucket this release made on nats-server 2.14 or later (#399): this release stores nats.go's
  duplicate window there, and the earlier releases send none. That is what nats.go's `CreateKeyValue` gets on the
  earlier releases' buckets today. Upgrade every service that calls `create()` on such a bucket, or pass the window on
  the side that stays on the earlier release: `create([..., 'duplicate_window' => 120_000_000_000])`, or the bucket's
  `ttl` when that is shorter than 2 minutes.
- On a server whose JetStream limits cap the duplicate window below 2 minutes (a `duplicate_window` under
  `jetstream { limits { ... } }`), `create()`, `updateBucket()` and `createOrUpdateBucket()` of a mirror or sourced
  bucket now fail with err_code 10052 ("duplicates window can not be larger then server limit of ...") when the
  options give no `duplicate_window` and no `ttl` within the limit, existing buckets included, as nats.go's create
  does. The server checks the limit before it compares the config with the bucket's, so no fallback of `create()`
  runs. Pass the bucket's own window. `'duplicate_window' => 0` sends what earlier releases sent (the server reads 0
  as no window), so with it each call does what it did before, on a new mirror or sourced bucket and on one an earlier
  release made. A sourced bucket that an earlier release made on nats-server 2.10 to 2.12 (where the server filled in
  its default, capped at the limit) and that 2.14 or later runs now is refused with 10058 with `0`, as by the earlier
  release: read its window (`$js->getStream('KV_<bucket>')->await()->raw['config']['duplicate_window']`) and pass
  that. A plain bucket is not affected.
- On a server without such a limit, `updateBucket()` or `createOrUpdateBucket()` of a mirror or sourced bucket that an
  earlier release made without a window gives it nats.go's window; `create()` leaves it as it is.

### Documentation

- `[docs]` The README's "Changing a bucket's config" sections for KV and Object Store did not say that a bucket
  `nats kv add` of natscli 0.1.6 or earlier made, or `nats object add` made (every natscli release up to 0.5.2), can
  have an empty `placement` (`{}` in its stored config) on nats-server 2.10 and on 2.11.0 to 2.11.8, which this
  client never sends, so `create()` of such a bucket is refused with err_code 10058 and changes nothing; the reverse
  fails the same way too, since `nats kv add` or `nats object add` of a bucket `create()` made is refused just as it
  is for a bucket nats.go's `CreateKeyValue` or `CreateObjectStore` made (#395). Both sections now name the way round
  (`create(['placement' => ['cluster' => '']])`), and say that nats-server 2.11.9 and later drop an empty placement,
  also from buckets made before the upgrade, so neither direction needs it there.

## [2.51.2] - 2026-12-19

### Fixed

- `[bugfix]` `KeyValueBucket::create()`, `updateBucket()` and `createOrUpdateBucket()` sent `history`
  (`max_msgs_per_subject`) unchecked (#393): `0`, `null` or a negative value made a bucket that kept every revision of
  every key and that `bind()` and nats.go's `KeyValue()` refused to open, and a value above 64 made one outside
  ADR-8's range. `bucketStreamConfig()` now checks the merged config, covering both `history` and the raw
  `max_msgs_per_subject` key for all three methods: `0` or `null` is sent as `1`, an int from 1 to 64 as given, and
  anything else - a negative int, one above 64, or a non-int such as a string or a float - throws a
  `JetStreamException` before any request is sent, matching nats.go and async-nats.

### Upgrade notes

- A call that passes `history` (or the raw `max_msgs_per_subject` key) above 64, a negative value, or a non-int such
  as a string or a float (`5.0`, previously sent as `5`) now throws a `JetStreamException` instead of sending it. `0`
  and `null` now mean `1`; before, the server stored them as `-1`, a bucket that keeps every revision of every key
  (see `### Fixed` above).
- `updateBucket()` or `createOrUpdateBucket()` with `history` 0 against a bucket an earlier release made with
  `history` 0 now changes it to `1` instead of leaving it at `-1`: on nats-server 2.12 and later the server then drops
  every revision but the newest of each key at once; on 2.10 and 2.11 the older revisions stay until the key's next
  write.

## [2.51.1] - 2026-12-19

### Upgrade notes

- `KeyValueBucket::create()` and `ObjectStoreBucket::create()` no longer give a new bucket a description (#394): earlier
  releases gave every bucket "KV bucket <name>" or "Object Store bucket <name>". An earlier release's `create()` of a
  bucket this release made therefore fails with err_code 10058 ("stream name already in use with a different
  configuration"), as nats.go's `CreateKeyValue` and `CreateObjectStore` did on buckets the earlier releases made.
  Upgrade every service that calls `create()` on such a bucket, or pass an empty description on the side that stays on
  the earlier release (`create(['description' => ''])`, `new ObjectStoreConfig(description: '')`). Buckets the earlier
  releases made keep their description and keep working with this release's `create()`.
- `updateBucket()` and `createOrUpdateBucket()` of both classes send no description unless the options give one, so an
  update clears the description of a bucket an earlier release made, as nats.go's `UpdateKeyValue` does: the options
  are the bucket's whole config, and the default is now no description. Pass `description` to keep one.

### Fixed

- `[bugfix]` `KeyValueBucket::create()` and `ObjectStoreBucket::create()` failed with err_code 10058 on a bucket that
  nats.go, the `nats` CLI or infrastructure code made with the same settings, and nats.go's create of a bucket this
  client made failed the same way (#394). Both sent a default description that such a bucket does not have, and the
  server compares the description as part of the config. A new bucket now gets no description unless the options give
  one (nats.go leaves an empty description out of the request), and `create()` without a description accepts an
  existing bucket that differs from its options only in its description: on 10058 it reads the bucket (`STREAM.INFO`)
  and, when the bucket has a description, sends the same `STREAM.CREATE` once more with that description and nothing
  else changed, so buckets the earlier releases made keep working. The server judges every other field again, so a
  bucket with another config is still refused with 10058 and stays as it is: no `STREAM.UPDATE` is sent, and no other
  field is taken from the bucket. A bucket without a description, or a lookup refused with a `JetStreamException`, ends
  with the first 10058; a description in the options must match the bucket's. One internal trait,
  `CreatesBucketStreams`, holds the rule for both classes. `updateBucket()` and `createOrUpdateBucket()` get no such
  step. The README's "Changing a bucket's config" sections and the docblocks say so.

## [2.51.0] - 2026-12-17

### Added

- `[feature]` `ObjectStoreBucket::updateBucket()` and `ObjectStoreBucket::createOrUpdateBucket()` change an existing
  bucket's config (nats.go's `UpdateObjectStore` and `CreateOrUpdateObjectStore`, #390): changing the TTL, `max_bytes`,
  the description, replicas or compression of a bucket in use used to need a stream config assembled by hand for
  `JetStreamContext::updateStream()`. Both take the options of `create()` (an `ObjectStoreConfig` or a raw
  stream-config array), and one private method builds the stream config for all three, so they never send different
  configs for the same options. `updateBucket()` sends it as `STREAM.UPDATE`, with the bucket's chunk and meta
  subjects (a missing bucket is the server's err_code 10059, and nothing is created); `createOrUpdateBucket()` sends
  `STREAM.CREATE` and, on err_code 10058, the same config as `STREAM.UPDATE`. The options are the bucket's whole config,
  as in nats.go: an option left out goes back to `create()`'s default. A sealed bucket refuses every update (err_code
  10052), and on nats-server 2.14 and later an update without `allowBatched: true` turns fast ingest off; the README
  says so. `create()`'s docblock no longer says that it updates a bucket: it only creates one.

## [2.50.1] - 2026-12-17

### Fixed

- `[bugfix]` `updateStream()`, `createStream()`, `addStream()` and `createOrUpdateStream()` sent an empty
  `consumer_limits` read back from `getStream()`'s config as a JSON list, so the usual read-modify-write of a
  stream's config (read it, change one field, send it back) failed with err_code 10025 on every nats-server
  release 2.10 through 2.15 (#387). `requestStreamChange()` now casts a `consumer_limits` that is exactly an
  empty PHP array to a JSON object, mirroring the existing `metadata` fix (#299); a non-empty list is left
  unchanged, since every tested release either drops a cast one silently or refuses it with `unknown field`.

## [2.50.0] - 2026-12-17

### Added

- `[feature]` `KeyValueBucket::updateBucket()` and `KeyValueBucket::createOrUpdateBucket()` change an existing
  bucket's config (ADR-8's `UpdateKeyValue` and `CreateOrUpdateKeyValue`, #388): raising its history, changing its
  `ttl` or `max_bytes`, or turning on `limit_marker_ttl` used to need a stream config assembled by hand for
  `JetStreamContext::updateStream()`. Both take the options of `create()`, and one private method builds the stream
  config for all three, so they never send different configs for the same options. `updateBucket()` sends it as
  `STREAM.UPDATE` (a missing bucket is the server's err_code 10059, and nothing is created); `createOrUpdateBucket()`
  sends `STREAM.CREATE` and, on err_code 10058, the same config as `STREAM.UPDATE`. The options are the bucket's whole
  config, as in nats.go: an option left out goes back to `create()`'s default. On nats-server 2.12 and later, an update
  of a mirror bucket without `mirror` turns it into a standalone bucket for good (2.10 and 2.11 refuse it with err_code
  10055); the README says so. The handle's mirror routing follows a successful update, as after `create()`, and a
  refused one leaves it as it was. `create()`'s docblock no longer says that it updates a bucket: it only creates one.

### Documentation

- `[docs]` `KeyValueBucket::purgeDeletes()`'s docblock named only one of nats.go's two purge requests for a marker
  (#379): it now also names the young-marker request (`keep: 1`, which keeps only the newest record of the key at
  purge time), alongside the old-marker request (the filter alone).
  `testPurgeDeletesSkipsAYoungMarkerAtSequenceOneAndPurgesTheNextOne`'s second marker now sits at stream sequence 2
  instead of 5, the lowest sequence the sequence-1 skip must not reach: before, the test still passed with the skip
  widened to `<= 2` (#385).

## [2.49.1] - 2026-12-15

### Fixed

- `[bugfix]` `KeyValueBucket::purgeDeletes()` purged a marker younger than its threshold with
  `{"filter": <key subject>, "keep": 1}`, which counts from the newest record of the key at purge time, not from
  the marker the replay saw: when two or more values were written on a key between the replay and its purge
  (another writer putting or deleting it), the purge removed all but the last of them, and the marker with
  them, even though the README and the method's docblock promised that such a value always survives. Only
  buckets with `history` above 1 were affected; the 2.48.0 CHANGELOG entry documented the old, mistaken
  behavior. The young-marker request is now `{"filter": <key subject>, "seq": <marker's own sequence>}`,
  which removes exactly the revisions under the marker and keeps it and everything written after it; a young
  marker at stream sequence 1 has nothing under it, so it now gets no purge request at all (nats-server 2.10
  and 2.11 would otherwise remove the marker and every later record of the key for `seq: 1`). The old-marker
  request is unchanged.
- `[bugfix]` `persist_mode` (nats-server 2.12's stream config field for asynchronous persistence) was not in
  `FeatureSupport::CONFIG_FIELDS`, so a `createStream()` (or `addStream()`, `updateStream()`,
  `createOrUpdateStream()`, `KeyValueBucket::create()`) with `persist_mode: async` on a default 2.10 or 2.11 server
  returned normally even though the server dropped the field and created the stream with the default, synchronous
  persistence; on a strict 2.11 server (`jetstream { strict: true }`) the same `unknown field "persist_mode"`
  rejection stayed a plain `JetStreamException` instead of an `UnsupportedFeatureException`. `persist_mode` is now a
  version-gated field (2.12), so the reply check and the strict-server mapping cover it like every other gated
  field. `persist_mode: default` asks for nothing: a 2.12+ server never echoes `"default"` in its reply (#380).

## [2.49.0] - 2026-12-15

### Added

- `[feature]` `KeyValueBucket::create()` takes `limit_marker_ttl` (ADR-8's `LimitMarkerTTL`, nats.go's
  `KeyValueConfig.LimitMarkerTTL`; #381), in nanoseconds like `ttl`: any value but `null` and `0` creates the bucket's
  stream with `allow_msg_ttl: true` and `subject_delete_marker_ttl` set to that value, so that a key removed by the
  bucket's `ttl` or by its own TTL leaves a marker that `watch()` delivers as a `PURGE` entry and `get()` returns as one
  while the marker lives. The option itself is never sent: before, `mapKvOptions()` passed it through as an unknown
  stream field, which nats-server 2.12+ refused (400, err_code 10025, `invalid JSON: json: unknown field
  "limit_marker_ttl"`) and 2.10 and 2.11 ignored, creating a bucket without markers. It wins over raw `allow_msg_ttl`
  and `subject_delete_marker_ttl` keys passed beside it. The client does not check the value: the server refuses a
  negative one, one below a second and a bucket with `mirror` (err_code 10052) and creates nothing. A server before
  2.11 drops both fields, and the existing reply check fails the call with an `UnsupportedFeatureException` for
  `allow_msg_ttl`; the bucket exists then, without markers. There is no API-level check before the request; the
  README names `accountInfo()->apiLevel` for a caller who wants nothing created on an older server.
- `[feature]` `KeyValueBucket::getStatus()` also returns `history`, `ttl` and `limit_marker_ttl`, read from the stream's
  config (`max_msgs_per_subject`, `max_age` and `subject_delete_marker_ttl`), each 0 when the config lacks it (#381;
  nats.go's `KeyValueStatus`). The six keys it returned before are unchanged.

### Testing & CI

- `[docs]` `KeyValueBucketTest` pins the replayed-record count N quoted in `keys()`'s, `purgeDeletes()`'s and
  `history()`'s stall messages (#370): `testKeysThrowsOnStalledReplayAndStillUnsubscribes` now also asserts
  `collected 0 key(s)` and `testHistoryThrowsWhenDeadlineFiresBeforeCaughtUp` now also asserts
  `collected 1 revision(s)`. Two new tests, `testKeysStalledReplayMessageCountsMarkersAndLiveKeys` and
  `testPurgeDeletesStalledReplayMessageCountsMarkersAndSendsNoPurge`, deliver a DEL marker, a PURGE marker and
  a live key, each still reporting pending records, and assert `collected 3 key(s)` once the replay stalls; the
  `purgeDeletes()` test also asserts no `STREAM.PURGE` is written (#372).
- `[docs]` `testKeysCountsMarkersAsReplayProgress` and `testPurgeDeletesCountsMarkersAsReplayProgress` now pace
  twelve DEL markers under a 1.0 s progress bound instead of six under 0.25 s (#373): `main`'s Mutation job runs
  the unit suite under Xdebug in random order, and run 49121753300 failed `testKeysCountsMarkersAsReplayProgress`
  there with `Key enumeration stalled: no progress for 0.250 s (collected 0 key(s), replay not caught up)`, with no
  change behind it; a probe showed that a stop of the test process of about 0.2 s during the
  replay fails either test of the pair. The wider margin (0.9 s)
  survives such a stop while the 1.2 s replay still outlasts the bound, so the pair still fails when #368's bug
  is put back.

### Documentation

- `[docs]` README "NATS Server Version Requirements": the paragraph 2.48.1 added on nats-server 2.9 and
  `filter_subjects` (#374) said that such a server never gets as far as dropping the field from a reply. That holds
  only for a `deliver_policy: last_per_subject` create (`keys()` with several patterns, and a `watch()` whose
  `KeyWatchOptions` replays the current values), which the server refuses. With any other deliver policy a 2.9 server
  creates the consumer without the filter, and the reply check fails the call as it does for any dropped field: that
  consumer exists. The paragraph now names both outcomes, and the `requestConsumerChange()` docblock says the same. In
  "Listing and watching some of the keys", "`keys()`'s and a `watch()`" now reads "`keys()` and a `watch()`" (#375).

## [2.48.1] - 2026-12-13

### Fixed

- `[bugfix]` On nats-server 2.9, `KeyValueBucket::keys()`/`listKeys()` with two or more key patterns,
  `watch()` with a `KeyWatchOptions` that replays the current values (the default instance, or
  `metaOnly: true`), `JetStreamContext::createConsumer()` and `createEphemeralConsumer()` now throw an
  `UnsupportedFeatureException` for `filter_subjects` instead of the server's plain `JetStreamException`.
  A 2.9 server does not know the plural `filter_subjects` field at all, so a `deliver_policy:
  last_per_subject` consumer create that sets it is refused by the server itself (400/`err_code` 10094,
  "consumer delivery policy is deliver last per subject, but optional filter subject is not set"), before
  the client's own reply check (#266, #361) can see that the field was dropped. The mapping lives in the
  shared consumer-create path (`JetStreamContext::requestConsumerChange()`), so it also covers
  `addConsumer()` and `createPushConsumer()`. Code and `err_code` stay 400/10094 either way, so a handler
  that checks `getErrCode() === 10094` or catches `JetStreamException` still works. The other delivery
  policy refusals under the same err_code (no filter at all; `opt_start_seq` already set or missing for
  `by_start_sequence`) are unrelated to a dropped field and still raise the plain `JetStreamException`
  (#371).

## [2.48.0] - 2026-12-13

### Added

- `[feature]` `KeyValueBucket::purgeDeletes(?int $olderThanSeconds = null, ?float $progressTimeoutSeconds = null)`
  removes the delete and purge markers that `delete()` and `purge()` leave in the bucket's stream, where a marker
  without a TTL stayed until `max_age` removed it, replayed by `keys()` and `watch()` and counted against `max_msgs`,
  `max_bytes` and the subject count (#368; nats.go and nats.java `PurgeDeletes()`). It replays the latest record of
  every key, headers only, as `keys()` does, and sends one `STREAM.PURGE` per key whose latest record is a `DEL`,
  `PURGE` or `Nats-Marker-Reason` marker, one at a time: `{"filter": <key subject>, "seq": <marker's sequence + 1>}`
  for a marker older than the threshold, `{"filter": <key subject>, "keep": 1}` for a younger one, which keeps the
  marker and removes the revisions under it. Records written after the replay are never removed (nats.go purges an
  old marker with the filter alone, which removes them too). The threshold is in seconds: `null` is 1800 (30
  minutes, nats.go's default), and `0` or a negative number removes every marker. The call returns the number of
  records removed (the sum of the server's `purged` counts), throws a refused purge without sending the rest, deletes
  its replay consumer before the first purge, and refuses a handle that fronts a mirror (made by `create()` with
  `mirror` or by `bind()`) with a `JetStreamException` before sending anything, since a purge of the origin does not
  reach a mirror.

### Fixed

- `[bugfix]` `KeyValueBucket::keys()`/`listKeys()` counted only live keys as progress of its replay: a delete or purge
  marker did not reset the stall clock, so a replay that went on delivering markers, and no live key, for longer than
  the progress timeout threw "Key enumeration stalled" although it was making progress (#368; six markers 0.1 s
  apart under `keys(0.25)` failed after 0.25 s). Every replayed record with readable metadata now counts, markers
  included. The "collected N key(s)" of that message now counts every record replayed so far, delete and purge
  markers included.

## [2.47.2] - 2026-12-13

### Fixed

- `[bugfix]` `KeyValueBucket::keys()`/`listKeys()` and `history()` created an ephemeral push consumer on the
  bucket's stream but only unsubscribed the deliver inbox when they finished, never deleting the consumer
  itself (#367). The server kept each one for its `inactive_threshold` (5 minutes) - also on every call to an
  empty bucket or a key with no records, where no subscription was ever made. On nats-server 2.15+, whose
  default `max_consumers` of 1000 per stream applies to KV streams too (`max_consumers: -1` does not lift it),
  the 1001st such call within 5 minutes on one bucket - and any `watch()` on it - failed with err_code 10026
  "maximum consumers limit reached", and so did every other client's consumer create on the same stream. Both methods
  now delete the consumer with a best-effort, fire-and-forget publish (no reply subject, never a request) once
  they are done, on every way out: the empty-bucket return, the normal return, and a thrown error (a stalled
  replay included). A failed delete (an invalid subject, a closed connection, a lost write) never changes what
  the call returns or throws; the 5-minute `inactive_threshold` stays as the fallback for a lost delete.
- `[bugfix]` `ObjectStoreBucket::streamChunks()` (the chunked download behind `get()`/`getToCallback()`)
  caught only `JetStreamException` around its own best-effort consumer-delete cleanup, unlike every other such
  cleanup in the codebase. That delete IS a request: a reply that never arrives throws a `TimeoutException`, and
  a closed connection a `ConnectionException`, neither of them a `JetStreamException`. Either one turned a
  download that had already received every chunk - and already handed them all to the caller's callback - into
  a failure. The catch now takes `\Throwable`, as `KeyValueBucket`'s own cleanup does (#367).

## [2.47.1] - 2026-12-11

### Fixed

- `[bugfix]` `Service::addEndpoint()` stored an endpoint subject the connection could not subscribe (whitespace,
  an empty token, or a `>` not used as a whole last token), and `Service::addGroup()`/`ServiceGroup::addGroup()`
  stored such a group name the same way: the error showed only at `start()` (the connection's `ProtocolException`,
  rolling back every other endpoint too) or, on a started service, at `addEndpoint()` itself (#359). The check now
  happens at the call that gives the subject or the name, before anything is stored, and throws an
  `\InvalidArgumentException` naming it and the reason: a bad subject no longer keeps a `Service` from ever
  starting. Catching `\InvalidArgumentException` around registration, as the docblock always promised, now
  actually sees it; code that caught the connection's `ProtocolException` there needs to catch
  `\InvalidArgumentException` instead. Wildcards (`svc.*`, `svc.>`) are still accepted everywhere they were.

### Testing & CI

- `[docs]` Three new `KeyValueBucketTest` tests pin the origin prefix of `keys()` and `watch()` on a
  cross-domain mirror handle (a `dst` bucket mirroring `src` under domain `HUB`): a single-pattern
  `keys()`, a two-pattern `keys()` and a two-pattern `watch()` each create their consumer with
  `filter_subject`/`filter_subjects` under `$KV.src.`, never `$KV.dst.`. `kvConsumerCreateConfigs()`
  takes a `$stream` parameter (default `KV_cfg`) so it can read a non-default bucket's own
  CONSUMER.CREATE requests, and `connectForWatch()`'s docblock now says it serves the keys() tests too.
  A new `invalidKeyPatterns()` row, `"a.>\n"`, pins the `\z` end anchor of `assertValidKeyPattern()`:
  with `$` in its place a pattern with one trailing newline would be accepted (#363).

## [2.47.0] - 2026-12-11

### Upgrade notes

- A consumer create that sets `pause_until` now throws an `UnsupportedFeatureException` when the server's reply
  does not carry the field (#360). This covers `createConsumer()`, `addOrUpdateConsumer()`, `addConsumer()`,
  `createEphemeralConsumer()` and the push variants. It happens against a server before 2.11, which used to create
  the consumer unpaused without a word, and on any release for a create-or-update of an existing consumer that has
  no pause, which the server leaves as it is. Change a pause with `pauseConsumer()`.

### Added

- `[feature]` The `consumer_pause` key of `FeatureSupport::REQUIREMENTS` (2.11), a JetStream API feature like
  `consumer_reset`, and `pause_until` among its config fields: `FeatureSupport::requiredVersion()` answers
  `"2.11"` for both (#360).

### Fixed

- `[bugfix]` `createConsumer(..., ['pause_until' => ...])` on a server before NATS 2.11 returned an unpaused
  consumer that delivered at once, instead of failing like every other version-gated config field (#266) does
  (#360). `pause_until` is now one of the config fields of `FeatureSupport::REQUIREMENTS` (2.11), and
  `pauseConsumer()`/`resumeConsumer()` are documented with the `consumer_pause` API feature (2.11): a server
  before that does not answer `$JS.API.CONSUMER.PAUSE` at all, so the call fails with the request timeout, as it
  already did. Also documented: a create-or-update of an existing consumer never changes its pause, on every
  release, which is the server's own rule, not a version gap.

## [2.46.0] - 2026-12-11

### Added

- `[feature]` KeyValue `keys()` and `listKeys()` take a key pattern or a list of them, and `watch()` takes a list as
  well as one pattern (ADR-8 revision 6; nats.go `ListKeysFiltered()`, `WatchFiltered()`) (#361). `keys(filter:
  'tenant.42.>')` lists only the keys under that prefix and replays only their latest records, where `keys()` used to
  replay every key's. `watch($handler, ['config.>', 'flags.*'])` follows both patterns with one ordered consumer, so
  their updates arrive in stream order, also after the consumer is recreated. The filter is the second parameter of
  `keys(?float $progressTimeoutSeconds = null, string|array $filter = '>')` and of `listKeys()`, which takes the same
  two parameters now, so a timeout passed by position keeps working: pass the filter by name. One pattern is sent as
  the consumer's `filter_subject`, as before; several as `filter_subjects`, which needs NATS 2.10+ (a server that drops
  the field fails the call with an `UnsupportedFeatureException`). Every pattern is checked before anything is sent:
  `*` and, as the last token only, `>` besides the key characters `[-/_=a-zA-Z0-9]`, no empty token. A bad pattern,
  and an empty list, fail with a `JetStreamException` without an err_code; an empty list is not taken as every key.
  This applies to `watch()`'s single pattern too, which used to be sent as it was: the server refused a malformed one
  (an empty token, a `>` before the end) with err_code 10052 after the request. Overlapping patterns are left to the
  server: it refuses some with err_code 10138, and which ones depends on its release (see the README).

## [2.45.1] - 2026-12-10

### Fixed

- `[bugfix]` `Service::start()` calls that overlap no longer leave subscriptions behind (#355). A `start()` called while
  another one was still subscribing subscribed discovery and every endpoint a second time, and `stop()` released only
  the set of the `start()` that ended last: the other set kept answering requests, discovery requests twice, until the
  connection closed. The likely case is a `start()` that was not awaited before `run()`. A `start()` called meanwhile
  now returns the running start's `Future` and subscribes nothing of its own. A `stop()` or `drain()` called while a
  `start()` is subscribing now waits for that start's `SUB` writes, then releases everything, so once both have ended
  the service is stopped and nothing of it is subscribed; it used to end first, with nothing to release yet, and the
  `start()` then left the service started. If that `start()` fails, its own caller gets the failure, not the stop. A
  `start()` called before a stop has ended returns at once and subscribes nothing, now also when that stop has nothing
  to release (a service that was not started): a `stop()` or `drain()` called and not awaited, then `start()`, used to
  start the service, since the stop ended before the `start()` ran. The service now stays stopped, as `start()`'s
  docblock and the README have said since #348: await the stop, then start again.

### Changed

- Internal: `Service::start()`'s rollback, `stop()` and `drain()` no longer wrap `unsubscribe()` in a `catch` that could
  not run (#355). `NatsConnection::unsubscribe()` does not throw on a connection that is not open (#116) nor on a failed
  `UNSUB` write (2.10.0): it releases the sid locally. The comment in `stop()` that said it throws when not open is
  gone. No behavior change.

### Testing & CI

- `[docs]` The three `ServiceTest` tests written for those catches are renamed to say where a failed `UNSUB` write is
  swallowed: `testStartRollbackCompletesWhenTheConnectionSwallowsAFailedUnsubWrite`,
  `testDrainCompletesWhenTheConnectionSwallowsAFailedUnsubWrite` and
  `testStopCompletesWhenTheConnectionSwallowsAFailedUnsubWriteAndFiresDone` (were
  `testStartRollbackSwallowsUnsubscribeFailureOnClosedConnection`, `testDrainSwallowsUnsubscribeWriteFailure` and
  `testStopSwallowsUnsubscribeWriteFailureAndStillFiresDone`), with their docblocks and `TESTS.md` entries (#355).

### Documentation

- `[docs]` The README paragraph on KeyValue revision conflicts, new in 2.44.0, said that on a replicated bucket the
  server's own error (err_code 10164) is in `getPrevious()`. That holds for `update()`, `delete()` and `purge()`.
  `createKey()` takes a 10164 as it takes a 10071: when its first attempt conflicts and the key exists, it throws
  `Key already exists` with no previous exception. Only a conflict on its second attempt, made after the re-read
  found a delete tombstone or nothing, has a previous exception: that attempt's 10071, with the server's 10164
  one level further down when the server replied 10164. The paragraph says so now, two unit tests assert the
  missing previous, and a third the whole chain of a 10164 on the second attempt (#352).
- `[docs]` README "Services Framework" said "Every endpoint subscribes in a queue group"; it now says "By default",
  since an endpoint with `null` or `''` subscribes without one (#355).

## [2.45.0] - 2026-12-10

### Added

- `[feature]` A queue group for a whole service or a group, as in ADR-32 (#350): `NatsClient::service()` and
  `Service::__construct()` take a `queueGroup` (`q` by default), and so do `Service::addGroup()` and
  `ServiceGroup::addGroup()`. A group's queue group overrides the service's; a nested group and an endpoint that set
  none take their parent's, and "no queue group" (`null` or `''`) passes down the same way, while a level that sets a
  name of its own keeps it. "Not set" is the new constant `Service::INHERIT_QUEUE_GROUP`, now the default of both
  `addGroup()` and both `addEndpoint()`; it contains whitespace, so it can never be a queue name. With nothing set
  anywhere every endpoint still subscribes in `q`, and an explicit `'q'`, `null` or `''` keeps its meaning. `$SRV.INFO`,
  `$SRV.STATS` and `statsSnapshot()` report the queue group each endpoint resolved to. The check of a queue group
  moved to the call that gives it: one that contains whitespace now throws an `\InvalidArgumentException` at
  `service()`, `new Service()`, `addGroup()` or `addEndpoint()`, before anything is stored, where it used to fail with
  a `ProtocolException` ("Queue group must not contain whitespace") at `start()`'s `SUB`, and, since 2.44.2, at
  `addEndpoint()` on a started service.

## [2.44.2] - 2026-12-10

### Fixed

- `[bugfix]` `Service::addEndpoint()` (and `ServiceGroup::addEndpoint()`) on a started service subscribes the endpoint
  before it returns, as ADR-32 (revision 6) and nats.go's `AddEndpoint()` do (#348). It used to only store it: `$SRV.INFO`
  and `$SRV.STATS` listed the endpoint at once while nothing subscribed its subject, so requests to it got
  "No responders" until the service was stopped and started again. When that subscribe throws (a subject the client
  refuses, a closed connection), `addEndpoint()` now throws it and the endpoint is not added, where a dead endpoint
  used to be listed. In the same lines: an endpoint added while `start()` is subscribing is subscribed by that
  `start()` (it used to be left out); a late subscribe that `stop()` or `drain()` overtakes releases its own sid
  (it used to stay subscribed while the service was stopped, and be subscribed twice by the next `start()`); an
  unsupported handler makes `addEndpoint()` throw before anything is stored (the endpoint used to stay listed, its
  subject taken, and `start()` subscribed it); and an endpoint on a subject of digits only, such as `123`, no longer
  makes `start()` fail with a `TypeError`.

## [2.44.1] - 2026-12-10

### Fixed

- `[bugfix]` The `$SRV.INFO` and `$SRV.STATS` discovery replies sent JSON `null` for a service's
  `description` and an endpoint's `queue_group` and `last_error` when unset, instead of the empty
  string ADR-32 requires for all three fields. async-nats 0.53.0's service types refuse to decode
  such a reply (`invalid type: null, expected a string`) for a service with default settings.
  `encodeDiscoveryPayload()` now sends `''` wherever the payload has one of these three keys set to
  `null`, so a consumer that used to check for `null` now gets `''` instead; `statsSnapshot()`, the
  public PHP API, is unchanged and keeps returning `null` (#349).

## [2.44.0] - 2026-12-10

### Added

- `[feature]` `ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT` (10164, nats-server
  `JSStreamWrongLastSequenceConstantErr`, `400 wrong last sequence`; nats.go
  `JSErrCodeStreamWrongLastSequenceConstant`): the refusal a replicated stream sends from nats-server 2.11 on when a
  write with `Nats-Expected-Last-Subject-Sequence` arrives while another write to the same subject is still being
  proposed. `STREAM_WRONG_LAST_SEQUENCE` (10071) has a docblock now as well. `JetStreamContext::publish()` with
  `expectedLastSubjectSequence` passes either code on unchanged, as its docblock and the README now say (#347).

### Fixed

- `[bugfix]` A revision conflict on a replicated KeyValue bucket (`num_replicas` above 1) has the same err_code as on
  a single replica (#347). nats-server 2.11+ refuses a compare-and-set that races another write to the same key with
  err_code 10164 instead of 10071, and the client knew only 10071: `createKey()` passed such a 10164 on instead of
  re-reading the key, so a lost race came out as the server's `wrong last sequence` and not as
  `Key already exists: KEY`, and a create over a delete tombstone that met a 10164 was not tried again; `update()`,
  `delete()` and `purge()` with an expected revision passed it on, so a caller checking
  `getErrCode() === ApiErrCode::STREAM_WRONG_LAST_SEQUENCE` missed part of the conflicts. Measured on a three-node
  cluster with 20 concurrent writers per call: on 2.11.17, 2.12.15, 2.14.10 and 2.15.3 each of these calls had losers
  that got 10164 (`createKey()` 18 to 39 of 57 over three rounds, the others 3 to 11 of 19); on 2.10.29, and on an
  R1 bucket of every release, none did. A 10164 is now thrown again as a `JetStreamException` with the same message,
  code 400 and err_code 10071, and the server's error as `getPrevious()`: `update()`, `delete()` and `purge()` throw
  that, and `createKey()` re-reads the key as after a 10071. A 10071 and every other error pass as they came. A
  caller that matched 10164 by its number reads it from `getPrevious()` now. `createKey()`'s second attempt, against
  the tombstone's revision (or 0 when the re-read finds nothing), now turns a conflict into the same
  `Key already exists: KEY` error (400 / 10071) with the server's error as the previous, where it used to pass the
  server's `wrong last sequence: N` on, on every bucket. `createKey()` still makes one re-read and one second attempt,
  as before. README: the KeyValue section's paragraph on revision conflicts.

## [2.43.0] - 2026-12-05

### Added

- `[feature]` The account a connection is bound to, and the connection's id and address as the server sees them
  (#343): `NatsClient::remoteAccount()` (INFO `remote_account`; `$G` on a server without accounts),
  `isSystemAccount()` (`acc_is_sys`), `clientId()` (`client_id`, the `cid` of `connz`, `$SYS` events and the server
  log) and `clientIp()` (`client_ip`), with the same on `NatsConnection` and as new last constructor parameters and
  properties of `ServerInfo` (`remoteAccount`, `isSystemAccount`, `clientId`, `clientIp`; null or false when missing,
  of the wrong type, empty, or for `client_id` not a positive integer). nats-server 2.12+ sends the account only in
  the INFO that answers CONNECT (`connect_info: true`), right after the first PONG: against an older server the
  account stays null and false. `connect()` does not wait for that INFO; when it comes in a later read than the PONG,
  the account is known after the next read, which `flush()` makes sure of, as nats.go v1.55.0 documents for
  `RemoteAccount()`. The later INFOs of a connection (cluster topology, lame duck mode) carry no account fields and
  keep the account (and the system-account flag) as it was, while every other field, the id and address included,
  follows each INFO; a new connection, a reconnect included, starts over at null and false, so a reconnect into
  another account shows. Only an INFO read after CONNECT that answers it sets the account: an account in a
  greeting, which is read before CONNECT (in plaintext before a TLS upgrade), is not taken. README: "Headers and
  Server Info" and the async INFO paragraph.

### Testing & CI

- `[docs]` New `ServerInfoAccountTest` (the four fields read and refused, the account in the PONG's read and in a
  later one, kept across topology and lame-duck INFOs, a reconnect to another account and to a server before 2.12,
  an account in a greeting not taken, the id and address per INFO) and the live `ConnectionAccountIntegrationTest`
  (`$G` on the main fixture in both stages, `ORIGIN` and `TARGET` on `nats-accounts`) (#343).
- `[docs]` PHPStan 2.4.0, which CI resolves fresh (the repository pins no `composer.lock`), reported 6 errors in
  unchanged code; 2.3.7 reported none. Added `phpstan/amp.stub`, a `stubFiles` entry read only by PHPStan, tagging
  `Amp\async()`'s closure `@param-later-invoked-callable`: Amp queues it with `EventLoop::queue()` instead of
  calling it at once, so without the tag PHPStan carried a property check narrowed just before the `async()` call
  into the closure and reported the closure's own, later, re-check of that property as always true/false (three of
  the six, all in code that correctly re-checks a property a concurrent `close()` can have nulled since). At
  `JetStreamContext.php`'s two `armHeartbeatWatchdog()` call sites, `if ($idleHeartbeatNs !== null && $state !==
  null)` became `if ($state !== null)`, since `$state` is non-null exactly when `$idleHeartbeatNs` is, and 2.4.0's
  stricter analysis made the first half redundant for it; no behaviour change. In `NatsConnection`'s constructor,
  the arrow function assigned to the readonly `$messageResponder` became a call to a new private method,
  `publishReply()`, which 2.4.0's readonly-property analysis no longer reports as read while uninitialized; no
  behaviour change (#345).

## [2.42.1] - 2026-12-01

### Changed

- Internal: `NatsConnection` kept a request in flight on the shared reply inbox in four arrays keyed by its token
  (`$muxWaiters`, `$muxWakes`, `$muxSubjects`, `$muxRefusals`), and a watched pull's publish in three keyed by its
  sid (`$publishRefusalWatches`, `$publishRefusals`, `$publishRefusalCallbacks`). Each is now one record, `MuxRequest`
  and `PublishRefusalWatch` (both `@internal`), in one array, `$muxRequests` and `$publishRefusalWatches`. Each side
  also keeps a map from a subject to the records an -ERR for it can still refuse (`$muxRequestsBySubject`,
  `$publishRefusalWatchesBySubject`), so a "Permissions Violation for Publish" -ERR finds them with one lookup instead
  of a scan of every request and every watch in flight (#291). A record leaves its map when it is refused, when it ends,
  or, for a `requestMany()`, at its first reply (#258). No public API or wire-format change. The one change in
  behavior is on a path the library does not take: `watchPublishRefusal()` called again for a sid that is already
  watched now starts a new watch, unrefused and with only the new callback. Before, it kept the earlier refusal, and
  the earlier callback too when no new one was given.

### Testing & CI

- `[docs]` The unit tests that read the request and pull bookkeeping by reflection read the new records and maps,
  and still fail when a request or a watch leaves its record or its listing by subject behind (#291). New tests:
  `RefusedRequestTest::testARequestFailsWithTheFirstRefusalOfItsSubject` and
  `testARequestThatEndsLeavesAnotherRequestToItsSubjectRefusable`, and
  `RefusedPullTest::testAWatchThatEndsLeavesAnotherWatchOnItsSubjectRefusable` and `testASidWatchedAgainIsWatchedAfresh`.

- `[docs]` The `nats-214` fixture runs with the `js_ack_fc_v2` feature flag (`build/nats/nats-214.conf`), so the
  second `composer test:e2e` integration stage runs the whole suite on the v2 JetStream ack and flow-control subjects,
  which nats-server sends by default from 2.16 (ADR-53), while the 2.12 stage keeps the v1 form (#338). A new live
  test, `ClientParityIntegrationTest::testMessageMetadataAndStreamSequenceOfReadTheV2AckSubject`, checks every field
  that `messageMetadata()` and `streamSequenceOf()` read from the v2 subject, on a delivery whose fields all differ.
  It skips on a server that sends the v1 form, and the 2.14 stage fails on that skip.
- `[docs]` New `nats-accounts` fixture (an ORIGIN account running JetStream and a TARGET account, with none of its
  own, that imports it, port 14233) in `docker-compose.yml` (`build/nats/accounts.conf`, the README's "Account
  imports" `accounts { }` block); `scripts/wait-for-nats-services.sh` also waits for its monitoring port. New
  `JetStreamAccountImportIntegrationTest`, through the import: TARGET's default context gets no responders and the
  prefix context ORIGIN's account info; `fetchBatch()` of 5 and a finite pull consume of 3; `ackSync()` and `ack()`
  confirmed on ORIGIN's consumer; a KV bucket's `keys()`, `history()` and `getAll()`; a multi-chunk Object Store
  object written and read back; a `watch()`, an ordered consumer and both push-consumer shapes; an ordered consumer
  over 300 16 KB messages; a KV `put()` and a `publish()` read back by ORIGIN's client. It skips when the fixture
  is not running. New `AccountImportConfigDocsTest` keeps the README's block and the fixture's config equal.

### Documentation

- `[docs]` README "JetStream Message Metadata": `messageMetadata()`, `streamSequenceOf()`, the fields of
  `JsMessageMetadata`, and that `domain` is null for a server without a JetStream domain and for every delivery in
  the v1 form, whatever the server's domain: every server before 2.14, and 2.14 and 2.15 unless `js_ack_fc_v2` is on
  (#338). The `$domain` docblock says the same.

## [2.42.0] - 2026-11-30

### Added

- `[feature]` Opt-in fast-ingest uploads for Object Store (#327, step 2 of #321): `ObjectStoreBucket::putFast()` and
  `putStreamFast()` store an object as `put()` and `putStream()` do, but upload its chunks as one fast-ingest batch
  (ADR-50, NATS server 2.14+): every chunk but the last is added and the last one commits the batch, in gap mode
  `fail`. Each takes its twin's parameters, then `fastPublisher()`'s `flow`, `maxOutstandingAcks` and `ackTimeoutMs`
  with the same names, defaults and ranges; one out of range fails the upload before anything is sent. The handle's
  upload window does not apply (the batch's flow control sets the pace); `putStreamFast()` holds one chunk back so that
  the last chunk is the commit, and holds about one chunk besides the producer's block. An empty object sends no batch.
  The batch's notices go to the client's `errorListener`. A failed upload ends its batch with `FastPublisher::settle()`,
  then purges the new NUID's chunks once and throws its own error (a producer's exception included); a server that
  does not answer costs up to twice the ack timeout. A bucket without the flag fails with a `JetStreamException`
  (400, err_code 10205, the server's error as its previous) that names the bucket and the ways to set the flag; a
  server before 2.14 fails with an `UnsupportedFeatureException`, and the chunk it stored as a plain publish is purged.
  The meta step is `put()`'s (#325). The flag: `ObjectStoreConfig::$allowBatched` (new last constructor parameter,
  default `false`, sent as `allow_batched` only when `true`, since a 2.12 server refuses the field whatever its value)
  for a new bucket, and `ObjectStoreBucket::enableFastIngest()`, a read-modify-write of the stream config as `seal()`
  does, for an existing one (`UnsupportedFeatureException` on 2.10 to 2.12, the stream unchanged). New
  `ApiErrCode::BATCH_PUBLISH_DISABLED` (10205). `put()` and `putStream()` are unchanged. README: a new "Object Store
  Fast-ingest Uploads" section, a row in the version table; the "Not yet implemented" note is gone.

### Documentation

- `[docs]` `ObjectStoreBucket::lookupExisting()` has one docblock instead of two stacked ones, saying that the lookup is
  awaited before the new meta record is written (#325) and that every `NatsException` maps to null; the purge docblock
  that sat above `collectAckSequences()` is on `purgeChunks()`; `fastPublisher()`'s `onError` line names `settle()`
  beside `add()`, `commit()` and `close()` (#327).

## [2.41.0] - 2026-11-30

### Added

- `[feature]` `FastPublisher::settle()` ends a fast-ingest batch and returns the server's word on it as the new
  `FastBatchEnd` (`pubAck`, `failure`, `nothingSent()`), also after a call that closed the publisher without that word:
  an ack timeout, or a read that failed while the first `add()` or the commit waited (#326). It is the one call that
  works on a closed publisher. An end the publisher knows already (the commit's PubAck, or the error or the PubAck a
  failed call threw) is returned without sending anything; a publisher that never sent a message returns
  `nothingSent()` and sends nothing, not even a SUB. Otherwise `settle()` subscribes the control inbox again when it
  was released, sends an EOB commit at the next batch sequence to the subject of the batch's first message, and waits
  up to the ack timeout, without pings, for the reply that ends the batch: a flow ack, a gap or a refused message does
  not end that wait, in either gap mode. `failure` is null when the PubAck counts every message sent (the batch
  sequence of the commit it answers, or of the EOB commit it answers minus one), and otherwise the exception `add()` and
  `commit()` throw for that end. Only a missing answer throws: a `TimeoutException` after the ack timeout, the
  subscribe's `ConnectionException` on a client that is not connected, the error of a read that failed while it
  waited, or the server's rejection of the control inbox it subscribed again (a `SubscriptionLimitException` or a
  `ConnectionException`; a rejection of an earlier subscription does not count); the inbox is released, and
  `settle()` may be called again, with a new EOB commit at the next batch sequence. When it returns, the server has
  handled every message the publisher sent and the publisher sends nothing more, so a caller can clean up what the
  batch stored without waiting out the server's idle abandonment. It does not promise that the server's batch has
  ended: a check the server makes before a message reaches the batch can answer the EOB commit with an error and leave
  the batch open until the server abandons it. A `settle()` made while another call runs is refused like the others,
  and the refusal now reads "another add(), commit(), close() or settle() is still running".

### Testing & CI

- `[docs]` Tests and catalog entries brought in line with #265, which removed the lame-duck auto-failover (#317).
  `NatsConnection_7MutationTest::testLameDuckDoesNotFailoverWithSingleServerPool` keeps its name - still true of
  every pool size - but its docblock, comments and `TESTS.md` entry no longer name the gone `>= 1` mutant.
  `recoverConnection()`'s re-entrancy guard comment now says no known path reaches it since #265, and its two
  tests are renamed `testALameDuckInfoBehindTheReconnectPongIsAppliedAndTheRecoveryCompletes` and
  `testALameDuckInfoDuringTheReplayPollIsAppliedAndTheRecoveryCompletes` to say what they pin now. README item 9's
  "Verified by" adds `LateTransportReadTest` for the "connection replaced meanwhile" half, next to
  `LameDuckChunkRemainderTest` for the close half. `OperationRecoveryCompletionTest`'s `origins()`/`trigger()`,
  left with a single value, are gone, folded into the three tests they fed; comments elsewhere that still gave the
  failover as a reason are dropped or reworded. New
  `OperationReadReconnectTest::testARequestManyWhoseReadMeetsTheApplicationsOwnCloseReturnsWhatItCollected` covers
  `requestMany()`'s "connection closed for good" exit in `requestManyInternal()` with a `disconnect()` and a
  `drain()`, which lost its only tests with the failover's. New
  `ServerErrorKeepingConnectionTest::testAnErrCoalescedBehindTheHandshakePongFailsConnectEvenOneThatKeepsTheConnectionOpenAtRuntime`
  covers `dispatchFrames()`'s `$reportServerErrors` default at `connect()`.
- `[docs]` `ObjectStoreBucketTest::testObjectStoreKeepsTheDefaultUploadWindow` pins `JetStreamContext::objectStore()`'s
  own default upload window to `ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW` (#333): until now nothing failed when that
  default changed, even though it is how every README example gets an Object Store handle. Also corrects what
  `ObjectStoreBucket_1MutationTest` said about the upload-window mutants: the two in-loop-flush docblocks and their
  inline comments called the `GreaterThanOrEqualTo` mutants equivalent, but the window-failure tests of
  `ObjectStoreBucketTest` kill them, as #332's review measured; the comments now name those tests instead. The same file
  wrongly called `putStream()`'s two chunk-size-gate `>` mutants equivalent for the same reason; a new test,
  `testPutStreamPublishesWholeChunksBeforeAProducerFailure`, kills them by failing the producer before the trailing
  flush can re-emit a chunk a `>` gate left unpublished. No change to `src/`.
- `[docs]` `FastPublisherTest::testACommitOrACloseWhileAnAddRunsIsRefused` is now
  `testACommitACloseOrASettleWhileAnAddRunsIsRefused`: it also makes a `settle()` while the `add()` runs, and checks
  the refusal's new wording (#326). `testANoRespondersStatusAnsweringTheCommitNamesTheCommitsSubject` also checks the
  message of the exception's previous, whose line #326 touched.

### Documentation

- `[docs]` `FastBatchException`'s class docblock names the checks the server makes before a message reaches the batch
  (a sealed stream, a server or account limit, a message over the stream's `max_msg_size`, batch publishing disabled on
  the stream) among the refusals that end a batch in gap mode `fail`, as they do since 2.40.3 (#326).
- `[docs]` README "Fast-ingest Batch Publish" and the `FastPublisher` docblock: the 10 seconds after which the server
  abandons an idle batch are the default of its `jetstream { limits { batch { timeout } } }` setting, and the 1,000
  batches per stream and 50,000 per server the defaults of `max_inflight_per_stream` and `max_inflight_total` in the
  same block, with links to nats-server's source (#326).

## [2.40.4] - 2026-11-30

### Fixed

- `[bugfix]` A `requestMany()` that has already collected a reply on its inbox no longer ends early when another
  `-ERR 'Permissions Violation for Publish to "<subject>"'` for its subject is read afterward - a bug since 2.30.0,
  when that `-ERR` first started ending the collection. A reply is proof that this request's own publish, made once,
  got through, so the `-ERR` necessarily answered another publish to the same subject - a plain `publish()` by
  another fiber, say - and more replies may still be coming. The collection now goes
  on to its usual end: `maxResponses`, the stall interval, the total timeout, a 503, or a connection close; the
  `-ERR` still reaches the error listener as before. Measured live against nats-server 2.12.15, 2.14.10 and 2.15.3: a
  two-responder `requestMany()` whose subject is refused between the two replies returned only the first, at
  0.802-0.804 s, where it now returns both, at 1.501-1.503 s. A `requestMany()` that has collected nothing yet is
  still refused by such an `-ERR`, as before, with a `PermissionViolationException`. One answered by a 503 (no
  responders) read behind an `-ERR` for its subject in the same chunk now returns `[]` without throwing, as any
  no-responders scatter does: the 503 shows that its publish got through (#258).

## [2.40.3] - 2026-11-30

### Upgrade notes

- `FastPublisher` (#330): a message the server refuses before it reaches the batch (a sealed stream, a server or
  account limit, a message over the stream's `max_msg_size`, batch publishing disabled) no longer ends the call with a
  bare `JetStreamException` carrying the server's err_code. In gap mode `fail` the call now waits for the PubAck that
  ends the batch and throws a `FastBatchException` whose `pubAck` carries it; the server's error (for instance 10054)
  is its previous exception, no longer the top-level err_code. A `catch (JetStreamException)` still catches it; code
  that reads `getErrCode()` of the thrown exception reads it from `getPrevious()` now. When nothing follows the
  refused message, the PubAck comes with the call's first ping, a third of the ack timeout later (3.3 s at the default
  10 s). In gap mode `ok`, `commit()` now returns the batch's PubAck, and `onError` receives the refusal.

### Fixed

- `[bugfix]` `FastPublisher` took every control reply without a `type` for the end of the batch (#330). An error
  PubAck that answers an appended message comes from a check the server makes before the message reaches the batch (a
  sealed stream, a server or account limit, a message over the stream's `max_msg_size`, batch publishing disabled),
  and the server keeps the batch open: in gap mode `ok` it stored the messages after the refused one and committed,
  while `commit()` threw the error and the publisher was closed; in gap mode `fail` the exception had no count. Such an
  error is now a refused message, as an `err` notice is: in gap mode `ok` it reaches `onError` with its batch sequence
  (from the reply subject; the body's `seq` is 0) and the batch goes on, and in gap mode `fail` it ends the batch with
  the PubAck, as the class docblock and the README promised. Two err_codes still end the batch in both modes, because
  the server has dropped it: 10208 (the batch is unknown) and 10185 (a `Nats-Required-Api-Level` the server does not
  meet). An error answering the first message, the commit, an EOB commit or a ping still ends the call. Measured on
  nats-server 2.14.10 and 2.15.3.

### Documentation

- `[docs]` Two corrections to the docs 2.38.0 shipped with its readers, and one example that uses them (#318).
  - `StreamInfo::clusterName()`'s docblock said that a single server sends no `cluster`: it sends `cluster` with its
    `leader` only, without a `name`, so the reader answers null there, as before.
  - `TESTS.md` and the comment on `SubjectTest`'s rows said that k1 and k2 pin that the tokens after a `*` of the
    filter are still compared: only k1 does (`*.bar` does not take `foo.baz`); k2 is the positive row beside it.
  - The README's `onConsumerCreated` example reads `$info->numPending()` instead of the raw payload.

## [2.40.2] - 2026-11-30

### Upgrade notes

- A stalled `FastPublisher::add()` whose reconnect takes longer than the ack timeout now ends with a
  `TimeoutException` at the ack timeout and closes the batch (#322). From 2.39.0 to 2.40.1 the call threw the server's
  fatal `-ERR` (or the connection's error) at the end of one wait, a third of the ack timeout, and left the batch open
  with the call's message in it. A stalled `add()` whose client reconnects within the ack timeout now returns once the
  ack arrives instead of throwing, and a nonfatal `-ERR` read in a stall goes to the `errorListener` instead of failing
  the call.

### Fixed

- `[bugfix]` A `FastPublisher::add()` that fails with the batch left open no longer has its message in the batch
  (#322; `fastPublisher()` shipped in 2.39.0). A stalled `add()` has sent its message, which keeps its batch sequence,
  but a read that failed in the stall (a fatal `-ERR` such as `Stale Connection`), or a ping that could not be sent
  there (a reconnect buffer that is full or off), failed the call and left the batch open, so the message counted
  although its `add()` threw. An appended message that could not be sent, which is not in the batch, fails the same
  way (`ConnectionException: Connection is not open`), so a caller who sent the message again after such a failure
  stored the stalled one twice, and one who never did lost the other. A stalled `add()`, and the wait for the PubAck
  of a batch the server is ending, now wait on across a reconnect, as Orbit v0.4.0's `FastPublisher` does: a read
  that fails while the client reconnects, or after it has reconnected, does not end the call; while the client is not
  open the wait sits out the rest of each wait segment instead of reading again at once (with `waitForReconnect:
  false` a read fails at once, and reading again at once would keep the event loop too busy for the reconnect to
  run); a ping that cannot be sent while the client reconnects is skipped, and the next one, after the reconnect,
  recovers an ack lost with the old connection. A nonfatal `-ERR` read in a stall goes to the error listener, as in a
  pull consumer run. A client closed for good (reconnect off or given up, `disconnect()`) closes the batch and fails
  the call with its error. The ack timeout still bounds the whole wait. A failed `add()` now leaves the batch open
  only when its message could not be sent or the control inbox could not be subscribed, neither of which puts the
  message in the batch, and, with `slowConsumerErrorsFailOperations` or `handlerErrorsFailOperations` on, when another
  subscription's overflow or failing handler is read in the stall, with the call's message in the batch. A commit
  whose ping cannot be sent now closes the publisher, as a failed read there does: in 2.39.0 it threw and left the
  publisher open, contrary to the README. The README's "A call that fails", the new "A stall across a reconnect"
  bullet and the `FastPublisher` docblocks say, for each failure, whether the call's message is in the batch.

### Testing & CI

- `[docs]` `FastPublisherTest` (#322): `testAFatalErrInAStallWaitsOnAcrossTheReconnectForTheAck` and
  `testAReadThatFailsWhileAnEndingBatchWaitsForItsPubAckWaitsOnAcrossTheReconnect` replace
  `testAReadThatFailsInAStallLeavesTheBatchOpenForTheNextCall` and
  `testAReadThatFailsWhileAnEndingBatchWaitsForItsPubAckLeavesTheWaitToTheNextCall`, which pinned the old
  behaviour. Seven new tests run over `ReconnectingTransport`: a reconnect that outlasts one wait, `waitForReconnect:
  false`, a reconnect that gives up, a nonfatal `-ERR`, `reconnectBufferSize: 0` with a ping skipped, a reconnect that
  outlasts the ack timeout, and a commit whose ping cannot be sent. All nine fail on 2.39.0. Two more pin the edges:
  a client closed for good while a stall with `waitForReconnect: false` sits out its wait closes the publisher (fails
  on 2.39.0), and an overflow that `slowConsumerErrorsFailOperations` makes fail operations still fails a stalled
  `add()` with its message in the open batch (as on 2.39.0).
- `[docs]` `FastIngestIntegrationTest::testAServerBefore214StoresTheFirstMessageAsAPlainPublish` registers its second
  stream for `tearDown()` before it creates it (#322). A default 2.10 or a non-strict 2.11 server creates that stream
  without `allow_batched` before the reply check throws, so the test left it on the server: run against nats-server
  2.10.29 and 2.11.17, 2.39.0's test left one stream each, and the new one none. No CI stage runs those releases.
- `[docs]` `FastIngestIntegrationTest` decides which tests run by the API level `$JS.API.INFO` reports (4 from 2.14
  on) instead of the deprecated `FeatureSupport::serverIsOlderThan()` (#322), as the other version-dependent live
  tests do since 2.37.0. On 2.10.29 (no level) and 2.11.17 (level 1) the same five tests skip as before.

### Documentation

- `[docs]` README "Fast-ingest Batch Publish", "Older servers": a default 2.10 or a non-strict 2.11 server has
  created the stream without `allow_batched` by the time `createStream(..., ['allow_batched' => true])` throws its
  `UnsupportedFeatureException`; inspect it before you change or delete it (#322).

## [2.40.1] - 2026-11-30

### Fixed

- `[bugfix]` `ObjectStoreBucket::put()` and `putStream()` no longer purge the new upload's chunks when the publish of
  its meta record times out or loses its connection (#325). Such a failure says nothing about the meta: when the
  server had stored it, the meta named chunks the client had just purged, `get()` of the name failed with
  `Incomplete object download: expected 4 chunks, received 0`, and the previous revision's chunks were named by no
  meta, also after a successful retry. Measured on nats-server 2.10.29, 2.12.15 and 2.15.3 with a proxy that swallowed
  the meta's answer, or the answer and the connection. The `TimeoutException` or `ConnectionException` now goes
  through as it is and nothing is purged: the outcome is unknown (`info()` says which revision the name holds), and
  chunks that no meta names may be left behind. A meta the server refuses, a no-responders 503, a permission refusal
  and a meta that cannot be encoded still purge the new chunks, as does any failure before the meta.
- `[bugfix]` A purge or a lookup of the previous revision that fails no longer fails a write that was stored (#325).
  `put()`, `putStream()` and `delete()` ignored only a `JetStreamException` of that best-effort cleanup: a purge whose
  answer was lost made `put()` throw a `TimeoutException` for an object that was stored and whose old chunks the
  server had purged, and a lost lookup made it throw for an object that was stored, leaving the old chunks behind.
  Every `NatsException` of the purge and the lookup is now ignored; a lookup that fails purges nothing.
- `[bugfix]` `delete()` and an overwrite with an empty object purge the previous revision's chunks (#325). The lookup of
  the previous revision ran alongside the write and was awaited after the new meta, so with no chunk to upload first
  its request reached the server after the tombstone or the new meta and read that record: `delete()` left the
  deleted object's chunks in all 60 rounds measured (20 each on nats-server 2.10.29, 2.12.15 and 2.15.3), an empty
  `put()` in 59 of 60. The lookup still starts where it did and overlaps the chunk upload, and is awaited before the
  meta is written; `delete()` pays one round trip for it, as nats.go's `Delete`, which reads first, does.

## [2.40.0] - 2026-11-30

### Added

- `[feature]` An opt-in upload window deeper than 16 for the Object Store's `put()` and `putStream()` (#328): the
  number of chunk publishes an upload keeps in flight is now a setting of the bucket handle,
  `JetStreamContext::objectStore(string $bucket, int $uploadWindow = 16)` and the new last constructor parameter
  `ObjectStoreBucket::__construct(..., int $uploadWindow = ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW)`. It takes 1 to
  `ObjectStoreBucket::MAX_UPLOAD_WINDOW` (64); any other value is refused with a `JetStreamException` that names the
  range and the value, before anything is sent. The default stays 16 (`ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW`),
  so nothing changes for a caller who leaves it alone. A deeper window pays at longer round trips (64 MiB through
  `putStream()` at +20 ms: 0.950 s at 16, 0.348 s at 64) and is the only upload speed-up on servers before 2.14. Each
  chunk in flight costs about 4.5 times the chunk size of PHP memory (measured: +9.0 MiB at 16 and +36.1 MiB at 64
  with 128 KiB chunks); for `put()` that comes on top of the object itself. The README's "Upload window" part has
  the measured table. `putStream()`'s docblock now gives that measured cost instead of "roughly chunkSize plus the
  pipeline window".

### Testing & CI

- `[docs]` Two new guard tests in `RefusedDirectGetBatchTest` cover a `LogicalAndAllSubExprNegation` mutant of the
  publish-wait check in `JetStreamContext::directGetBatch()` that Infection's local run found escaping (#320,
  review of #310): it passed the whole unit suite, since no test staged a batch whose end-of-batch marker and a
  refusal of the subject arrive in the same chunk while the call's own PUB write is still held, or a stall while
  that write is held and nothing answers at all. Both pass on 2.38.0's code as well (before #310): they are guards,
  not regression tests.

## [2.39.1] - 2026-11-30

### Upgrade notes

- Every inbox JetStream subscribes to starts with `NatsOptions::inboxPrefix` now (#283). With the default prefix,
  `_INBOX`, no subject changes. A connection with a custom `inboxPrefix` whose subscribe grants or account exports
  reach the JetStream inboxes by their old names (`_INBOX.JS.*`, `_INBOX.KV.*`) has to grant or export `<prefix>.>`
  instead. `<prefix>.*.*` is not enough: it covers the request inbox, `<prefix>.<id>.*`, but not
  `<prefix>.JS.FETCH.<id>` or `<prefix>.JS.PULL.<id>.*`. Until the grant covers them, `request()` works,
  `fetchBatch()`, `fetchNext()` and `directGetBatch()` throw a `ConnectionException` at once and
  `pullConsumer()->handle()` a `JetStreamException`, each naming the subject; `keys()` and `history()` throw a
  `JetStreamException` "... stalled: no progress" once their progress timeout is over; and a `watch()`, an ordered
  consumer or a push subscription without a `deliverSubject` receives nothing, the violation ("Permissions Violation
  for Subscription to ...") reaching the error listener only.

### Fixed

- `[bugfix]` JetStream's reply and delivery inboxes follow `NatsOptions::inboxPrefix`, as the request inbox always
  did (#283): `<inboxPrefix>.JS.FETCH.<id>` for `fetchBatch()` and `fetchNext()`, `<inboxPrefix>.JS.PULL.<id>.*` for
  `pullConsumer()->handle()`, `<inboxPrefix>.JS.DGET.<id>` for `directGetBatch()` and `directGetLastForSubjects()`,
  `<inboxPrefix>.JS.PUSH.<id>` for `subscribePushConsumer()` and `subscribeEphemeralPushConsumer()` without a
  `deliverSubject`, `<inboxPrefix>.JS.ORD.<id>` for `subscribeOrderedConsumer()` (its first subscription and every
  recreate) and the `watch()` of KeyValue and Object Store, `<inboxPrefix>.KV.KEYS.<id>` for `keys()` and
  `<inboxPrefix>.KV.HIST.<id>` for `history()`. Each of them started with a fixed `_INBOX.` literal, so a user who
  may subscribe only under its own prefix (`permissions: { subscribe: { allow: ["acc.>"] } }`, `inboxPrefix: 'acc'`)
  could not fetch, pull, read a Direct Get batch, list keys, read a key's history, or receive anything on a watch, an
  ordered consumer or a push subscription, and an account import had to export four `_INBOX.*` prefixes that every
  client of the library shares, which handed the exporting account's own deliveries to the importing account as well.
  One grant of `<prefix>.>`, or one stream export of `<prefix>.>` per importing account, now covers them all. The
  pull consumer's permission error names the wildcard in use, `"<inboxPrefix>.JS.PULL.>"`, in place of
  `"_INBOX.JS.PULL.>" (or the configured inbox prefix)`. Strictly a `[bc-break]` for a setup with a custom prefix
  whose grants or exports name the old subjects (see the upgrade note), flagged `[bugfix]` per the note above: the
  option failed at the one job it is set for. The README's option table, Request/Reply (what to grant) and "Account
  imports" (one prefix export in place of the four) say so.

### Testing & CI

- `[docs]` New `testAddressesWhoseHostAndPortJoinToTheSameTextAreTwoServers` in `DiscoveredServerCredentialsTest`
  (#306): a guard that `serverAddressKey()` keeps the `:` between the host and the port, so two different
  `host:port` pairs whose digits would otherwise join to the same text, `n1:14222` and `n11:4222`, stay two pool
  entries. Catches the `:` of an address key dropped or moved in front of the host (#315).
- `[docs]` New `JetStreamInboxPrefixTest` (#283): over the scripted JetStream servers, each of the nine places that
  makes a JetStream inbox (fetch, pull consumer, Direct Get batch, durable and ephemeral push, ordered consumer and its
  recreate, KV watch, `keys()`, `history()`), with the prefix `acc` and with the default, asserting the whole subject
  by pattern, the subscription the client writes and, for a push delivery, the `deliver_subject` of the consumer it
  creates. Each of them fails with `acc` when its own site is left on the `_INBOX.` literal.
  `PullPipelineTest::testPermissionRejectedPullInboxFailsFastInsteadOfSpinning` runs with both prefixes and pins the
  new wording. New live `InboxPrefixIntegrationTest`, over the new user `prefixed-user` of `build/nats/userpass.conf`,
  who may subscribe under `acc.>` only: the seven calls that failed for such a user, each of which fails without this
  change.

## [2.39.0] - 2026-11-30

### Added

- `[feature]` Fast-ingest batch publish (ADR-50, NATS server 2.14+, #12): `JetStreamContext::fastPublisher(flow: 100,
  maxOutstandingAcks: 2, continueOnGap: false, ackTimeoutMs: null, onError: null)` returns a `FastPublisher`, an
  opt-in, flow-controlled, non-atomic batch publisher for a stream created with `allow_batched`. `add()` publishes a
  message at once and returns a `FastPubAck` (`batchSequence`, `ackSequence`); the first one waits for the server to
  start the batch, later ones wait only when `maxOutstandingAcks` (1 to 3) flow acks are outstanding, at the flow the
  server's latest ack sets, pinging the batch every third of the ack timeout. `commit()` stores a last message and
  returns the batch's `PubAck` (`batchId`, `batchCount`: the commit's batch sequence); `close()` ends the batch
  without one (EOB). The batch's state travels in the reply subject `<inbox>.<flow>.<gap>.<seq>.<op>.$FI`, on a
  control inbox of its own (`<inboxPrefix>.<batch id>.>`), released when the batch ends. In gap mode `fail` (the
  default) a lost message or a failed `Nats-Expected-*` check ends the batch with every earlier message stored in
  order, and the next call throws the new `FastBatchException` carrying the PubAck it ended with; in gap mode `ok`
  such notices go to `onError` as `FastBatchException`s and the batch goes on. In both modes `onError` also receives
  a 503 answering an appended message, a control reply that is not JSON and one of an unknown type, none of which
  ends the batch. A first message or a commit that cannot be sent, or whose wait meets a failed read, closes the
  publisher; an appended message that cannot be sent uses no batch sequence and leaves the batch open, as does a
  failed read in a stalled `add()`. A stream without `allow_batched` fails the first `add()` with err_code 10205, a
  server older than 2.14 (which stores the message as a plain publish) with an
  `UnsupportedFeatureException`; the INFO version is never checked. The behaviour follows the Synadia Orbit Go
  `jetstreamext.FastPublisher` (v0.4.0) and ADR-50 at revision 11; `maxOutstandingAcks` above 3 is refused, as ADR-50
  requires. `publish()`, `batch()` and the Object Store uploads are unchanged.
- `[feature]` `allow_batched` is a version-gated stream config field (2.14): `FeatureSupport::requiredVersion()`
  reports it, and `createStream()`/`addStream()`/`updateStream()`/`createOrUpdateStream()` with it fail with an
  `UnsupportedFeatureException` against an older server, as for the other gated fields (#266).

## [2.38.1] - 2026-11-30

### Upgrade notes

- A pull consumer run (`PullConsumerIterator::handle()`) whose pulls the server refuses for lack of permission now
  fails with `PermissionViolationException`, where a finite run returned its count (0) at its pull's expiry and an
  infinite run went on pulling for ever. Code that awaits `handle()` of a user who may not pull now gets that
  exception, a `NatsException` and not a `JetStreamException`; `onError` is not called for it.
- A refused `directGetBatch()`, and so a refused `KeyValueBucket::getAll()` or `ObjectStoreBucket::list()`, which
  send the batched Direct Get to every server since 2.37.0 (#272), throws `PermissionViolationException` at once,
  where it threw the `JetStreamException` of a stalled batch after its expiry plus a second. Code that catches
  `JetStreamException` around them no longer sees the refusal there: catch `PermissionViolationException`, or
  `NatsException`, as well.

### Fixed

- `[bugfix]` A pull consumer run and a batched Direct Get whose publish the server refuses for lack of permission end
  at once (#260), as `fetchBatch()` has since 2.36.1 and a refused `request()` since 2.30.0. nats-server answers a
  pull to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>`, or a Direct Get to `$JS.API.DIRECT.GET.<stream>`, by a user
  who may not publish there with `-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection
  open, and no reply ever comes. Both publish with an inbox of their own, so the refusal of requests did not reach
  them. Measured on `main` at 2.36.1 against nats-server 2.12.15 and 2.14.10 (the same on both): a pull consumer run of
  one iteration with a 1 s expiry returned 0 after 2.003 s, `onError` not called; an infinite run at depth 1, stopped
  6 s in, had delivered nothing, `onError` never called, while the error listener heard 3 `-ERR`s (6 at depth 2), one
  refused pull per depth slot every expiry plus a second; `directGetBatch()` with a 1 s expiry stalled after 2.002 s,
  and `KeyValueBucket::getAll()` and `ObjectStoreBucket::list()` after 6 s, where `get()` and `info()` of the same user
  failed at once. Since 2.37.0, which sends their batch to every server (#272), `getAll()` and `list()` stalled for
  those 6 s on a server before 2.11 as well, where up to 2.36.7 their per-key Direct Get, a request, failed at once.

  The pull consumer engine now watches its pull subject, prefix included, from before its first pull to its end, and a
  refusal read by whichever fiber's read goes into the latch a rejection of the run's inbox goes into (#206), so it
  ends the run at the same checks: the pump read and the idle backoff end at once, the guard of each pull's
  publication refuses the next pull and any retry, and the run hands its handler what the pulls hold (#197) before
  `handle()` throws a `PermissionViolationException` naming the pull subject, in a finite run and an infinite one
  alike. `onError` is not called, a `stop()` keeps its precedence, and a handler that throws still ends the run with
  its own exception. Unlike a fetch, a run is refused also when its pulls have received messages: its next pull goes to
  the same subject from the same connection, and the permissions are the user's.

  `directGetBatch()` watches its request's subject from the subscribe of its inbox to its end, and a call that has
  received no reply fails as soon as the `-ERR` is read, with a `PermissionViolationException` naming the subject;
  `getAll()` and `list()`, which read through it, fail the same way on every server and take neither of their
  fallbacks to the per-key reads, which catch only the `UnsupportedFeatureException` of a server without batched
  Direct Get and the 503 of a stream without Direct Get. As for a fetch, what another fiber's read queued for the inbox
  ahead of the `-ERR` is delivered first, and an end-of-batch marker or an error status there decides as without the
  refusal; a call waiting for its own `PUB` to complete stops waiting, and a refused call does not wait for its `UNSUB`
  to complete. A call that has received a reply is not refused: it published once and the reply shows that its publish
  got through, so the `-ERR` answered another publish, and the call goes on to its end-of-batch marker or its stall
  (#258). The error listener still hears every `-ERR`. After the fix, on the same servers, each of those calls failed
  in 0.001 s or less, and `admin`'s were unchanged.

  The limits are #264's: the `-ERR` is matched by subject, so a refused plain publish to the subject, or an `-ERR` left
  unread from an earlier refused publish, refuses a run, or a call that has received no reply, too (#258); and an
  `-ERR` for a subject the account maps to another one (#259), which names the mapped subject, refuses nothing: the run
  goes on pulling, and the batch stalls, as before.

## [2.38.0] - 2026-11-30

### Added

- `[feature]` Typed readers for what a stream info and a consumer info hold (#298). `ConsumerInfo` has `maxDeliver()`
  (`config.max_deliver` when above 0, otherwise null: the server reports no limit as -1), `filterSubjects()`
  (`config.filter_subject`, then `config.filter_subjects` in their order, without empty strings and non-strings),
  `ackPolicy()`, `deliverPolicy()` and `replayPolicy()` (the enum case of the string, null when missing or unknown),
  `description()` (a non-empty string or null), `numPending()` and `numAckPending()` (the int or 0). `StreamInfo` has
  `retention()` (`Limits` when the field is missing, the server's default; null for a non-string or a policy this
  client does not know, so a newer server's policy is not reported as `Limits`), `replicas()` (`config.num_replicas`
  when above 0, otherwise 1), `clusterName()` (`cluster.name` or null; a single server sends `cluster` with its
  `leader` only) and `messages()` (`state.messages` or 0). Each reader computes its answer from `raw` at each call,
  so an object built by hand with `raw` only answers as one from `fromArray()`; the constructors and `fromArray()`
  are unchanged. A numeric string counter reads as 0: the server sends JSON numbers.
- `[feature]` `IDCT\NATS\Core\Subject::matches($filter, $subject)` (#298): whether a subject filter takes a subject,
  or every subject another filter takes (`foo.>` takes `foo.*`; `foo.*` does not take `foo.>`), by the rules of
  nats-server's `isSubsetMatchTokenized()` at v2.14.10: `*` takes one token, `>` one token or more, a `*` or `>`
  inside a longer token is a literal, and an empty token gives false, except one that a `>` of the filter takes,
  which the server does not look at (`foo.>` takes `foo.`). It validates nothing and never throws, so a filter the
  server accepts but `NatsConnection`'s subject check refuses, such as `foo.*bar`, gets the server's answer.

## [2.37.1] - 2026-11-30

### Upgrade notes

- A lame-duck notice (an async `INFO` with `"ldm":true`) no longer moves the client to another server (#265). The
  connection stays on the server until the server closes it, at the end of its grace period (10 s by default), and the
  ordinary reconnect runs then. `LameDuck` is still emitted at the notice; `Disconnected` and `Reconnected` now come
  at the server's close, not at the notice, and the client moves to another server only then.

### Fixed

- `[bugfix]` The request whose read brings a lame-duck notice gets its reply (#265). With reconnect on and a pool of
  more than one server, the client failed over at the notice (#47) and closed the socket the reply was coming on:
  whenever the reply came in a later read than the `INFO`, a `request()` or a JetStream `publish()` timed out after its
  whole timeout although the server had answered (a published message was stored and not acked), and a
  `fetchBatch()` ended with a 408, its message delivered again only after `ack_wait`. nats-server keeps the connection
  for its grace period after the notice and then closes it, and nats.go, nats.java, nats.js and nats.py do not
  reconnect on the notice either. Measured with three nats-server 2.15.2 containers and a client given the first
  server only, lame duck mode 6 s into a 25 s run: a JetStream publish every 50 ms lost one publish to a 10 s timeout
  before and none after (482 acked, 482 stored), and a fetch of one every 50 ms with 600 messages waiting had one 408
  and one redelivery before and none after; the server closed the connection 10 s after the notice and the reconnect
  took under 10 ms. Removed with the failover: its start in a fiber of its own for an operation's read (#191), the
  wait for it in the reads (#203), its own failure report (#201), and the handling of a chunk read on a connection
  the failover was leaving. Frames read on a connection that was replaced or closed while their chunk was handled are
  still the old connection's (#182, #205). Strictly a `[bc-break]` for code that relied on the move at the notice (see
  the upgrade note), flagged `[bugfix]` per the note above.

### Testing & CI

- `[docs]` New `LameDuckNoticeKeepsTheConnectionTest` (#265): over the scripted server, the server answers a
  `request()`, a JetStream `publish()` and a `fetchBatch()` of one with the lame-duck notice alone and the reply 50 ms
  later on the same session; each gets its reply with no second dial, your own `processIncoming()` of the notice
  dials nothing, the connection is still on the first server 0.3 s after the reply, and the server's close then
  reconnects once, to the server the notice named. Each fails on 2.37.0. Removed with the failover:
  `OperationReadLameDuckFailoverTest`, `ListenerOperationFailoverTest`, the failover tests of
  `LameDuckChunkRemainderTest` and `LameDuckAuthenticationReportingTest`,
  `NatsConnectionTest::testLameDuckWithFailoverEmitsErrorWhenRecoveryFails`,
  `ZeroReconnectAttemptsTest::testWithOneAttemptALameDuckNoticeFailsOverWithOneDial`, two `ReconnectedListenerTest`
  tests, `JetStreamPublishResendOnReconnectTest::testALameDuckFailoverSendsTheFrameAgainOnTheServerItFailsOverTo`, and
  the lame-duck data sets of `OperationRecoveryCompletionTest`, `PullConsumerConnectionLossTest` and
  `DiagnoseNoRespondersTest`: started by the server's close, each repeated a lost-connection test or data set already
  there. Two other `ReconnectedListenerTest` tests now leave a reconnect with its dial held instead of a failover, and
  `LameDuckChunkRemainderTest` has a data set for reconnect on with the notice naming another server.

## [2.37.0] - 2026-11-30

### Upgrade notes

- No call is refused, changed or sent elsewhere any more because of the `version` the connected server reports in
  INFO (#272, [ADR-44](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-44.md) revision 4).
  A JetStream request is answered by the meta leader or by the server that hosts the stream, which may run another
  release than the server the client is connected to; in a cluster under a rolling upgrade, 2.31.0 to 2.36.7
  refused calls the cluster accepts. Every request now goes out, and the server's answer decides. This replaces the
  pre-flight parts of the 2.31.0 and 2.32.0 upgrade notes, the 2.33.0 consumer reset refusal and 2.34.0's note that
  the version checks read the INFO of a leaf node the client is connected to (through a 2.12 leaf node
  `resetConsumer()` was refused although a 2.14 hub would answer it). What a call on an older server returns now
  (seen against nats-server 2.10.29, 2.11.17, 2.12.15 and 2.14.10):
  - A recurring schedule (`@every`, cron, a predefined alias) on 2.12: the server's own 400 `message schedules
    pattern is invalid` (err_code 10189), a `JetStreamException`; it was an `UnsupportedFeatureException` with code
    0 and `nothing was published`. An `@at` schedule with `source:` or `rollup: true` on 2.12 is stored, and the
    server ignores the two headers without an error (it fires as a plain `@at` schedule); it used to be refused. Use
    them only once the servers that hold the stream run 2.14+ (API level 4, see Added).
  - A stream or consumer create/update with a version-gated config field on a default 2.10 or a non-strict 2.11,
    which drop the field: the reply check's `UnsupportedFeatureException` (`... exists without it ...`), after the
    server set up the stream or consumer without the field; it was refused with `nothing was sent`. The stream or
    consumer exists then: inspect it before you change or delete it. A strict 2.11 or a 2.12+ server rejects an
    unknown field itself, mapped as before with code 400 (on a strict 2.11 the pre-flight of 2.32.0 to 2.36.7
    answered first, with code 0).
  - An atomic batch on a server before 2.12: the start message is stored as a plain publish, then the reply-shape
    detection throws `UnsupportedFeatureException` (`allow_atomic`) before the rest of the batch is sent; it was
    refused before any write when INFO reported an older version (#152). Its message now reads `Atomic batch
    publish requires NATS server 2.12+, and the server treated the batch as plain publishes (connected server
    reports X)`. A stream created with `allow_atomic` is protected already: the reply check of its create refuses a
    server that drops the field.
  - `directGetBatch()` and `directGetLastForSubjects()` on a server without batched Direct Get (before 2.11) fail at
    once with `UnsupportedFeatureException` (`direct_get_batch`, 2.11). A `multi_last` request answered `408 Empty
    Request` used to be a plain `JetStreamException` 408 (the new exception extends it and keeps the code 408); a
    batch from a `seq` answered by one message without `Nats-Num-Pending` used to wait out the stall interval.
  - KV `getAll()` and Object Store `list()` always try the batched Direct Get first, and fall back to the
    per-subject fan-out on that exception: one extra request on a server without batched Direct Get.
  - `resetConsumer()` on a server before 2.14, which does not answer `$JS.API.CONSUMER.RESET`: the request is sent,
    and the call fails with the request timeout (a `TimeoutException`), as a reset of a consumer that does not exist
    does on 2.14; 2.33.0 to 2.36.7 refused it with an `UnsupportedFeatureException` (`consumer_reset`,
    `... nothing was sent`) when INFO reported a version before 2.14 (#274). A consumer hosted on a 2.14 server
    behind a connected older one, such as a 2.14 hub behind a 2.12 leaf node, is reset now.

- `UnsupportedFeatureException::$serverVersion` is the version the connected server reports, for information only:
  the server that answered may run another release.

- Removed internal API: `FeatureSupport::assertSupportedBy()` (the stream/consumer pre-flight),
  `NatsClient::requestWithHeadersGuarded()` and `NatsConnection::requestWithHeadersGuarded()` (used only by the
  `publishScheduled()` check), all three `@internal`.

### Added

- `[feature]` `AccountInfo::$apiLevel`: the JetStream API level `$JS.API.INFO` reports (`api.level`; `null` on
  servers before 2.11, which report none; 1 on 2.11.17, 3 on 2.12.15, 4 on 2.14.10), answered by the meta leader.
  ADR-44 has clients check this level, not the server version, where an ADR asks for a feature check (ADR-8 and
  ADR-48 for limit markers), as nats.go does with `AccountInfo.API.Level` (#272).

- `[feature]` The `direct_get_batch` key of `FeatureSupport::REQUIREMENTS` (2.11): `requiredVersion()` now answers for
  every feature name an `UnsupportedFeatureException` of the library carries, and the batched Direct Get's exception
  reads its version from there (#272). Like `consumer_reset` it is a JetStream API feature, not a config field.

### Deprecated

- `[docs]` `FeatureSupport::serverIsOlderThan()` and `JetStreamContext::supportsBatchedDirectGet()` (ADR-44): they
  compare the connected server's INFO version, the library no longer calls either, and both will be removed in the
  next major release. Read `accountInfo()->apiLevel`, or send the request and judge the reply (#272).

### Fixed

- `[bugfix]` Valid JetStream requests are no longer refused when the connected server is older than the server that
  answers them (#272). In the issue's live run, a three-node cluster under a rolling upgrade (two nodes on 2.12.15,
  the connected one on 2.11.17), `createStream()` with `allow_msg_counter` placed on an upgraded node was refused with
  `nothing was sent` while the same request sent raw was accepted, and `publishScheduled()` with `@every` was refused
  on a 2.12.15 node of a cluster whose stream host ran 2.14.10. Removed: the stream and consumer pre-flight (#266,
  `FeatureSupport::assertSupportedBy()` in `createStream()`, `addStream()`, `updateStream()`,
  `createOrUpdateStream()` and the five consumer create calls), both `publishScheduled()` checks, at the call and
  before each write (#267), the atomic batch pre-flight in `BatchPublisher::commit()` (#152), the refusal of
  `resetConsumer()` on an INFO version before 2.14 (#274), and the choice between
  a batched Direct Get and the per-subject fan-out by version in KV `getAll()` and Object Store `list()` (#110),
  which now learn it from the reply (ADR-31: `408 Empty Request` to a `multi_last` request, or a first message
  without `Nats-Num-Pending`). Kept: the reply check of #266 (`FeatureSupport::assertHonored()`), the batch
  reply-shape detection (#130) and the mapping of a strict server's `unknown field` rejection.

### Testing & CI

- `[docs]` `JetStreamContextTest::testACallIsSentAndSucceedsWhateverServerVersionInfoReports`: 19 calls (every
  stream and consumer call with each gated field, a recurring schedule, a schedule with `source` and with `rollup`,
  an atomic batch commit, a consumer reset) on servers whose INFO reports 2.10.29, 2.11.17 and 2.14.10 while the
  JetStream API answers as a newer server: each is sent once, with the same bytes whatever the version, and
  succeeds; 15 of the 19 fail on 2.36.7. `testBatchedDirectGetLearnsFromTheReplyWhetherTheServerServesIt` pins the
  replies that mean "no batched Direct Get" and the 2.11+ replies (408 to a batch without a start, 404 No Results)
  that do not, as the live servers answered them. New `KeyValueBucketTest` / `ObjectStoreBucketTest` cases fall
  back to the fan-out on a batched reply without `Nats-Num-Pending` behind a 2.14.10 INFO (both fail on 2.36.7), and
  the fan-out tests run over `tests/Support/ServerWithoutBatchedDirectGet.php`, which answers the batched request as
  2.10.29 does. `ConsumerResetTest::testTheResetIsSentWhateverVersionInfoReports` and
  `testAServerBefore214LetsTheResetTimeOut` replace the two tests of the 2.33.0 refusal and fail on it, and
  `FeatureSupportTest::testApiFeaturesAreInTheRegistryButAreNotConfigFields` pins `direct_get_batch` and
  `consumer_reset` in the registry. `ScheduledPublishServerVersionTest`, `GatedConfigFieldServerVersionOnReconnectTest`,
  the `BatchPublisherTest` and `BatchPublisher_1MutationTest` pre-flight cases and `FeatureSupportTest` now pin that
  nothing is decided from the version, including across a reconnect to a server of another version. The live
  `testJetStreamScheduledPublishNeeds214ForRecurringSchedulesAndNewHeaders` and `ConsumerResetIntegrationTest` read
  the expected answers, and which tests run, from the API level instead of the INFO version;
  `DurableSourcingIntegrationTest` picks its tests that way too. `JetStreamDomainTest` sends `resetConsumer()` under
  each prefix on the scripted leaf node's 2.12.0 INFO, as every other call; 2.34.0 to 2.36.7 refused it there, so
  that case advertised 2.14.0.

### Documentation

- `[docs]` `diagnoseNoResponders()`: two corrections to what its docs and the 2.29.0 entry say about a server
  going away (#254). The 2.29.0 section stays as released.
  - After SIGTERM, pulls did not get 503 "from about 100 ms on": that was the figure of another run, with 16
    consumers and a pull on every consumer in turn (ideaconnect/symfony-nats-messenger#108). In the runs the entry
    describes, on nats-server 2.15.2 with 48 consumers on a file stream, pulling from one of them, CONSUMER.INFO went
    unanswered from about 110 ms until the server closed the connection, about 570 ms in, and the pulls got 503
    between about 300 and 550 ms, at a different moment in each round, always after the API had gone silent.
  - nats-server 2.14.10 and 2.15.3 changed the order the entry describes: a graceful stop closes the client
    connections before it stops JetStream, and lame duck mode keeps JetStream running until it has closed them, so a
    client of such a server sees its connection close and its pulls get no 503 from the stop. Measured on both with
    48 consumers on a file stream: after SIGTERM the connection closed within 0.5 ms in 11 of 12 rounds and at 50 ms
    in one, before any 503; after SIGUSR2 the lame duck INFO came within 1 ms, and pulls and CONSUMER.INFO were
    answered for the 1.5 s watched. Releases before them, 2.15.0 to 2.15.2 and 2.12.15 among them, stop in the order
    the entry describes. The method's docblock, `NoRespondersCause` and the README's "Fetch Batch" notes now say which
    releases they describe.

## [2.36.7] - 2026-11-30

### Fixed

- `[bugfix]` A refused request still waited out its timeout when the `-ERR` named the subject in a form
  `stripcslashes()` does not undo: Go's `%q` writes a character it does not count as printable as `\u` (4 hex
  digits) or `\U` (8 hex digits), which `stripcslashes()` leaves as literal text (`svc.a\u00a0b` read back as
  `svc.au00a0b`), so no request was in flight to that reading and the refused one waited out its timeout instead of
  failing at once. `subjectOfAPublishViolation()` now decodes `\x`, `\u` and `\U` in one left-to-right pass, as well
  as the `\a \b \f \n \r \t \v` and `\\`/`\"` forms `%q` writes, without `mb_*`, `IntlChar` or `iconv`. A subject the
  account maps to another one stays a documented limit: the server checks the permission on the mapped subject and
  names that one in the `-ERR`, not the subject the request published to, so such a request still ends with a
  `TimeoutException` at its timeout (#259). The same decoding reaches the pulls 2.36.1 refuses at once: a
  `fetchBatch()` or `fetchNext()` on a stream or consumer whose name holds such a character is refused at once too,
  where 2.36.1's entry named it as a case that still waits.

## [2.36.6] - 2026-11-30

### Security

- **Discovered servers dialled with the identity their `connect_urls` entry chose, and without TLS behind a
  `tls://` URL (#306).** Versions 2.3.0 through 2.36.5 dialled a server learned from INFO `connect_urls` with
  whatever userinfo its entry carried, and URL credentials win over the configured `token`, `username` and
  `password`: whoever could write `connect_urls` (a server of the cluster, or, up to 2.36.3, anyone able to rewrite
  an INFO sent before TLS) chose the identity, and so the permissions and the account, the client logged in with
  on a failover. The same versions dialled every discovered server `nats://`, so behind a `tls://` URL with neither
  `tlsRequired` nor `tlsContext` the CONNECT with the credentials went out in cleartext to a peer whose INFO did not
  require TLS, and a client keeping its credentials in the server URL failed over to a discovered server without
  them. Fixed: a discovered server is dialled at its entry's address only, with the scheme and credentials of the
  server whose INFO listed it, as nats.go v1.56.0 does. **Upgrading is recommended for anyone connecting to a
  cluster**, and above all for clients with credentials in a server URL or behind a `tls://` URL. See the Fixed
  entries below.

### Upgrade notes

- A cluster behind a `tls://` URL whose peers do not offer TLS now fails over only to peers that do: a discovered
  server is dialled `tls://` behind a `tls://` URL, and a peer without TLS fails that dial instead of receiving the
  CONNECT in cleartext. Give such peers TLS, or list the servers to dial in `servers`.

### Fixed

- `[bugfix]` The userinfo of an INFO `connect_urls` entry chose the identity the client logged in with (#306): an
  entry such as `planted@host:4222` or `mallory:planted@host:4222` was dialled with that token or user and
  password, which replaced the configured `token`, `username` and `password` for that server. An entry's userinfo is
  now never used: the entry is kept without it, and `discoveredServers()` returns the entries as advertised,
  without their userinfo. A list that differs from the last one only in its entries' userinfo is the same list and
  emits no `DiscoveredServers` event.
- `[bugfix]` Credentials in the server URL (`nats://alice:secret@n1:4222`, `nats://token@n1:4222`, #37) were lost on
  a failover to a discovered server (#306): a discovered bare `host:port` was dialled with no credentials, and the
  reconnect, or the lame-duck failover, ended in `Authorization Violation`. A discovered server now gets the
  scheme and userinfo of the server whose INFO listed it, recorded when that INFO came, so a server listed by
  another configured server gets that server's credentials, and one listed by a discovered server the credentials
  that server inherited. `connectedUrl()` shows the URL dialled, so after such a failover it shows the inherited
  credentials, as it shows a configured URL's own.
- `[bugfix]` A server that lists itself in `connect_urls`, as nats-server does, added a twin of the configured entry
  without its credentials (#306): with the configured URL `nats://alice:secret@n1:4222`, the pool became that URL,
  `nats://n1:4222` and the peers, and a reconnect dialled that twin without credentials, which a server requiring
  them refuses. Discovered entries are now compared with the pool by address (the host in lower case and the port,
  4222 when none is given), and a configured server's address is dialled as configured.
- `[bugfix]` Behind a `tls://` URL, a discovered server was dialled `nats://` (#306): with neither `tlsRequired` nor
  `tlsContext` it was upgraded to TLS only when its own INFO said `tls_required`, so the CONNECT carrying the
  credentials could go out in cleartext. It is now dialled with the scheme of the server that listed it, `tls://`
  here. See the upgrade note above.

## [2.36.5] - 2026-11-30

### Upgrade notes

- Key-Value `get()` and `getRevision()`, and Object Store `info()`, `get()` and `getToCallback()`, on a bucket whose
  stream does not exist now throw a `JetStreamException` with code 404 and err_code 10059
  (`ApiErrCode::STREAM_NOT_FOUND`) instead of returning `null` (#303). Code that took that `null` for "the bucket is
  gone" catches the exception instead.

### Fixed

- `[bugfix]` Key-Value `get()` and `getRevision()`, and Object Store `info()`, `get()` and `getToCallback()`, on a
  bucket whose stream does not exist (never created, or deleted since the handle was made) fail with a
  `JetStreamException` with code 404 and err_code 10059 (`ApiErrCode::STREAM_NOT_FOUND`, "stream not found"), as
  `getAll()`, `keys()`, `history()`, `watch()`, `list()` and `getStatus()` already did (#303). They returned `null`,
  the answer for a missing key or object, so a mistyped bucket name or a bucket another process deleted read as
  empty. Their leader `STREAM.MSG.GET` read, which Key-Value `get()` and Object Store `info()` take when Direct Get
  has no responder, as it has none for a stream that does not exist, took every 404 for a missing record. Object
  Store `updateMeta()` and `addLink()`, which read through `info()`, fail with the same error instead of "Object not
  found" and "Cannot link to ...". A missing key, revision or object still reads as `null`. Strictly a
  `[bc-break]` for code that relied on the `null` (see the upgrade note), flagged `[bugfix]` per the note on flags:
  it corrects a documented contract, `get()`'s "Returns null only when the key has no record at all". Measured
  against nats-server 2.10.29, 2.11.17, 2.12.15, 2.14.10 and 2.15.3, which answer alike.

## [2.36.4] - 2026-11-30

### Security

- **Reconnect pool filled from the plaintext INFO (#307).** On a connection that starts TLS after the server's INFO -
  a `tls://` URL, `tlsRequired`, `tlsContext`, or a server whose INFO requires TLS, without `tlsHandshakeFirst` -
  versions up to 2.36.3 filled the reconnect pool from the `connect_urls` of the INFO read in plaintext before the TLS
  handshake. Nothing authenticates that INFO: an on-path attacker who rewrites its `connect_urls` still lets the TLS
  handshake with the real server succeed, and the client's next reconnect or lame-duck failover can then dial a host
  the attacker named and send it the CONNECT frame with the credentials. Over TLS that takes a host whose certificate
  verifies, which a host with a publicly trusted certificate for its own name has when the client trusts the system
  CAs and sets no `tlsPeerName`; with a `tls://` URL and neither `tlsRequired` nor `tlsContext`, a discovered server
  is dialled as `nats://` and the CONNECT went in plaintext to a host that did not ask for TLS. Fixed: such a
  connection takes discovered servers only from an INFO received inside TLS, as nats.go v1.56.0 does, so a planted
  server no longer enters the pool (how a server named inside TLS is dialled is #306's). `wss://` and
  `tlsHandshakeFirst` connections read their INFO inside TLS and were not affected. **Upgrading is recommended for
  anyone connecting over TLS without `tlsHandshakeFirst`.** See the Fixed entry and the upgrade note below.

### Upgrade notes

- With TLS after INFO (no `tlsHandshakeFirst`, not `wss://`), a client with a single configured URL connected to a
  nats-server before 2.12 has no discovered servers after `connect()`: those servers send no INFO inside TLS right
  after the first PONG, so the client cannot fail over to the cluster's other servers until the server sends a later
  INFO (a cluster change, a lame-duck notice). Configure more than one URL to keep failover from the start.
  nats-server 2.12 and later sends its server list inside TLS right after the first PONG, and `discoveredServers()`
  lists it once that INFO is read (#307).

### Fixed

- `[bugfix]` With TLS after INFO, discovered servers come only from an INFO received inside TLS (#307). The connect no
  longer seeds the reconnect pool from the INFO it read before `upgradeTls()`, and the pool keeps what an earlier INFO
  inside TLS put there: a reconnect's plaintext INFO neither adds to it nor clears it. An INFO received inside TLS
  ahead of the first PONG still seeds it, as before. The first INFO after a seed left out this way fills the pool
  without a `DiscoveredServers` event, as the seed does, only on a server that sends an INFO right after the PONG
  (nats-server 2.12 and later) - in the PONG's chunk or in a later read; on a server before 2.12, which sends no
  such INFO, the first later INFO instead announces its list, as nats.go does. The INFOs after it announce a
  changed list as before. Plain `nats://`,
  `tlsHandshakeFirst` and `wss://` connections still seed from their initial INFO. A custom transport that does not
  implement `TlsAwareTransportInterface` is taken for TLS after INFO whenever the upgrade runs.

## [2.36.3] - 2026-11-30

### Security

- **A subject with a vertical tab, a form feed or a lone carriage return reached the wrong subscription or
  dropped the connection (#278).** All versions before this one split every `MSG` and `HMSG` line on any
  whitespace byte, while nats-server accepts these three bytes inside a subject or reply subject from any
  non-pedantic publisher (the default of nats.go and the nats CLI) and delivers them to matching
  subscriptions. A wildcard subscriber was handed `MSG feed.a\v2 1 2` as subject `feed.a`, sid 2 and reply
  subject `1`: the message ran the handler of whichever subscription had sid 2, under a subject it never
  subscribed to, and `respond()` answered to `1`. When the shifted token was not a number, the line failed
  with a `ProtocolException` and the client dropped the connection and reconnected, losing what was in
  flight. Anyone allowed to publish into a subject space that a PHP service subscribes to with a wildcard
  could do either, by mistake or on purpose. Fixed: the arguments are split on space and tab only, as ADR-6
  revision 2 asks. **Upgrading is recommended for anyone whose wildcard subscriptions take messages from
  publishers they do not control.** See the Fixed entry below.

### Upgrade notes

- A wildcard subscription now receives a subject that holds a vertical tab, a form feed or a lone carriage
  return whole, as it already received every other control byte. A line that used one of these bytes as a
  separator is a protocol error now; nats-server sends none.
- What the client publishes and subscribes to is checked as before: a subject with any whitespace byte is
  refused. A handler that receives a reply subject holding one of these bytes therefore cannot answer it:
  `respond()` fails with "Subject must not contain whitespace", as it does for any reply subject the client
  refuses.

### Fixed

- `[bugfix]` `MSG` and `HMSG` arguments are split on runs of space and tab only (#278), as ADR-6 revision 2
  asks of a client: "When parsing `MSG` and `HMSG`, clients should split arguments on space and tab only,
  because a subject can contain other characters that some parsers treat as whitespace, such as form feed or
  vertical tab." `ProtocolParser` split them on `preg_split('/\s+/')` since 1.0.0, which also takes a vertical
  tab, a form feed, CR and LF; nats-server 2.10 to 2.15 deliver 253 of the 256 byte values inside a subject
  token, all but space, tab and LF. Measured against those five releases with a raw non-pedantic publisher:
  `MSG feed.a\v2 1 2` and its `HMSG` and lone-CR twins ran the handler of sid 2 with reply subject `1`, and
  `MSG feed.a\fb 1 2`, its `HMSG` twin and a reply subject holding `\v` or `\f` failed the line, dropped the
  connection and reconnected. Each now reaches the subscription it matches, with its subject and reply
  subject whole. The split stays one `preg_split()` (#163), and measured no slower.

### Testing & CI

- `[docs]` CI's Mutation job (about 84 minutes) runs on `main` after a merge and on `workflow_dispatch`, not on pull
  requests; `push` starts CI on `main` only, and a newer commit of a pull request cancels its older run (#308).
  Before pushing, run Infection on your changed lines: `INFECTION_DIFF_BASE=origin/main composer infection`.

### Documentation

- `[docs]` 2.36.0's "Stream Message Get" README snippet and `examples/stream-message-get.php` ended their walk on
  any 404, so a stream that does not exist (err_code 10059, "stream not found") looked like the end of the
  subject (err_code 10037, "no message found"). Both now check `getErrCode() !== 10037` and rethrow every other
  error, a missing stream included. `testGetNextMessageForSubjectWalksASubjectLive` gained a live assertion that a
  stream that does not exist still fails with code 404 and err_code 10059 (#302).

## [2.36.2] - 2026-11-29

### Changed

- Internal: `JetStreamContext::diagnoseNoResponders()`'s question wait and `watchTheConnectionUntil()`'s watch after
  a refused question shared the same 20 ms connection look in two separate copies; they now share one helper,
  `awaitWhileTheConnectionStays()` (#262). The watch's socket reads run one after another in a fiber of their own,
  which the helper awaits only until the next look, the same way it already awaited the question. No public API or
  wire-format change; behavior is unchanged.

### Fixed

- `[bugfix]` `StreamConfiguration::metadata()` and `ConsumerConfiguration::metadata()` (and the array-based
  `createStream()`, `updateStream()`, the KV and Object Store bucket `create()` calls that hand their config on to
  `createStream()`, `createConsumer()`, `createEphemeralConsumer()` and `createPushConsumer()`) sent an array
  `metadata` as a JSON list whenever it was empty or keyed `0, 1, 2, ...`: the server's `metadata` is a
  `map[string]string`, so nats-server 2.10 through 2.15 refused the whole stream or consumer create/update (#299).
  `JetStreamContext` now casts a list `metadata` (empty or keyed `0, 1, ...`) to a JSON object before sending the
  stream or consumer config to the server; a `stdClass` passed through the typed builders' `set('metadata', ...)`
  escape hatch (e.g. symfony-nats-messenger's own workaround) is sent unchanged, and so is an array that is not a
  list (any other key, including one starting with a NUL byte), which `json_encode()` already sends as an object.
  The Object Store meta record (`publishMeta()`, #109) and the service discovery replies
  (`encodeDiscoveryPayload()`) had the same gap for keys `0, 1, ...` (an empty map was already sent as an object);
  both now send any list metadata as an object too.

## [2.36.1] - 2026-11-28

### Upgrade notes

- A refused `fetchBatch()` or `fetchNext()` throws `PermissionViolationException`, a `NatsException` and not a
  `JetStreamException`. Code that catches `JetStreamException` around a pull to tell an empty pull (408) from other
  outcomes no longer sees the refusal there: catch `PermissionViolationException`, or `NatsException`, as well.

### Fixed

- `[bugfix]` A pull whose publish the server refuses for lack of permission fails at once (#260). nats-server answers
  a pull to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` by a user who may not publish there with
  `-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection open, and no message or status
  ever comes for it. `fetchBatch()` and `fetchNext()` publish with an inbox of their own, not through `request()`, so
  2.30.0's refusal of requests did not reach them: they waited out their expiry plus a second and threw the
  `JetStreamException` (408) of an empty pull, 2.003 s for a 1 s expiry on nats-server 2.14.2. A worker pulling in a
  loop stayed idle for ever without an error: ideaconnect/symfony-nats-messenger reads that 408 as an empty batch, so
  `messenger:consume` ran on (ideaconnect/symfony-nats-messenger#130). The connection now watches the pull's subject
  while the fetch runs, and the fetch fails as soon as the `-ERR` is read, whichever fiber's read meets it, with the
  `PermissionViolationException` a refused request throws, naming the subject. A pull that has received a message is
  not refused: the message shows that its own publish got through, and the fetch publishes no more once it holds one,
  so an `-ERR` for its subject, before or after that message, answered another publish to it, another fetch of the
  same consumer or a plain publish, and the pull goes on to its usual end; a pull that has received no message (a
  heartbeat does not count) is still refused, whichever publish the `-ERR` answers, as #258 rules for `requestMany()`. A
  pull to another subject is left alone, the connection stays open, and the error listener still gets the `-ERR`. That
  holds wherever the fetch waits when the `-ERR` is read: in a read, or in its own publish, whose bytes are on the wire
  while its writer is not resumed yet. What the server sent for the pull ahead of the `-ERR` and another fiber's read
  has not delivered yet, held up behind an earlier subscription's handler, is delivered first: a message there counts as
  received, and a terminal status such as `409 Consumer Deleted` is the pull's result, as without the refusal. Once the
  refusal is known, the fetch releases its inbox without waiting for the `UNSUB` to complete. Nor does it wait for the
  `PONG` its own read owes the server: a fetch whose read brings in a chunk with a server `PING` answers it in wire
  order, queues the rest of the chunk, and waits for the `PONG`'s write only until its deadline or the refusal, which
  another fiber's read may bring meanwhile; the messages and the terminal status behind the `PING` are its result as
  usual. So does a fetch whose read meets a server `PING` while `drain()` runs: the `PONG` stays bounded by the drain's
  budget and is the drain's to finish, and the fetch no longer waits for it past its own deadline. A read that has no
  operation of its own, your `processIncoming()`, a serving loop's or the heartbeat's, and whose chunk carries a message
  or a status for a pull in flight, answers a `PING` among them in wire order too and queues the rest of the chunk
  before it waits for the `PONG`, so a pull refused meanwhile by an `-ERR` the fetch's read brings still gets that
  message or that status, where it lost the message, and never reported the status, while that `PONG`'s completion was
  held. A `PONG` the socket then fails to take ends the connection, as one that fails while the read waits does: the
  error listener hears of it and the connection recovers, or closes with reconnect off; not once the connection has
  closed meanwhile, on its own (an EOF, a fatal `-ERR`) or by `disconnect()`, whose close is announced once. A chunk
  with both a failed `PONG` and a fatal `-ERR` still fails the read with the one that came first, the other reported. A
  fetch whose read waited for a `PONG` whose completion was held stayed pending past its deadline. The deferred `PONG`
  is not the fetch's alone: every read that waits for an operation's own result, that of `request()`, `requestMany()`,
  `flush()`, `rtt()` or one of the library's operations reading for its own subscription, such as a pull or a
  `SubscriptionQueue` poll, no longer waits past its deadline for a `PONG` whose write has not completed, and a `PONG`
  that fails after it stopped waiting is the connection's to handle, as above.

  The pull consumer and `directGetBatch()` are not covered yet (#260): a refused pull of theirs still ends at its
  expiry. The refusal is matched by subject, as for requests, and the limit of #259 holds for pulls too: an `-ERR`
  naming a subject the client cannot match to the pull's, one the account maps to another subject, or a stream or
  consumer name Go writes with `\u` escapes, refuses nothing, and the pull ends as one nothing answers: at its expiry
  as an empty one (408) by default, or, with an `idle_heartbeat`, with the missed-heartbeat `JetStreamException`
  (code 0) once two heartbeat intervals pass with nothing, about 200 ms for a 100 ms `idle_heartbeat`.

## [2.36.0] - 2026-11-28

### Added

- `[feature]` `JetStreamContext::getNextMessageForSubject($stream, $subject, $startSequence = 0)` reads the first
  message stored on a subject at or after a stream sequence over the leader `$JS.API.STREAM.MSG.GET` API
  (`next_by_subj`, with `seq` when the start is above 0), so it works on a stream without `allow_direct`: nats.go
  `Stream.GetMsg(ctx, seq, WithGetMsgSubject(subject))`, nats.java `getNextMessage(stream, seq, subject)`. This is
  the "next" half of #36, which shipped only `getLastMessageForSubject()` (#15). The subject may be a wildcard. It
  returns the new `Models\StoredMessage` (`subject`, `sequence`, `time` as the server's RFC 3339 string, `payload`,
  `rawHeaders`, decoded as `getStreamMessage()` decodes them), so a subject is walked by asking again from
  `sequence + 1` until the server's 404 (err_code 10037, "no message found"). An empty subject (which the server
  would ignore, answering with the message at the start sequence on any subject) and a negative start sequence
  are refused with a `JetStreamException` before anything is sent. Measured against nats-server 2.10.29, 2.11.17,
  2.12.15, 2.14.10 and 2.15.3, which answer it alike, so there is no version check; the live test runs against the
  2.12 and 2.14 fixtures. README "Stream Message Get" now documents both `getLastMessageForSubject()` and the new
  call, and `examples/stream-message-get.php` walks a subject.

### Testing & CI

- `[docs]` `DurableSourcingIntegrationTest`'s class docblock and its `TESTS.md` entry said the fixture stack ran
  nats-server 2.12, stale since #286 (#279) added the second `composer test:e2e` integration stage against the
  `nats-214` fixture. Both now say which test runs against which fixture, as the consumer reset texts do, and the
  README's "Stream Mirroring and Sourcing" `Verified by` line names the second stage (#287).
- `[docs]` `TESTS.md` no longer gives totals (#261). Its "Indicative totals" line said 3795 unit tests, 171
  integration tests and 49 Behat scenarios, where the suite had 4213, 175 and 51 when the line was removed (PHPUnit's
  `--list-tests`, each data set one test, and `behat --dry-run`). The pull requests that added tests raised it by
  their own count, from a figure already below the real one at 2.29.0 (3762, against the 3822 unit tests of its
  release notes). "How to run" now says how to count them.

### Documentation

- `[docs]` The "JetStream Domains and API Prefixes" section (#273, #276) said an account import needs `$JS.API.>`
  under a prefix, `$KV.>` under the same prefix, and the subjects published to, and that reads and watches stay
  unchanged; that last sentence holds for a JetStream domain only (#281). An import also needs `response: stream` on
  the export of `$JS.API.>` for every call with several replies (`fetchBatch()` above 1, `pullConsumer()->handle()`,
  `directGetBatch()`, on nats-server 2.11 and later also `getAll()` and Object Store `list()`, a multi-chunk object
  `get()`), an import of `$JS.ACK.>` for `ack()`, `nak()`, `term()`, `inProgress()`, `ackSync()` and, by reading,
  `nakWithDelay()`, an import of `$JS.FC.>` for an ordered consumer and its `watch()`es (without it delivery stops
  after 2 MB with no error), and a stream export covering this client's four fixed push-delivery prefixes
  (`_INBOX.JS.ORD.`, `_INBOX.KV.KEYS.`, `_INBOX.KV.HIST.`, `_INBOX.JS.PUSH.`) for `subscribeOrderedConsumer()`,
  KeyValue/Object Store `watch()`, `keys()`, `history()` and a push subscription without its own `deliverSubject`.
  New "Account imports" subsection: the full account config that was measured, what already works with only the
  three entries the section already described, a table of what each further entry is for and what happens without
  it, and that a stream export covering one of the prefixes hands the importing account everything published on it,
  not only what one import's calls deliver. Measured once against nats-server 2.10.29, 2.11.17, 2.12.15, 2.14.10 and
  2.15.3 with this client at 2.34.0; not covered by a test of this repository.
- `[docs]` Four corrections to the 2.30.0 section, which stays as released (#261):
  - The `requestMany()` entry is tagged `[behavior]`, a tag this file does not define. The change gives a caller an
    exception where an empty list came, and it corrects an evident bug, a refusal reported as "nobody answered": a
    `[bc-break]` that the note on flags treats as a `[bugfix]`, so 2.30.0 needed no major version.
  - The `[bugfix]` entry on `diagnoseNoResponders()` describes no defect of a release: 2.29.0 did not have it. It is
    part of the first entry's change, and says what that change does for a user who may pull but not ask for consumer
    info: the server's refusal of the diagnosis's question does not end it, the connection is watched for the rest of
    the question's time, `ServerGoingAway` when the server closes it or announces lame duck mode, `NoAnswer` at the
    timeout. 2.30.1 fixed two defects of that watch: with reconnect on it returned only once the reconnect was over
    (#257), and over a transport whose idle read returns at once it never returned (#256).
  - The paragraph on what is not covered names `fetchBatch()` and the pull consumer. In 2.30.0 three more cases waited
    out their time, measured on nats-server 2.14.2: a refused `directGetBatch()` (2.002 s with `expiresMs` 1000,
    #260), a refused request to a subject with a character Go writes as a `\u` escape, such as U+00A0, and one to a
    subject the account maps to another, since the `-ERR` names the mapped subject (#259). The first entry's "the
    subject is read as nats-server quotes it" holds for the apostrophe, the backslash and the double quote it names,
    not for Go's `\u` escapes.
  - The `requestMany()` entry cites nats.js as doing the same. The clients differ: nats.js fails one request for each
    `-ERR`, the first in flight to the named subject
    ([`handleError()`](https://github.com/nats-io/nats.js/blob/343dfe5fa81fd5bd44fd236747f94b8eb6370a86/core/src/muxsubscription.ts#L65-L86));
    nats.go fails none, hands the error to its async error callback, and the request ends at its timeout
    ([`processTransientError()`](https://github.com/nats-io/nats.go/blob/792e440f256cdc41dd7e9e7d5b1595bcc3c2ea02/nats.go#L4334-L4364));
    2.30.0 fails every request in flight to the subject.

## [2.35.0] - 2026-11-28

### Added

- `[feature]` Durable stream sourcing and mirroring (ADR-60, NATS server 2.14+) with the typed builders (#280):
  `AckPolicy::FlowControl` (`flow_control`) is the ack policy of the durable push consumer a stream sources or
  mirrors a WorkQueue or Interest stream through, and `StreamSource::consumer($name, $deliverSubject)` names such a
  consumer in a source or mirror (`consumer: {name, deliver_subject}`, after `external`). `toArray()` refuses
  `consumer()` together with `startSeq()`, `startTime()` or `filterSubject()` with a `JetStreamException` that names
  them (they belong on the consumer, and the server's own error names no field); `consumer()` refuses an empty name
  or deliver subject. The client checks the server version for neither: a server before 2.14 refuses the ack policy
  (400, err_code 10025), 2.12 refuses a source that names a consumer the same way, and 2.10 and 2.11 drop the field
  and source the old way. README "Stream Mirroring and Sourcing" says what a 2.14 server does by itself, when to
  name a consumer of your own and what to create first.

### Testing & CI

- `[docs]` New `nats-214` fixture in `docker-compose.yml` (nats-server 2.14, port 14232/18232) and a second
  `composer test:e2e` integration stage against it (`composer test:integration:2.14`, `--fail-on-skipped`), so a
  live test that needs a server newer than the other fixtures' 2.12 runs in CI instead of always skipping itself
  (#279). A test that can pass only on a server older than 2.14 is excluded from that stage by having
  `ServerBefore214` in its name.

## [2.34.0] - 2026-11-26

### Added

- `[feature]` JetStream domains and API prefixes (#273): `NatsClient::jetStream(domain: 'hub')` returns a context
  whose JetStream API requests go to `$JS.hub.API.` instead of `$JS.API.` (nats.go `jetstream.NewWithDomain()`), and
  `jetStream(apiPrefix: 'JS.from-a.API')` one whose requests go to the prefix an account imports another account's
  JetStream API under (nats.go `jetstream.NewWithAPIPrefix()`; a trailing `.` is added when missing). A client
  connected to a leaf node can now use the hub's JetStream: before, every JetStream, KV and Object Store call went to
  `$JS.API.`, which a leaf node without JetStream answers with no responders. Every API request of the context uses
  its prefix (streams, consumers, account info, message get/delete, Direct Get, pulls from `fetchBatch()` and
  `pullConsumer()->handle()`, pause/unpin, `resetConsumer()`, and the requests of its KV and Object Store buckets); a
  JetStream publish and the Object Store's chunk and meta publishes go to their own subjects, acks and flow-control
  replies to the server's reply subject. KV writes go through the prefix
  (`$JS.hub.API.$KV.<bucket>.<key>`, nats.go useJSPfx parity): nats-server maps it back to `$KV.<bucket>.<key>`, while
  a plain `$KV.` publish from a leaf node gets no responders. A KV mirror of a bucket in another domain keeps writing
  through that origin's API. An invalid domain (empty, or with `.`, `*`, `>`, whitespace or a control character), an
  invalid prefix (empty, an empty token, a wildcard or whitespace) and a domain together with a prefix throw a
  `JetStreamException` before any request (the last is this client's own rule: nats.go's legacy options and nats.java
  let the last one set win). One context is kept per prefix, and `jetStream()` without arguments is unchanged. The
  server version checks still read the INFO of the server the client is connected to, so through a 2.12 leaf node
  `resetConsumer()` is refused before anything is sent, although a 2.14 hub would answer it. Also new:
  `JetStreamContext::apiPrefix()`, `JetStreamContext::apiSubject()`, the `domain` and `apiPrefix` constructor
  arguments of `JetStreamContext`, and `JetStreamApi::DEFAULT_PREFIX`, `resolvePrefix()` and `withPrefix()`.

### Testing & CI

- `[docs]` New `JetStreamDomainTest` over `tests/Support/PrefixedJetStreamServer.php`, a scripted server that answers
  the JetStream API under one prefix only, maps a prefixed KV write to its `$KV.` subject and gives the no-responders
  status to every other `$JS.` subject, as a leaf node of another domain does: every API call (47 of them, KV and
  Object Store included, `resetConsumer()` against a scripted 2.14 INFO) sends its request under the context's prefix
  for the default prefix, the domain `hub` and the prefix `$JS.from-a.API`, and none elsewhere; a stream create, a
  consumer create, a JetStream publish, a pull with its ack, a pull consume, a KV put/get (and its STREAM.MSG.GET
  fallback) and an Object Store put work through each prefix; a KV handle bound with `bind()` writes through the
  prefix; KV mirror writes; the validation of domains and prefixes; one context per prefix.
- `[docs]` New `nats-hub` (JetStream with `jetstream { domain: hub }`, port 14230) and `nats-leaf` (no JetStream,
  connected to the hub, port 14231) fixtures in `docker-compose.yml` (`build/nats/hub.conf`, `build/nats/leaf.conf`);
  `scripts/wait-for-nats-services.sh` also waits until the leaf node's connection to the hub is up. New
  `JetStreamDomainIntegrationTest`, through the leaf node: the default context gets no responders and the domain
  context the hub's account info; a stream and a consumer used end to end (publish, pull, ackSync, a pull consume); a
  KV bucket (put, get, update, delete, keys, read back on the hub; a plain `$KV.` write from the leaf node gets no
  responders); a multi-chunk Object Store object written and read back. It skips when the leaf node is not running.

## [2.33.0] - 2026-11-26

### Added

- `[feature]` `JetStreamContext::resetConsumer($stream, $consumer, ?int $sequence = null)` resets a consumer's delivery
  state through `$JS.API.CONSUMER.RESET` (ADR-60, NATS server 2.14+; nats.go `ResetConsumer()` /
  `ResetConsumerToSequence()`), so a durable consumer can replay messages or move past a range that cannot be
  processed without being deleted and recreated (#274). Without a sequence (or with 0) delivery goes on just above the
  consumer's ack floor; with one it goes on from the first message at or after that stream sequence. The consumer
  sequence starts again at 1. It resolves to the `ConsumerInfo` of the server's reply, whose new `resetSequence`
  property is the stream sequence the next delivery starts from (`reset_seq`; null on every other reply). A sequence
  the consumer's config does not allow (`deliver_policy` other than `all`, `by_start_sequence` or `by_start_time`, or
  one before the consumer's start) fails with a `JetStreamException` carrying code 400 and err_code 10204, the new
  `ApiErrCode::CONSUMER_INVALID_RESET`. A negative sequence (`InvalidArgumentException`) and an invalid name are
  refused before anything is sent. Also new: `JetStreamApi::CONSUMER_RESET_PREFIX`, and the `consumer_reset` key of
  `FeatureSupport::REQUIREMENTS` (2.14).
- A server before 2.14 does not answer the reset at all: on a server advertising such a version `resetConsumer()`
  fails at once with an `UnsupportedFeatureException` (`consumer_reset`, `... nothing was sent`) instead of waiting
  out the request timeout. The consumer itself answers its reset, so a consumer or stream that does not exist gets no
  answer either, on 2.14 too: the call fails with the request timeout, not with "consumer not found".

### Fixed

- `[bugfix]` An ordered consumer (and so a KV or Object Store watch) whose consumer another client resets while it
  is idle, forward past the stream's tail (a `$JS.API.CONSUMER.RESET` with a sequence, on a 2.14 server), held every
  new message back until the stream reached the reset sequence, possibly for good (#274). Its idle heartbeat checked
  only for a `Nats-Last-Consumer` above what it had delivered; one below it, which a reset produces, now
  recreates the consumer from the last in-order message as well. A reset backward, or one followed by a delivery, was
  already recovered by the delivery's consumer sequence going back to 1.

### Changed

- The push consumer's sequence-regression report now reads `... the consumer appears to have been replaced or reset
  (sequence regressed) ...` (was `... replaced (sequence regressed) ...`): a reset by another client, the CLI for
  example, restarts the consumer sequence at 1 too (#274). It is still reported once per episode through the error
  listener, and delivery goes on.

## [2.32.0] - 2026-11-25

### Upgrade notes

- A stream or consumer create/update that sets a version-gated config field (the config fields of
  `FeatureSupport::REQUIREMENTS`; `FeatureSupport::requestedFields()` lists the ones a config asks for) against a
  server too old for it now throws an `UnsupportedFeatureException` (#266). Code that set such a field "just in
  case" against a 2.10 or 2.11 server used to get the stream or consumer without the feature; set the field only
  when the servers support it, or catch the exception. Only the default turns a field off (`false`, `0`, `'none'`,
  `[]`, or leaving it out). A negative `subject_delete_marker_ttl` is not "off" but invalid (a 2.11+ server rejects
  it), so it counts as a request for the feature; a negative `priority_timeout` still asks for nothing, since a
  2.12+ server treats it as unset.
- When the exception comes from the reply check (its message says `... exists without it ...` or `... the state of
  ... is unknown ...`, not `nothing was sent`), the request reached the server. Do not treat the stream or consumer
  as one this call created, and do not delete it as a rollback: a create returns an existing stream or consumer
  whose config matches the request, and the dropped field can make it match, so it may hold messages from before
  the call. Inspect it first (`getStream()`, `getConsumer()`), then decide whether to update, keep or delete it.
- On a 2.11 server in strict mode the pre-flight now answers before the server's own `unknown field` rejection, so
  that exception's code is 0 (was 400) and its message is the pre-flight's.

### Added

- `[feature]` `FeatureSupport::requestedFields($config)` lists the version-gated config fields a stream or consumer
  config asks for, in `REQUIREMENTS` order (#266): each such field set to anything but its default (`null`, `false`,
  `0`, `''`, `'none'`, `[]` and a missing field ask for nothing; a negative `subject_delete_marker_ttl` asks). These
  are the fields the stream and consumer calls check, so code can tell before a request which fields, and with
  `requiredVersion()` which server version, a config needs. Only config fields are listed, never the `schedule_*`
  scheduler features. The two checks themselves, `FeatureSupport::assertSupportedBy()` and
  `FeatureSupport::assertHonored()`, are public for `JetStreamContext` and marked `@internal`: not part of the
  supported API.

### Fixed

- `[bugfix]` A stream or consumer that sets a version-gated config field (the config fields of
  `FeatureSupport::REQUIREMENTS`: `allow_msg_ttl`, `subject_delete_marker_ttl`, `allow_msg_counter`,
  `allow_msg_schedules`, `allow_atomic`, `filter_subjects`, `priority_groups`, `priority_policy`, `priority_timeout`;
  not the `schedule_*` scheduler features) on a server older than the field now fails with the documented
  `UnsupportedFeatureException` instead of succeeding without the feature (#266). The
  README and `FeatureSupport` said such a server rejects the unknown field, but nats-server rejects unknown fields
  only in strict mode: 2.10 never does, 2.11 only with `jetstream { strict: true }`, and 2.12 is the first line where
  strict is the default. A default 2.10 or 2.11 server dropped the field, `createStream()` returned a normal
  `StreamInfo`, and the data path then misbehaved without a word: a `publish(..., ttl:)` message never expired,
  `incrementCounter()` stored a plain message and then failed with `Counter response did not include a value`, and
  `publishScheduled()` stored a message no scheduler would fire. `createStream()`, `addStream()`, `updateStream()`,
  `createOrUpdateStream()` and the five consumer create calls now check twice, for each such field set to anything
  but its default (`false`, `0`, `'none'`, `[]` and a missing field ask for nothing; a negative
  `subject_delete_marker_ttl` asks). Before the request, when the server's INFO version parses as older than the
  field's minimum, the call fails and nothing is sent. After it, when the server's reply does not confirm a
  requested field (a version the client cannot parse, or a mixed-version cluster where an older server answers the
  JetStream API), the call fails naming the field and saying only what the reply shows: a returned config without
  the field means the stream or consumer exists without it, and a reply without a config (missing, null or empty)
  leaves its state unknown. `createOrUpdateStream()` does not retry such a failure as an update. A strict server's
  own `unknown field` rejection is still mapped as before; on a 2.11 strict server the pre-flight now answers
  first, so that exception's code is 0 and its message the pre-flight's.
- `[bugfix]` A strict server's `unknown field "schedule_every"` rejection (or one naming another `schedule_*` key) is
  no longer turned into an `UnsupportedFeatureException` that asks for NATS 2.14 (#266). Since 2.31.0 these keys are
  in `FeatureSupport::REQUIREMENTS` as scheduler features of `publishScheduled()`, not config fields: a strict server
  rejects a stream or consumer config carrying one whatever its version, so the rejection is now the ordinary
  `JetStreamException` with the server's description. `requiredVersion()` still reports 2.14 for these keys.

### Testing & CI

- `[docs]` New cases in `FeatureSupportTest` (which values ask for a feature, a negative marker TTL included; the
  pre-flight over the version forms INFO advertises, with a two-segment, a `v`-prefixed, a pre-release and a 3.0
  version; the reply check over a missing field, a field echoed as its default, a dropped negative marker TTL, and
  replies without a config: missing, null, empty, a list or a scalar) and in `JetStreamContextTest` (every
  stream and consumer create/update call refused on a too-old server with no JetStream API request on the wire; the
  reply check on `createStream()`, `addStream()`, `updateStream()`, `createOrUpdateStream()`, `createConsumer()` and
  `createEphemeralConsumer()`, for a config without the field and for a reply without a config; a negative
  `subject_delete_marker_ttl` on 2.10 and behind an old responder; a new enough server that echoes the fields,
  fields at their defaults on 2.10, and a request for no gated feature that still accepts a reply without a
  config). The fake replies of seven existing tests that send a gated field now echo it, as nats-server does, and
  `testUnsupportedFeatureRaisesTypedExceptionWithServerVersion` maps a strict server's rejection behind an
  unparseable version, the case where that path still runs. `testScheduleFeaturesAreNotConfigFields` checks that
  the `schedule_*` keys are never read as config fields, by `requestedFields()`, the two checks or the mapping of a
  strict server's rejection.
- `[docs]` New `GatedConfigFieldServerVersionOnReconnectTest`: over `tests/Support/ReconnectingTransport.php`, a
  `createStream()` with `allow_msg_ttl` made while the client fails over from 2.11.0 to 2.10.29 passes the
  pre-flight, goes to the 2.10.29 server once and is refused by the reply check, reporting 2.10.29; made while it
  fails over from 2.10.29 to 2.11.0 it is refused by the pre-flight on the replaced connection's version, and no
  create reaches either server. The pre-flight reads the INFO when the call is made, unlike `publishScheduled()`'s
  check in the step that writes the frame (#267); the `requestStreamChange()` docblock and the README say so.

## [2.31.1] - 2026-11-25

### Upgrade notes

- With `reconnectEnabled: true`, `maxReconnectAttempts: 0` now makes no reconnect attempt after a lost connection, as
  documented (#268): the connection closes instead of dialling once more. Code that relied on that single retry should
  set `maxReconnectAttempts: 1`, which makes exactly one attempt.

### Fixed

- `[bugfix]` `maxReconnectAttempts: 0` disables reconnect retries after a lost connection too, as its docblock says
  (#268). The initial connect already read 0 as no attempt, but the recovery after a lost connection ran
  `max(1, maxReconnectAttempts)` attempts: with `reconnectEnabled: true, maxReconnectAttempts: 0` a dropped connection
  waited out one backoff, dialled once more and, when that dial succeeded, carried on with its subscriptions
  replayed, possibly on another server of the pool, and a lame duck notice naming another server started a failover.
  A worker that a supervisor should restart on connection loss, or a CLI tool that sets 0 to fail fast, got one more
  dial after every drop instead. At 0 the connection now ends as it does with reconnect off, on every path that
  notices the loss (a failed read or write, missed pings, a connection-ending frame): Closed, the `Closed` event
  carrying the cause, and `Reconnect is disabled` with the cause as its previous for the operation that noticed it
  (the server's own error for a fatal `-ERR`). A plain publish whose write fails then fails, as with reconnect off,
  instead of resolving into a reconnect buffer; an operation whose read notices the loss with
  `waitForReconnect: false` fails once the connection is Closed, with `Reconnect is disabled` rather than
  `Connection is not open`. A lame duck notice starts no failover: the connection stays until the server closes it.
  The count is global, for the whole server pool: at 0 no server of the pool is dialled. Strictly a `[bc-break]` for
  code that relied on the one attempt (see the upgrade note), flagged `[bugfix]` per the note above: it corrects a
  documented contract. `maxReconnectAttempts: 1` still makes exactly one attempt.
- `[bugfix]` A heartbeat that gives up on a server that stopped answering its PINGs announces the close once. With
  reconnect off, and so at `maxReconnectAttempts: 0` once that ended the same way (#268), the previous tick's PONG read,
  still waiting when the tick that gave up closed the socket, then failed with the EOF of that close and closed the
  connection a second time: the listener heard `Closed` twice, first with `The server did not answer the last PING`,
  then with `Socket closed by peer (EOF)`. It showed with a `pingIntervalSeconds` below 2 s, where that read waits as
  long as the interval (50 ms at least), so the next tick comes while it still waits. A heartbeat PING write that fails
  after another read has ended the connection does not close it again either. A heartbeat read or write that fails on
  a connection opened since still ends that one.

### Testing & CI

- `[docs]` New `ZeroReconnectAttemptsTest` (#268): over the scripted server, which accepts every dial, a failed read,
  a failed publish, a failed SUB, a lame duck notice naming another server, and a request's read meeting a lost
  connection or a fatal `-ERR` with `waitForReconnect: false`, each with reconnect off and with reconnect on at 0
  attempts, the same outcome expected: no dial, Closed, one `Closed` event with the cause. These 6 cases fail on 2.31.0
  at 0 attempts; two more pin exactly one dial at 1 attempt, for a lost connection and for a lame duck failover. The
  heartbeat cases, run the same two ways, keep the previous tick's PONG read waiting across the close made for missed
  pings, run directly and on the heartbeat's own 20 ms timer, and stall a PING write across a close another read makes:
  one `Closed`, with the first cause, and no dial once that read or write has failed. These three fail on 2.31.0 with
  reconnect off too. Two more check that a heartbeat read or write that finds a connection opened since lost still
  ends it.
  `NatsConnection_3MutationTest::testPerformRecoveryMakesAtLeastOneAttemptWhenMaxIsZero`, which pinned the one
  attempt, is now `testPerformRecoveryMakesNoAttemptWhenMaxIsZero`.

## [2.31.0] - 2026-11-25

### Added

- `[feature]` `FeatureSupport::requiredVersion()` reports 2.14 for `schedule_every`, `schedule_cron`,
  `schedule_source`, `schedule_time_zone` and `schedule_rollup`, and `FeatureSupport::serverIsOlderThan()` compares an
  INFO-advertised version with a required `major.minor` the way the atomic batch pre-flight does (numeric prefix,
  pre-release tags ignored, an unparseable version is never older).

### Fixed

- `[bugfix]` `publishScheduled()` refuses what the connected server cannot schedule, before anything is published
  (#267). The README's version table and the docblocks said that `@every`, 6-field cron and the predefined aliases
  need NATS 2.12, but the 2.12 scheduler runs only one-off `@at` schedules: the recurring patterns arrived in
  nats-server 2.14.0, together with the `Nats-Schedule-Source`, `Nats-Schedule-Time-Zone` and `Nats-Schedule-Rollup`
  headers (ADR-51 revisions 3 to 7). On 2.12 a `Schedule::every()`, `Schedule::cron()` or `Schedule::predefined()`
  schedule failed with an opaque `JetStreamException (code 400): message schedules pattern is invalid`, and the
  `source` and `rollup` arguments of an `@at` schedule were sent and dropped by the server without an error. When the
  INFO-advertised server version parses as older than 2.14, these calls now throw an `UnsupportedFeatureException`
  (a `JetStreamException`, so existing handlers still catch it) with the feature `schedule_every`, `schedule_cron`,
  `schedule_source` or `schedule_rollup`, required version 2.14 and the server's version, and nothing is written. A
  time zone is only accepted with a cron schedule, so the cron check covers it. A plain `@at` schedule (with or
  without a TTL) is still published on 2.12, and every call is published as before on 2.14+ or when the version does
  not parse (a proxy, a custom build). Behavior change: an `@at` schedule with `source` or `rollup` on a pre-2.14
  server used to be stored without them and now fails; it never did what it asked for. The version checked is the
  one of the server that takes the frame: on an open connection the call is checked at once, and it is checked again
  in the step that writes the frame (`NatsClient::requestWithHeadersGuarded()`, `@internal`), once a reconnect the
  call waited for is over and before the retry that follows a failed write. A call made while the client fails over
  from a 2.14 server to a 2.12 one is refused there instead of being stored without its source or rollup, and one
  made while it fails over from 2.12 to 2.14 is published there instead of being refused by the INFO of the
  connection being replaced.

### Testing & CI

- New `ScheduledPublishServerVersionTest`: every call that needs 2.14 is refused before any write on servers
  advertising 2.12.15, 2.12.0, v2.12.0, 2.11.4, 1.99.0, 2.13.9 and "2", and published on 2.14.0, 2.14.0-beta.1,
  v2.14.10, 2.15.3, 3.0.0, an unparseable version or none; a plain `@at` schedule is still published on 2.12; a time
  zone on an `@at` schedule and a malformed expression keep their own errors; the refusal messages are pinned. Over
  `tests/Support/ReconnectingTransport.php`, whose sessions can now greet with different versions
  (`$infoByEpoch`): each of those calls made while the client reconnects from 2.14 to 2.12 is refused by the 2.12
  session and no schedule reaches either server, each made while it reconnects from 2.12 to 2.14 is published once
  on the 2.14 session, and a schedule whose write fails on 2.14 and whose recovery lands on 2.12 is refused before
  the retry. All 17 of these cases fail on the first version of the check, which read the INFO before the reconnect;
  an invalid schedule subject on that guarded path is still refused before any write.
  `FeatureSupportTest` covers the new registry entries and the version comparison, and the integration test
  `testJetStreamScheduledPublishNeeds214ForRecurringSchedulesAndNewHeaders` checks the pre-flight against the live
  fixture server (on 2.14+ it reads each schedule back from its own subject, so a schedule firing into the target
  subject during the test cannot change the count). The unit tests that sent `@every`, cron or alias schedules to a
  fake 2.12 server now advertise 2.14, or send an `@at` schedule where the schedule kind was not the point.

### Documentation

- `[docs]` The README's scheduling note, the version table (one row for `@at` at 2.12, one for the recurring
  schedules, `timeZone`, `source` and `rollup` at 2.14), the `publishScheduled()` docblock and the `Schedule`
  builders' docblocks state the right versions. The `$rollup` docblock described `Nats-Schedule-Rollup: sub` as "one
  active schedule per subject"; ADR-51 defines it as a rollup on the message the schedule produces (one schedule per
  schedule subject is the scheduler's own rule), and the `$source` docblock now says what the header does.

## [2.30.1] - 2026-11-21

### Fixed

- `[bugfix]` With reconnect on, `diagnoseNoResponders()` for a user who may pull but not ask for consumer info keeps to
  its timeout when the server goes away (#257). Since 2.30.0 the server's refusal of that user's question ends it at
  once, and the connection is then watched for the rest of the question's time. The watch awaited its own read of the
  socket, and a read that is the first to notice a lost connection, or the lame duck INFO of a server naming another
  one, runs the reconnect or the failover itself and waits for all of it: the diagnosis returned `ServerGoingAway`
  only once the reconnect was over, 3.0 s for a 1 s timeout with the next dial held 3 s, and in general as long as the
  server stayed away, where 2.29.0 returned after 0.17 s. ideaconnect/symfony-nats-messenger calls it after a pull's
  503, and with its `reconnect: true` such a worker's `get()` waited for the whole reconnect, deaf to
  `messenger:stop-workers` and SIGTERM until it ended (ideaconnect/symfony-nats-messenger#131). The watch now keeps one
  read in flight across its 20 ms looks, bounded by the question's time, and awaits it only until the next look: the
  reconnect goes on in the read's fiber, and the look returns `ServerGoingAway` while the client is still reconnecting.
  A read still waiting when the watch returns, on the socket or for a reconnect another fiber runs, ends with it.
- `[bugfix]` `diagnoseNoResponders()` for the same user returns at its timeout over a transport whose idle read
  returns at once (#256). The watch read again at once after a read that consumed nothing, so over a transport whose
  `readLine()` returns `''` when nothing is there, as its contract allows - a custom `TransportInterface`, or the test
  suite's `FakeTransport` in its default mode - it spun at full CPU, no timer of the process fired again, the
  diagnosis's own timeout included, and it never returned. It now pauses 1 ms after such a read, as the client's other
  wait loops do. The shipped socket and WebSocket transports wait in their read and were not affected.

### Testing & CI

- `[docs]` Seven new cases in `DiagnoseNoRespondersTest` (#256, #257). The refused question with reconnect on, the server
  closing the connection or announcing lame duck mode naming another server 150 ms after the refusal, the next dial
  held until the diagnosis has returned: `ServerGoingAway` while the client is `Connecting`, and nothing asked on the
  new connection. The refused question on a connection that stays, over `FakeTransport` with an idle read that waits
  and with one that returns at once, the reads counted through the new `tests/Support/SpinBreakingTransport.php`,
  which pauses every read past 10,000 so that a watch that spins ends at its timeout instead of hanging the suite.
  Three more: a reconnect the watch's read started that fails once the watch has returned reports nothing unhandled,
  and two guards 2.30.0 passes too: the watch's read of the socket ends with the watch during an application close,
  and a read of the watch that fails on a connection that stays leaves it NoAnswer at the timeout. 4 cases fail on 2.30.0, and
  each half of the fix alone leaves the other half's cases failing.

## [2.30.0] - 2026-11-21

### Fixed

- `[bugfix]` A request whose publish the server refuses for lack of permission fails at once, instead of at the end of
  its timeout. nats-server answers a PUB to a subject the user may not publish to with
  `-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection open, and no reply ever comes:
  `request()` and `requestWithHeaders()` waited out their timeout (10 s by default) and failed with a
  `TimeoutException`, and so did the JetStream API calls and JetStream publishes made through them. A `getConsumer()`
  by a user denied `$JS.API.CONSUMER.INFO.>` took 5006 ms with a 5 s timeout (measured on nats-server 2.15.2), and a
  refused publish looked like one whose acknowledgement was late, which may still have been stored. Every request in
  flight to the refused subject now fails as soon as the `-ERR` is read, whichever fiber's read meets it, with the new
  `PermissionViolationException` (1 ms in the same measurement). A request to another subject is left alone, the
  connection stays open, and the error listener still gets the `-ERR`. The subject is read as nats-server quotes it,
  so one with an apostrophe, a backslash or a double quote is matched whole. Found for ideaconnect/symfony-nats-messenger,
  whose transport asks for consumer info when a delivery fails.
- `[behavior]` `requestMany()` to a refused subject throws the same `PermissionViolationException` when it has
  collected no reply, where it returned an empty list at its timeout, as for a subject nobody answers. A refusal is not
  "nobody answered": nats.js ends a request whose publish is refused with the permission error too. Replies collected
  before the refusal are still returned.
- `[bugfix]` `diagnoseNoResponders()` still tells a server going away from one that stays for a user who may pull but
  not ask for consumer info. The server refuses that user's question at once, a server going away as well, so the
  refusal alone would have made every such 503 `NoAnswer` at once, a missing consumer for the caller
  (ideaconnect/symfony-nats-messenger#106). The connection is watched, and read, for the rest of the question's time,
  as while an unanswered question waited before: `ServerGoingAway` when the server closes it or announces lame duck
  mode, `NoAnswer` at the timeout.

  A JetStream operation that publishes with an inbox of its own, `fetchBatch()` and the pull consumer, is not covered:
  a refused pull still ends at its expiry with the 408 of an empty one. The refusal is matched by subject, so an `-ERR`
  for an earlier publish to that subject, left unread, refuses a later request to it as well.

### Added

- `[feature]` `IDCT\NATS\Exception\PermissionViolationException`, a `NatsException` (not a `ConnectionException`) whose
  `getSubject()` names the subject the server refused the publish to. It takes an exception's own arguments first, as
  `JetStreamException` does, and the subject last.

## [2.29.0] - 2026-11-12

### Added

- `[feature]` New `JetStreamContext::diagnoseNoResponders($stream, $consumer, $timeoutMs = null)` tells why a pull
  ended with status 503 (no responders), as a `NoRespondersCause`: `ConsumerNotFound`, `StreamNotFound`,
  `ConsumerFound`, `JetStreamError`, `ServerGoingAway` or `NoAnswer`. nats-server answers a pull with 503 whenever
  nothing is subscribed to the consumer's pull subject: when the consumer or its stream does not exist, and also in
  the last moments of a server that is going away, a graceful stop or lame duck mode, which stops its consumers before
  it closes the connections. NATS 2.15 stops each durable consumer on a file stream in about 10 ms, so with many of
  them pulls land in that moment, and `fetchBatch()` reports both as the same `JetStreamException(503)`: a consumer
  loop that read it as a missing consumer ended, or created the consumer again on the server that was going away
  (ideaconnect/symfony-nats-messenger#106). The method asks the server for the consumer (CONSUMER.INFO) while it
  watches the connection the pull came on. A server that stays answers at once. One that is going away answers
  nothing, since a graceful stop shuts down its eventing, which drops every JetStream API reply, before it stops the
  first consumer, and lame duck mode stops JetStream before it tells the clients it is going away: the cause is
  `ServerGoingAway` as soon as that connection is closed, being recovered or replaced by a reconnect, or draining, or
  its server announced lame duck mode (INFO `ldm`), without waiting for the question's timeout, which the client would
  otherwise keep across a reconnect. An answer read once the connection has been replaced is `ServerGoingAway` as
  well, and a question given up is cancelled. Measured on nats-server 2.15.2 with 48 consumers on a file stream:
  after SIGTERM, pulls got 503 from about 100 ms on and every CONSUMER.INFO sent from then on went unanswered until
  the server closed the connection, about 570 ms in; after SIGUSR2, pulls got 503 from 50 ms on, CONSUMER.INFO went
  unanswered from 45 ms on, and the lame duck INFO came about 515 ms in, the connection staying open. One round trip
  on a server that stays; nothing is asked when the connection is already gone. Call it right after the pull's 503,
  as it watches the connection that is current when it is called, and pause before the next pull: a server in lame
  duck mode keeps the connection open for its grace period when the client has no other server to fail over to, and
  every pull meanwhile gets the 503 again at once. `NoAnswer` also covers a server whose graceful stop takes longer
  than the question's timeout, as it closes the connections only once it has stopped every consumer. The client's own
  pull consumers (`PullConsumerIterator`, `consumePipelined()`) keep reading a 503 as transient, as before.
- `ApiErrCode::CONSUMER_NOT_FOUND` (10014) and `ApiErrCode::STREAM_NOT_FOUND` (10059).

### Fixed

- `[bugfix]` A JetStream API call that nothing answers now fails with `JetStreamException` code 503, as `publish()` and
  `fetchBatch()` do (#161). A server without JetStream, or an account without it, answers such a request with the
  no-responders status at once, and the calls that go through `JetStreamContext::requestJson()` - `accountInfo()`,
  the stream and consumer calls (`createStream()`, `addStream()`, `updateStream()`, `getStream()`, `deleteStream()`,
  `purgeStream()`, `streamNames()`, `listStreams()`, `getStreamMessage()`, `getLastMessageForSubject()`,
  `deleteMessage()`, `createConsumer()`, `addConsumer()`, the ephemeral and push variants, `getConsumer()`,
  `deleteConsumer()`, `listConsumers()`, `consumerNames()`, `pauseConsumer()`, `resumeConsumer()`,
  `unpinConsumer()`) - let the connection's bare `NatsException` ("No responders for subject ...") through, so a
  caller catching `JetStreamException`, as the #161 rule says every JetStream path lets it, missed it. So did four
  plain requests of the buckets: the Key/Value `get()` fallback to STREAM.MSG.GET and the STREAM.INFO pages of
  `getAll()`, and the Object Store `info()` fallback and the subject enumeration of `list()`. The message is now
  `No JetStream responder for subject <subject> (...)`, with the connection's exception as the previous one; code
  that matched the old message on these calls should match the code 503 instead. Found while telling a pull's 503
  apart for ideaconnect/symfony-nats-messenger#106: a CONSUMER.INFO asked of a server without JetStream threw the
  bare exception.
- `[bugfix]` A JetStream API reply that is JSON but not an object (a number, a string, `true`, `null`), which only a
  broken server or proxy sends, now fails the call with `JetStreamException` ("Malformed JetStream API response: not a
  JSON object"), as a reply that is not JSON does. It went on as the array the calls through `requestJson()` decode it
  into, and failed with a `TypeError`. Found by the review of `diagnoseNoResponders()`, which reads such an answer as
  `JetStreamError` now.

## [2.28.0] - 2026-11-03

### Added

- `[feature]` New `NatsOptions::$resendJetStreamPublishOnReconnect` (default `false`): a JetStream `publish()` that
  carries a `$msgId` writes its frame once more on the new connection when the connection it went out on is replaced -
  a reconnect, or a lame-duck failover - before its PubAck came (#249). Such a publish used to wait out the rest of its
  request timeout on the new connection and throw a `TimeoutException` (outcome unknown) whenever the server that took
  the frame, the stream's leader, went down with the connection: nothing sent it again, though the client had already
  failed over and the `Nats-Msg-Id` makes a second copy harmless. Measured in ideaconnect/symfony-nats-messenger#95 on
  a three-server cluster (nats-server 2.15.1, `requestTimeoutMs` 10 s): the retry publish of a failed handler ended
  after 10.3 s with the timeout and the worker exited, while the same frame published again on the recovered connection
  was stored at once.

  With the option on, the request behind the publish remembers the connection generation its frame went out on. Once
  the reconnect is over and that generation has moved, it writes the same frame (subject, payload, headers and the same
  reply subject on the replayed reply inbox) on the new connection, within its own timeout, and whichever reply comes
  first resolves the publish: the stream answers a copy it already stored with a PubAck whose `duplicate` is true. At
  most once per publish attempt; a reconnect after that second write writes nothing more. Only a replaced connection
  triggers it, never a slow reply (a second publish after a plain timeout misfired in the measurements: a slow leader
  answered it with a 409, and with the whole cluster down the wait doubled). A `409 duplicate message id is in process`
  (`ApiErrCode::STREAM_DUPLICATE_MESSAGE_CONFLICT`, err_code 10158, NATS 2.11+) answering the second frame is not the
  outcome: the first frame is still being stored, so the publish keeps waiting for its ack and ends with the
  `TimeoutException` when none comes; answering a frame written once it still fails the publish as before. The second
  write is logged at `info` (`NATS request sent again on the new connection`, with the subject and both generations,
  never the payload). A publish whose own read notices the lost connection with `waitForReconnect: false` still fails at
  once, and with reconnect off nothing changes. Publishes without a `$msgId`, plain requests, JetStream API calls,
  atomic batches and Key/Value or Object Store writes are never sent again.

  Off by default because of two limits, documented with the option: the stream's `duplicate_window` must be longer
  than the request timeout (the 2-minute default is), and on a NATS 2.10 cluster a new stream leader can take a publish
  before it has applied what the old leader replicated, so a copy may be stored twice there (read from the server
  source; 2.15.1 applies first, and the release that changed it is not pinned down).

### Fixed

- `[bugfix]` A publish, a JetStream `ack()`/`nak()`/`term()`/`inProgress()` or a request made after the server had
  closed the connection, while nothing read the socket, no longer goes into the closed socket (#252). The connection
  reads the socket only while an operation waits for a reply, so a close the server sends meanwhile (a restart, a
  rolling upgrade, a failover, `docker stop`) stayed unread, and a write that waits for no reply was still taken by
  the socket and reached no server: the publish resolved and its message was lost; an `ack()` was lost and the message
  came back after its `ack_wait` and was handled again. A request's frame was lost the same way, and the request waited
  for its reply on the recovered connection until its timeout. Measured in ideaconnect/symfony-nats-messenger#98 on a
  three-server cluster (nats-server 2.15.1, the worker's server stopped with `docker stop` while a handler ran): the
  ACK of a handled message, before 1 of 1 still pending after the run, now 0; the Symfony retry copy of a failed one
  (a JetStream publish), before a `TimeoutException` after 10.7 s that ended the worker, now stored at once.

  Before such a write the connection now asks the transport whether the server has closed the socket, and handles a
  yes as a write that failed there (#244, #215): a publish hands its frame to the reconnect buffer and resolves, the
  frame going out on the new connection after the subscription replay; a request recovers and writes again within its
  budget. With reconnect off the write fails with `Reconnect is disabled` (the found close its previous) instead of
  resolving with the frame lost. The question is new, optional `Transport\PeerCloseAwareTransportInterface::peerClosed()`,
  which both built-in transports implement with a peek at the socket: it reads nothing, does not wait and takes about
  half a microsecond. A custom transport without it is written to as before.

  The peek sees a close with nothing left unread before it. A close behind bytes not read yet - a frame the server sent
  just before stopping, or over TLS the `close_notify` alert the server sends ahead of its close - is still found only
  by the next read, as before; so is a WebSocket server's Close frame.

### Testing & CI

- `[docs]` New `PeerClosedBeforeWriteTest` (18 cases, #252): a publish (plain, with headers, an `ack()`, a `nak()`, a
  header block segment, each waiting and not waiting for a reconnect) into a session the server closed unread goes out
  once on the new connection after the replay, nothing into the closed socket; a request is sent on the new connection
  and gets its reply well before its timeout; with reconnect off both fail at once; an open socket is asked once per
  write; `AmpSocketTransport` and `WebSocketTransport` answer false with no socket, on an idle one and while bytes wait
  (which the next read still gets), and true once the peer has closed; a close behind unread bytes, over TCP and over
  TLS, is left for the next read; and end to end on a real socket an ack published after the server closed the
  connection reaches the server on the next one. 14 cases fail without the check. `tests/Support/PeerClosingTransport.php`
  closes a scripted session unread; `tests/Support/LoopbackNatsServer.php` now accepts one connection after another
  and records what was published on each.

- `[docs]` New `JetStreamPublishResendOnReconnectTest` (22 cases, #249) over `ReconnectingTransport`: a publish whose
  connection drops right after its `HPUB` went out sends the same frame on the new session and returns its ack (stored
  now, or a duplicate) well before its timeout, logged without the payload; a lame-duck failover does the same, and so
  does a publish waiting behind the application's own read loop as the connection drops. When both copies are
  answered in one read, the first ack resolves the publish and the second is ignored. A second write that fails,
  and fails again after its own reconnect, is logged as a warning and leaves the publish to its deadline; a logger
  that throws on the second write's record changes nothing. Guards: without a `msgId` (with other headers or none),
  with the option off or with `waitForReconnect: false` nothing is written again and the publish ends as before; a
  counter increment and a scheduled publish, the other JetStream requests with headers, are never written again
  either (a second increment would count twice); a publish with an invalid subject is refused before it subscribes its
  reply inbox or writes anything; a batch request with nothing left to send writes nothing; a
  slow ack without a reconnect gets no second write; a 10158 answering the second frame leaves the publish waiting for
  the first frame's ack, or ending with the timeout, while one answering a frame written once still fails it, and so
  does another error answering the second frame; the second write never extends the timeout; and a second reconnect
  after it writes no third copy. 12 of the 22 fail with the resend disabled; the other 10 are guards. The counter,
  scheduled-publish and invalid-subject cases kill the three mutants a local Infection run on the changed lines found
  escaping, and `NatsOptionsTest` now checks the option's default (off), whose flip no test caught.

- `[docs]` Four mutants of the #214 change that no unit test killed are now covered (#247). CI's Mutation job never
  sees them: its 20 s budget per mutant skips them as too slow. A local diff-mode run with a 300 s budget found them.
  - `PullConsumerStatusInTheChunkOfAConnectionEndingFrameTest` (now 18 cases): a routine status (404, 408,
    `409 Leadership Change`, 503) or a 423 ahead of a `409 Consumer Deleted` in the chunk of a fatal `-ERR` does not
    hide the 409. `onError` gets it once, and the run pulls nothing on the new connection. A classification that
    stopped at the first routine status, or after a 423, pulled on there.
  - `PullConsumerPinRetentionTest`: a single 423 in the retire phase makes the group acquire its next pin serially.
    In the existing case, the second pull's own 423 restarted the serial acquisition too, so a 423 that dropped the
    pin without restarting it went unnoticed. A 423 delayed past a newer pin leaves the group pipelining: the #208
    tests checked only that the pin stays.

  Each new test was checked against a hand-mutated copy of `JetStreamContext` loaded with `auto_prepend_file`: each
  mutant fails the new test aimed at it, while every existing test of both classes passes on it. No production code
  changed.

## [2.27.2] - 2026-10-17

### Fixed

- `[bugfix]` A pull status read in the same chunk as a frame that ends the connection reaches `onError` (#214). Since
  2.23.0 (#210) an infinite run goes on past a fatal `-ERR` (`Stale Connection`, say) or a `PONG` the socket would
  not take once the reconnect has reopened the connection, handing what its pulls held to the handler. The read that
  meets the frame routes what its chunk brought before it throws, so a status from that chunk is on its pull by then,
  and the pulls used to leave the run with it unread: a terminal `409 Consumer Deleted`, which nats-server sends every
  waiting pull as the consumer goes and which a process blocked long enough to draw `Stale Connection` finds in the
  socket next to the `-ERR`, never reached `onError`, and the run pulled on, on a deleted consumer meeting the
  no-responders path (a 503, routine, reported once) and never ending. The same status read on its own, before an
  EOF, ended the run. Now, once every pull's messages have gone to the handler, each pull that brought no message is
  classified in issue order as the retire phase classifies an empty retire: a terminal status ends the run as it ends
  it there (the inbox closed first, #211, then `onError` once, what the overflow holds handed over, the count
  returned, no pull on the new connection), a `423` drops the pin the request sent (#208), the group acquiring its pin
  serially again, and a routine status, or none, changes nothing. A pull that brought messages keeps its status
  unclassified, as in the retire phase. Both paths share the classification (`isRoutineEmptyRetireOfAnInfiniteRun()`,
  `dropsThePinA423Rejected()`) and the end on a terminal status (`reportTerminalStatus()`), so that they keep in step.
  Found by the review of #210 (2.23.0).

### Testing & CI

- `[docs]` New `PullConsumerStatusInTheChunkOfAConnectionEndingFrameTest` (13 cases, #214) over `ReconnectingTransport`
  seen through `WatchedTransport`: a 409 in the chunk of a fatal `-ERR`, with the reconnect done within the read and
  outlasting its wait, reaches `onError` once and ends the run with no pull on the new connection; what the pulls held
  goes to the handler before the status goes to `onError`, and what the overflow took during the hand-over after it; a
  rejection of the inbox while the run closes it, or during that overflow's hand-over, ends the run with the
  rejection; a 423 there makes the next pull go out without the pin and the group acquire its pin serially again; and,
  as guards, a routine status (404, 408, `409 Leadership Change`, 503) leaves the run going, a pull that brought a
  message keeps its 409 unclassified, and a `stop()` during the hand-over keeps its precedence. 7 fail on 2.27.1.

## [2.27.1] - 2026-10-17

### Upgrade notes

A plain publish whose write is the first to notice a lost connection no longer waits for the reconnect (#244). This
covers `publish()`, `publishWithHeaders()`, a JetStream `ack()`, `nak()`, `term()` and `inProgress()`, `respond()`, a
service's replies, flow-control replies and the intermediate messages of an atomic batch. Read these before upgrading:

- **It resolves early.** The publish resolves once its frame is in the reconnect buffer, as a publish made during a
  reconnect always did, not once the frame is written. It used to resolve only after the reconnect and the retry
  write, and to fail with `Reconnect attempts exhausted` when the reconnect gave up.
- **Losses are reported out of band.** A reconnect that gives up, or fails authentication, discards the frame with
  the rest of the buffer. You learn of it from the `errorListener` (`Reconnect exhausted: N bytes of buffered
  publishes were discarded`) and the `Closed` event, not from the publish. A resolved `ack()` never meant the server
  recorded the ack: use `ackSync()` for that, or a JetStream publish for a PubAck.
- **The buffer's limits apply.** A frame that does not fit fails the publish at once with `Connection is not open`,
  the write's error as its previous one: buffering disabled (`reconnectBufferSize: 0`), or the buffer full. The
  reconnect still goes on. A producer that relied on the inline wait to slow down now meets that limit. To wait for
  the frame to go out, call `flush()`, which waits for the reconnect within `requestTimeoutMs` when
  `waitForReconnect` is on.
- **`disconnect()` stays lossy.** A `disconnect()` during the reconnect discards the accepted frame without a report,
  as it discards every buffered publish. The frame is never sent on a later connection. Such a publish used to fail.
  The same holds for a write that fails after you closed and reopened the connection: the publish now fails with its
  write's error and nothing is sent on the new connection, where the frame used to be written to it.
- **The order across publishers changes.** The frame is flushed in the order frames were accepted. It can now go out
  ahead of frames other fibers buffered after it, where it used to come after every frame buffered during the outage.
  A single publisher's frames keep their order.
- **A frame that always fails can exhaust the reconnect.** Like any buffered frame, it now fails every flush. With the
  built-in transports a write error belongs to the socket, not to the frame, so this only affects custom transports
  or test doubles that reject one frame for good. A flush write that fails is retried on the next attempt, so a frame
  may arrive twice, as any buffered frame may.
- **Two waits remain.** The original write itself can still take a while. A publish that finds the reconnect's flush
  sealed under sustained publishing (#165) still waits for the reconnect to end.
- **Code that counted on the wait must wait itself.** A handler whose `ack()` met the dead socket used to return only
  after the reconnect. Code that relied on that, in tests too, calls `flush()` after the publish.

`publishGuarded()`, the pull consumer engine's internal publish, keeps the inline recovery and retry: its guard must
run again after the subscription replay. With reconnect off, a failed write still fails the publish with `Reconnect
is disabled`. Requests, `ackSync()` and JetStream publishes keep their bounded request path.

### Fixed

- `[bugfix]` A fire-and-forget publish whose write failed on a connection still reported Open ran the whole reconnect
  loop inline (#244). `writePublishFrame()` called `recoverConnection()` in the caller's fiber, with no budget or
  cancellation, and wrote the frame again once the loop was over. With the defaults (10 attempts, 100 ms doubling to
  10 s) that is about 100 s for a server that does not come back, and a second publisher whose write failed meanwhile
  joined the same wait. The same frame published a moment later, once the heartbeat had noticed the loss, was
  buffered at once. Measured through `idct/symfony-nats-messenger` (ideaconnect/symfony-nats-messenger#81): an `ack()`
  that met the outage returned after 103 s, one issued during the reconnect in under a millisecond.

  The failed frame now goes to the reconnect buffer, and the recovery runs in a fiber of its own. The frame is
  accepted, or refused, inside the recovery's claim: right after the recovery owns the connection and has left Open,
  before it calls a listener or the logger, closes the socket or dials. Decided in the publisher instead, the decision
  came after the `Disconnected` listener, which could fill the buffer first or close the connection. A write that
  fails while another recovery runs puts its frame into that recovery's buffer without waiting for it. The other states
  are routed explicitly. Closed, being closed, or closed and reopened since the write began: the publish fails with
  its write's error, a raw stream error wrapped in a `TransportClosedException`. Draining: the frame goes to the socket
  the drain holds, within its budget. Open on a newer connection: one direct retry. A connect() of your own dialling:
  the frame is refused. A drain that waits for the reconnect now finds the frame sent, where a slow `Reconnected`
  listener used to let the drain close the connection before the retry.

### Testing & CI

- `[docs]` New `FailedPublishWriteTest` (41 cases, #244) over `ReconnectingTransport`, with the recovery's dial held
  where the publish must be done first. It covers the publish, an HPUB, a JetStream `ack()` and a header block
  segment, each with and without waiting for a reconnect, resolving while the dial is held, then sent once after
  `CONNECT` and the replay. The other cases: a second failed write, and one failing while another fiber's recovery
  runs, joining that recovery's buffer; a `Disconnected` listener that publishes or closes; the buffer disabled, an
  exact fit, one byte short, full, and a segment larger than the buffer; persistent and partial flush failures and an
  ambiguous one; authentication failure; slow and throwing listeners and loggers; a close before the recovery claims
  the connection; what the recovery's fiber finds when it runs; the one tick a frame buffered that way yields; a sealed
  flush; a drain waiting for the reconnect and one already under way; an atomic batch committed behind its buffered
  intermediates, or failed when they do not fit. The close and claim cases use the new
  `tests/Support/HeldFailingWriteTransport.php`, which holds a write back and fails it when the test says.
- `[docs]` New live test `JetStreamIntegrationTest::testAPlainAckWhoseWriteMeetsTheDeadSocketReachesTheRestoredServer`:
  a plain `ack()` whose write meets a severed socket resolves while dials are refused, and the consumer has nothing
  waiting for an ack once a flush returns after the reconnect.
- `[docs]` Restaged for the new contract: the `NatsConnectionTest` failed-publish cases (ordering now by admission;
  the #144 handler test fails its write once; the others wait for Open), `CloseIntentTest` (a disconnect discards the
  accepted frame; a late write after a reopen fails; new: a write failing during a disconnect is wrapped),
  `OperationReadReconnectTest` and `PullConsumerReconnectTest` (a handler or `onError` that publishes on the dead
  connection waits for the reconnect with `flush()`). The `ReconnectedListenerTest` cases that pin the retry after the
  reconnect now use `publishGuarded()`, which keeps it.

## [2.27.0] - 2026-10-14

### Upgrade notes

- A subscription-limit failure is now a `SubscriptionLimitException`. It extends `ConnectionException`, so every
  `catch (ConnectionException)` and `catch (NatsThrowable)` still catches it, and its message is unchanged. Only code
  that compares the exact class name, such as `$e::class === ConnectionException::class`, sees the difference.

### Added

- `[feature]` New `IDCT\NATS\Exception\SubscriptionLimitException`, a final subclass of `ConnectionException`, for the
  connection's subscription limit (#242). A caller could recognise the server's `-ERR 'maximum subscriptions exceeded'`
  only by matching exception text, since the one classifier, `NatsClient::isSubscriptionLimitError()`, is internal and
  takes the bare `-ERR`. The client now builds the typed error wherever it built a plain `ConnectionException` for the
  limit: the read that meets the `-ERR` (`Server sent error frame: ...`, thrown, or handed to the error listener by the
  heartbeat, a reconnect's replay and the other reading loops that report it); a request whose shared reply inbox was
  dropped for it; a pull fetch or batched Direct Get whose reply inbox was dropped for it; and a guarded subscribe
  whose replayed `SUB` the new server rejected for it. The type tells the reason, not the connection's state: the
  server sends the same `-ERR` when it refuses a `SUB` beyond the limit, keeping the connection open, and when an
  account's limit is lowered below what the connection holds, closing the connection about 20 ms later. And since the
  `-ERR` names no subscription, an error about a reply inbox still says the server may have rejected it. A pull
  consumer run keeps failing with a `JetStreamException`; when the subscribe itself reported the rejection, the typed
  error is its previous one. Other server errors keep the plain class. Asked for by
  ideaconnect/symfony-nats-messenger#76, which turns the limit into Symfony's `TransportException` for its pulls.

### Testing & CI

- `[docs]` New `SubscriptionLimitExceptionTest` (6 cases, #242) over `SubscriptionLimitServer`: the operation whose read
  meets the limit `-ERR` fails with the typed error, the heartbeat's read hands the listener the same type, the `-ERR`
  of a server that closes the connection behind it is typed the same while the EOF still ends the connection, and three
  other server errors keep the plain class (guards). `JetStreamInboxRejectionTest` and `MuxInboxRejectionTest` now
  assert the type of every limit error they produce, the typed previous error of a fetch and a pull consumer run whose
  replayed inbox was rejected, and the plain class of a permissions violation and a fatal `-ERR`;
  `ExceptionHierarchyTest` asserts the new class is a `ConnectionException` and a `NatsThrowable`.

## [2.26.8] - 2026-10-13

### Fixed

- `[bugfix]` The `UNSUB` a dropped shared reply inbox owes is written only on the connection it was dropped on (#193).
  A mux dropped for a `maximum subscriptions exceeded` `-ERR` is queued for release, since the `-ERR` may have been
  another subscription's and the server may still hold it, and the next request's install (or a drain, #213) writes
  its `UNSUB` ahead of the new `SUB`. The queue outlived a reconnect: a mux dropped on a connection then lost was
  released again on the new one, which never held it, and a replayed mux the new server rejected got a second `UNSUB`
  after the one the replay writes. `connectOnce()` now forgets the old connection's mux releases, as it does the
  guarded inboxes' (#175), and `finishReplayWindow()` takes the sid whose `UNSUB` it writes off the mux list. The
  release on the same connection is unchanged. The server ignores an `UNSUB` for a sid it does not hold, so this only
  removes wasted bytes. Found by the review of #175 (2.19.0).

### Testing & CI

- `[docs]` New `MuxReleaseAcrossReconnectTest` (11 cases, #193) over `SubscriptionLimitServer`: a mux dropped and its
  connection lost, a replayed mux the new server rejects, the same after the first `SUB`'s write fails (each through
  `request()` and `requestMany()`), a drain after each, and the same-connection release kept for the next install and
  for a drain (guards). 8 fail on 2.26.5.

## [2.26.7] - 2026-10-13

### Fixed

- `[bugfix]` A chunk a custom transport hands over after the connection its read started on was replaced, or closed,
  is parsed with that connection's parser and dispatched as that connection's (#205). The read used to push it into
  the parser that was current when it returned, the new connection's, and dispatch it as the new connection's: the old
  server's `PING` was answered there, its `PONG` or a late reply could confirm the new connection's reply inbox, its
  `INFO` replaced the new server's info, and a partial frame left the new parser expecting payload, so the new server's
  own `PING` was taken as payload and never answered. `readChunk()` and the heartbeat's read now capture the parser,
  the connection generation and the terminal-close count before they read, and `dispatchFrames()` takes that origin, so
  the #182 rule for the old server's frames covers the whole chunk: its messages go to the subscriptions the reconnect
  replayed, its control frames are not applied, its `-ERR` is reported as the old server's. A corrupt late chunk still
  reports its parse failure and delivers the messages ahead of it, but starts or joins no recovery of the new
  connection, and a heartbeat tick whose connection was replaced while its `PING` was written does not read the new
  socket. The built-in transports cannot complete a read that late (their `close()` ends it); the
  `TransportInterface::readLine()` docblock now says a read belongs to the connection it started on. Found by the
  review of #191.

### Testing & CI

- `[docs]` New `LateTransportReadTest` (35 cases, #205), over a transport that holds a read's chunk across a
  reconnect: through your read, an operation's and the heartbeat's (with and without its tick's generation), a late
  `PING` and half `MSG`, a late chunk finishing the old parser's message, a late `PONG` or reply not confirming the new
  inbox, a late `INFO` and `-ERR`, a late corrupt chunk, a terminal close alone, an unchanged connection (guard), a
  corrupt late chunk not joining the new connection's recovery, and an obsolete heartbeat tick. 31 fail on 2.26.5.

## [2.26.6] - 2026-10-13

### Fixed

- `[bugfix]` A lame-duck failover whose reconnect is refused authentication reports the refusal once through the
  error listener and the asynchronous error log, also when it joins another fiber's recovery (#201). `performRecovery()`
  reports a refusal before it rethrows it, and both failover catches - inline for your own read, and in the failover's
  own fiber for an operation's read (#191, 2.21.0) - reported it again, so metrics or alerting built on the listener
  counted it twice. They now go through one helper that leaves an `AuthenticationException` alone and reports
  everything else, so "Reconnect attempts exhausted", which recovery does not report itself, is still reported once.
  The `Closed` event, its error and the fail-fast stop after a refusal are unchanged. Found by the review of #191.

### Testing & CI

- `[docs]` New `LameDuckAuthenticationReportingTest` (16 cases, #201): the inline and own-fiber failover refused,
  with normal, throwing-listener and throwing-logger reporting; both paths joining a heartbeat recovery whose dial is
  held; exhaustion still reported once; a refusal outside lame duck still reported once and thrown; two separate
  refusals with identical messages each reported. 12 fail on 2.26.5.

## [2.26.5] - 2026-10-13

### Fixed

- `[bugfix]` Your own read already waiting - `processIncoming()` or `readIncoming()` on the socket, or for the read
  slot - is woken when another fiber's read stops a subscription at a handler failure, and returns zero frames (#199).
  Since 2.20.0 (#186) your read continues such a subscription before it reads, but only once, at its start: one
  already waiting stayed waiting, so the rest of that subscription waited for the server's next bytes (on an idle
  connection its next `PING`, two minutes away by default) or for the read's own cancellation. It takes two of your
  reads at once, or an operation under `handlerErrorsFailOperations: true` whose read is held up in a handler that
  awaits while your read loop waits. A stop now fires a one-shot, connection-level wake-up that only your reads'
  slot wait and socket read take, right before they wait: a woken read returns `IncomingChunkResult(0, false)` (0 from
  `processIncoming()`), its transport read cancelled with nothing consumed, and your next call continues the stopped
  subscription before it reads, throwing its next handler failure if there is one. Keep reading after both an
  exception and a zero-frame result. Your cancellation still wins when both fire, with its own reason; operations'
  reads, recovery and failover are unchanged, and a fired wake-up is never reused, so an idle loop does not spin. This
  was a documented boundary of #186 (`readIncoming()`'s docblock), now removed. Found by the interleavings review of
  #186 (2.20.0).

### Testing & CI

- `[docs]` New `StoppedSubscriptionReadWakeupTest` (19 cases, #199): your read on the socket or waiting for the slot
  woken by a stop from your own held-up read or a poll, by a handler failure or an escaped overflow, through both read
  APIs; an unrelated operation keeping the socket; both of your waiters woken by one stop; no reuse of a fired wake-up;
  your cancellation's reason winning in either firing order; the default reporting mode not waking your read. 12 fail
  on 2.26.3. `HandlerFailureInYourOwnReadTest::testAMarkSetWhileYourOtherReadWaitsOnTheSocketWaitsForTheServersNextBytes`,
  which pinned the old boundary, becomes `testAMarkSetWhileYourOtherReadWaitsOnTheSocketWakesItBeforeTheServersNextBytes`.

## [2.26.4] - 2026-10-13

### Fixed

- `[bugfix]` An operation a `DiscoveredServers` or `LameDuck` listener started and did not await failed at once or read
  the leaving socket, depending on which read brought the lame-duck `INFO` (#203). When your own read brought it, the
  failover ran inline in the listener's fiber, which became the recovery fiber, and every operation called from that
  fiber was taken for one issued inside the recovery, which the #145 guard refuses: a `request()`, a
  `processIncoming()`, `connect()`, `drain()` and the rest failed with `Connection is not open` although nothing
  inside the recovery awaited them (a queued `drain()` hit the same false self-join rejection). Each operation now records
  when it is called whether it is issued inside the recovery, and only then is refused; one issued before waits for
  the failover within its own timeout and runs on the new server. When an operation's read brought the `INFO`, the
  failover started in a fiber of its own after the listener returned, and a `processIncoming()` the listener started
  read the leaving socket first: the client's own close of it was reported as `Socket closed by peer (EOF)`. A read
  made while such a failover is leaving the connection now waits for the failover's completion (#202's boundary,
  not the `Reconnected` listener) within its cancellation and wake-up, and returns 0 without reading either socket;
  `waitForReconnect: false` refuses it at once, a mark for an older connection does not hold up the new one, and a
  drain's flush still reads the connection it drains. Timeouts, cancellations, event order and exception messages are
  unchanged. Not changed: the failover still starts once these listeners return, so an operation a listener awaits
  runs on the leaving server; and a listener inside a recovery that awaits a future kept from before it, whose
  operation waits for that recovery, still waits with it (a `request()` until its timeout). Found by the review of
  #191 (2.21.0).

### Testing & CI

- `[docs]` New `ListenerOperationFailoverTest` (53 cases, #203): side operations started from both listeners on both
  failover paths, directly and wrapped in `async()`; the ten other entry points, `connect()` and `drain()` included;
  waiting disabled; a side request's and a side read's own cancellation and deadline while the failover's dial is held;
  a side read returning while the `Reconnected` listener is held. 37 of them fail on 2.26.3.
  `NatsConnectionInternalsTest::testAwaitOpenConnectionWaitsAgainWhenAnotherReconnectFollows` passes `false` for the
  operation's provenance, the new second argument of `awaitOpenConnection()`.

## [2.26.3] - 2026-10-13

### Upgrade notes

- A pull consumer run (`pullConsumer()->handle()`, finite or infinite) no longer ends when its read meets an `-ERR` the
  server keeps the connection open for (`maximum subscriptions exceeded`, `Invalid Publish Subject`, a `Permissions
  Violation` such as `... for Publish with Reply of ...`): it reports it to the `errorListener` and the logger and
  goes on (#209). Code that restarted a run after `handle()` threw `ConnectionException: Server sent error frame: ...`
  for such an `-ERR` will no longer see it there; watch the error listener instead. The run's own reply inbox rejected
  still fails `handle()`, now always with the `JetStreamException` naming the inbox.

### Fixed

- `[bugfix]` A pull consumer run ended when its read met an `-ERR` the server keeps the connection open for, such as
  `maximum subscriptions exceeded` for an application's `subscribe()` beyond the subscription limit, a Key/Value
  watch or the shared reply inbox of a first `request()` (#209). The run's only `SUB` is its guarded reply inbox,
  whose rejection is tied to it in the dispatch whichever read meets it, and a denied `PUB` of the run draws a
  recoverable `-ERR`, so such an `-ERR` was never the run's: it ended the run, an infinite one too, with an error
  naming neither the consumer nor the `SUB` it answered, after handing over what the pulls held. The engine's read
  now reports it to the `errorListener` and the logger (`NATS connection error: Server sent error frame: ...`) and
  the run goes on, its partial batch kept, in finite and infinite mode alike, as a service's `run()` does. The
  report is queued where the `-ERR` is classified and sent once the chunk is dispatched, so another subscription's
  handler failure under `handlerErrorsFailOperations` or an overflow under `slowConsumerErrorsFailOperations` in
  the same chunk still ends the run, also from the parsed prefix of a chunk that fails to parse, and a fatal `-ERR`
  keeps its rules. When the run's own read met the limit `-ERR` that rejected its own inbox, `handle()` used to
  fail with that bare `ConnectionException`; it now fails with the `JetStreamException` naming the inbox, as README
  said. Requests, fetches, batched Direct Get, queue polls and your own reads keep failing on such an `-ERR`. An
  internal `reportServerErrors` flag on `readIncomingForOperation()` carries this; `alwaysReport` would also have
  reported handler failures and overflows regardless of the options and delivered other subscriptions' leftovers.
  Found by the review of #197 (2.22.0).

### Testing & CI

- `[docs]` New `PullConsumerServerErrorTest` (27 cases, #209) and `OperationServerErrorReportingTest` (17 cases): an
  unrelated nonfatal `-ERR` reported while the run's partial batch is kept, finite and infinite; an application's
  `subscribe()` beyond the limit next to a running consumer; the run's own inbox rejection with the
  `JetStreamException`; a configured handler or overflow failure, or a fatal `-ERR`, in the same chunk still ending
  the run; the flag's opt-in, policy, ordering, observer and fatal-precedence rules.
  `PullConsumerConnectionEndingFrameTest::testAnErrKeepingTheConnectionOpenStillEndsTheRun`, the guard of the old
  behaviour, is replaced by `testAnErrKeepingTheConnectionOpenIsReportedAndTheRunContinues`;
  `ServerErrorKeepingConnectionTest::testAnOperationsReadLeavesTheRemainderToYourNextRead` gains a row for a read
  with the new flag, which, unlike a serving loop's, delivers no other subscription's leftovers.

## [2.26.2] - 2026-10-12

### Fixed

- `[bugfix]` A request or `requestMany()` waiting for a replacement reply inbox to be confirmed now checks the inbox
  before each confirmation read, not only after one (#204). After a read that returned without reading, the wait
  pauses for 1 ms; when another fiber's read dropped the inbox in that pause (the server's renewed `maximum
  subscriptions exceeded`, or a permissions violation naming it), the next read was made with the forgotten
  confirmation fence: no wake-up, so on an idle connection the request waited out its timeout (`Request timed out
  for subject ... while waiting for the reply inbox to be set up`) instead of failing with the dropped-inbox error
  at once, and a lame-duck `INFO` that read took was failed over inline, past the request's timeout. Now the request
  fails at once with the dropped-inbox or the permissions error, without another read and without being sent, as
  README Request/Reply describes; a later request still installs a fresh inbox. Needs a connection at its
  subscription limit and another fiber's read meeting the rejection in a 1 ms window, hence rare. Found by the
  review of #191 (2.21.0).

### Testing & CI

- `[docs]` New `MuxConfirmationPauseTest` (16 cases, #204): `request()` and `requestMany()` whose replacement inbox is
  rejected during the confirmation pause (limit, limit then a queued lame-duck `INFO`, permissions) fail before
  another socket read and are not sent; a replacement inbox installed by another request during the pause, left
  unconfirmed or confirmed, does not adopt the original request; guards for a rejection in the read the request
  waits behind (failing without another pause), a confirmation during the pause and a terminal close. The tests hold
  the real 1 ms pause timer instead of relying on timing.

## [2.26.1] - 2026-10-12

### Fixed

- `[bugfix]` An operation whose read got a chunk that fails to parse ran the reconnect inline and waited for all of it
  (#195): past its own deadline, past its wake-up (a reply delivered from the frames ahead of the bad bytes came back
  only once the reconnect was over), and also with `waitForReconnect: false`. Since #178 (2.14.0) and #191 (2.21.0)
  such an operation - a `request()`, `requestMany()`, a `SubscriptionQueue` poll, a fetch, a pull consumer, Key/Value
  `keys()` and `history()`, a flush waiting for its `PONG` - recovers a lost socket and a lame-duck failover in a fiber
  of its own and waits only within its own wait, but the parse-error path still called the recovery inline, so a
  `request()` with a 300 ms timeout came back only after the outage. A chunk fails to parse on an unknown control
  line, a malformed `MSG`/`HMSG` line, a frame over the bound derived from the server's `max_payload`, or a payload
  not ended by CRLF: a server or proxy bug, hence rare. The read still delivers the frames ahead of the bad bytes and
  reports the `ProtocolException` first, then recovers through the same helper as a failed read: the operation times
  out at its deadline with the recovery carrying on, returns at once what those frames brought it, or with waiting
  disabled fails at once with `Connection is not open`, the `ProtocolException` its previous. A lame-duck `INFO`
  among those frames now fails over in a fiber of its own too, as from a chunk that parses, and the recovery joins
  it, which removes the exception README item 9 documented. Your own `processIncoming()`/`readIncoming()`, a serving
  loop's read and the heartbeat still recover inline and wait for all of it. Found by the review of #191 (2.21.0).

### Testing & CI

- `[docs]` New `CorruptChunkOperationReadTest` (9 cases, #195): a request whose reply is a corrupt chunk times out at
  its deadline, or fails at once with waiting disabled; a reply, or a poll's message, ahead of the bad bytes returned
  at once; a poll with nothing for it returning at its deadline; a lame-duck `INFO` ahead of the bad bytes failing over
  in a fiber of its own; your own read still waiting for the whole recovery. Each holds the recovery's dial until the
  operation has returned.

## [2.26.0] - 2026-10-12

### Upgrade notes

- One of the library's operations whose read started a reconnect, or brought a lame-duck `INFO` that started a
  failover, is now let go when the reconnect is over, as an operation that joined it is, instead of when the
  `Reconnected` listener and the delivery of what the reconnect read have finished (#202). That listener and that
  delivery go on in the reconnect's fiber, so the operation can return while they still run; a listener must not
  count on such an operation having waited for it. Your own `processIncoming()` and `readIncoming()`, a serving
  loop's read, the heartbeat and an operation whose write started the reconnect still wait for all of it.

### Changed

- `[feature]` An operation whose read starts the recovery no longer loses its result to a slow `Reconnected` listener
  or a slow handler in the delivery after the reconnect (#202). When the read of a `request()`, `requestMany()`, a
  `SubscriptionQueue` poll, a fetch, a pull consumer or a `flush()` meets a lost connection (#178), or brings a
  lame-duck `INFO` (#191), it starts the recovery in a fiber of its own and waits for it within its own timeout. It
  used to wait for that fiber to end: past the reconnect itself, through the announcement of the new connection,
  which runs the `Reconnected` listener, and the delivery of what the reconnect read, which runs the handlers in sid
  order. A listener, or a handler of a lower sid, that took longer than what was left of the operation's timeout
  made it time out although its message was queued or its reply was on the new socket; a `request()`'s reply was
  then lost, and a fetch's messages came back only after `ack_wait`. Operations that joined the reconnect were
  already let go when it was over. The read now waits for a completion of its own, settled at the same point as the
  joiners' (after the handshake, the subscription replay, the reply inbox's confirmation and the flush of buffered
  publishes), or when its recovery returns having done nothing (a close, a recovery already done by another fiber),
  or with the recovery's error. It then looks again: a poll takes what the reconnect read for its subscription, and
  a request reads its reply on the new socket. Failed recoveries keep their errors, a deadline or a wake-up still ends
  only the wait, and the recovery carries on. A request's reply already queued on the shared request inbox behind a
  slow handler of a lower sid still waits for that handler. Found by the review of #191 (2.21.0).

### Testing & CI

- `[docs]` New `OperationRecoveryCompletionTest` (13 cases, #202): a poll or a request whose read started the recovery
  or the failover returns while the tail is held, joiners as guards, an application read that still waits, a listener
  that recovers again after the initiating poll returned, and a skipped recovery of a replaced connection.
  `OperationReadReconnectLifecycleTest::testAPollThatWaitsForAllOfTheReconnectReturnsAfterTheReconnectedListener` is
  replaced by `testAPollReturnsWhileTheReconnectedListenerStillWaits`, and
  `testAPollFromAReconnectedListenerWhoseOwnReadFindsTheNewConnectionGoneReconnectsItAgain` starts the first reconnect
  with an application read, since an outer poll of the same queue could now take the one message itself.

## [2.25.10] - 2026-10-12

### Upgrade notes

- A `pinned_client` pull consumer's iterator now remembers the group's pin as soon as a message carrying it arrives
  (#208), so a later `handle()` on the same iterator resends it however the earlier run ended. A 423 clears only the
  pin its own pull sent. A grouped run still pulls one request at a time until the first batch under its pin has
  been delivered, also after receiving the pin.

### Fixed

- [bugfix] A `pinned_client` pull consumer run that ended while its first pull (or the first after a 423) still held
  messages left the iterator without the pin, so `handle()` again on the same iterator pulled without it, and the
  server held that pull, and every other client of the group, until the pin's `priority_timeout` (two minutes by
  default) had passed (#208). The pin was taken only from a batch the run retired or handed over to the handler, never
  when the run ended first: a failure (a fatal `-ERR`, the connection lost with `waitForReconnect: false`, another
  subscription's handler under `handlerErrorsFailOperations`, a rejected inbox), `stop()`, `disconnect()` or the
  client's `drain()`. The pull-inbox router now remembers a grouped run's pin as each data message arrives, before it
  routes the message, so every way a run ends keeps it, also a `stop()` followed by `handle()` while the old pull's
  write is still completing. Delivery no longer takes a pin from what a pull buffered, so an old message cannot
  restore a pin a 423 rejected after it arrived. A run still pulls serially until the first batch under its pin
  retires (a pin received on the first message no longer lets it fan out early), and pipelines at once with a pin
  inherited from an earlier run. Each pull records the pin it sent, and a 423 clears the live pin only when it is
  that one, restarting serial acquisition: a 423 delayed past a newer pin, received by the same run or another run of
  the iterator, leaves the newer pin alone. Against nats-server 2.12 the report measured the restart's message 7.5 s
  late with `priority_timeout` 8 s; the new live test (`priority_timeout` 30 s) gets it at once, where the unchanged
  code was still waiting at the test's 10 s bound. Found by the review of #197 (2.22.0).

### Testing & CI

- [docs] New `PullConsumerPinRetentionTest` (20 cases, #208): the restart's first pull keeps the pin of an unretired
  first pull across seven endings, with the old pull's write still completing, after a 423, against a delayed 423 of
  an older run and when another run loses an inherited pin; serial re-acquisition after a 423; an old buffer not
  restoring a rejected pin; frames that must not change the pin; a pinless group fanning out; an ungrouped run taking
  no pin. New live `JetStreamIntegrationTest::testJetStreamPinnedGroupKeepsItsPinWhenARunEndsBeforeItsFirstPullRetires`
  (stop, and another handler failing the run) against a `pinned_client` consumer.

## [2.25.9] - 2026-10-11

### Upgrade notes

- A pull consumer run's set-up of its inbox (`_INBOX.JS.PULL.<nuid>.*`, before its first pull) now has one
  `requestTimeoutMs` for the whole set-up: the wait for a reconnect in flight, the `SUB` write and the recovery of a
  failed write together (#198). It used to have up to two fresh `requestTimeoutMs` waits for a reconnect, and a `SUB`
  write without a bound. When that budget runs out without a `stop()` or `drain()`, `handle()` still fails with a
  `TimeoutException`, now worded `Subscribe to "_INBOX.JS.PULL.<nuid>.*" timed out within the operation budget` (it
  was `... timed out waiting for the connection to be re-established`), or with the detailed `JetStreamException` of
  an inbox rejection the server sent meanwhile. Public `subscribe()` is unchanged.
- A run whose `stop()` or `drain()` came before its engine started no longer subscribes an inbox only to release it at
  once: it returns 0 without a `SUB`.

### Fixed

- [bugfix] A pull consumer's `stop()` or `drain()` during its inbox set-up was seen only once the set-up ended (#198).
  The case: a worker whose `handle()` starts while the connection reconnects (a run restarted during an outage, or
  `handle()` with `setIterations()` in a loop) and is told to shut down meanwhile, a SIGTERM during a rolling restart of
  the NATS cluster, say. #181 (2.17.0) made the iterator's `stop()` and `drain()` from another fiber end the engine's
  pump read and idle backoff at once, but not the run's first wait, the subscribe of its pull inbox, which can wait for
  a reconnect, the `SUB` write, and the recovery of a failed write. The run went on waiting: when the reconnect came
  back, it subscribed the inbox on the new connection only to release it at once, and when it did not within
  `requestTimeoutMs` (10 s by default), `handle()` failed with the subscribe's `TimeoutException` although the run had
  been told to stop; a `SUB` write that met a dead socket after the reconnect could add a second `requestTimeoutMs`.
  The set-up now waits with the run's stop and drain wake-ups next to its budget: either signal ends it at once, and
  the run returns 0 with no pull issued, so nothing is delivered or lost. A cancelled subscribe releases what it
  registered: a `SUB` not written yet is never written, one waiting for the recovery is not replayed on the new
  connection, and one already written or replayed is followed by its `UNSUB`, on that session. The shared reconnect
  goes on for the other operations. A signal latched before the engine starts skips the subscribe. Without a signal
  the set-up still waits for the reconnect within its budget and then pulls. A rejection of the inbox the server sent
  while the set-up waited (permissions, or the connection's subscription limit) still fails the run with its detailed
  `JetStreamException` when the budget runs out, the timeout as its cause, rather than a bare timeout; with a signal
  the run returns 0. A connection failure stays a failure even when a signal lands after it. This is the iterator's
  `drain()`; draining the client is unchanged. Found by the implementation brief of #188 (2.19.0).

### Testing & CI

- [docs] New `PullConsumerSubscribeWakeUpTest` (28 cases, #198): a signal while the set-up joins a recovery or recovers
  a failed `SUB`, latched before the engine starts, outside a run, during a held `Reconnected` listener and during a
  `SUB` write held before or after acceptance; recovery and a genuine timeout without a signal; a restart during the
  set-up; a recorded rejection with a timeout, stop or drain; and a signal after the connection failed.
  `PullConsumerWakeUpTest::testAStopThenHandleAgainBeforeTheFirstRunStartedEndsItBeforeItPulls` now expects one `SUB`
  (the second run's) and no `UNSUB`.

## [2.25.8] - 2026-10-11

### Testing & CI

- `[docs]` Two wall-clock tests no longer flake on slow runners (#185). Both now decide by the order of events.
  - `OperationReadReconnectLifecycleTest::testAClosedListenerThatSuspendsWhileTheReconnectGivesUp` suspended its
    Closed listener 0.3 s or 0.8 s against poll deadlines of 3 s and 0.3 s. It checked Closed the moment the timed-out
    poll returned, but on a slow runner the three refused reconnect attempts were not over by then (Connecting). The
    listener is now held on a gate the test opens. In the exhaustion case, with a 30 s deadline, the poll must still
    wait once the listener has been entered and the queued work has run; let go, the poll gets the exhaustion error.
    In the timeout case the listener stays held until the 0.3 s poll has returned nothing, and Connecting is allowed
    at that point. Both still end Closed with the same events and dials.
  - `OperationReadWakeupTest::testOperationGetsWhatADispatchWaitingOnAPongWriteBrings` required its result within
    1.5 s. A runner under coverage took 2.58 s, with the hold-up ended as designed. The result now has to win a race
    against a referenced timer of the operation's 3 s deadline, armed before the operation starts, which the broken
    reads could not win.

  Both still fail on the regressions they guard against. No production code changed.

## [2.25.7] - 2026-10-11

### Testing & CI

- `[docs]` The no-spin tests see a timer loop inside the connection's read again (#184).
  `ReadWakeupLifecycleTest::testTwoPollsOfOneQueueWithOneMessage` and
  `OperationReadReconnectLifecycleTest::testAnOperationParkedOnTheReconnectItStartedDoesNotSpin` counted what returns to
  the operation (its looks at its result) and what reaches the socket (its reads). A wait that polls on a timer inside
  the connection does neither: polling the read slot while the application's read holds it, or polling the recovery
  while a reconnect backs off. It registers hundreds of timers and was invisible to both counts. The process-wide count
  of event-loop registrations that used to catch it was dropped in 2.18.0, because clients earlier tests left
  reconnecting landed their handshake bursts in the wait.

  Both tests now run each data case in a process of its own (`#[RunInSeparateProcess]`,
  `#[PreserveGlobalState(false)]`). Each installs `tests/Support/LoopRegistrationCounter.php` first: a transparent
  driver around the loop's, `tests/Support/RegistrationCountingDriver.php`, which counts every registration. Each test
  bounds the registrations over its wait to fewer than 50, next to the existing counts: six and four on the current
  code. A 1 ms loop in place of either wait registers some 900 to 1,800, and tens of thousands with no delay, also when
  it runs in a detached fiber. All six such loops pass the old assertions and fail the new bound.

  `LoopRegistrationCounterTest` (10 cases) covers the driver's forwarding and counting, the windows, and the isolation:
  a fresh process and loop per case, and install() refusing a loop that has callbacks or has run. No production code
  changed.

## [2.25.6] - 2026-10-11

### Testing & CI

- `[docs]` `RetirePullInboxTest::testADrainThatNeverAsksForTheHandOverEndsItReleasedAtTheRequestTimeout` no longer
  fails when the drain is slow to ask its participant. The release ends at the request timeout, at whichever comes
  first of two deadlines: its own budget, or the seal of the drain's delivery, which ends the requests in flight at the
  drain's budget. The drain's deadline starts first, but the test measured its 0.15 s lower bound from the release's
  call. In the coverage run Infection starts with, the drain took about 55 ms to ask, and the release ended 0.145 s
  after the call. That failed the post-merge mutation jobs of 2.25.5 before any mutant ran. The bound is now measured
  from the drain's start. The test still fails when the release does not wait for the drain (0.002 s).

## [2.25.5] - 2026-10-11

### Testing & CI

- `[docs]` The scripted reconnect server keeps the order of writes (#192). `tests/Support/ReconnectingTransport.php`
  ran each write on its own and held up only the one matching a stall, so a write made during a stall reached the
  session before the stalled one, which no socket does: bytes reach a server in the order they were written, and the
  built-in transports hand them over in the caller's fiber. Since the connection ties PONGs to PINGs by order (2.19.0),
  a heartbeat PING overtaking a held-up SUB + PING had its PONG taken for the held-up one's and confirmed a guarded
  inbox whose SUB the server had not received. Each write now waits until the one before it on its session has been
  accepted, and only then meets its stall or failure: a stalled write holds the later ones, and they fail when their
  session ends - also one made just before the end with nothing ahead of it, which used to be recorded on the dead
  session - without waiting for a head that outlives its session; a dial that succeeds ends the session it replaces, so
  a new session's writes never wait for an old one's. `afterWrite` runs once the next write has been let through, and
  the new `holdCompletionOfNextWriteContaining()` holds a writer whose bytes the session already has, without holding
  any other write: a delay after acceptance, distinct from backpressure. The three tests that relied on a write
  overtaking a stalled one are restaged on that distinction, with their assertions kept: the heartbeat-shape inbox
  rejection test of #175 now runs with PINGs answered over `SubscriptionLimitServer`, which rejects the SUB in wire
  order, holding the fetch's writer through the new `tests/Support/CompletionHoldingTransport.php`; the mux wait test
  of #180 (four data sets) and the drain hand-over order test of #207 hold a writer's completion instead of its bytes.
  New `ReconnectingTransportWriteOrderTest` (15 cases) covers the order, sessions ending and being replaced, and the
  connection-level consequence with the heartbeat answered. No production code changed.

## [2.25.4] - 2026-10-10

### Testing & CI

- `[docs]` Unit tests no longer leave clients running into the tests after them (#183). A test that ended with its
  client Open, reconnecting, or with an operation still waiting kept that client's heartbeat, its reconnect attempts
  (ten over about 43 s with the defaults, each a burst of up to 500 handshake polls on a double that answers at once)
  and its operations' 1 ms loops running through the rest of the suite: CPU taken from unrelated tests, and bursts that
  flaked a test counting process-wide event-loop registrations (d551d6b). The issue's review counted, in `ServiceTest`
  alone, 66 connections still Open when their test finished, 61 with a referenced heartbeat timer. A new test-resource
  scope (`tests/Support/TestResourceScope.php`, through the `OwnsTestResources` trait) owns what a test starts: every
  client and connection, registered as it is constructed (weakly, so the lifetime tests still see what they drop
  collected, and through the connection inside a client, which outlives the client a test drops when its method
  returns), the background operations with what ends each, the fixture gates (a held dial, a stalled write, a held
  handler) and the test's loop callbacks. Its shutdown, from `tearDown()`, runs under one deadline on a referenced
  timer: it stops what starts new work, starts every disconnect at once, releases the gates only once each close
  intent has run, joins each close and each owned operation, and fails the test, naming the resource, when a
  connection is not Closed, an operation is still pending, a fixture is not idle or a cleanup step threw; a test that
  already failed keeps its own failure and gets the cleanup report on stderr. All 97 unit classes that construct a
  client or connection now register them (`ReconnectScenarios` delegates its `$opened` cleanup to the scope, which
  joins the closes instead of swallowing whatever a one-second wait threw and sleeping 50 ms). The seven classes that
  cancelled every event-loop callback before or after each test (`JetStreamContextTest`, `KeyValueBucketTest`,
  `ObjectStoreBucketTest` and four mutation classes), which hid the clients they left Open, now close their clients and
  cancel only the heartbeat watchdogs their own tests armed, by the ids recorded since `setUp()`; their timer-counting
  assertions count only the test's own timers. Tests that inject a failing transport close, or a listener that
  reconnects on Closed, reset it for the shutdown. `TestResourceScopeTest` covers the scope itself. No production code
  changed.

## [2.25.3] - 2026-10-10

### Upgrade notes

- An infinite pull consumer run that ends on a terminal status (such as `409 Consumer Deleted`) now closes its inbox
  before it calls `onError` (#211): `onError` and `handle()`'s result come up to one round trip later (at most
  `requestTimeoutMs`), the handler gets what the server sent the pulls behind the status before the inbox's `UNSUB`,
  and that counts in `handle()`'s result. An error listener may get a `TimeoutException` ("Releasing the pull consumer
  inbox ...") as a warning when the server does not answer the release's `PING` in time. A rejection of the inbox, a
  `stop()` or the client's `drain()` that comes during that round trip ends the run as it does elsewhere, `onError` not
  called.

### Fixed

- [bugfix] An infinite pull consumer run that ended on its head pull's terminal status dropped what the server sent the
  pulls behind it after that status (#211). The case: a consumer deleted and recreated under the same name (to change a
  field the server does not let you update, say) while the handler works on a batch. The waiting pull's `409 Consumer
  Deleted` waits unread on the socket; when the handler returns the run refills, and the refill reaches the recreated
  consumer, which serves it at once. The engine then reads the 409 and ends the run. Since 2.24.3 it hands over what the
  pulls behind the status hold (#187), which covered the refill's messages when they came in the same read as the 409;
  when they came a read later, the likelier timing, they were read after the run's `UNSUB` and dropped: gone on a
  consumer with `ack_policy: none` or `max_deliver: 1`, delivered again after `ack_wait` otherwise. Before it reports
  the status to `onError`, the run now closes its inbox to new deliveries through the release a failing run uses since
  2.25.2 (`NatsClient::retirePullInbox()`, #212): `UNSUB` and a `PING` in one write, what the server sent before the
  `UNSUB` read into the pulls (or the overflow) until the `PONG`, within one `requestTimeoutMs` budget, whatever the
  pulls' expiry and also with nothing behind the status, the routing then sealed. The run's rejection observer outlives
  the routing until the run's final `unsubscribe()`, so that a permissions violation naming the inbox, read by
  `onError` or during the hand-over, still ends the run with the rejection, as it does since 2.25.1 (#206). After the
  release the run's lifecycle rules apply in their order: a `stop()` or a close that discards returns the count
  delivered so far, without `onError` and without the tail; the client's `drain()` asking for the hand-over, or a
  rejection of the inbox, ends the run as they do elsewhere, `onError` not called; otherwise `onError` gets the status
  once, and the pulls behind it and the overflow are handed over and counted. The run never pulls again on that path,
  also when the connection ended during the release. A finite run, 423 pin recovery and the routine statuses (404, 408,
  503, non-terminal 409) are unchanged. Measured against nats-server 2.12 with the worker reading one frame at a time:
  the handler used to get m-1 only, and now gets m-1 and m-2. Found by the review of #197 (2.22.0).

## [2.25.2] - 2026-10-10

### Upgrade notes

- A pull consumer run that ends with a failure of its own now releases its inbox before it hands what its pulls hold to
  the handler (#212): `handle()` throws its failure up to one round trip later (at most `requestTimeoutMs`), and the
  handler no longer gets messages the server delivers during that hand-over: they stay in the stream for the next pull.
  An error listener may now get a `TimeoutException` ("Releasing the pull consumer inbox ...") as a warning when the
  server does not answer the release's `PING` in time.

### Fixed

- [bugfix] A pull consumer run that ended with a failure of its own kept its pulls alive on the server while it handed
  their messages to the handler, and dropped what they received meanwhile (#212). Since 2.22.0 such a run (its pump
  read failing, a pull's write failing, or the server rejecting its inbox) hands its buffers over first (#197), and it
  released its inbox only in its finally, after that hand-over. The server knows nothing of the failure: for as long as
  the hand-over lasted it went on serving the run's pulls, each waiting for the rest of its batch, with what was
  published meanwhile, and the run dropped it unacked, read after the run's UNSUB, or as a straggler once no pull was
  left open; a reconnect completed during the hand-over even subscribed the run's inbox again. On a consumer with
  `ack_policy: none` or `max_deliver: 1` that message was lost, otherwise it came again after `ack_wait`. Measured on
  nats-server 2.12 with `ack_policy: none`: a message published while the handler held the first of two buffered
  messages left the consumer at `delivered 3` and was never handled. The run now closes its inbox to new deliveries
  before the hand-over, through a new connection-owned operation, `NatsClient::retirePullInbox()` (`@internal`): on an
  open connection it writes `UNSUB` and a `PING` in one write and reads what the server sent before the `UNSUB` into the
  pulls (and an infinite run's overflow) until that PING's PONG, waiting for the PONG itself rather than for the read,
  within one `requestTimeoutMs` budget on a referenced timer; while the client's `drain()` is under way the drain's own
  `UNSUB` and flush stand in for it, the run waiting for the drain to ask for its hand-over; while a reconnect is under
  way, or on a closed connection, the inbox only leaves the replay. It then routes what the inbox's queue holds into the
  pulls, unless a `stop()` or a close that discards came, and removes the inbox's local state, so nothing more reaches
  the run; a guarded inbox already treated as rejected gets its owed `UNSUB` within the same budget. The server stops
  serving the run's pulls, and what is published during the hand-over stays in the stream for the next pull. The
  release costs the failing run one round trip; one that runs out of its budget (an unanswered `PING`, a stalled
  write) or whose read fails is reported to the error listener as a warning, never in place of the run's own failure,
  and a `stop()` ends it at once. The normal retire path, the infinite run that goes on past a frame that ended the
  connection (#210), and finite batch and iteration limits are unchanged. The fence is best effort: a `UNSUB` whose
  write timed out can still leave interest on the server until it lands. Found by the review of #197 (2.22.0).

## [2.25.1] - 2026-10-10

### Upgrade notes

- A pull consumer run whose reply inbox the server rejects while its handler or `onError` runs, or while one of its
  pulls is being written, now ends with that rejection as soon as that code returns (#206). A finite run
  (`setIterations()`) that has delivered its last batch throws the `JetStreamException` instead of returning its count,
  and so does a run that a later pull's terminal status, such as `409 Consumer Deleted`, would have ended, whose status
  then never reaches `onError`. A `stop()` made by then still makes `handle()` return its count, and a handler or
  `onError` that throws still ends the run with its own exception.

### Fixed

- [bugfix] A pull consumer run whose reply inbox the server rejected while the engine was not reading for it pulled
  again on the dead inbox, and failed only at that pull's deadline, `setExpiresMs()` plus a second later (#206).
  nats-server rejects the inbox mid-run when a configuration reload withdraws the subscribe permission (`Permissions
  Violation for Subscription to "_INBOX.JS.PULL.<nuid>.*"`, the connection staying open), and rejects a reconnect's
  replay of it when the new server is at the account's subscription limit. Whichever fiber's read met the `-ERR`
  recorded the rejection, the handler's own `processIncoming()`, an application's read loop while the handler or
  `onError` waited, or a failed write's recovery, and the engine looked at it at the top of its loop only. That pass
  went on to refill the pipeline, one pull for each one retired, and to read until the new pulls' deadline; a finite
  run with no pull left returned its count without the error, a later pull's terminal status ended the run as if
  nothing had happened, the idle backoff (up to 500 ms) was not woken, and a pull whose write failed was retried on the
  new connection after its recovery's replay had been rejected. Such pulls are not harmless: nats-server serves a
  waiting pull only when its reply subject has interest, except that with leaf nodes or gateways enabled it serves one
  younger than 2 s anyway, so the batch went to an inbox nobody held, lost on a consumer with `ack_policy: none` or
  `max_deliver: 1`, delivered again after `ack_wait` otherwise. Measured on nats-server 2.12.15 with `leafnodes { port:
  7422 }` and no leaf node connected, a pull for 3 messages whose reply subject had no subscriber left the consumer at
  `num_pending 0`, `delivered.stream_seq 3`. The run now looks at the rejection again after every wait that can let
  another fiber run: before each pull it retires, after a terminal status's `onError` and after its hand-over, and after
  the issue phase. The rejection fires a wake-up of its own, which ends the pump read and the idle backoff at once, and
  each pull goes out through a guarded publish whose guard refuses it before the first write, before the retry after a
  failed write's recovery, once a sealed reconnect flush lets it go on, and in the writer of a publish made while the
  connection drains (`NatsClient::publishGuarded()`, `@internal`). No new pull and no retry goes out once the run knows
  its inbox was rejected; a pull the socket has already taken, or one already in the reconnect buffer, still does. The
  run hands what its pulls hold to the handler first, as before any failure of the run (#197), a handler that fails
  there being reported, and then throws the rejection. Found by the review of #197 (2.22.0).

## [2.25.0] - 2026-10-10

### Upgrade notes

- `PullConsumerIterator::stop()` and `drain()` now act on every run active on the iterator when they are called, and
  `handle()` no longer resets them for a run already going (#189). Code that called `handle()` again before the
  previous run's future had resolved, which the README asked to avoid, no longer finds that run still going: after
  `stop()` and `handle()` the previous run ends on its stop, its future resolving with its count, and after `drain()`
  and `handle()` it delivers its pulls in flight to its own handler, next to the new run, and ends without pulling
  again. The previous run's handler may still be finishing its message when the new run starts: await the previous
  future first where two handlers must never run at once. Runs started on one iterator without a `stop()` in between
  still all go on, and one `stop()` still ends them all, now each at once, where an older run used to see it only at
  its pull's deadline; a `stop()` or `drain()` that an older run's handler makes once a newer run is going reaches the
  newer run too. Code that awaits each run before starting the next sees no change.

### Changed

- `[feature]` A pull consumer can be restarted with `stop()` (or `drain()`) and `handle()` in one tick, without awaiting
  the run under way, as a supervisor that changes the consumer's settings on a signal does (#189). Every run of one
  `PullConsumerIterator` used to read the iterator's two flags: `handle()` cleared them and replaced the wake-ups of
  #181 before the earlier run's engine resumed, so that run lost the `stop()` or `drain()` meant for it and went on
  next to the new one, on the same consumer with its old handler and settings, one more run, inbox and set of pulls on
  the server with each restart, until a later `stop()` reached it at its pull's deadline (its expiry plus a second),
  or the connection closed. A restart from the handler, or from another fiber while the handler waited, also handed
  the rest of what the run held to the old handler, against the documented "a `stop()` leaves the rest undelivered":
  in the retire phase, and in the hand-overs of a run that fails (#197), that goes on past a frame that ended the
  connection (#210, then also pulling on the new connection), that the client's `drain()` asks (#207), and of a
  run's overflow and a terminal status (#187). Each run now has its own flags and wake-ups (`PullRunLifecycle`,
  `@internal`), which live as long as the run: the iterator signals every run active when `stop()` or `drain()` is
  called, and forgets a run once its future has resolved. Measured on nats-server 2.12.15 with a durable consumer and
  explicit acks, a run of batch 1, depth 1 and a 30 s expiry waiting on the empty stream, then `stop()` and `handle()`
  in one tick and four messages published: in 2.24.6 the first run's future was still pending 3 s later, the old
  handler got m-1 and m-3 and the new one m-2 and m-4, and after a final `stop()` the first run's pull still waited on
  the server; now the first run returns 0 at once, its request dropped with the interest in its inbox, and the new
  handler gets all four. The 2.17.0 advice to await a run's future before calling `handle()` again is withdrawn. Found
  by the review of #181 (2.17.0).

## [2.24.6] - 2026-10-10

### Upgrade notes

- A `requestMany()`, `fetchBatch()` or `fetchNext()` whose read meets a fatal server `-ERR` after it has received
  something now returns what it received, also when the reconnect has reopened the connection by then (#196). It no
  longer throws the server's error then; the connection events (`Disconnected`, `Reconnected`) announce the reconnect.
  With nothing received it still throws the error.

### Fixed

- [bugfix] A `requestMany()`, `fetchBatch()` or `fetchNext()` whose read met a fatal server `-ERR` (`Stale Connection`,
  `User Authentication Expired`, ...) threw it and lost what it had received whenever the reconnect had already reopened
  the connection, as a quick one does (#196). The read recovers the connection within the collection's wait before it
  throws the server's error (#171), and the collection judged whether the connection was going by its state, by then
  the new connection's: Open. The replies a scatter-gather had collected never reached it, and the messages a fetch had
  received, which the server counted as delivered, came again only after the consumer's `ack_wait`, or never on a
  consumer without acks or with `max_deliver: 1`. A complete result whose chunk also brought the `-ERR` was lost the
  same way. The collection now asks whether that failure ended the connection, as the pull consumer engine does
  (#210), and returns what it received, as it does when its read fails with the connection going any other way. A
  failure that leaves the connection open (an `-ERR` the server keeps the connection open for, a handler's exception
  with `handlerErrorsFailOperations`) still fails the collection, and the collection never sends its request or pull
  again on the new connection.

## [2.24.5] - 2026-10-10

### Upgrade notes

- The library now requires `amphp/amp ^3.1.3`, up from `^3.1` (#200). 3.1.3 is a patch release with the same
  requirements as 3.1.2 (`php >=8.1`, `revolt/event-loop ^1 || ^0.2`). An application whose lock holds amp 3.1.0 to
  3.1.2 gets this release and amp 3.1.3 with `composer update`, or with
  `composer update idct/php-nats-jetstream-client --with-all-dependencies` (`-W`). Without `-W`, updating this package
  alone keeps the locked amp, and Composer stays on 2.24.4 without an error.

### Fixed

- [bugfix] Under `amphp/amp` 3.1.0 to 3.1.2, which `composer.json` still allowed, a request with waiting for a reconnect
  disabled lost a reply that came in the same read as a server's lame-duck `INFO` (#200). Before 3.1.3,
  `CompositeCancellation::isRequested()` and `throwIfRequested()` reported a part that had fired only one event-loop tick
  later. With `waitForReconnect: false` the read that met the lame-duck `INFO` asks such a composite whether the
  request's wake-up has fired - that is, whether its reply came in the chunk - and the request then returns the reply.
  Under 3.1.2 it was told no, so the request failed with `Connection is not open`, its reply delivered and dropped,
  every time the reply came behind the `INFO` (reconnect on, a cluster to fail over to). `requestMany()` and
  `fetchBatch()` returned what they had received, and a `SubscriptionQueue` poll kept its message for the next poll.
  amp 3.1.3 asks the composite's parts directly, and the library now requires it. Two existing tests, which CI ran under
  the newest amp only, pin this and fail under 3.1.2:
  `OperationReadLameDuckFailoverTest::testWithWaitingDisabledAnOperationWhoseReadBringsTheLameDuckInfoFailsAtOnce`
  (the reply case) and `OperationReadReconnectLifecycleTest::testAnOperationParkedOnTheReconnectItStartedDoesNotSpin`,
  whose look counter a 3.1.2 composite never asked.

## [2.24.4] - 2026-10-10

### Upgrade notes

- Requests now work while the client's `drain()` delivers (#213), which withdraws the 2.24.0 advice to ack with `ack()`
  in a handler that may run during a drain: `ackSync()`, a JetStream publish, a Key/Value read or write, `request()`
  and `requestMany()` made by a handler the drain runs - a pull consumer run's in its hand-over, or a core
  subscription's with a message the drain delivers - now get their replies, also when the client has made no request
  before. The drain keeps the shared reply inbox subscribed until its delivery phase is over, subscribes it for a
  first request, and unsubscribes it at the end, so its `UNSUB` now follows the requests on the wire instead of
  coming first. The round trips count against the drain's one budget (`requestTimeoutMs`).
- The delivery phase ends once everything is delivered, or at the drain's deadline, and every request still waiting
  then fails with `Connection is not open`, whichever fiber made it: a request of another fiber is taken while the
  drain delivers, but the drain does not wait for its reply, which can come too late although the server has acted on
  it; give a JetStream publish made there a `msgId`. A request made after that phase, after a `disconnect()` that
  interrupts the drain, or from the listener of the drain's deadline report is still refused, unsent. Subscriptions,
  and what needs one of its own (`fetchBatch()`, `fetchNext()`, a pull consumer's new pulls, batched Direct Get,
  Key/Value `keys()` and `history()`, an Object Store download of more than one chunk), stay refused while Draining.
- A drain with a connection now hands nothing more over once its deadline has passed: no handler gets another message,
  also not the first of a new delivery pass, which a final backlog pass used to hand over past the deadline to a
  handler whose request-based ack would then have been refused; the "drain deadline exceeded" report counts that
  message as well. A drain that found no connection to drain keeps its final backlog pass as before.
- `disconnect()` now ends the requests in flight as it begins, wherever they wait, with `Connection is not open`,
  rather than once the close of the transport fails their reads; a request made while the close is under way is not
  sent.
- The request that subscribes the reply inbox does so within its own timeout and cancellation (#194): a request whose
  inbox's `SUB` meets a dead socket and a reconnect that outlasts its timeout now fails with `Request timed out for
  subject <subject> while waiting for the reply inbox to be set up`, where it used to wait up to another
  `requestTimeoutMs` and fail with `Subscribe to "_INBOX.<inbox>.*" timed out waiting for the connection to be
  re-established`.

### Fixed

- [bugfix] A request made while the client's `drain()` delivered failed at once with `Connection is not open`, so a
  pull consumer handler that acked with `ackSync()` processed every message the drain handed over twice (#213). Since
  2.24.0 the drain hands the messages a pull consumer run holds to its handler, but it unsubscribed the shared reply
  inbox before delivering anything, and the connection refused every request while Draining: the handler processed
  the message, its `ackSync()` failed, nothing reached the server, and the server delivered the message again after
  `ack_wait`, to be processed a second time. Measured on nats-server 2.12.15 with the iterator's defaults, a producer at
  20 messages a second and the worker drained 4.5 s in: 29 of 87 messages were processed twice. A handler that made a
  request as part of its work (a JetStream publish, a Key/Value write) failed on its first message instead, and a core
  subscription's handler whose message the drain's flush delivered could not make a request either. The drain now
  keeps the reply inbox through its delivery phase and releases it afterwards, lets a request subscribe it when the
  client has none, and takes requests through the bounded request writers while it delivers. One request lifetime per
  connection, ended by the application's close, bounds every wait of every request: the end of the delivery phase -
  everything delivered, or the deadline, which a timer enforces wherever the drain is - seals delivery, counts what is
  left for the deadline report, and only then ends the requests still waiting, so that a run whose handler a woken
  request lets go on cannot hide what it held, and the drain still closes within its budget. A write that fails while
  the drain holds the connection is neither retried nor followed by a reconnect.
- [bugfix] The request that subscribed the shared reply inbox did so without a budget, so a `SUB` held up by
  backpressure, or the reconnect its failed write started, could keep the request waiting past its own timeout and
  its caller's cancellation (#194). The set-up now runs within the request's budget, through the bounded writer of the
  guarded inboxes; a request that joined the set-up is no longer failed with the other request's timeout when that
  request stops waiting: the abandoned `SUB` is followed by an `UNSUB` once it is out, and the joiner subscribes the
  inbox itself within its own budget. The `UNSUB`s owed for muxes dropped before are taken in the step that writes
  them, so a set-up that never writes leaves them owed for the next one.

## [2.24.3] - 2026-10-10

### Upgrade notes

- An infinite `PullConsumerIterator::handle()` run (no `setIterations()`) now hands its handler every message the
  server sends it, also more than its pulls in flight asked for (#187). After a reconnect the server can hold more of
  the run's pull requests than the run counts: a server that outlived the connection serves the requests the run
  issued before the reconnect once the reconnect has subscribed the run's inbox again, and a pull written during the
  outage goes out from the reconnect buffer afterwards. Those messages used to be dropped; they now reach the handler
  in arrival order, behind what the run's pulls hold, and count in the result of `handle()`, so that across a
  reconnect a handler can get more messages than `setBatching()` times `setDepth()`. The run issues no new pull while
  it holds such messages. A terminal pull status (`409 Consumer Deleted`, say) now also hands over what the pulls
  behind the one it ended hold before `handle()` resolves, where those messages used to be left unacked. `stop()`,
  `disconnect()` and a `drain()` whose budget runs out still leave the rest undelivered, and a finite run keeps its
  exact count and still drops a message past its last pull's batch.

### Fixed

- [bugfix] An infinite pull consumer run dropped messages it had received when the connection reconnected (#187).
  The engine behind `PullConsumerIterator::handle()` ends its pulls in flight once the connection's reconnect count
  moves, so that it pulls again on the new connection at once (#120), and it dropped them with what they held: a
  message the reconnect's own delivery gave a pull while a lower subscription's handler held the engine's read up,
  and the answer to a pull the engine had issued on the new connection before it saw a reconnect that the handler's
  own `ack()` ran. It also dropped as a straggler every message none of its pulls in flight had room for, which a
  server that outlived the connection sends for the requests the run issued before the reconnect, or wrote from the
  reconnect buffer during it. The handler never got such a message; the server delivered it again only after
  `ack_wait`, or never on a consumer with `ack_policy: none` or `max_deliver: 1`. Measured on nats-server 2.12.15 with
  the worker's socket closed while the server stayed up, an infinite run of batch 1 and depth 1 on a consumer with
  `ack_policy: none`: after the reconnect the consumer held two waiting requests, the worker received m-1 and m-2, and
  the handler got only m-1, the consumer's `ack_floor` at 2. The run now ends its pulls instead of dropping them: what
  they received goes to the handler in issue order before any pull goes out, a pull that received nothing leaves
  without its status being classified, and what no pull has room for is held for the handler in arrival order, behind
  the pulls, wherever the run goes on or ends (the iterator's and the client's `drain()`, a failure, a terminal
  status, a frame that ended the connection), and counted in the drain's deadline report. The run checks the
  reconnect count again after every wait, the handler's included, so that a status the old connection brought a pull
  still to be retired neither ends the run through `onError` nor drops a group's pin, and a pull issued after a
  reconnect the handler ran is not ended with the old ones; it never does while the client's `drain()` is under way,
  which still gets what the pulls held. The iterator's `drain()` across a reconnect now delivers what the pulls in
  flight had received. Found by the review of #178 (2.14.0), and of #210 (2.23.0).

## [2.24.2] - 2026-10-09

### Upgrade notes

- Batch fetch setup now draws on `expiresMs + 1000` ms, including inbox SUB, failed-write
  recovery, PUB and collection. An empty fetch whose own budget expires reports the usual
  `JetStreamException('No messages received within timeout', 408)` instead of a global subscribe
  timeout. A longer fetch may wait past `requestTimeoutMs`. Direct Get includes setup in its
  initial no-progress interval and renews that interval when replies arrive, even during a pending
  PUB; the multi-subject helper keeps a separate interval for each chunk (#188).
- A delayed pull is shortened to fit the remaining local budget with a 100 ms response margin.
  If its requested heartbeat no longer fits half that expiry, that attempt omits the heartbeat
  and its local heartbeat-miss check. Already-started transport writes remain uncancellable.

### Fixed

- [bugfix] Bound `fetchBatch()`, `fetchNext()`, `directGetBatch()` and `directGetLastForSubjects()`
  setup and failed PUB recovery by their own budgets, including inline write backpressure.
  Batch requests do not enter the reconnect buffer; a retry checks its inbox and remaining budget.
  Completed replies wake a pending publication, and late failed writes recover without resending (#188).
- [bugfix] Release timed-out or rejected batch inboxes locally before waiting for wire cleanup.
  An abandoned SUB that completes late is followed by UNSUB on its own connection; cleanup of a
  replayed inbox during a slow Reconnected listener also releases the server subscription. An
  UNSUB stalled by backpressure cannot hold the batch result beyond its budget (#188).

## [2.24.1] - 2026-10-09

### Upgrade notes

- A request whose PUB/HPUB write discovers a lost connection now honors its existing timeout,
  caller cancellation and `waitForReconnect: false` while the connection recovers (#215).
  `requestMany()` throws `TimeoutException` when its budget expires before the send completes;
  after a successful send, its collection timeout still returns the replies collected, possibly none.
  A transport write already in progress can finish after cancellation or timeout; neither guarantees
  that the server did not act on the request.

### Fixed

- [bugfix] Keep `request()`, `requestWithHeaders()` and `requestMany()` PUB/HPUB writes and their
  single recover-and-retry within the request's original budget, including inline socket backpressure.
  Recovery continues independently after the request ends; expired requests are neither buffered
  nor retried later. Each attempt rechecks the budget, connection state and shared reply inbox before
  writing, so an inbox rejected or dropped during recovery cannot receive a retry (#215).

## [2.24.0] - 2026-10-09

### Upgrade notes

- A JetStream pull consumer run, `PullConsumerIterator::handle()`, now follows the connection's own rule when the
  application closes the connection (#207): the client's `drain()` hands over what the run's pulls hold, and
  `disconnect()` discards it, wherever the run is. Once its flush is done, `drain()` asks each run to hand every pull in
  flight to the handler, in order, while the connection is Draining, so that the handler's acks still go out, and waits
  for that, the handler included, within its budget (`requestTimeoutMs`); the run then ends and `handle()` resolves with
  its count, as after the iterator's `drain()`, where it used to fail with `Connection is not open`, the handler having
  got none of those messages. A `drain()` can therefore take as long as such a handler, up to its budget, before it
  closes the connection; when the budget runs out first, the rest is discarded and counted in its
  `drain deadline exceeded` report, and `handle()` still resolves with what was handed over, unless the run was writing
  a pull as the drain closed the connection, which fails it with that write's error. Only the acks the handler publishes
  go out during that hand-over (`ack()`, `nak()`, `term()`, `inProgress()`): the connection refuses requests while it is
  Draining, so `ackSync()`, a JetStream publish or a Key/Value write fails there at once with `Connection is not open`;
  a handler that may run during a drain acks with `ack()`. A handler, an `onError` or an `errorListener` that awaits the
  client's `drain()` while the run calls it holds that drain for its whole budget, as a core subscription's handler that
  awaits it does, since the drain waits for the very run that waits for it, and the rest of the pull is then discarded:
  stop or drain the iterator there and drain the client once `handle()` has resolved, or call the client's `drain()`
  from another fiber or without awaiting it. While the client drains, a run issues no new pull. A `disconnect()`, from
  the handler or from another fiber, now also ends the hand-over of a pull the run retires, before the next message,
  where the rest of the pull used to reach the handler after the close had returned, every ack failing: on a consumer
  with acks that rest is delivered again after `ack_wait` and processed once, rather than twice, and on a consumer
  without acks (`ack_policy: none`) or with `max_deliver: 1` it is lost, as the hand-over before a run fails loses it
  since 2.22.0. `handle()` still fails after a `disconnect()`, with `Connection is not open` or the error of the read or
  write that met the close, except where the client's `drain()` had already asked the run for its hand-over, or where a
  finite run has no pull left to issue: it then resolves with its count. A worker that drains the iterator and awaits
  `handle()` before it closes the connection sees no change.

### Changed

- `[bugfix]` `disconnect()` discards what a pull consumer run's pulls hold also while the run hands over a pull it
  retires (#207), as it discards it in the hand-over before a run fails since 2.22.0 and as it discards what the
  connection itself has received and not delivered (nats.go `Close()` parity): the handler gets no message after the
  close, whether the handler or another fiber called `disconnect()`, and the rest of the pull stays unacked. The retire
  phase used to hand a full pull over whole, the handler running on the Closed connection after `disconnect()` had
  returned, every ack failing, so that with explicit acks those messages were processed and then delivered again. Every
  delivery of a run now checks the same signal before each message, the connection's own
  (`NatsConnection::isDiscardingUndelivered()`, `@internal`): a `disconnect()` under way or done, or a `drain()` once
  its budget has run out (from its `drain deadline exceeded` report on, also while it closes the connection), discards;
  a `drain()` within its budget hands over. A pull whose messages the close discards still counts as one that brought
  messages, so that the run goes on to meet the close and `handle()` fails as before, rather than end as if the stream
  were exhausted. Measured on nats-server 2.12.15 with `ack_wait` 3 s and a run of batch 2 and depth 1 whose pull holds
  m-1 and m-2, the handler awaiting `disconnect()` on m-1: in 2.23.0 m-2 reached the handler on the Closed connection,
  its ack failing, and with explicit acks the server delivered it again after `ack_wait` (`num_delivered` 2); with
  `ack_policy: none` it was processed after `disconnect()` had returned. Now m-2 is not handed over: with explicit acks
  it is delivered again after `ack_wait`, once, and with `ack_policy: none` it is lost (`ack_floor` 2).

### Fixed

- `[bugfix]` The client's `drain()` dropped what a pull consumer run's pulls held, and did not wait for a handler that
  was handing a pull over (#207). The engine behind `PullConsumerIterator::handle()` hands a pull's messages to the
  handler only when the pull completes (its batch full, a status from the server, or its deadline), and the drain
  delivered only the connection's own queues: it unsubscribed the run's inbox, read until the `PONG` of its flush and
  closed the connection under the run, whose read then failed and handed nothing over, since the drain had set the close
  intent (#197), and `handle()` threw `Connection is not open`. A worker that drained its client on `SIGTERM`, without
  draining the iterator first, so lost those messages on a consumer without acks and got them again after `ack_wait`
  otherwise; a pull that a message filled during the drain's flush was handed over while the drain closed the
  connection, the later messages reaching the handler on the Closed connection with their acks failing; and a run that
  went on while the drain flushed wrote its next pull onto the inbox the drain had unsubscribed. The run is now a drain
  participant (`DrainParticipant`, `@internal`), registered once its inbox is subscribed: once its flush is done, the
  drain asks each run to hand every pull in flight over, in issue order, while the connection is Draining, the request
  waking a run that waits in its pump read or its idle backoff, and waits for those hand-overs within its single budget,
  the `drain deadline exceeded` report counting what a run still holds when the budget runs out, which the run then
  discards, also while the drain closes the connection, rather than hand it over. The run then ends with its count, and
  it issues no pull while the connection is Draining. A drain without a connection to drain, or whose flush a
  `disconnect()` cut short, asks no run, whose read then fails and discards what it holds, as before; a drain that first
  waited for a reconnect still gets what the pulls held before the connection dropped. Measured on nats-server 2.12.15
  with `ack_wait` 3 s, the stream holding m-1 and m-2, and the client's `drain()` called 1 s into an infinite run of
  batch 3 and depth 1: in 2.23.0 the handler got nothing and `handle()` threw `Connection is not open`; with
  `ack_policy: none` the consumer then had both as delivered and acknowledged (`ack_floor` 2), the messages gone, and
  with explicit acks both came again after `ack_wait` (`num_delivered` 2). The handler now gets m-1 and m-2 while the
  connection is Draining, `drain()` returns once that is done, and `handle()` returns 2; with explicit acks both acks
  reach the server (`ack_floor` 2, `num_ack_pending` 0) and nothing comes again.

## [2.23.0] - 2026-10-09

### Upgrade notes

- An infinite JetStream pull consumer run, `PullConsumerIterator::handle()` without `setIterations()`, with reconnect on
  and `waitForReconnect` enabled (the defaults), now goes on after a fatal `-ERR` (`Stale Connection`,
  `User Authentication Expired`, ...) or a server `PING` whose `PONG` the socket would not take, once the reconnect has
  reopened the connection, as it goes on after a lost connection (#210). The frame's error goes to the error listener
  and the logger, and `handle()` no longer throws it: a worker that restarted its consumer when `handle()` failed with
  `Server sent error frame: 'Stale Connection'` finds the run still going. What the pulls held when the connection ended
  reaches the handler as part of the run and counts in the result of `handle()`, and a handler that throws there ends
  the run with its own exception, where 2.22.0 reported it and threw the frame's error. A finite run still ends with the
  frame's error, and so does an infinite one with reconnect off or `waitForReconnect: false`, whose connection the
  application is closing, or whose reconnect gave up, or whose new server refused the credentials, while the read that
  met the frame was still waiting for it. A reconnect that gives up only after that read stopped waiting, as one against
  a server that stays down does with the default options (ten attempts whose backoffs alone add up to about 43 s, where
  that read waits at most the run's expiry plus one second), ends the run as after a lost connection: the frame's error
  goes to the error listener first, and `handle()` then throws `Reconnect attempts exhausted`.

### Fixed

- `[bugfix]` An infinite pull consumer run ended on a fatal `-ERR` or a `PONG` the socket would not take even when the
  reconnect had reopened the connection, where it goes on after an EOF (#210). The pump read that met such a frame
  recovered the connection and threw the frame's error once the reconnect was done (#171), and the engine took that as
  the end of the run: it handed over what its pulls held (#197) and `handle()` failed with
  `Server sent error frame: 'Stale Connection'` while the connection was Open on the new socket, so a worker stopped
  consuming until something started it again. A server sends `Stale Connection` to a client that left its `PING`s
  unanswered for a few intervals (a handler that blocks the event loop with synchronous work, a paused process), and
  `User Authentication Expired` when a user JWT expires, which `jwtProvider` renews on every reconnect, so every expiry
  ended such a consumer. Such a run now goes on, as after a lost connection: the frame's error goes to the error
  listener and the logger, since nothing else says why the server closed the connection; what the pulls held goes to the
  handler in issue order as a delivery of the run, counted in its total, with `stop()` and a close of the application's
  ending it and a pinned group's pin captured from it; and the run pulls again on the new connection, once the reconnect
  is done, or, when the read's own wait ended first, once its next read has waited for the reconnect. A finite run,
  reconnect off, `waitForReconnect: false`, a reconnect that gave up while the read was still waiting for it and a close
  of the application's still end the run with the frame's error, and so does any failure that leaves the connection
  open; a reconnect that gives up later ends the run as after an EOF, with `Reconnect attempts exhausted`. Measured on
  nats-server 2.12 with `ping_interval: "1s"` and `ping_max: 1`: an infinite run of batch 1 and depth 1 whose handler
  blocked the process for 3.5 s on m-1 (`usleep()`), the client's own heartbeat off. The server logged
  `Stale Client Connection - Closing`; in 2.22.0, `handle()` threw `Server sent error frame: 'Stale Connection'` right
  after the `Reconnected` event, 3.5 s into the run, with `ack_policy` explicit and none alike, and m-2 and m-3,
  published once the client had reconnected, were never consumed (`num_pending` 2). The run now reports that error to
  the error listener, gets m-2 and m-3 on the new connection, and `handle()` returns 3 when the handler stops it on m-3
  (`num_pending` 0, `num_ack_pending` 0 with explicit acks). With the process blocked by a timer while the run's pull
  (batch 3) held m-1, 2.22.0 handed m-1 over before it threw; the run now hands it over as part of the run and goes on
  to m-2 and m-3. A handler that acks m-1 only after blocking still loses that ack to the closed socket, as before: the
  server redelivers m-1 after `ack_wait`.

## [2.22.0] - 2026-10-08

### Upgrade notes

- A JetStream pull consumer run, `PullConsumerIterator::handle()`, that ends with an error now runs the handler for the
  messages its pulls had received before it throws (#197): when its read fails because the connection is going (lost
  with `waitForReconnect: false`, a reconnect that gave up, reconnect off, a fatal `-ERR` whether or not the reconnect
  reopened the connection), when a pull's write fails, when the server rejects its reply inbox, or when its read fails
  for a reason `handlerErrorsFailOperations` or `slowConsumerErrorsFailOperations` makes the read's own. `handle()`
  still throws the same error, once the handler has run. On a closed connection the handler's ack fails; a handler that
  throws during that delivery, as one that lets its failed ack out does, ends it, and its exception goes to the error
  listener and the logger instead of out of `handle()`. A `stop()` still leaves those messages unhandled, and so does
  closing the connection yourself, with `disconnect()` or the client's `drain()`, which discards them as before: drain
  the iterator and await `handle()` before you close the connection. A handler that throws at any other time still ends
  the run at once with its own exception.

### Fixed

- `[bugfix]` A pull consumer run that ended with a failure of its own read or of a pull's write dropped the messages its
  pulls in flight had received (#197). The engine behind `PullConsumerIterator::handle()` hands a pull's messages to the
  handler only when it retires the pull (its batch full, a status from the server, or its deadline), so a pull holds
  messages the server counted as delivered and the handler has not seen, with `setBatching(10)` on a stream that
  trickles most of the time. A run whose read failed with the connection going, which it does with
  `waitForReconnect: false` once the connection is lost (#178) or failed over from a server in lame duck mode (#191),
  when the reconnect gives up, with reconnect off and on a fatal `-ERR`, ended with that error and dropped them, finite
  and infinite runs alike, and so did a run whose pull's write failed while an earlier pull held messages
  (depth above 1), whose reply inbox the server rejected, or whose read failed for a reason
  `handlerErrorsFailOperations` or `slowConsumerErrorsFailOperations` makes its own: the server redelivered those
  messages only after `ack_wait`, and never under `ack_policy: none` or `max_deliver: 1`. Such a run now hands the
  handler what its pulls received, in issue order, with `stop()` checked before each message as when it retires a pull,
  and then throws that error unchanged, as `fetchBatch()` returns its partial batch since 2.21.0. A run the application
  ends by closing the connection, with `disconnect()` or the client's `drain()`, still hands nothing over: the close
  discards those messages, as `disconnect()` discards what the connection received and has not delivered, rather than
  run the handler after the close has returned, with every ack failing, and a close made during that delivery ends it as
  a `stop()` does. That covers only the hand-over before the run fails: a pull the run retires normally is still handed
  over whole, as before, also when the handler or another fiber closes the connection meanwhile, since the connection's
  `drain()` lets acks out while it is Draining. A handler that throws during that delivery ends it and is reported to
  the error listener and the logger, the run's own failure being the one thrown, and a message read while the handler
  runs goes to a pull still to be handed over, when one is left open, rather than being dropped with the buffer being
  handed over; with none left it is dropped, unacked, and comes again only after `ack_wait`, or never under
  `ack_policy: none` or `max_deliver: 1`. Measured on nats-server 2.12 with reconnect off: a run of batch 3 and depth 1
  whose pull had received the stream's two messages, the client's TCP connection then cut through a proxy while the
  server stayed up. On a consumer with `ack_policy: none` the handler never saw them, and the server had them as
  delivered and acknowledged (`ack_floor` 2, nothing pending): they were gone. With explicit acks they came back only as
  redeliveries after `ack_wait` (`num_delivered` 2). The handler now gets both before `handle()` throws
  `Reconnect is disabled`. With explicit acks its acks fail on the closed connection and the server redelivers both
  after `ack_wait`: a handler that catches the failed ack gets both, and one that lets it out, as a bare
  `$js->ack($msg)->await()` does, gets the first, the failure going to the error listener. A `disconnect()` or `drain()`
  of the connection while the pull held them handed nothing over, in 2.21.0 and now alike, the messages then lost or
  redelivered as above. A graceful server shutdown was not affected: the server answers the waiting pull with
  `409 Server Shutdown` before it closes the connection, which retires the pull. Over the unit suite's scripted server
  the same holds with waiting disabled, a reconnect that gave up, a lame-duck failover with waiting disabled, and a
  fatal `-ERR` whose reconnect reopened the connection. An infinite run that goes on through a reconnect still discards
  what its pulls held at the reconnect (#187).

## [2.21.0] - 2026-10-08

### Upgrade notes

- One of the library's operations whose own read brings a server's lame-duck `INFO` (a `request()` or
  `requestMany()`, a `SubscriptionQueue` poll, a JetStream fetch or pull consumer, Key/Value `keys()` or `history()`,
  a `flush()` or `rtt()` waiting for its `PONG`) no longer waits for the whole failover: it waits within its own
  timeout, and with `waitForReconnect: false` fails at once with `Connection is not open` while the failover runs on,
  unless what it waits for came in the same read (#191). Your own `processIncoming()` and `readIncoming()`, a serving
  loop's read and the heartbeat still run the failover inline. The messages read with the `INFO`, those ahead of it
  included, are now delivered by the operation's read, with its rules for a handler that throws or a full queue,
  before the failover leaves the connection: unless a handler, or the error listener a report of that read goes to,
  awaits, ahead of the failover's `Disconnected` event. What such a handler starts runs once the failover has begun,
  since a publish and an operation each run in a fiber of their own: a publish is buffered and goes to the new server
  once the subscriptions are replayed, and an operation waits for the failover within its timeout, or with
  `waitForReconnect: false` fails at once with `Connection is not open`. Both used to run on the new server directly,
  the failover having run first.
- A `requestMany()` or a JetStream `fetchBatch()` whose read fails because the connection is going (lost or being failed
  over with `waitForReconnect: false`, a reconnect that gave up, or reconnect off) now returns what it has received
  instead of throwing; it throws only when it has received nothing. Code that took that exception to mean that nothing
  was delivered now gets the partial result.

### Fixed

- `[bugfix]` A `requestMany()` or a JetStream `fetchBatch()` whose read fails because the connection is going returns
  the replies or the partial batch it has received, as `requestMany()` does when the connection closes and
  `fetchBatch()` when the heartbeats stop, rather than throw and lose them: a fetched message the server counted as
  delivered was redelivered only after the ack wait, or never on a consumer without acks. Such a read fails with
  `waitForReconnect: false` once the connection is lost (#178) or is being failed over from a server in lame duck mode
  (#191), with any setting when the reconnect gives up, and with reconnect off when the connection drops, the
  configuration of symfony-nats-messenger, whose `get()` fetches. With nothing received, or for a failure that leaves
  the connection open (a full queue, a handler's own), they still throw. Up to 2.20.0 a lame-duck failover ran inline
  and the collection went on once it was over, though a `fetchBatch()` whose failover gave up threw at its next read all
  the same.
- `[bugfix]` An operation whose own read brought a lame-duck `INFO` overran its deadline by the whole failover (#191).
  The failover (#47) ran inline in the dispatch of the `INFO`, in the read's own fiber, and nothing bounded it: the
  dials, the handshake, the subscription replay and any backoff between attempts. The read now starts the failover in a
  fiber of its own and waits for it only within the operation's deadline and wake-up, as a read that meets a lost
  connection does since 2.14.0 (#178): the operation times out at its deadline, or returns what a delivery brings
  meanwhile, and the failover carries on, reports its failure through the error listener, as the inline failover does,
  and announces the new connection when it is over. Only a read whose chunk holds bytes behind the `INFO` that fail to
  parse still runs the failover inline, as it recovers the corrupt stream right after. The rest of the chunk the `INFO`
  came in is still the leaving server's (#182), now from the moment the failover is started: its `PING` and `INFO` are
  dropped, its `-ERR` is reported, and its `PONG` still completes the leaving connection's slot, so a `flush()` whose
  `PONG` came behind the `INFO` succeeds, with `waitForReconnect: false` as well. Verified on nats-server 2.12 with two
  servers, the second paused so that its dial hung until `connectTimeoutMs` (1 s), and the first put into lame duck mode
  with `SIGUSR2`: a `request()` with a 300 ms timeout whose read brought the `INFO` returned after 3.29 s, once the
  failover had reached the second server; it now times out after 0.30 s with the failover under way, and the second
  server's connection is announced 3.17 s after the `LameDuck` event, as before.
- `[bugfix]` A lame-duck failover no longer fails over a connection that a reconnect opened while a `DiscoveredServers`
  or `LameDuck` listener of the `INFO` was suspended (#191). It took the connection that was current once the listeners
  had returned: a `LameDuck` listener that awaited a `flush()` on a connection that had just died let the flush's failed
  write reconnect, and the failover then failed the new connection over as well, a second reconnect for nothing. It now
  fails over only the connection the `INFO` came on, whether it runs inline (your own read, a serving loop's, the
  heartbeat's) or in a fiber of its own (an operation's read).

## [2.20.0] - 2026-10-08

### Upgrade notes

- Your own read, `processIncoming()` or `readIncoming()`, now first continues the subscriptions whose delivery an
  earlier read stopped at a handler that threw, before it reads the socket (#186): their later messages are
  delivered with nothing new on the wire, and when one of those handlers throws too, the read throws its exception
  without reading. A `processIncoming()` that used to block on an idle socket after a handler failure now runs those
  handlers, or throws their next failure, at once. The read then goes on as before, and its result still counts only
  what it read from the socket. It continues what any read stopped that way, an operation's read under
  `handlerErrorsFailOperations: true` included; the reads of the library's operations, a serving loop, the
  heartbeat, a reconnect and a drain are unchanged.
- A catch-and-continue loop whose connection drops now delivers that remainder, and throws its next failure, before
  it notices the drop. Before, with reconnect off those messages were discarded when the connection closed ("parsed
  inbound message(s) were discarded undelivered"), and with reconnect on they were delivered after the reconnect,
  their failures reported to the error listener rather than thrown. The cancellation you pass bounds the read's
  waits, not that delivery: a read whose cancellation has already fired still continues the remainder, then throws
  its `CancelledException`.

### Fixed

- `[bugfix]` The rest of a subscription whose handler threw in your own read waited in the client's memory until the
  server sent anything (#186). Since 2.13.0 (#177) such a read delivers the other subscriptions' messages and leaves
  the failing subscription's later messages queued for the next pass, but your next `processIncoming()` or
  `readIncoming()` went straight to the socket and delivered them only once a chunk arrived: on an otherwise idle
  connection the server's next `PING`, by default two minutes away, a `disconnect()` meanwhile discarding them, and
  the subscription's next failure reached the application just as late. Your own read now delivers that remainder
  before it reads, in sid order, and then any that a read made in one of those handlers, or another fiber's
  delivery, stops meanwhile, with its own rules: a handler that throws there is thrown, one failure per read, and a
  second failing subscription is reported. Otherwise the read goes on to read as before, and its result still counts
  what it read. Only what a handler failure stopped is continued: the later subscriptions of a delivery held up in
  another fiber's handler still wait for that delivery, unless a handler failure had already stopped one of them,
  which is continued whole, in order, the messages that delivery brought for it included; a subscription whose
  delivery is under way in another fiber is left to it; and a `disconnect()` already under way when the read starts
  still discards what is queued, while a pass already running when a `disconnect()` begins goes on to the other
  stopped subscriptions, as any pass under way does. When a handler that runs there awaits while the connection
  drops, the read waits for the reconnect before it touches the new socket, as a serving loop's read does. Verified
  on nats-server 2.12 with a catch-and-continue loop and one raw write carrying `slow:s1`, `s2`, `s3` and `jobs:j1`:
  `s2` and `s3` reached their handler 1 ms after the write, where on 2.19.0 they waited 3.0 s, until the next
  publish.

## [2.19.0] - 2026-10-07

### Fixed

- `[bugfix]` A JetStream pull fetch (`fetchBatch()`, `fetchNext()`), a pull consumer run (`PullConsumerIterator::handle()`)
  or a batched Direct Get (`directGetBatch()`, `directGetLastForSubjects()`) whose reply-inbox `SUB` the server rejected
  for the connection's subscription limit learnt of it only when its own read met the `-ERR 'maximum subscriptions
  exceeded'` (#175). When another fiber's read took it - the heartbeat's while the `SUB` write was held up, an
  application's `processIncoming()` loop's - the `-ERR`, which names no subject, was reported to the error listener and
  nothing else happened: the fetch waited out its expiry plus a second and reported an empty pull (`JetStreamException`
  408, `No messages received within timeout`), which callers treat as no messages; the Direct Get batch reported a
  stalled batch after the same wait; the pull engine, whose rejection handler the connection called only for an `-ERR`
  naming its subject, retired pull after pull at their deadlines. Measured through symfony-nats-messenger on 2.10.3: an
  empty batch after 1.6 s, the connection open, the `-ERR` only on the listener. The inboxes now get the shared reply
  inbox's rule, generalised (`NatsConnection::subscribeGuarded()`, `@internal`, exposed on `NatsClient`): a `PING` is
  written behind the inbox's `SUB` in the same write, and the inbox counts as held by the server once that `PING`'s
  `PONG` or a delivery on it arrives; a limit `-ERR` read before that, by whichever fiber, drops the inbox, writes its
  `UNSUB` (the `-ERR` may have been another `SUB`'s, and the server then still holds the inbox) and tells the operation,
  which fails at once: the fetch and the Direct Get batch with a `ConnectionException` naming the inbox and the limit
  (`JetStream pull fetch failed: the server may have rejected its reply-inbox subscription "_INBOX.JS.FETCH.<nuid>"
  because the connection is at its subscription limit (maximum subscriptions exceeded). A retry subscribes a new one.`),
  the pull engine through its fail-fast latch (#167), whose `JetStreamException` now says the limit when that is the
  cause. A reconnect replays such an inbox with a `PING` behind it again, with the same consequence, also when the
  inbox's own `SUB` write failed and the reconnect it started replays it: the subscribe then reports the rejection,
  not a closed connection, and the replay writes the inbox's `UNSUB`. As for the shared reply inbox, several inboxes
  unconfirmed at once - two fetches, a fetch and the reply inbox - cannot be told apart by the `-ERR`, so each is
  treated as rejected and each operation fails; an operation whose own read meets the `-ERR` still fails with the
  server's error, as before; a `subscribe()` of the application's beyond the limit behaves as before. A permissions
  violation naming a fetch's or a Direct Get's inbox now fails the call at once as well, quoting it, where the call
  waited out its deadline. `markSubscriptionUnbounded()` and `onSubscriptionRejected()` leave a sid that is no longer
  registered alone, so a rejection read between the `SUB` write and those calls leaves nothing behind. Callers that
  catch only `JetStreamException` around a fetch or a Direct Get batch, treating an empty result as routine, now see a
  `ConnectionException` at the subscription limit, on a connection that stays open.
  Verified on nats-server 2.12 with `max_subscriptions: 3`: with an application loop reading and the `SUB` write held
  up for 0.5 s, the fetch failed as soon as the write completed (0.50 s after it was issued) and a retry with a free
  slot got the stored message, where it reported an empty pull after 2.50 s.

## [2.18.0] - 2026-10-07

### Fixed

- `[bugfix]` A `PING`, `PONG`, `INFO`, `-ERR` or reply-inbox `MSG` read in the same chunk as a lame-duck `INFO`,
  behind it, was handled on the connection the lame-duck failover had just opened (#182). The failover (#47) runs
  inline in the dispatch of the `INFO`, and the dispatch then went on with the rest of the chunk as if nothing had
  happened: the old server's `PING` was answered with a `PONG` written on the new connection; a stale `INFO`
  overwrote the new server's info, and a second lame-duck `INFO` started a second failover, since the lame-duck flag
  had been reset for the new connection; a `PONG` completed the new connection's oldest PONG slot - the fence behind
  the replayed reply-inbox `SUB` - and so confirmed the replayed inbox before the new server had answered anything,
  as a late reply of the old server on that inbox did; an `-ERR` was applied to the new connection (`maximum
  subscriptions exceeded` dropped the replayed, still unconfirmed inbox, a permissions violation naming a subject
  fired the replayed subscription's rejection handler) and failed the read with `Server sent error frame` although
  the failover had succeeded. The dispatch now checks before each frame whether the chunk's connection is gone,
  replaced or ended, and handles the rest of the chunk for the connection it was read on: its messages are still
  queued for their subscriptions, which the failover replayed, though a late reply on the request inbox no longer
  counts as the new server's confirmation of the replayed inbox; its `PING`, `PONG` and `INFO` are dropped; its
  `-ERR` is reported through the error listener (`The server the connection left sent an error frame: ...`) and
  neither applied nor thrown. When the connection ends instead - the failover failed, or the `LameDuck` listener
  closed the connection itself - the chunk's `PING` is not answered on the closed transport either: the read returns
  what it read, and the next one fails with the closed connection, instead of the read failing with the PONG write's
  error. Nothing changes without a failover (reconnect disabled, or a pool of one): the chunk is handled as before.
  Found by the review of the read wake-up (#174, 2.12.0).

### Testing & CI

- `[docs]` `OperationReadReconnectLifecycleTest::testAnOperationParkedOnTheReconnectItStartedDoesNotSpin` no longer
  bounds the CPU time of the second an operation spends parked on the reconnect its read started, which depended on
  the environment: under Xdebug with coverage on a busy CI runner the second's own cost (three refused dials with
  their exceptions and listener calls, GC) reached the 0.15 s bound, while the same seeds passed elsewhere, and a 1 ms
  poll cost less than the bound on a fast machine. It counts how often the operation looks for its result instead,
  which a spin would do about a thousand times in that second and a parked operation not at all: the poll's buffer is
  swapped for a new `CountingBuffer` test double, which counts how often `next()` checks it, and the request gets a
  `CountingCancellation` as its cancellation. A process-wide count of the callbacks the event loop registers in that
  second was tried as well and dropped: the reconnect attempts of clients that earlier tests leave behind register
  their 500 handshake polls in a burst. The socket-read and dial counts stay. Dev-only, no library change.
- `[docs]` `ReadWakeupLifecycleTest::testTwoPollsOfOneQueueWithOneMessage` no longer bounds the CPU time of the 2 s
  that two polls of one queue spend on one message, the poll the delivery wakes finding nothing and waiting on to its
  timeout, which depended on the environment the same way: in the Infection initial run for 2.17.0, under Xdebug with
  coverage on the shared runner, the wait's own cost reached 0.82 s against the 0.5 s bound, while the four unit jobs
  of the same run passed it. It counts how often the two polls check the queue's buffer instead, with the same
  `CountingBuffer` in place of the buffer the polls share: six when no wait ends at once (one check each as the polls
  start, two each when the message comes), and two per pause of a millisecond, close to a thousand or more over the
  wait, for a woken poll whose next wait ended at once again and again, which the socket-read count does not see when
  the read returns before it reads. The bound is 60; the other assertions stay. Dev-only, no library change.

## [2.17.0] - 2026-10-07

### Fixed

- `[bugfix]` A `PullConsumerIterator::stop()` or `drain()` from another fiber - a signal handler's timer, a supervisor -
  while the pull engine waited on the socket for its in-flight pulls, or in its idle backoff, was seen only when that
  wait ended on its own (#181): at the earliest pull's deadline, its expiry plus a second (4 s with the default 3 s
  expiry, 31 s with a 30 s one), or at the end of the backoff, up to 500 ms. A call from inside the handler was
  unaffected. Each `handle()` run now gives the engine two one-shot wake-ups, one per flag, which `stop()` and `drain()`
  fire right after setting their flag; the engine's pump read and idle backoff wait with each wake-up while it has not
  fired, so the wait ends at once and the flag is seen at the top of the loop. `stop()` ends the run at once, with the
  pull inbox released as on every exit, and a `stop()` that lands while a pull of a generation is written ends the
  generation there: no further pull is written for a run about to end. `drain()` wakes the engine once, so it stops
  issuing pulls at once and, with nothing in flight, returns at once; the pulls in flight still complete, or reach
  their deadline, and their messages are delivered first, as before. A fired wake-up is never composed into a later
  wait, whatever fired it, so nothing spins: a latched drain does not end the reads that follow it; a run started
  again gets fresh wake-ups, so a stop in an earlier run cannot end a wait of the next; and a run still active when
  `handle()` is called again on the same iterator, its wake-ups replaced and fired by Amp as they are destructed, goes
  on as before #181, waiting to its pulls' deadlines until the shared flags end it. Start the next run only once the
  previous run's future has resolved: the runs share the stop/drain flags, so a `handle()` while a run is active
  clears a `stop()` that run has not seen yet. The internal `PullPipelineControl` carries the wake-ups as
  `stopInterruption()` and `drainInterruption()`, optional in its constructor.

## [2.16.0] - 2026-10-07

### Fixed

- `[bugfix]` A `request()` or `requestMany()` whose read was parked on the socket when another fiber's read brought the
  `-ERR` that drops or rejects the shared reply inbox - `maximum subscriptions exceeded` before the server was known to
  hold the inbox, or a permissions violation naming it - noticed the drop only with the server's next bytes or at its
  deadline (#180). The client drops the inbox inline in the dispatch of that `-ERR`, and since 2.12.0 a request's read is
  woken by its own reply alone, so nothing ended the read; the shape arises when the other fiber's dispatch is held up
  ahead of the `-ERR`, as it is while it awaits the write of the PONG for a server PING in the same chunk (socket
  backpressure): the read slot is free by then, the request's read takes it, and the `-ERR` drops the inbox under it. A
  request that looked while another operation's read - a poll's, a flush's - held the socket, and so waited at its own
  wait for the read slot rather than in a read, noticed the drop only once that read ended. The connection now fires
  every waiting request's wake-up when it drops or rejects the inbox, whichever fiber's read meets the `-ERR`, and the
  wake-up ends every wait the request makes, its read and its wait for the read slot alike: the request looks again at
  once, failing with the dropped-inbox error or the permissions error, returning a reply delivered by then, or, for a
  `requestMany()` with replies collected, returning them. A terminal close while a request waits for its reply ends the
  request at its next look with `Connection is not open`, as a read still waiting fails on its own: this is the exit of a
  request a rejection woke right before an error listener answered the `-ERR` with `disconnect()`, which resets the
  rejection latch; such a request would otherwise have looked every millisecond until its deadline and ended with a
  timeout. Nothing else is woken: polls, fetches, consumers and your own reads are not involved.

## [2.15.0] - 2026-10-07

### Upgrade notes

- An operation that reads the socket while it waits for a result of its own - a `SubscriptionQueue` poll,
  `fetchBatch()`/`fetchNext()`, `directGetBatch()`, the pull consumer, or Key/Value `keys()`/`history()` - now
  takes what is already queued for its own subscription before it reads or waits for another fiber's read (#179).
  This reverses the 2.12.0 note that "an operation gets its message once the in-order delivery reaches it, so a
  handler ahead of it that outlasts the operation's deadline still makes it time out": an operation now returns at
  once what an earlier or a concurrent read has already queued for it, even while a handler ahead of it, in another
  fiber, is still running. In particular this is what lets a user handler poll a `SubscriptionQueue` of its own for
  a message delivered in the same chunk: the handler's own message is ahead of the queue's in that chunk, the
  queue's message is queued behind the handler's delivery, and the poll now takes it from inside the handler instead
  of reading the socket and timing out. The reorder is only ever of the operation's own subscription ahead of
  another subscription's message queued with it; order within a subscription, and between the other subscriptions,
  is unchanged, and NATS guarantees order only within a subscription. `request()` and `requestMany()`, whose replies
  share one inbox, are unchanged, and so are your own `processIncoming()` and `readIncoming()`.
- The take is only ever of what is ALREADY queued when the operation looks, so two shapes are unchanged by it. A
  poll whose own read brings the chunk (no other fiber reads) still runs any handler ahead of its message in that
  read's own delivery pass, and returns the message once that handler returns, however long it takes: nothing is
  queued for the poll until the pass reaches it. And while a reconnect is under way the operation still waits for it
  first, within its own timeout, as before 2.13.0: the take sits next to the in-order delivery of what a read left
  queued, after the wait for a reconnect, so a message already queued for the operation is taken once the connection
  is back, not during the outage. (The take was placed there, rather than ahead of the reconnect wait, to keep the
  reconnect path exactly as 2.13.0 shipped it; a message an operation received before the drop is delivered during
  the outage only when another fiber's delivery of it is still under way, as 2.13.0's #174 note describes.) An
  overflow of the operation's own subscription met by the take fails the operation, not the read that queued the
  chunk; a poll concurrent with its own `unsubscribe()` may still return a message the connection received before
  the `UNSUB` went out.

### Fixed

- `[bugfix]` A handler that polled a `SubscriptionQueue` of its own for a message delivered in the same chunk waited
  out its whole timeout, and the message reached the queue only once the handler returned (#179). The chunk held the
  handler's own message ahead of the queue's; the in-order delivery was suspended inside the handler, so the queued
  message was not delivered until the handler returned, and the poll read the socket with it already queued and
  returned `null` (or `[]`, or a fetch's expiry) at its deadline. The same shape without a handler - an operation
  whose message was queued behind a delivery held up in another fiber's awaiting handler - got it, since 2.12.0, only
  when that delivery reached it. An operation's read now takes what is already queued for its own subscription first,
  before it reads or waits for another fiber's read, delivering that one subscription with the read's own rules (its
  own overflow or failing handler still fails it) and returning so the operation looks again; the other
  subscriptions' queued messages stay in order for the delivery under way. It is skipped while that subscription's own
  delivery is under way further up the stack, and while a `disconnect()` is closing the connection.

## [2.14.0] - 2026-10-07

### Upgrade notes

- One of the library's operations whose own read is the first to notice a lost connection - a `request()` or
  `requestMany()`, a `SubscriptionQueue` poll, `fetchBatch()`, `fetchNext()` or `directGetBatch()`, a pull
  consumer, Key/Value `keys()` or `history()`: every operation that reads for a result of its own - no longer waits
  for the whole reconnect it starts: it waits within its own timeout, as it does for a reconnect another fiber
  runs, and with `waitForReconnect: false` it fails at once with `Connection is not open`, the read's error as its
  previous (#178). A `flush()`, `rtt()` or `drainSubscription()` whose own read is the first to notice fails with
  `Connection lost before the server answered the PING` as soon as the reconnect's first attempt ends the old
  connection's `PONG`s, or at once with `Connection is not open` when waiting is disabled, and
  `drainSubscription()` then reports that and removes the subscription while the reconnect runs on. Code that
  relied on such an operation returning only once the connection was back - polling in a loop and taking the next
  successful result for the reconnect, say - now sees it time out or fail during the outage, with the reconnect
  still under way; the connection events say when the connection is back, and with waiting enabled the next
  operation waits for the reconnect within its own timeout, as before. A reconnect that gives up while nothing
  waits for it any more is announced by its `Closed` event and the log: an operation that timed out before the
  reconnect gave up does not see `Reconnect attempts exhausted`, and the exception of a `drainSubscription()` flush
  that used to report it now reports the lost `PONG`. With `waitForReconnect: false` the reconnect such an
  operation started advances only while something awaits on the event loop, as one the heartbeat starts always
  did: a synchronous application that only ever issues operations failing on the spot has to keep awaiting
  something for the connection to come back. Your own `processIncoming()` and `readIncoming()`, a serving loop's
  read and the heartbeat still run the reconnect themselves and wait for all of it.

### Fixed

- `[bugfix]` An operation whose own read was the one on the socket when the connection dropped waited for the whole
  reconnect, however long it took, before it returned (#178). `readChunk()`'s failed-read path ran the reconnect
  inline in the operation's fiber, so neither the operation's deadline nor its wake-up (#174) could end the wait:
  with the server down for 2 s and a 1 s deadline, `SubscriptionQueue::next()` and `request()` returned after 2 s,
  although a delivery still under way had brought their result 50 ms into the outage, and a `fetchBatch()` or a
  pull consumer's read did the same. On a real server, where a poll's read is often the only one on the socket, a
  `next()` with a 1 s timeout returned only once the server was back. Such a read now starts the reconnect in a
  fiber of its own, like a failed control write does, and waits for it within the operation's deadline and wake-up:
  the operation returns what a delivery brings during the outage, or times out at its deadline, and the reconnect
  carries on, announces the new connection once it is over and fails on its own terms when it gives up. With
  `waitForReconnect: false` the operation fails at once with `Connection is not open`, the read's error as its
  previous, as one whose control write noticed the loss does, instead of waiting for the reconnect first. A
  reconnect another fiber already runs is still joined within the same wait, your own read still runs the reconnect
  itself, and a listener called during the reconnect is still refused an operation that would wait on it.

## [2.13.0] - 2026-10-07

### Upgrade notes

- Your own read, `processIncoming()` or `readIncoming()`, now delivers the messages it brought for the other
  subscriptions before it throws a handler's exception; only the failing subscription's own later messages stay
  queued, until the next read that receives anything (or a serving loop's read) continues with them: on an
  otherwise idle connection that is the server's next `PING`, by default two minutes away. Under
  `handlerErrorsFailOperations: true` an operation's read does the same before it fails the operation, and a
  handler's `CancelledException` no longer ends the operation's wait when the operation's own result arrived in
  the same read behind it: the result is delivered first and the operation completes with it. A second
  subscription whose handler throws in the same read has its exception passed to the `errorListener` and logged
  at error level, since one read throws one exception; it used to be thrown by the next read that received
  bytes, so without an `errorListener` or a logger it is now seen nowhere. Code that relied on nothing behind a
  throwing handler being delivered until it read again now sees those handlers run within the read that throws,
  and a handler behind the failing one that awaits, or an `errorListener` that awaits while a second failure of
  the same read is reported, delays the exception by as long.

### Fixed

- `[bugfix]` A message left queued by a handler that threw in another fiber's read waited for the next read
  that received bytes (#177). The application's `processIncoming()` read a chunk holding a message whose handler
  threw and, behind it, the message an operation waited for; the delivery stopped at the failing handler, and
  nothing delivered the rest until the server sent more, so `SubscriptionQueue::next()`, `fetchAll()`,
  `request()`, `requestMany()` and `fetchBatch()` waited out their whole deadline with their result queued the
  whole time, and the pipelined pull consumer re-pulled at every expiry with its message queued the whole time;
  on a real server, which pings only every two minutes, that is the whole deadline every time. A read that
  throws a handler's exception now delivers everything else it queued first: the other subscriptions' messages,
  in sid order, so the operation's wake-up fires as usual and it returns its result at once. The failing
  subscription's later messages still stay queued, in order, for the next read that receives anything: your own
  read then throws again if the next handler throws, so each failure of that subscription reaches you one read
  at a time, and an operation's or a background read that delivers them reports the failure instead. A serving
  loop's read, as `Service::run()` makes, still delivers what an earlier or a concurrent read has queued and not
  reached: the later sids of a delivery that another fiber's handler holds up, awaiting, and the rest of a
  subscription whose handler threw.

## [2.12.0] - 2026-10-06

### Upgrade notes

- **Custom transports.** `TransportInterface::readLine()` must keep every byte it has not returned when its
  cancellation ends it, a partial frame included: the connection cancels a read not only at a deadline but also to
  wake an operation whose result another fiber delivered meanwhile, and then reads on (#174). The built-in transports
  do, and the rule always held in practice, since every non-blocking poll and the heartbeat cancel their reads after
  a short bound. A transport that lost bytes on cancellation would now corrupt the stream in normal operation.

### Fixed

- `[bugfix]` An operation that reads the socket while it waits for a result of its own, a `SubscriptionQueue` poll,
  `fetchBatch()`/`fetchNext()`, `directGetBatch()`, the pull consumer or Key/Value `keys()`/`history()`, got a result
  that another fiber's read delivered only with the server's next bytes or at its deadline when that delivery reached
  it while the operation's read was already waiting (#174). That happened in three ways: the delivery was still under
  way when the read started, held up in the handler of another subscription that awaits an HTTP or database call, say,
  or in the write of the PONG a server PING ahead of the message is owed; it came in the few event-loop hops between
  the operation's check and the start of its read; or it came with the reconnect the read waited for. On a real server
  the first costs the whole deadline, the server pinging only every two minutes, and the third about two seconds. An
  operation's read now ends without reading as soon as anything is delivered to the operation's subscription,
  wherever the read waits: on the socket, whose read it cancels, behind another fiber's read, or for a reconnect; the
  operation then looks again. Application reads, `processIncoming()` and `readIncoming()`, are unchanged, and so is
  the order of deliveries: an operation gets its message once the in-order delivery reaches it, so a handler ahead of
  it that outlasts the operation's deadline still makes it time out.
- `[bugfix]` `request()` and `requestMany()` got a reply that another fiber's read delivered only with the server's
  next bytes or at their timeout in the same three cases (#174). Their replies come on the one reply inbox every
  request shares, so their read ends on their own reply instead, as the waiter that takes it fires: another request's
  reply does not end it. A request cancelled right after its reply arrived throws the caller's own cancellation, with
  its reason.
- `[bugfix]` `flush()`, `rtt()`, the flushes of `drain()` and `drainSubscription()` and the confirmation of the reply
  inbox end their read as soon as their PONG is in, whichever fiber's read took it, also when that read's dispatch
  had to wait before it reached the PONG, for the write of the PONG it owed the server for a PING ahead of it, say
  (#174). They used to wait for the server's next bytes or their deadline. A flush whose PING went out before the
  connection dropped fails with `Connection lost before the server answered the PING` as soon as the reconnect's
  first attempt clears the pong slots, rather than once the reconnect is over or at the flush's deadline.
- `[bugfix]` An operation's read that waited for a reconnect looks again before it reads the new socket, whether or
  not the reconnect delivered anything to it (#174). The pipelined pull consumer, which re-issues the pulls the old
  server forgot once it sees the reconnect, used to read the new socket first and re-pull only at the lost pull's
  deadline, its expiry plus a second.
- `[bugfix]` `SubscriptionQueue::next()` with a timeout, and `fetchAll()` with a limit and a timeout, returned a
  message that another fiber's read delivered while they paused between reads (an application's
  `processIncoming()` loop, say) only once the timeout ran out (#174). They started another read before they
  looked at the queue, and that read waited on the socket, with the message already there, for the server's
  next bytes or the whole timeout. They now take what arrived before they read again. `next()` had this shape
  since 1.0.0, `fetchAll()` since 2.0.0.
- `[bugfix]` `SubscriptionQueue::fetchAll()` also takes what such a read delivered during its pause when that
  does not complete the call, so its own next read has the queue's whole buffer (#174). When that delivery had
  filled the queue, the messages the next read brought overflowed it: they or the earlier ones were dropped, or
  under `SlowConsumerPolicy::Error` the call failed with a `SlowConsumerException`.
- `[bugfix]` The pipelined pull engine behind `PullConsumerIterator::handle()` handed over a batch that another
  fiber's read delivered while the engine waited for the write of a pull request (an application's
  `processIncoming()` loop, say, with the socket under backpressure) only at that pull's deadline, its expiry
  plus 1 s, or with the server's next bytes. It looked at its oldest pull only before it issued pulls, and
  then read with that pull's batch already there. It now looks again before it reads. The review of #174
  found this; the engine had the same shape since it arrived in 2.7.0.

### Testing & CI

- `[docs]` The E2E job runs the unit suite once instead of twice, and the Docker fixtures do less background
  work (#176). The job no longer runs the unit suite inside `composer test:e2e`: its coverage step runs it right
  after, together with the integration suite, and the Unit + Static jobs run it on PHP 8.2 to 8.5. The skipped
  pass took about 3 minutes and gave the timing flakes in #176 one more place to hit. `scripts/run-tests-e2e.sh`
  gained `SKIP_UNIT_TESTS` for this; without it the local flow is unchanged. The compose servers no longer
  run with debug and trace logging (`-DV`), which wrote every inbound payload through Docker's log pipeline
  and was never read, and their healthchecks probe every 30 s instead of every 2 s (nothing reads the health
  status; readiness comes from `scripts/wait-for-nats-services.sh`). That script now also waits for the
  WebSocket server (`nats-ws`, monitoring port 18229), which it had left out. The unused `workflow_dispatch`
  input `integration-repeat-count` is gone: no job read it. Dev-only, no library change.
- `[docs]` Timing-bound tests no longer depend on how fast the runner is or how late a timer fires (#176).
  About 100 unit tests and 11 integration tests bounded elapsed time close to what they measured, or relied on
  a timer firing in time, so a busy CI runner could fail them although the code was fine. Several did; the rest
  were found before they could, by checking how much room each bound left. They now decide by the order
  of events or by which of two timers fires first, measure from the event that matters (a dial is stopped by its
  own refused attempt, through a new `StopsDialOnRefusalConnector` test double, and timed from that stop), count
  idle sleeps instead of timing chunked reads (a new `LoopTickCountingTransport`
  test double), or keep their bounds far from what the broken behavior takes. Each changed test still fails when
  its bug is put back. The integration suite's recoverable client no longer gives a connection up after one late
  PONG, which made a busy NATS container add a reconnect. Two `WaitForReconnectTest` tests that could no longer
  fail since 2.10.0 were reworked so they can. Dev-only, no library change.

## [2.11.0] - 2026-10-05

### Upgrade notes

- A subscription handler that throws while an operation's read delivers to it no longer fails that operation:
  the exception is passed to the error listener and logged at error level, and the operation completes. With
  no `errorListener` and no logger it is visible nowhere: register an `errorListener`, or set
  `handlerErrorsFailOperations: true` to have operations fail as before. Code that caught another
  subscription's handler exception from `request()`, `flush()`, `rtt()`, a JetStream call or a
  `SubscriptionQueue` poll now gets the operation's result instead. `processIncoming()` and `readIncoming()`
  still throw it.

### Added

- `[feature]` `NatsOptions::$handlerErrorsFailOperations` (default `false`): set `true` to have operations fail
  as before the first change below: a subscription handler that throws fails whichever operation's read
  delivered to it, and a handler's `CancelledException` can end an operation's wait early. `Service::run()`
  and the background reads report it either way, and the second change below applies either way.

### Changed

- `[bugfix]` An operation that reads the socket while it waits for a result of its own no longer fails with
  another subscription's handler exception (#173). It used to throw the exception of whichever handler its
  read delivered to, even when its own result had arrived: a `request()` made inside a service endpoint failed
  with it, so the endpoint answered its requester with a `HANDLER_ERROR` reply and kept the other handler's
  message as its `last_error`; a JetStream publish could fail after the server had stored the message, so a
  retry stored it twice unless it carried the same message id within the stream's duplicate window; and the
  messages behind the failing one waited for another read. A handler that threw
  a `CancelledException` made a `request()` take it for the end of its own wait: the request read on with its
  reply left undelivered and timed out. Now the failure is reported through the error listener, logged at
  error level, the rest of the read is delivered, and the operation completes. This covers `request()`,
  `requestMany()` and what is built on them (JetStream publish, `ackSync()`, stream and consumer management,
  Key/Value and Object Store calls), `flush()`, `rtt()`, `fetchBatch()`/`fetchNext()`, `directGetBatch()`,
  pull consumers (`consumePipelined()`), Key/Value `keys()` and `history()`, and `SubscriptionQueue` polling,
  as well as a request waiting for its reply inbox to be confirmed. A handler of the operation's own
  subscription that throws still fails it; that is only ever a subscription the library makes for the
  operation, such as a `SubscriptionQueue`'s or a fetch's. `processIncoming()` / `readIncoming()`, the reads an
  application makes itself, still throw. An `-ERR` that fails a read but leaves the connection open, such as
  `maximum subscriptions exceeded`, still fails the operation whose read meets it: it names no subscription,
  and it is often the answer to what the operation itself sent. `handlerErrorsFailOperations` restores the old behavior. The README's new Handler Failures
  section describes the whole behavior.
- `[bugfix]` The delivery after a reconnect stopped at the first handler that threw: it reported the failure
  and left the messages behind it queued, for every subscription. An operation whose own read ran the
  reconnect, such as a `SubscriptionQueue` poll or a fetch, then waited for the server's next bytes for a result
  that had already arrived: a poll returned nothing once its timeout ended, and a fetch discarded what was
  queued for it when it unsubscribed. The delivery now delivers the rest as well, reporting any other handler
  that throws, whatever `handlerErrorsFailOperations` says (#173).

## [2.10.3] - 2026-10-05

### Upgrade notes

- An `-ERR` the server keeps the connection open for no longer ends the connection: `maximum subscriptions
  exceeded`, `Invalid Publish Subject` and any `Permissions Violation` other than `... for Publish to ...` and
  `... for Subscription to ...`, which the client still only reports. The read that brought it fails with it
  at once, as in 2.10.0, and no `Disconnected`, `Reconnected` or `Closed` follows, so the 2.10.1 note now
  holds only for an `-ERR` the server closes the connection after (`Stale Connection`, `Authorization
  Violation`, ...). The heartbeat, a reconnect's replay, a service's `run()` and the flushes of `drain()`,
  `drainSubscription()` and a service's `drain()` report it to the error listener instead and carry on:
  watch that listener, not `Closed`, for these errors.
- After such an `-ERR` the flushes of `drain()` and `drainSubscription()` read on to their `PONG`, so a
  server that then goes silent makes `drain()` wait out its budget, where it used to end at the `-ERR`. When
  the server closes the connection after it instead, `drainSubscription()`'s flush runs the reconnect itself,
  and with reconnect on the call returns only once that reconnect ends, past `requestTimeoutMs` if need be;
  2.10.1 and 2.10.2 waited for the reconnect only within that budget.
- Once the server rejects the shared reply inbox of `request()` and `requestMany()` for the subscription
  limit, requests fail fast until a slot is free, and the connection stays open: one already sent whose own
  read meets the `-ERR` fails with it, any other with a `ConnectionException` saying `request/reply failed:
  the server may have rejected the shared reply-inbox subscription ...`. Each request subscribes the inbox
  again and is sent only once the server has taken it, so every attempt costs a round trip and nothing
  throttles them: a caller that retries should pause between attempts.
- The write that subscribes the reply inbox now ends with a PING (`SUB _INBOX.<inbox>.* <sid>\r\nPING\r\n`).
  A transport double that answers only a write that is exactly `PING\r\n`, as one scripted for `flush()`
  often does, leaves it unanswered, so the `PONG` it sends for the next `flush()`, `rtt()` or `drain()`
  answers that PING instead, and the call times out. Such a double should answer every PING.
- A reconnect announces the new connection (`Reconnected`, or `Connected` when it completed a failed first
  `connect()`) once it is over. Operations that waited for it, a joined `connect()` and a `drain()`
  included, go on without waiting for the listener, and `disconnect()` and `drain()` no longer wait for one
  still running: once they have closed the connection, what it calls fails with `Connection is not open`. An
  operation the listener calls that finds the new connection gone reconnects again: the listener hears
  `Disconnected` and `Reconnected` (or `Closed`) while that call is still running, the `Reconnected`
  delivered from the event loop, so handlers can get the new connection's messages first. Do not hold a lock
  across an await on the same connection in a listener: a call nested in it may need that lock.
- A `drain()` that waited for a reconnect can therefore close the connection before a `publish()` whose
  failed write ran that reconnect is retried, while the listener, or a logger that suspends as it records
  the `Reconnected`, is still busy. That publish then fails with the error of its write and is not sent,
  where the retry used to come first; a built-in transport's raw stream error is wrapped in a
  `TransportClosedException`.
- The listener hears of a connection only while it is still the open one, so a `Reconnected` call always
  finds the connection Open. One closed, being closed, replaced or lost before the listener was told it
  opened is not announced, and when it was lost, neither is its loss, though a `Closed` still is. The logger
  still records every transition.
- With reconnect off, the `Closed` event of a lost connection now carries the error that ended it and is
  logged at warning level instead of info, so a failed read is logged twice: as the read's error and with
  the `Closed` event.
- A service's `run()` now reports what its reads used to swallow, to the error listener and at error level:
  another subscription's handler that throws, once per failure (a handler failing on every message is logged
  for every message), and an `-ERR` the server keeps the connection open for. A handler's
  `CancelledException` no longer stops the service: only `run()`'s own timeout or cancellation does, or a
  connection closed for good. A handler awaiting the cancellation passed to `run()` reports its
  `CancelledException` when that cancellation stops the service.
- `NatsHeaders::fromWireBlock()` and `fromWireBlockMulti()` declare their keys as `int|string`, since a header
  name that is a decimal integer, such as `1`, comes back as an int key. Static analysis now reports code
  that hands such a key to a function taking a string, and code that passes the whole map where string keys
  are declared, such as Symfony Messenger's `SerializerInterface::decode()`: cast such keys to string there.
  `NatsHeaders::get()` takes the map as it is.
- A first `INFO` that is valid JSON but not an object (`INFO 1`, `INFO [1]`) fails the connect as broken JSON
  does, saying `INFO payload is not a JSON object`.

### Fixed

- `[bugfix]` Since 2.10.1 an `-ERR` the server keeps the connection open for ended the connection, unless the
  client only reports it, as it does `Invalid Subject`, `Permissions Violation for Publish to ...` and `...
  for Subscription to ...`. So `maximum subscriptions exceeded`, `Invalid Publish Subject` and any other
  `Permissions Violation`, such as `... for Publish with Reply of ...`, closed a healthy connection, or with
  reconnect on reconnected it; after a rejected SUB, every reconnect attempt replayed that SUB and failed
  again, until the reconnect gave up and closed the connection. Such an `-ERR` fails the read that brought
  it, as before 2.10.1, and leaves the connection open (when an account's subscription limit is lowered
  below what a client holds, the server closes the connection after `maximum subscriptions exceeded` anyway,
  and the EOF ends it). Only an `-ERR` the server closes the connection after (`Stale Connection`,
  `Authorization Violation`, `Maximum Payload Violation`, ...) and a `PONG` the socket would not take end the
  connection, and nothing else a frame raises does. Such a failure also outranks any other met in the same
  read, so a fatal `-ERR` read together with a rejected SUB's still ends the connection.
- `[bugfix]` A reconnect whose replayed SUB the server rejected for exceeding the maximum subscriptions
  failed, and so did every attempt after it, until the reconnect gave up and closed the connection. Any
  failure of the replay that does not end the connection is now reported to the error listener instead, and
  the reconnect completes; one that ends it still fails the attempt. A rejection read ahead of a line that
  does not parse is reported as well, though that attempt fails on the parse error. A rejection that arrives
  after the replay's short poll fails the read that brings it instead, and the connection stays open.
- `[bugfix]` The flushes of `drain()` and `drainSubscription()` ended at an `-ERR` the server keeps the
  connection open for, and the messages the server sent behind it, up to the `PONG`, were lost without a
  count: `drain()` closed the socket with them unread and reported only the `-ERR`, and `drainSubscription()`
  removed the subscription, so a later read dropped them as an unknown sid's. A long-standing bug, in 2.10.0
  as well; on 2.10.1 and 2.10.2 `drainSubscription()` also ended the connection, since such an `-ERR` did
  there. Both flushes now report such an `-ERR` to the error listener and read on to their `PONG` within the
  same budget, also when a line that does not parse follows the `-ERR` in the same read. A fatal `-ERR` and a
  `PONG` the socket would not take still end the flush at once, and `flush()` and `rtt()` still fail with
  such an `-ERR`.
- `[bugfix]` A `drain()` waited out its whole budget (`requestTimeoutMs`, 10 s by default) against a healthy
  server while another fiber read the connection, such as an application's `processIncoming()` loop or a
  service's `run()`: that fiber's read took the `PONG` of the drain's flush before the flush first read, and
  the flush then waited for that fiber's next read, on a socket with nothing more to come. Every flush - that
  of `drain()`, `flush()`, `rtt()`, `drainSubscription()` or a service's `drain()` - also had a narrower
  window: another fiber's read could take the `PONG` just before the flush's own read started, which then
  waited on the idle socket until the budget ran out, and the call returned only then, `rtt()` reporting that
  wait as the round trip. A `drain()` issued right after a `request()`, in the same tick, met it against a
  server that answered at once. A flush now looks for its `PONG` before every read, and its read looks again
  before it takes the socket.
- `[bugfix]` The shared reply inbox of `request()` and `requestMany()` was recorded only once the write of
  its SUB had returned. When that write found the socket dead, the reconnect it started replayed the SUB,
  and a permissions rejection read during that replay missed the latch of 2.7.1 (#167): the request and
  every later one waited out their timeouts instead of failing at once with the permissions error. And when
  a terminal close came while the write was under way and the write completed all the same (a narrow race,
  since the shipped transports fail such a write when the socket closes), the closed connection's inbox
  stayed recorded: after a new `connect()` every request was sent with a reply subject nobody held there
  and timed out. The inbox is now recorded before its SUB is written, so whichever read meets the server's
  answer finds it. A request joins a set-up still under way instead of trusting the recorded inbox, and a
  set-up whose write fails without the connection coming back in time is rolled back. A terminal close
  during the set-up fails the request without sending it (with `Connection was closed while the reply inbox
  was being set up` when the write completed anyway), and a request after a new `connect()` neither waits
  for a set-up left from the closed connection nor reuses its inbox.
- `[bugfix]` The shared reply inbox of `request()` and `requestMany()` stayed dead once the server rejected
  its SUB with `maximum subscriptions exceeded`, an `-ERR` that names no subject and leaves the connection
  open. In 2.10.0 the request that met the rejection failed with it, and every later one was sent with a
  reply subject nobody held and waited out its whole timeout (`requestMany()` returned nothing), even after
  a slot freed up, until the connection closed for good. 2.10.1 and 2.10.2 ended the connection on that
  `-ERR` instead, and with reconnect on every attempt replayed the inbox's SUB into the same limit until the
  reconnect gave up. The SUB now goes out with a PING right behind it, and the inbox counts as confirmed
  once that PING's PONG arrives, which the server sends only after its answer to the SUB, or once a reply
  arrives on it. That `-ERR` arriving before then drops the inbox: the requests waiting on it fail at once,
  a `requestMany()` that has collected replies returns them, and the next request subscribes a new inbox,
  in the same write as an UNSUB of the dropped one. Until a new inbox is confirmed, a request waits for that
  before it is sent, so while the limit holds requests fail fast without reaching the responder, and once a
  slot is free they work again, with no reconnect. A reconnect whose replay of the inbox is rejected works
  the same way, and a confirmed inbox stays in place when another subscription is rejected: the requests in
  flight on it are not failed with the dropped-inbox error, though one whose own read brings that `-ERR`
  fails with it, as any read does. Another subscription's `-ERR` that arrives while the inbox's SUB still
  waits behind earlier writes, or before its PONG, drops an inbox the server takes after all; the next
  request's UNSUB gives its slot back.
- `[bugfix]` A request whose reply inbox was still being subscribed when a `drain()` began was sent all the
  same, after the drain's UNSUB of that inbox: the responder ran it, though no reply could come back, and the
  request failed with `Connection is not open` once the drain closed the connection. A `drain()` that begins
  while a request subscribes the inbox, or waits for the server to take it, now fails the request with
  `Connection is not open` without sending it, as one issued during the drain does.
- `[bugfix]` An async `INFO` whose payload is valid JSON but not an object was not treated as malformed.
  `INFO 1` failed the read with a `TypeError`, which 2.10.1 and 2.10.2 also took for a connection failure
  and ended the connection with, and `INFO [1]` replaced the server info with defaults (no server id, no
  headers support), after which every publish with headers was refused. Such an `INFO` is now reported to
  the error listener as malformed, as broken JSON is, and the last server info is kept. A first `INFO` like
  that fails the connect as broken JSON does, saying `INFO payload is not a JSON object`, where a number
  failed it with a `ConnectionException` wrapping a `TypeError` and an array connected with the default info.
- `[bugfix]` An operation called from a `Reconnected` listener - or from the `Connected` listener of a failed
  initial connect that a reconnect completed - that found the new connection gone already joined the
  reconnect that had announced it, which was still waiting for the listener to return. A read meeting EOF or
  a fatal `-ERR`, a `flush()` or a `subscribe()` waited out its timeout; a `publish()`, a `request()`, a
  lame-duck failover and a read without a cancellation never returned. The connection then stayed Open on the
  dead socket, and a failure another fiber or the heartbeat noticed while the listener ran was lost the same
  way, the heartbeat stopping for good. The new connection is now announced once the reconnect is over, as a
  direct connect already was: such an operation reconnects again, as it would anywhere else, and an
  announcement made while another `Connected` or `Reconnected` listener call runs is delivered from the
  event loop, so that the calls do not nest one level deeper with every connection a server drops. A
  `publish()` whose failed write ran the reconnect is retried by the state it then finds: buffered behind a
  reconnect or lame-duck failover the listener left in flight (it used to fail, its frame lost, or go to the
  connection the server was about to close); written to the connection a `drain()` is still flushing; or,
  when the connection was closed meanwhile, failing with the error of its write, a built-in transport's raw
  stream error wrapped in a `TransportClosedException` ("Transport is not connected").
- `[bugfix]` A `drain()` that waited for a reconnect also waited for a slow `Reconnected` listener, past its
  budget. A supervisor that reconnects on the `Closed` of a `drain()` called from that listener was refused
  with `Recovery was aborted before the connection opened`, the reconnect still waiting for the listener; it
  now opens a new connection, as documented. And a close the listener makes takes over what the reconnect
  read, even while the close is still under way as the listener returns: `drain()` delivers it and
  `disconnect()` discards it, where it used to be delivered during the close. A read that receives anything
  during the close still delivers it with what it received, as any read does.
- `[bugfix]` A `connect()` that joined a failed first dial waited for the `Connected` listener of the
  reconnect that completed the dial, so a listener waiting for that `connect()` waited out its own timeout;
  it now resumes when the listener starts, as on a direct connect. When that listener lets the new
  connection die and returns with the next reconnect in flight, the `connect()` that dialled now fails with
  `Connect was aborted before the connection opened` while those that joined it succeed, as on a direct
  connect, where both used to report success on the dead socket.
- `[bugfix]` With reconnect off, a connection the heartbeat gave up on (unanswered PINGs, a failed PING
  write, the socket closing or breaking during its read) closed without saying why: `Reconnect is disabled`
  and its cause (#172) reached only an operation that joined the recovery. The `Closed` event now carries
  the cause, so that the connection listener and the log learn it. The reason for unanswered PINGs reads
  "the last PING" when `maxPingsOut` is 1, and says that the heartbeat allows no unanswered PING when it is 0.
- `[bugfix]` A service's `run()` swallowed the exception of a handler that threw while its loop read, another
  subscription's on the same connection: nothing reported it, the loop backed off 20 ms, and the messages that
  read brought behind the failing one, for any subscription, stayed queued until the server sent something
  else. A request read behind it waited up to the heartbeat interval, and was lost when the service stopped
  first, and a subscription failing on two or more messages per read starved the service's endpoints for
  good. A handler that threw a `CancelledException` stopped the service, silently. Such a failure is now
  reported to the error listener, the rest of the read is delivered, and the loop reads on without backing
  off, as `drain()` treats a throwing handler. An `-ERR` the server keeps the connection open for is reported
  the same way, also one read ahead of a line that does not parse; the loop used to swallow it too. The
  loop's read also delivers what another read left queued - another fiber's that stopped at a throwing
  handler, or the delivery after a reconnect - instead of leaving it for the server's next bytes, except
  while a `disconnect()` is closing the connection, which discards it. A read that receives anything during
  the close, the loop's or any other, still delivers it with what it received. A known limitation remains:
  the read of an operation, such as a `request()` an endpoint handler makes, still fails with another
  subscription's handler exception, and the endpoint then answers its requester with a `HANDLER_ERROR` reply.
- `[bugfix]` A service's `drain()` swallowed what its flush met, such as another subscription's handler that
  threw, and returned before the `PONG` that confirms the server has processed the `UNSUB`s. The flush now
  reports it to the error listener and reads on to that `PONG`.
- `[bugfix]` A service endpoint's request validator that threw escaped the endpoint into the read that
  delivered the request: the requester got no reply, the endpoint counted no error, and the read failed with
  the exception, which a service's `run()` swallowed. Such a validator is now answered like a handler that
  throws: a `HANDLER_ERROR` reply without the exception's text, an error counted with the text as
  `last_error`, and `request_error` and `request_end` for the observers. A `ServiceError` it throws is sent as
  chosen, as a handler's is.
- `[bugfix]` A request header whose name is a decimal integer, such as `1`, which any requester can send,
  made a service endpoint throw a `TypeError` into the read that delivered the request, and the request went
  unanswered, whenever the endpoint had an observer or its handler threw: `NatsHeaders::fromWireBlock()`
  returns such a name as an int key, as PHP stores such array keys, and the endpoint lowercased it under
  strict types. The endpoint now answers such a request like any other. `fromWireBlock()` and
  `fromWireBlockMulti()` now declare their keys as `int|string`, so static analysis reports such a call in
  your code too.

## [2.10.2] - 2026-10-04

### Upgrade notes

- With reconnect off, `Reconnect is disabled` now carries the error that ended the connection as its
  previous exception (`getPrevious()`). Its message and code are unchanged.

### Fixed

- `[bugfix]` With reconnect off, `Reconnect is disabled` did not say why the connection ended (#172), so
  the operator saw what reads like a configuration problem and had nothing to go on. The error that ended
  the connection is now chained as its previous exception (`getPrevious()`): the socket error of a failed
  read or write, the `ProtocolException` of a stream that could not be parsed, a server `-ERR` such as
  `Stale Connection`, or why the heartbeat gave up (`The server did not answer the last 2 PINGs`, its PING
  write failing, or the socket closing or breaking during its read). That holds for the operation that
  failed and for any operation that joined the recovery. The message is unchanged, so code that matches it
  keeps working.

## [2.10.1] - 2026-10-03

### Upgrade notes

- After a fatal `-ERR` from the server, the connection is no longer left Open: with reconnect off it is
  Closed by the time the read that met the `-ERR` throws, and with reconnect on that read first waits for
  the reconnect within its own timeout (a `processIncoming()` without a cancellation waits for the whole
  reconnect, as it already did after a failed read). The read still throws the same
  `ConnectionException` (`Server sent error frame: ...`). The same holds for a server PING whose PONG the
  socket would not take; that read still throws the socket's own error.

### Fixed

- `[bugfix]` A fatal `-ERR` from the server - the error it sends right before it closes the connection,
  such as `Stale Connection` for a client that stopped answering its pings - failed the operation that
  read it but left the connection Open (#171). The next operation then wrote into the socket the server had
  closed and failed as well: with reconnect off with `Reconnect is disabled`, with reconnect on only after
  waiting out its whole timeout, since its request had gone to the dead socket. A synchronous application
  that sat idle for a few minutes - between requests in a worker-mode runtime, say - met this on its next
  two calls. Such a frame, and a PONG the socket would not take, now ends the connection like a failed
  read: it reconnects, or with reconnect off closes for good, and the read that met it fails with the
  server's error once the connection is Closed or, with reconnect on, once the reconnect is done or the
  read's own timeout runs out (not waiting at all with `waitForReconnect: false`). The heartbeat's read
  does the same. A full subscription queue still does not end the connection.

## [2.10.0] - 2026-09-30

### Upgrade notes

- A `subscribe()`, `flush()` or `rtt()` whose write finds the socket dead no longer throws the socket's own
  error (for example `Amp\ByteStream\StreamException`): it starts the reconnect and waits for it within
  its own timeout, as it waits for a reconnect already in flight. `subscribe()` then returns; `flush()`
  and `rtt()` throw a `ConnectionException` (`Connection lost before the server answered the PING`). A wait
  that runs out throws a `TimeoutException`, and with reconnect off they throw a `ConnectionException`
  (`Reconnect is disabled`). Code that caught the transport's exception there should catch those instead.
- `unsubscribe()` no longer throws when its write finds the socket dead.
- `disconnect()` and `drain()` now return only once the reconnect or `connect()` they stopped has ended.
  With the built-in transports that is at once; a custom transport that implements only
  `TransportInterface` can hold them up to `connectTimeoutMs`. Implement `CancellableDialTransportInterface`
  to let a close stop its dial.

### Added

- `[feature]` `CancellableDialTransportInterface`, a transport whose dial can be stopped: its `connect()`
  takes a cancellation that fires when the application closes the connection while a connect or a
  reconnect is dialling. Both built-in transports implement it. A custom transport that implements only
  `TransportInterface` works as before, and a close waits for its dial to end, up to `connectTimeoutMs`.

### Fixed

- `[bugfix]` A `subscribe()`, `flush()` or `rtt()` whose write found the socket dead failed with the
  socket's own error (for example `Amp\ByteStream\StreamException` "Broken pipe") and left the connection
  Open on that socket, so every operation that wrote a control frame failed the same way until the
  heartbeat noticed. A JetStream fetch subscribes its inbox first: after a server restart the application
  had not seen yet, a fetch threw "Broken pipe", and a consumer built on it exited. Such a write is now a
  connection failure, as a failed publish write already was. The connection reconnects, and the operation
  waits for it within its own timeout, the way it waits for a reconnect already in flight; a
  `subscribe()` then runs on the new connection, while a `flush()` or `rtt()` fails anyway, with
  `Connection lost before the server answered the PING`, since what it was to confirm went to the dead
  connection. With reconnect off the connection closes for good and the operation fails with
  `Reconnect is disabled`; with `waitForReconnect: false` it fails at once with `Connection is not open`.
  `unsubscribe()` no longer throws on a dead socket either - the server dropped the subscription with the
  connection - as it already did not on a connection that is not open, and the next operation that needs
  the socket reconnects.

- `[bugfix]` `disconnect()` or `drain()` during a reconnect that was dialling left that reconnect running
  after they returned: they cut its backoff short but not its dial, which with Amp's retry pauses takes
  some 6 s against a refused port. A `connect()` issued after the close met the stopped reconnect still
  winding down and failed with `Recovery was aborted before the connection opened`. In a synchronous
  application the reconnect never got the event-loop time to end, so every later `connect()` failed that
  way and the connection could not be reopened until the process restarted (found while reviewing
  symfony-nats-messenger PR #45, where a transport's `close()` then broke every later dispatch). A close
  now stops the dial - Amp's retry pauses included, for a transport that implements
  `CancellableDialTransportInterface` - and waits, bounded by `connectTimeoutMs`, for the reconnect or
  `connect()` it stopped to end before it returns, so a `connect()` issued after it dials afresh. A
  `connect()` racing the close still fails at once. A reconnect attempt that finds a close came while it
  was closing the previous socket no longer dials.
- `[bugfix]` A reconnect that a close stopped delivered the messages queued on the connection on its way
  out: after `disconnect()`, which discards them, or beside `drain()`'s own delivery and past the rules it
  keeps. It now leaves them to the close.

## [2.9.0] - 2026-09-30

### Upgrade notes

- An operation whose wait for a reconnect runs out (see `waitForReconnect` below) fails with a
  `TimeoutException`, for example `Subscribe to "orders" timed out waiting for the connection to be
  re-established`, where it used to fail at once with `Connection is not open`. `TimeoutException` is not
  a `ConnectionException`, so a `catch (ConnectionException)` around `subscribe()`, `flush()`, `rtt()`,
  `request()`, `requestWithHeaders()` or `requestMany()` no longer catches that case.
- `processIncoming()` and `readIncoming()` without a `Cancellation` now wait for a reconnect in flight to
  end, and for another fiber's socket read to end, instead of returning or failing at once. Pass a
  `Cancellation` to bound them.
- `SubscriptionQueue::fetch()`, and `next()` without a timeout, return `null` during a reconnect instead of
  throwing `Connection is not open`; `next()` and `fetchAll()` with a timeout wait for the reconnect within
  it. A reconnect that gives up still throws its error.
- `drain()` now emits `ConnectionEvent::Closed`, so a listener that reconnects on every `Closed` now also
  reconnects after a graceful `drain()`.
- Under `SlowConsumerPolicy::Error`, an overflow that an operation's read runs into is reported through
  the error listener, logged at error level, instead of failing that operation. With no `errorListener`
  and no logger it is visible nowhere: register an `errorListener`, or set
  `slowConsumerErrorsFailOperations: true` to have operations fail as before.

### Added

- `[feature]` `NatsOptions::$waitForReconnect` (default `true`). While a reconnect is in flight,
  `request()`, `requestWithHeaders()`, `requestMany()`, `subscribe()`, `flush()`, `rtt()`, `drain()`,
  `drainSubscription()` and the reads - `processIncoming()` / `readIncoming()` and `SubscriptionQueue`
  polling - wait for it instead of failing at once with `Connection is not open`, then run on the new
  connection. An operation waits within its own timeout; a read within the `Cancellation` passed to it,
  and without one until the reconnect ends. A reconnect that gives up surfaces its own error (e.g.
  `Reconnect attempts exhausted`). Operations still fail at once when no reconnect is in flight, and
  when called from a connection/error listener while the reconnect is in flight (it runs inside the
  reconnect, which waits for it). Set `false` to fail
  fast again, except that `drain()` then closes the connection and throws, and `drainSubscription()`
  delivers what already arrived and removes the subscription.
- `[feature]` `SlowConsumerException`, thrown under `SlowConsumerPolicy::Error` when a message arrives
  for a subscription whose queue is full, carries the subscription's `sid`. It extends
  `ConnectionException`, which the overflow was thrown as before, with the same message, so existing
  handlers still catch it; a caller can now tell a subscriber that fell behind from a failed connection.
- `[feature]` `NatsOptions::$slowConsumerErrorsFailOperations` (default `false`): set `true` to keep the
  behavior from before the change below, where under `SlowConsumerPolicy::Error` an overflow of any
  subscription fails whichever operation's read ran into it. An overflow of a `SubscriptionQueue`'s
  polling buffer that is thrown is then also reported, as it was before. `Service::run()` reports
  overflows either way.

### Changed

- `[bugfix]` Under `SlowConsumerPolicy::Error`, an operation that reads the socket while it waits for a
  result of its own no longer fails with another subscription's overflow. It used to throw the overflow
  (a `ConnectionException`) of whichever subscription's queue its read happened to overflow: a `request()`
  failed although its reply had arrived (a retry could repeat the work, a JetStream publish could be
  stored twice), a fetch discarded the messages it had collected (redelivered late, or lost with
  `max_deliver=1`), and which operation failed was down to chance. Now the overflow is reported through
  the error listener and the operation completes. This covers `request()`, `requestMany()` and what is
  built on them (JetStream publish, `ackSync()`, stream and consumer management, Key/Value and Object
  Store calls), `flush()`, `rtt()`, `fetchBatch()`/`fetchNext()`, `directGetBatch()`, pull consumers
  (`consumePipelined()`), Key/Value `keys()` and `history()`, and `SubscriptionQueue` polling;
  `Service::run()`, which used to swallow the overflow without reporting it, now reports it. An overflow
  of the operation's own subscription (a `SubscriptionQueue`'s) still fails it, once the rest of the read
  is delivered, and `processIncoming()` / `readIncoming()`, the reads an application makes itself, still
  throw. `slowConsumerErrorsFailOperations` restores the old behavior. A reported overflow is logged at
  error level. The README's new Slow Consumers section describes the whole behavior.
- `[bugfix]` The same now holds for a `SubscriptionQueue`'s own polling buffer, which fills when the
  application does not poll the queue: under `SlowConsumerPolicy::Error` its overflow is a
  `SlowConsumerException` naming the queue's subscription - it was a plain `NatsException`, so a
  `catch (ConnectionException)` now catches it too - thrown to the application's own read and reported
  when another operation or a background read runs into it. It used to be thrown from whichever read
  delivered the message, so a `request()` failed although its reply had arrived, and it cut that
  delivery short: the messages behind it, for other subscriptions too - an operation's reply among them -
  waited for the next read, and `drain()` discarded them at its deadline. They are now delivered in the
  same pass. It used to be reported as well as thrown, logged at debug level; now each overflow reaches
  the application once, and a reported one is logged at error level like any other overflow under
  `Error` (with `slowConsumerErrorsFailOperations`, one that is thrown is still reported as well).
- `[bugfix]` `drain()` now emits `ConnectionEvent::Closed` when it closes the connection - once, after
  the drain is over, so a `Closed` listener can `connect()` again straight away. It used to close the
  connection without any event; nats.go likewise calls its closed handler after `Drain()`. When
  something else closed the connection during the drain - a reconnect that gave up, or `disconnect()` -
  that path's `Closed` is the only one. A listener that reconnects on every `Closed` now also does so
  after `drain()`, as it already did after `disconnect()`. Every close is now announced once:
  `disconnect()` of a connection already closed and announced (after `drain()`, after a reconnect that
  gave up, a second `disconnect()`) closes it again without a second `Closed` event. The same holds when
  a `disconnect()` - or a `drain()` running out of time - comes while a connect or reconnect that gave up
  is still closing the socket (a TLS or WebSocket close takes a while): that path's `Closed`, with its
  error, is the only one. A `disconnect()` there used to announce the close a second time.

### Fixed

- `[bugfix]` A synchronous application could leave a reconnect stalled until the process restarted.
  A reconnect only advances while something waits on the event loop, and awaiting an operation that
  fails at once never lets the loop run its dials and backoff timers. So when the heartbeat started a
  reconnect in the background (a hung server, a dropped connection noticed between operations), a
  queue worker or daemon whose operations all failed that way stayed `Connecting` and failed every
  operation from then on. With `waitForReconnect` the first operation waits and so drives the
  reconnect. A publish buffered during a reconnect now also yields one event-loop tick, so a process that
  only publishes moves the reconnect along, one tick per publish.
- `[bugfix]` A request, pull fetch or `processIncoming()` whose socket read failed - or brought a corrupt
  chunk - while another fiber (typically the heartbeat) was already reconnecting waited for the whole
  reconnect, ignoring its own timeout - up to the full backoff schedule during a long outage. It now
  gives up at its own deadline while the reconnect carries on.
- `[bugfix]` One timeout now covers a whole request: the request timeout (and `requestMany()`'s total
  timeout) starts when the request is issued, so the wait for a reconnect, the reply-inbox set-up and the
  publish all count against it, and the reply wait gets what is left. It used to start only after the
  publish. A request with a
  non-positive timeout is now rejected before anything is published.
- `[bugfix]` `flush()` and `rtt()` honor the single `requestTimeoutMs` budget they document: the PING
  write and the PONG wait used to get a full budget each, so a backpressured flush could take twice
  as long. `rtt()` does not count a wait for a reconnect as round-trip time.
- `[bugfix]` `drain()` during a reconnect threw `Connection is not open` without closing anything, so
  the reconnect could reopen - with every subscription replayed - the connection the application was
  shutting down, and the publishes buffered during the outage were lost when it fell back to
  `disconnect()`. `drain()` now waits for the reconnect within its budget, so those publishes are
  flushed before the drain. If the budget runs out it stops the reconnect at once, bounds its backlog
  pass by the same budget, and reports the buffered publishes it discards through the error listener;
  `connect()` is refused (`Cannot connect: drain in progress`) until the drain is over, because the
  drain's teardown would close a connection opened meanwhile. When it cannot wait (`waitForReconnect`
  disabled, or called from a connection/error listener) it closes the connection, reports what it
  discards - the buffered publishes and the messages received but not yet delivered - and throws
  `Cannot drain while reconnecting: the connection was closed instead`, matching nats.go's `Drain()`.
- `[bugfix]` `drainSubscription()` could leave the subscription alive on the server. When the
  connection was lost during its flush, the reconnect re-subscribed the sid and `drainSubscription()`
  then removed it only locally: the server kept delivering to a sid nothing handles, and for a queue
  group that member silently took its share of the group's messages. A subscription being drained is
  no longer re-subscribed.
- `[bugfix]` A subscription removed while a reconnect was between re-subscribing and going live -
  `unsubscribe()` and `drainSubscription()` can then only remove it locally - stayed subscribed on the
  server, with the same effect. It is now unsubscribed on the new connection before that goes live, and
  so is an auto-unsubscribe max armed in that window, which used to leave the server delivering past
  the max.
- `[bugfix]` `drainSubscription()` while reconnecting, or during `drain()`, dropped the messages already
  received for the subscription without delivering or reporting them. While reconnecting it now waits for
  the reconnect within its budget, like `flush()`, and drains on the new connection - so it also delivers
  what the server sends on a subscription the reconnect had already re-subscribed before its UNSUB lands;
  when it cannot wait (`waitForReconnect` disabled, a listener inside the reconnect, the budget spent) it
  delivers what arrived. During a `drain()` it leaves the subscription to the drain, whose flush may still
  bring messages for it: removing it at once dropped those. Its UNSUB write is bounded by its budget like
  `drain()`'s writes; a peer that stopped reading held it forever. A handler that throws during it is
  reported through the error listener and delivery goes on, like in `drain()`: a handler failing inside
  its flush was swallowed without a trace,
  and one failing in its final delivery made it throw and keep the subscription. When a delivery for the
  subscription is already under way - a handler draining its own subscription included - that delivery
  now hands over the messages queued behind it and then removes the subscription; the handler that
  drained itself used to lose them. An UNSUB that fails because the connection just dropped no longer
  makes it throw and keep the subscription: it still delivers and removes it. A second call for a sid
  that is already being drained now resolves at once, instead of sending a second UNSUB.
- `[bugfix]` `disconnect()` during a reconnect let the reconnect run on until its current backoff delay
  ended, so a `connect()` right after the close joined it and failed with `Recovery was aborted before
  the connection opened`, and a close during the backoff after the last attempt was reported as
  `Reconnect attempts exhausted` with a second `Closed` event. Closing now cuts the backoff short, so a
  reconnect waiting between attempts stops at once (an attempt already dialling finishes first), and it
  stops without reporting exhaustion - also when its attempt then fails authentication, which used to
  announce the close a second time. A `connect()` issued while such a reconnect is still winding down
  now fails at once instead of waiting for it: it could never open the connection, and when the
  `connect()` came from a `Closed` listener that the reconnect itself was waiting on, the wait never
  ended.
- `[bugfix]` `disconnect()` while `connect()` was still dialling, or retrying a failed first dial
  (`retryOnFailedInitialConnect`), was overridden: the dial went `Open` behind the announced close, with
  close intent still set, so nothing would recover that connection later. `connect()` now fails with
  `Connect was aborted before the connection opened`, and the retries' backoff is cut short. A
  `disconnect()` during the last retry, whose dial then failed too, no longer makes `connect()` report
  that dial's error and announce the close a second time.
- `[bugfix]` A read, write or heartbeat that failed on a connection the application had since closed and
  reopened - for example from an error listener that reconnects - started a reconnect of the new,
  healthy connection. Failures are now tied to the connection they happened on.
- `[bugfix]` `drain()` whose connection died while it waited for its flush `PONG` read the dead socket
  until its budget ran out; it now ends the flush at once. A server `PING` answered during a drain is
  bounded by the drain budget like the drain's own writes, so a stalled socket cannot hold it past it.
- `[bugfix]` A publish issued while `disconnect()` was closing the connection during a reconnect was
  accepted into the reconnect buffer and reported success, then discarded silently. Publishes are
  refused once a close is under way.
- `[bugfix]` A reconnect the server refused to authenticate discarded the publishes buffered during the
  outage without reporting them. It now reports them as an exhausted reconnect does (`Reconnect failed
  authentication: N bytes of buffered publishes were discarded`).
- `[bugfix]` A logger that threw while an exhausted reconnect reported the publishes it discarded
  aborted the cleanup: the connection kept its subscriptions and no `Closed` event was emitted. A
  logger that threw on a reconnect's "attempt failed" line ended the reconnect, leaving the connection
  `Connecting` for good, and one that threw while a lifecycle event was logged kept that event from the
  connection listener. A logger that threw on a failed read skipped the reconnect: the connection stayed
  `Open` on a dead socket and every later read failed with the logger's exception. And one that threw on
  an error the heartbeat's own read picked up (a fatal `-ERR`, a corrupt stream) escaped into the event
  loop. All of these are now contained.
- `[bugfix]` Under `SlowConsumerPolicy::Error`, a subscriber that could not keep up made the connection
  close for good on its next reconnect. With its queue full - nothing delivers while a reconnect runs -
  the first message the server sent after the reconnect re-subscribed it overflowed the queue, and the
  overflow failed the attempt like a fatal server error; every attempt failed the same way until the
  reconnect gave up, closed the connection and discarded the queued messages. The overflow now drops
  that message and is reported through the error listener, as the policy says, and the reconnect carries
  on; a fatal `-ERR` in the same read still fails the attempt. An overflow among the frames read just
  before a corrupt one was not reported at all; it is now.
- `[bugfix]` The flushes of `drain()` and `drainSubscription()` ended early when one of their reads
  overflowed a subscription's queue under `SlowConsumerPolicy::Error`, or when a handler threw while they
  delivered, and the messages still in flight were then lost without a trace: `drain()` closed the socket
  on them, and for `drainSubscription()` they arrived after the subscription was removed. The overflow or
  the handler's failure is reported through the error listener and the flush reads on to its `PONG`.
- `[bugfix]` Under `SlowConsumerPolicy::Error`, the application's own read that met a subscription's
  overflow and then a fatal `-ERR` threw the overflow and only reported the `-ERR`, so the caller took a
  failed connection for a subscriber that fell behind. The `-ERR` is now thrown and the overflow reported.
- `[bugfix]` Under `SlowConsumerPolicy::Error`, a read that ended in a corrupt frame could lose an
  overflow: a second overflow in that read replaced the first, which was then neither thrown nor
  reported - as did the failure of a connection that could not recover from that frame. Each overflow now
  reaches the application once.
- `[bugfix]` Under `SlowConsumerPolicy::Error`, an error listener that reacted to an overflow by reading on
  the connection - `drainSubscription($error->sid)`, say - could have messages delivered out of order: the
  overflow was reported before the rest of its read was queued, and the listener's read delivered the
  next read's messages ahead of it. An overflow is now reported once its read is queued.
- `[bugfix]` A handler that threw while the heartbeat's own read delivered was swallowed without a trace,
  and the messages behind it waited for the next read. A handler that threw while a reconnect's handshake
  delivered (the server had sent a frame right behind its `PONG`) failed that reconnect attempt. Both are
  now reported through the error listener, and delivery goes on.
- `[bugfix]` `SubscriptionQueue::fetchAll()` that failed - on an overflow of its own subscription under
  `SlowConsumerPolicy::Error`, say - lost the messages it had already taken from the queue's buffer:
  neither returned nor counted. They are now put back, in order, for the next call.
- `[bugfix]` `subscribeQueue()` threw when the messages that arrived before its queue existed did not fit
  in it under `SlowConsumerPolicy::Error`: the rest of those messages were lost, and the subscription stayed
  registered, feeding a queue nobody held. The overflow is now counted and reported, and the queue is
  returned.
- `[bugfix]` Key/Value `keys()` and `history()` could return a cut-short list as if it were complete (under
  the default `DropOldest`), or fail (under `Error`), when one read brought more records than
  `maxPendingMessagesPerSubscription` - possible once `readChunkSizeBytes` is raised. Their replay
  subscriptions are now exempt from that bound, like the JetStream fetch inboxes: the listing bounds
  them.
- `[bugfix]` Under `SlowConsumerPolicy::DropOldest` and `DropNewest`, a message the policy discarded was
  reported in the middle of the read that brought it, as were a recoverable `-ERR` and a malformed async
  `INFO`: an error listener that read on the connection then had the next read's messages delivered ahead
  of the rest of that one. They are now reported once the read has queued everything it read, like the
  `Error` overflows. A logger that threw on one of these reports failed the read - under `DropOldest` after
  the oldest message was gone but before the new one was queued, so that one was lost too - and so did one
  that threw on a `SubscriptionQueue`'s own drop report. A logger that throws on any report is now
  contained, and the error listener still gets the report: a handler's failure after a reconnect and a
  JetStream push consumer's status used to be kept from it.
- `[bugfix]` A `processIncoming()` or `readIncoming()` loop could freeze the process at 100% CPU. When
  another fiber held the socket read - a request waiting for its reply, or the heartbeat reading the
  answer to its `PING` (a handler that awaits something is enough to let it start) - the call returned `0`
  at once without handing the event loop control, so no timer or socket read ran again, that other read's
  included. It now waits for that read to finish, bounded by its cancellation, and then returns `0`. A
  loop over `SubscriptionQueue::fetch()`, or `next()` without a timeout, spun the same way and is fixed
  with it.
- `[bugfix]` A request made by a handler of a message that arrived during a reconnect timed out, and
  `drain()` called from a `Reconnected` listener waited out its whole budget before closing. The read whose
  failure started the reconnect held the socket read until the reconnect was over, so nothing called from
  inside the reconnect could read. That read now lets go of the socket before it reconnects.
- `[bugfix]` A reconnect with a large `maxReconnectAttempts` crashed after about 60 attempts instead of
  backing off at `reconnectMaxDelayMs`: `reconnectDelayMs * 2^(attempt - 1)` left the int range, and
  casting the out-of-range float gave a garbage, possibly negative, delay that `delay()` rejected
  ("Delay must be greater than or equal to zero"; PHP 8.5 also warns that the float is not
  representable as an int). The delay is now capped before the cast.

## [2.8.0] - 2026-08-08

### Added

- `[feature]` `JetStreamContext::stopOrderedConsumer(int $sid): Future` stops an ordered consumer,
  or a KV / Object Store watch, even after automatic recreates rotated its internal subscription id,
  and deletes the server-side ephemeral consumer instead of waiting for it to expire. A plain
  `unsubscribe($sid)` only ever worked until the first recreate, so this is now the documented way
  to stop any of them.
- `[feature]` `KeyValueBucket::bind(): Future` resolves a mirrored bucket's read and write prefixes
  from `STREAM.INFO`. It is required on any handle that did not itself run `create()` (including a
  fresh `keyValue()` handle in the same process) before reads and write-through work correctly.
- `[feature]` `NatsHeaders::get(array $headers, string $name): ?string` looks a header up
  case-insensitively, preferring an exact-case match. Publishers differ in how they canonicalize
  header names (nats.go canonicalizes on read), so an exact-case array lookup could silently miss.
- `[feature]` `ObjectStoreBucket::watch()` gained an `exactName` parameter for watching an object
  whose own name contains `*` or `>`, and `ObjectStoreWatchOptions` gained an `idleHeartbeat`
  argument to tune the watch's heartbeat interval.
- `[feature]` `JetStreamContext::subscribeOrderedConsumer()` gained `consumerOverrides` (extra
  consumer configuration merged into the created instance) and `onConsumerCreated` (invoked once
  with the initial instance's `ConsumerInfo`, for example to read `num_pending`).

### Deprecated

- `[docs]` `WebSocketFrameCodec::unmask()` is deprecated. Masked server-to-client frames are now a
  terminal RFC 6455 violation, so the helper has no production caller left; harnesses that decode
  client-written frames should use `decode(..., allowMasked: true)`. It still works and is still
  covered by tests, and will be removed no earlier than the next major release.

### Fixed

- `[bugfix]` Ordered consumers (and the KV/OS watches riding on them): the disconnect-collision
  deferral introduced in this release cycle now clears the heartbeat watchdog's miss latch before
  returning. Without it, a WATCHDOG-triggered recreate (silent/reaped consumer) whose attempts all
  burned during a reconnect window left the latch set forever - no frame can arrive on the old
  inbox to clear it (the consumer was already dead and the recreate deleted it) - so every
  post-reconnect watchdog tick early-returned and the watch stalled permanently with zero signal.
  The watchdog now genuinely re-fires two idle intervals after the connection is Open again, as
  the deferral always promised. The deferral additionally rewinds the adopt-before-await dispatch
  state (consumer name, deliver inbox, expected sequence) to the pre-episode instance - when the
  episode's initial delete never took effect server-side, the surviving old consumer's
  post-reconnect frames pass the name filter and resume in-order delivery immediately instead of
  silently feeding the watchdog until the next idle heartbeat. The rewind runs ONLY when the
  episode delivered nothing: a candidate whose create succeeded with a lost reply may already
  have replayed frames to the handler, and rewinding then would re-admit the survivor's copies of
  stream sequences the handler already saw (duplicate ordered deliveries) - such an episode keeps
  the adopted state and falls back to the exactly-once filtered-until-heartbeat recovery. And the
  deferral decision is
  LATCHED, not sampled: any attempt observing the connection away from Open marks the episode as a
  disconnect collision, so a reconnect completing during the orphan-reap awaits can no longer flip
  it into a spurious terminal "recreate failed" teardown.

- `[bugfix]` WebSocket transport hardening to RFC 6455/7692 strictness: the handshake now requires
  `Upgrade: websocket` / a `Connection` token list containing `Upgrade`, rejects extension
  responses that were never offered (an unsolicited `permessage-deflate` used to silently flip
  compression ON, deflating the CONNECT into a server that never negotiated it), and validates
  permessage-deflate parameters against the offered no-context-takeover pair - accepting a
  server-volunteered `server_max_window_bits` of 8..15 per RFC 7692 7.1.2.1 (in the token or
  quoted-string spelling, RFC 6455 9.1), since the 15-bit raw inflater decodes any smaller-window
  stream; the value-less spelling, out-of-range values, and leading zeroes are rejected per the
  section 7 grammar. Frame-level: masked
  server-to-client frames, fragmented/oversized control frames (a fragmented PING used to splice
  its continuation into an in-progress data message - silent payload corruption), and RSV1 without
  negotiated compression are now terminal protocol violations - all deferred via the #115 pattern,
  so data frames decoded from the same read are delivered BEFORE the violation surfaces (an
  oversized declared length, corrupt deflate payload, or fragment-bound overflow previously threw
  mid-batch and discarded them). The server must also echo `server_no_context_takeover` when
  accepting compression (RFC 7692 7.1.1.1) - this per-message-inflate codec cannot decode context
  takeover - and a one-shot deferred violation surfacing on the heartbeat timer's read now
  recovers the connection instead of being silently swallowed, reported through the guarded #150
  emit path so a throwing user-supplied PSR-3 logger can neither skip the recovery nor escape into
  the event-loop timer.
  Note the contract change on the public `WebSocketFrameCodec::decode()`: it no longer THROWS on a
  strictness violation - it reports it via a new by-ref `$terminal` out-param and returns the valid
  frames parsed before it - and MASKED frames are rejected by default (RFC 6455 5.1 covers
  server-to-client frames); pass `allowMasked: true` to decode client-written frames (test
  harnesses, server-side use). `WebSocketFrameCodec::unmask()` is now `@deprecated` (production-dead
  under the masked-frame rejection; `decode(..., allowMasked: true)` serves the same audience) but
  retained - removing a public helper would be a bc-break.

- `[bugfix]` A permission-rejected pull reply inbox (`_INBOX.JS.PULL.<nuid>.*`) now fails
  `handle()` fast with a clear error naming the wildcard to grant, instead of polling forever with
  zero signal (every retire was a silent client-side deadline) - #167's fail-fast generalized via a
  per-sid subscription-rejection callback (`NatsClient::onSubscriptionRejected()`).

- `[bugfix]` Caller-owned push consumers now perform the ADR-9 heartbeat gap check: each idle
  heartbeat's `Nats-Last-Consumer` is compared against the locally delivered consumer sequence and
  a mismatch is surfaced once per gap episode via the error listener AND logger (nats.go
  ErrConsumerSequenceMismatch parity). Previously heartbeats kept the silence watchdog quiet while
  being withheld from the handler, so an ack-none / max_deliver=1 gap was permanent, invisible loss.
  The check also detects a server-side consumer REPLACEMENT (nats.go any-inequality parity): a
  heartbeat reporting `Nats-Last-Consumer` BELOW the session's tracked max surfaces one "consumer
  appears to have been replaced (sequence regressed)" error and rebases the tracker to the reported
  value, and a delivered consumer sequence below the tracked max rebases it silently - so gap
  detection follows the replacement instance instead of being masked by the stale high-water mark
  until it passed the old maximum.

- `[bugfix]` JetStream read resilience: `directGetLastForSubjects()` treats an all-miss `multi_last`
  chunk's lone 404 as "no matches" (ADR-31) instead of discarding every other chunk's results (the
  KV/OS batched enumerations could throw spuriously when keys were purged mid-enumeration), and the
  KV `getAll()` / ObjectStore `list()` per-subject lookups fall back to the leader STREAM.MSG.GET
  path on a Direct Get 503 (allow_direct-disabled interop buckets) exactly like `get()`/`info()`.
  The `list()` fallback queries the leader by the enumerated meta subject VERBATIM, so records
  stored under non-canonical (unpadded base64url) name tokens by other clients are not silently
  dropped from the fallback listing.

- `[bugfix]` Object Store links and watch patterns: `addLink()`/`addBucketLink()` refuse any name
  already held by a NON-LINK record - live or deleted tombstone alike (the exact nats.go
  `ErrObjectAlreadyExists` guard shape; overwriting a live object silently stranded its chunks
  forever, and allowing the tombstone diverged cross-client on shared buckets) - and `addLink()`
  rejects deleted and link-to-link targets (nats.go parity); `watch()` base64url-encodes an
  exact-name pattern into the meta-subject filter and rejects wildcard patterns loudly (they can
  never match encoded name tokens - previously a wildcard watch subscribed successfully and
  observed nothing), with a new `exactName: true` parameter to watch an object whose name itself
  contains `*` or `>` (the pattern is then always encoded).

- `[bugfix]` Headers interop: `NatsHeaders::toWireBlock()` emits values VERBATIM (the silent trim
  mutated signature/checksum-carrying values; nats.go writes caller bytes untouched - the decoder
  keeps its trim as an inbound tolerance), and the new case-insensitive `NatsHeaders::get()`
  accessor bridges lookups against non-canonicalizing publishers.

- `[bugfix]` Services/observability polish: endpoint names are validated against the ADR-32 token
  rules at registration (previously advertised verbatim to conformant tooling);
  `BasicJsonSchemaValidator` rejects non-empty JSON lists for `"type":"object"`; and JetStream
  client-level errors (`emitClientError()` - e.g. a terminally dead ordered consumer) now reach the
  PSR-3 logger as well as the error listener, so a logger-only configuration is no longer blind.

- `[bugfix]` KV and Object Store watches are now LOSSLESS: both are rebuilt on the ordered-consumer
  machinery (nats.go watcher parity), gaining consumer-sequence gap detection with automatic
  recreate-from-last-revision+1 (a slow-consumer drop or reconnect window is REPLAYED instead of
  becoming a silent permanent gap - ack-none watch deliveries are never redelivered on their own),
  flow control, and watchdog-driven recreation of a silent/reaped consumer (which previously
  surfaced an error at best - or, for the Object Store watch, hung forever with no signal: it never
  requested an idle heartbeat at all; it now defaults one like KV, tunable via
  `ObjectStoreWatchOptions::$idleHeartbeat`). A recreate before the first delivery re-applies the
  watch's initial deliver policy, so a `new`/`last_per_subject` watch never replays from sequence 1.
  `subscribeOrderedConsumer()` gained `consumerOverrides` and `onConsumerCreated` parameters, and
  the new `JetStreamContext::stopOrderedConsumer(int $sid)` stops an ordered consumer / watch even
  after recreates rotated its internal sid (a plain `unsubscribe()` only ever worked until the
  first rotation). A watch stopped via the legacy plain `unsubscribe($sid)` no longer strands its
  internal stop-registry entry forever: the watchdog's self-cancel tick releases the entry and
  best-effort deletes the server-side ephemeral (only the CURRENT timer runs this cleanup - a
  rotated-out old timer cannot release a consumer that lives on under a new sid). The cleanup
  latches the stop FIRST, exactly like `stopOrderedConsumer()` - a recreate parked in its awaits
  when the tick fires tears its fresh instance down instead of installing a consumer whose stop
  handle is already gone (which would have been permanently unstoppable). And a
  `stopOrderedConsumer()` racing an in-flight recreate whose remaining create attempts then all
  fail no longer emits a spurious terminal "recreate failed" error for the deliberately stopped
  consumer - the exhausted episode releases the never-adopted fresh inbox and returns silently.

- `[bugfix]` KV buckets created with `sources` now attach the mandatory ADR-57 subject transforms
  (`{src: "$KV.<src>.>", dest: "$KV.<bucket>.>"}`), so sourced entries are re-subjected into the
  new bucket's prefix and visible to get/getAll/keys/watch - previously they were copied under the
  origin's subjects where every read path was blind to them (invisible data). Caller-supplied
  transforms pass through verbatim (full-control sources, e.g. non-KV streams; the name is then not
  `KV_`-prefixed). Mirror buckets now set `mirror_direct: true` and write THROUGH to the origin's
  prefix (nats.go `putPre` parity) instead of publishing to their own subject that no stream
  ingests (503); cross-domain mirrors (`domain` shorthand → `external: {api: "$JS.<domain>.API"}`)
  route writes via the external API prefix and reads via the origin prefix. The new
  `KeyValueBucket::bind()` resolves the same prefixes from STREAM.INFO for handles attached to
  mirror buckets created elsewhere - note this includes a FRESH `keyValue()` handle in the same
  process (each handle is independent; only the instance that ran `create()` is auto-resolved).
  Mirror read/write prefixes are applied only AFTER the stream create is confirmed server-side -
  and, symmetrically, the stale-prefix reset in `create()`/`bind()` also happens only after the
  server confirmed the new configuration, atomically with the re-apply. So a failed mirror create
  can neither leave a fresh handle misdirecting writes at the origin's subjects NOR blind a
  handle whose mirror the server confirmed earlier (a failed re-create leaves the last confirmed
  routing intact), and no suspension window exists in which concurrent readers see half-reset
  prefixes.
  Also note the name-mapping rules: the `bucket` alias is `KV_`-prefixed UNCONDITIONALLY (it
  explicitly declares a KV bucket, so a bucket legitimately named `KV_x` maps to its own backing
  stream `KV_KV_x`), while a transform-less explicit source `name`, bare-string entries, and
  mirror `name`s are `KV_`-prefixed only when not already (nats.go stream-name idempotence) - the
  previous used-as-is behavior produced invisible data; supply `subject_transforms` to source a
  non-KV stream by its verbatim name.

- `[bugfix]` Pipelined Object Store uploads can no longer store a silently corrupted object: the
  ADR-21 503 retry inside `publish()` could re-order a retried chunk BEHIND later accepted chunks,
  and `put()`/`putStream()` then published the meta record and reported success for an object whose
  stream-order reassembly no longer matches its digest (every later read failed with a digest
  mismatch). The acked stream sequences are now verified strictly increasing in chunk order; a
  permuted upload aborts before the meta publish with a clear retryable error, and one seq-less
  ack (a defensive case no real server produces) skips only its own neighbor pairs instead of
  disabling the check for all remaining chunks. Any failed/aborted
  upload additionally purges the partial NUID's chunks (nats.go `purgePartial` parity) - previously
  they were orphaned in the stream forever, since no meta record ever referenced them.

- `[bugfix]` The infinite pipelined pull engine no longer treats a transient 503 (no JetStream API
  responder - server restarting, JS still wiring up after a reconnect, a leader election window) as
  terminal. Previously the worker stopped PERMANENTLY, and with no `onError` configured `handle()`
  resolved normally with the processed count - indistinguishable from a clean drain while messages
  piled up in the stream. 503 is now routine-with-backoff (nats.go `Consume()` parity; finite/fetch
  semantics unchanged); the first 503 of a streak fires `onError` once as an operator signal,
  re-armed by the next delivery OR by any routine non-503 retire (a 404/408/non-terminal 409 or a
  client-side deadline proves the JS API answers again) - i.e. one `onError` per no-responders
  episode, so a later outage on an idle, never-delivering stream is still reported.

- `[bugfix]` The `fetchBatch()` and `directGetBatch()` reply inboxes are now slow-consumer-exempt
  like the mux (#118) and pull-pipeline (#120) inboxes. A burst of small replies above the
  per-subscription pending cap (default 1024) arriving within one read chunk was silently
  DropOldest-discarded: a fetch returned with its head missing (permanently lost on a
  `max_deliver: 1` consumer - the server counted every message as delivered), and a Direct Get
  batch returned a truncated result presented as complete (its replies are never redelivered and
  the 204 end-of-batch marker still arrived). Memory stays bounded by the requested batch size.

- `[bugfix]` `drain()` and `flush()` can no longer hang forever on a backpressure-stalled peer:
  transport writes suspend indefinitely when the send buffer is full (they cannot be cancelled),
  and `drain()` cancels the heartbeat FIRST - removing the only escalation that could break such a
  wedge - so its documented ~`requestTimeoutMs` bound was unenforceable. Drain writes are now
  bounded by the drain budget (a wedged write is abandoned; the teardown's socket close fails it
  out) and any drain write failure falls through to teardown, so `drain()` always reaches Closed.
  Note the contract change: `drain()` no longer THROWS on a dead-socket write failure - it reports
  it via the error listener and still closes cleanly (previously it threw and left the connection
  stranded in Draining). The teardown closes the transport BEST-EFFORT like every other terminal
  path, so a custom transport whose `close()` throws on an already-broken socket cannot re-strand
  Draining either. Handler publishes issued while `drain()` delivers backlog are bounded by the
  drain's REMAINING budget (not a fresh full `requestTimeoutMs` each), and a delivery pass stops
  delivering past its head message once the budget is exhausted, reporting the dropped remainder
  via the loud "drain deadline exceeded" error - previously K backlog messages whose handlers each
  published against a wedged transport could extend `drain()` to ~K x `requestTimeoutMs`.
  `flush()`'s PING write is bounded by the request timeout and surfaces a `TimeoutException` on a
  write-side wedge. Implemented at the connection layer - `TransportInterface` is unchanged, so
  custom transports are unaffected.

- `[bugfix]` The WebSocket transport's ping-answer (pong) and RFC 6455 Close-echo writes are no
  longer inline in the read fiber: control answers are held as data SLOTS drained by a single
  writer fiber - a latest-pong slot where a newer ping's payload REPLACES a queued-but-unsent pong
  (RFC 6455 5.5.3: only the most recent ping needs answering) and a dedicated OP_CLOSE echo slot
  that is always flushed (RFC 6455 5.5.1 makes the echo mandatory; first Close wins), giving
  constant memory with no cap that could drop answers. Inline in the read fiber, a pong write that
  THREW (peer died right after coalescing `[MSG][PING]` into one read) discarded the
  already-decoded MSG bytes from the same read - consumed from the buffer, never delivered, never
  resent - and a pong write that SUSPENDED on a backpressure-stalled peer parked the entire read
  path behind an outbound control frame (the same suspension class as the
  `WebSocketTransport::close()` wedge fixed below). A coalesced ping flood now collapses to one
  pong answering the NEWEST ping, and the Close echo goes out even behind 16+ coalesced pings.

- `[bugfix]` Every `$SRV` discovery response (`PING`/`INFO`/`STATS`/`SCHEMA`) now serializes empty
  `metadata` maps as JSON objects (`{}`) instead of arrays (`[]`), service-level and per-endpoint.
  ADR-32 types metadata as `map[string]string`, and Go-based consumers (`nats micro ls`, nats.go
  micro) hard-fail unmarshalling `[]` into a map - rejecting the whole discovery response, so a
  metadata-less service (the default) was invisible to standard tooling. `statsSnapshot()` still
  returns plain PHP arrays; the conversion happens only at the wire boundary.

- `[bugfix]` Service reply-publish failures can no longer escape the endpoint callback into the
  shared dispatch loop (which aborted delivery for every subscription on the connection): the
  schema-validation error reply is guarded; a requester-controlled non-UTF-8 correlation header no
  longer makes the JSON error reply throw at encode time (the correlation id is omitted instead -
  this was remotely triggerable); connection-level reply failures are recorded on the endpoint and
  swallowed; and a `ServiceError` code containing CR/LF is collapsed to one line like the
  description instead of blowing up the header build. A request whose handler errored and whose
  error-reply publish then ALSO failed counts ONE error (previously two, letting `$SRV.STATS`
  report `num_errors > num_requests`) and no longer emits a late duplicate `request_error`
  observer event with a hardcoded code contradicting the handler's own; the reply-publish failure
  is counted as the request's error only when the handler itself succeeded, and the endpoint's
  `last_error` records it in both cases.

- `[bugfix]` `WebSocketTransport::close()` can no longer deadlock the client on a backpressure-stalled
  peer. The best-effort RFC 6455 Close frame was written inline before the socket close; Amp's socket
  `write()` SUSPENDS the calling fiber (it does not throw) while the write buffer is full - e.g. a peer
  holding the TCP window at zero - so the `try/catch` never engaged, `close()` parked forever before
  reaching the socket close, and since that close is the only thing that errors pending writes out,
  every recovery/disconnect/drain path awaiting `transport->close()` wedged permanently (the heartbeat
  had already self-cancelled once state left Open, so nothing remained to break the cycle). The Close
  frame now goes out on its own fiber awaited with a 0.25 s bound: a responsive socket still sends it
  before closing, and a wedged write is abandoned - the socket close then fails it out, waking its
  fiber. Any other writes still queued behind a stalled buffer at that point are failed out the same
  way (loudly, via their write futures) instead of being waited on - `disconnect()` is the documented
  lossy path and `drain()` has already flushed and PONG-confirmed before it closes the transport.
  `readLine()` now also pins its socket in a local for the whole read loop, so a reader resuming
  inside the bounded close window cannot deref the already-nulled socket property. Plain-TCP
  `AmpSocketTransport` was never affected (its `close()` does not write).

- `[bugfix]` The pipelined pull engine no longer treats a single immediately-answered empty pull as proof
  of idleness when `setDepth()` > 1 (#169). Retires run in issue order, so under `no_wait` with steady
  traffic below `depth*batch` a tail pull that raced an already-drained stream would 404 right after a
  delivering head pull - and that lone empty latched the idle drain, injecting a periodic backoff pause
  and clamping the next generation to depth 1 (the effective pipeline oscillated depth->1->depth with
  ~10 ms stalls despite continuously delivering). The engine now counts a ROLLING streak of consecutive
  empty retires across pulls (reset by any delivery, surviving the engine's continuous refill) and only
  latches the idle drain once the streak spans one full pipeline width (>= `setDepth()`), so a
  delivering pipeline keeps its full depth while a genuinely idle stream still accumulates to the latch
  and backs off exactly as before. `setDepth(1)` (and finite `setIterations()` mode) keep the original
  latch-on-first-empty behavior unchanged.

## [2.7.1] - 2026-07-16

### Fixed

- `[bugfix]` `request()`/`requestMany()` now surface a clear, catchable `ConnectionException` when the
  shared mux reply-inbox subscription `_INBOX.<inbox>.*` is rejected by server permissions, instead of
  hanging every request to a silent timeout (#167, a follow-up to #118's muxed request inbox). An account
  without subscribe permission for the reply-inbox wildcard (e.g. `_INBOX.>`) previously saw all
  request/reply calls time out with no explanation; the connection now detects the async permission
  `-ERR`, drops the dead mux state (so a reconnect does not replay the rejected wildcard SUB), and fails
  requests fast with a message naming the wildcard permission required. The in-flight request that
  triggers the rejection also fails fast rather than waiting out its full timeout.
- `[bugfix]` Pull consumers with a priority group under the `overflow` or `prioritized` policy now honor
  `setDepth()` instead of pulling strictly serially. Those policies never emit a `Nats-Pin-Id`, so the
  "grouped-and-unpinned" serialization guard (meant to let a `pinned_client` group capture its pin before
  fanning out) previously held for the whole run and silently disabled pipelining. A grouped run now pulls
  serially only until its first delivery, then fans out to the configured depth if no pin was captured.
  Conversely, a `pinned_client` group that captured a pin and then LOST it (a `423` stale-pin cleared the
  pin mid-run) now RE-SERIALIZES its pin re-capture - pulling one at a time until it re-pins - instead of
  racing pin-less pulls at full depth, matching the bootstrap behavior (#170).
- `[bugfix]` `requestMany()` no longer discards already-collected replies if the mux reply inbox is
  permission-rejected mid-collection (e.g. a reconnect re-SUB is rejected after some replies arrived): it
  returns the partial batch it has, and surfaces the clear permission error only when nothing was collected.

## [2.7.0] - 2026-07-15

### Changed

- `[feature]` Pull consumers now PIPELINE their pull requests (#120). `PullConsumerIterator::handle()` no
  longer creates a fresh inbox + SUB, publishes one pull, waits, and UNSUBs per pull. It opens ONE
  long-lived pull inbox subscription `_INBOX.JS.PULL.<base>.*` for the whole run and keeps several pulls
  in flight at once (see `setDepth()`, default 2), issuing the next pull as soon as one retires - so there
  is no inter-batch round-trip stall and no SUB/UNSUB churn per pull. The consumer's throughput ceiling
  rises from ~1 batch per RTT to overlapping pulls (a large gain on higher-latency links). Status replies
  route by a per-pull token, while delivered messages (which the server sends on their original subject)
  are matched to the oldest in-flight pull in order; the shared pull inbox is exempt from the slow-consumer
  drop so a slow handler never loses a buffered message. All existing semantics are preserved:
  `stop()`/`drain()`, the escalating
  idle backoff, finite `setIterations()` (still serial and stop-on-any-error), pinned priority groups
  (`setGroup()`), 423 stale-pin re-pull, terminal-status `onError`, and reconnect survival. The
  single-shot `fetchBatch()`/`fetchNext()` primitives are unchanged.
- `[feature]` The default pull batch size is now **100** (was 1) and a new `setDepth()` controls pull
  overlap (default 2). `setBatching(1)` still works and still pipelines. A consumer that relied on the
  old batch=1 default now fetches up to 100 messages per pull - size it against your `MaxAckPending` and
  `ack_wait`; call `setBatching(1)` to restore one-message pulls.
- Internal: consolidated duplicated boilerplate across the connection, JetStream, and transport layers
  into shared helpers/traits (#111) - the ObjectStore digest and meta-record builders, the JetStream
  offset-pagination loop, the connect-handshake poll loop, the API-error decode, the Direct Get meta
  decode (unifying guards that had drifted between `info()`/`list()`), and the client TLS-context
  assembly. No public API or wire-format change; behavior is unchanged.

## [2.6.0] - 2026-07-15

### Added

- `[feature]` `NatsOptions::$readChunkSizeBytes` (default 128 KiB, up from Amp's 8 KiB) caps the bytes a
  single transport socket read may return; both the TCP and WebSocket transports apply it via the Amp
  socket's chunk size after connecting. Large inbound payloads (e.g. an ObjectStore download) now arrive
  in far fewer chunks, dividing the per-chunk syscall + fiber-spawn + parser-push overhead ~8-32x. It
  raises only the MAXIMUM a read may return - the socket still returns just what is available, so
  small-message behavior is unchanged (#119).
- `[feature]` `NatsClient::readIncoming()` / `NatsConnection::readIncoming()` expose one read-and-dispatch
  cycle as an `IncomingChunkResult` (the frame count PLUS whether the read consumed bytes off the wire),
  the progress signal the wait loops use to decide whether to yield. `processIncoming()` is unchanged - it
  remains the frame-count-only view of the same cycle (#119).

### Changed

- `[feature]` KV `keys()`/`listKeys()` no longer download every value just to list names (#110). They now
  enumerate via a `last_per_subject` + `headers_only` ephemeral consumer (the metaOnly watch path nats.go's
  `Keys()` uses), so only the `KV-Operation`/`Nats-Sequence` headers return and DEL/PURGE tombstones are
  filtered by header alone - no value body crosses the wire. Previously `keys()` was `array_keys(getAll())`,
  which issued one full-value Direct Get per key. The returned set of names is unchanged (deleted keys
  excluded); the order (stream-sequence order of each key's latest record) remains unspecified, as before.
  Measured against a 100-key bucket with 4 KiB values: value bytes read dropped from ~423 KiB to ~13 KiB
  (headers only) and the 100 per-key Direct Get requests became a single consumer.
- `[feature]` KV `getAll()` and Object Store `list()` fetch every key/object with ONE batched multi_last
  Direct Get (ADR-31) instead of one Direct Get request per subject, on servers that support it (#110).
  The batched path is version-gated via the new `JetStreamContext::supportsBatchedDirectGet()` (NATS 2.11+);
  older or unparseable-version servers fall back to the unchanged per-subject Direct Get fan-out. The
  subject list is split into chunks bounded by the server's 1024-result cap and by the negotiated
  `max_payload`, so buckets with more than ~1024 keys are enumerated across several batched requests
  instead of a single oversized one the server would reject. Returned data, tombstone/deleted filtering,
  and 404/missing handling are identical on both paths. Measured against a 100-key bucket, `getAll()`
  issued 1 Direct Get request instead of 100 (the value bytes it must transfer are unchanged, since it
  returns the values).
- `[feature]` The read-path wait loops (`flush()`, `drain()`, `request()`, `requestMany()`,
  `JetStreamContext` pull-fetch and direct-get-batch, `KeyValueBucket::history()` and `keys()`,
  `SubscriptionQueue`, `Service::run()`) no longer pay a 1 ms idle sleep on partial-frame progress. A frame spanning N socket
  chunks previously cost ~N ms (~125 ms/MB at the 8 KiB default; ObjectStore downloads were capped near
  8 MB/s) because each partial read reported 0 frames and every loop treated 0 frames as "idle" and slept
  1 ms - even when the rest of the payload was already in the kernel buffer. The loops now sleep 1 ms ONLY
  on a genuinely idle read (an empty read, or another fiber owning the socket) and loop immediately when
  bytes were consumed but no full frame completed yet. Delivery/enumeration is byte-for-byte identical;
  each loop's deadline/cancellation bound, the #117 pong-slot flush semantics, #147 frame retention, #148
  Connecting-window reads, and #135 parking are preserved, and a truly empty socket still yields the 1 ms
  so the event loop advances and deadlines fire (#119).
- `[feature]` `request()`/`requestMany()` now share ONE long-lived muxed reply inbox per connection
  instead of creating a fresh inbox subscription (SUB + UNSUB) for every call (#118). A single wildcard
  subscription `_INBOX.<base>.*` is established lazily on the first request; each request publishes its
  reply-to as `_INBOX.<base>.<token>` and the reply is routed back by that per-request token. This
  removes two control-plane frames and a server-side interest change per request - a large throughput win
  for JetStream, which funnels every API call, KV, and Object Store operation through `request()`. Reply
  delivery, timeouts, no-responders (503) handling, cancellation, and `requestMany` semantics are
  unchanged. A delayed or duplicate reply for a completed/timed-out request is discarded by token (it can
  never reach a later request), and the shared mux queue is exempt from the slow-consumer drop so a reply
  is never dropped. NOTE (permission requirement): the mux inbox subscribes to a wildcard under the inbox
  prefix, so an account permissioned to *subscribe* only to exact `_INBOX.<...>` subjects (not the
  `_INBOX.>`/`_INBOX.*` wildcard) will have the mux SUB rejected where per-request exact-subject inboxes
  previously succeeded. Because the client does not block on the SUB's server acknowledgement, that
  rejection arrives as an asynchronous `-ERR` (delivered to the error listener), after which every
  `request()`/`requestMany()` on the connection times out (the server has no interest on the wildcard) -
  a silent regression relative to the pre-mux exact-inbox path for such accounts. Grant `_INBOX.>`
  subscribe permission (the same requirement as nats.go's muxed responder) to use this client's
  request/reply on a restricted account.

## [2.5.4] - 2026-07-13

### Fixed

- `[bugfix]` Ordered-consumer recreate no longer loses the replay under load (a regression in the
  #122 deliver-inbox rotation, shipped in 2.5.3). The rotation adopted the new instance (its
  client-chosen name and the reset expected-sequence) only AFTER the CONSUMER.CREATE reply, but the
  server can begin delivering the replay on the rotated inbox the instant the consumer exists - and
  those frames are dispatched during the create request's own read-pump, before that reply is
  processed. The early replay frames were then filtered out by the not-yet-adopted consumer name and
  a later one tripped a spurious gap, cascading into a recreate storm in which only the pre-gap
  message was ever delivered (observed as an intermittent, load-dependent failure of the
  ordered-consumer dropped-delivery recovery). The name is chosen client-side, so the instance is now
  adopted BEFORE the create await; a new deterministic test pins a replay frame arriving ahead of the
  create reply, and the recovery now passes reliably under sustained CPU load (#122).

## [2.5.3] - 2026-07-12

### Fixed

- `[bugfix]` The reconnect-buffer flush no longer defers the `Open` flip indefinitely under sustained
  publish pressure (#165, a #148 follow-up). Since #148 recovery stays `Connecting` until
  `flushReconnectBuffer()` fully drains, and the flush loops so publishes buffered mid-flush still go
  out in order before `Open`. A fiber publishing continuously re-filled the buffer during each flush
  write's suspension, so the loop kept iterating and the connection could stay `Connecting` for the
  whole outage window - `subscribe()`/`request()`/`flush()`/`rtt()`/`processIncoming()` all threw
  "Connection is not open" and `Reconnected` never fired (nats.go converges here by holding the
  connection mutex during the pending flush; PHP fibers have no equivalent implicit exclusion). The
  flush is now bounded: after `RECONNECT_FLUSH_MAX_PASSES` drain passes it SEALS the buffer, so late
  publishers park on a flush-done gate (then write directly once `Open`, or fail loudly once `Closed`)
  instead of appending, the remaining bytes drain in one final pass, and `Open` flips within a bounded
  number of passes. Wire ordering is unchanged: the already-buffered frames are written before the
  flip, so per-publisher order and buffered-before-direct (#148) still hold, and #123 retain-on-flush-
  failure / loud-exhaustion semantics are untouched.
- `[bugfix]` A WebSocket server that delivered final data frames and then gracefully closed in the
  same read no longer loses those messages (#115). `WebSocketTransport::processFrames()` threw
  `TransportClosedException` the instant it hit the `OP_CLOSE` frame, discarding the payload of every
  data frame earlier in the same batch - already consumed out of the read buffer by the by-reference
  `WebSocketFrameCodec::decode()`, so those NATS messages were gone (silently lost on core NATS;
  recovered only via redelivery on JetStream). The transport now returns that accumulated data from
  `readLine()` first and defers the close to the next `readLine()` via a `pendingClose` flag,
  including on the large-frame spill path (#164) so a spilled frame's bytes are returned too. The RFC
  6455 Close echo (#161) is still written when the close is first seen. Relatedly, two RFC 6455 5.4
  protocol violations in the same handler now fail loudly with a `ProtocolException` instead of
  silently degrading: a new data frame arriving mid-fragmentation (previously overwrote the partial
  message) and an orphan continuation frame with no fragmented message in progress (previously
  dropped). Both violations DEFER the same way as the close: any valid data decoded earlier in the
  same batch is returned from `readLine()` first, and the `ProtocolException` is surfaced on the next
  `readLine()` call - the connection still fails loudly, just after the already-decoded messages are
  delivered, with no silent drop.
- `[bugfix]` The WebSocket permessage-deflate inflate path now caps the decompressed size, closing a
  decompression-bomb OOM vector (#121). `WebSocketFrameCodec::inflate()` fed the whole compressed
  payload to a single `inflate_add()` with no output bound, so a tiny hostile frame could inflate to
  gigabytes and OOM-spike the client - inconsistent with the file's existing max-frame-size / #89
  threat model. It now inflates the input in bounded slices (DEFLATE's ~1032:1 maximum ratio caps
  each call's output) and throws a `ProtocolException` the moment the accumulated output exceeds the
  cap, keeping peak allocation bounded. Legitimate payloads within the cap inflate byte-identically.
- `[bugfix]` Ordered consumers no longer orphan a live server-side ephemeral on a recreate, and a
  non-current heartbeat can no longer drive a recreate storm (#122). Each recreate now ROTATES the
  deliver inbox: it generates a fresh deliver subject, subscribes it (a new sid), points the new
  `CONSUMER.CREATE` at that subject, and unsubscribes the old inbox. An orphan left by a lost
  `CONSUMER.CREATE` reply (a timeout / connection loss where the create may still have SUCCEEDED
  server-side) therefore delivers to the OLD inbox that the client no longer subscribes to, so neither
  its data frames NOR its plain idle heartbeats reach the tail-gap check - the recreate storm #122
  targets cannot happen - and dropping the client's interest lets the orphan's server-side
  `inactive_threshold` reap it, so the leak self-heals. Because only the current consumer's frames
  arrive on the current inbox, the tail-gap check is inherently scoped without parsing control-frame
  subjects. Each recreate still chooses the consumer name client-side and best-effort-deletes any
  orphaned prior attempt as a faster-cleanup nice-to-have (mirroring the #151 tolerate-any-failure
  delete), and on a TERMINAL recreate failure the deliver subscription is torn down so "dead" is
  actually dead. The #113 watchdog (re-armed on the rotated sid) / `recreateInFlight` guard,
  #114/#116 recreate retry, and #155 ack-metadata tolerance are all preserved.
- `[bugfix]` A non-100 status control frame (e.g. `409 Consumer Deleted`, `404`, `408`, `503`) on a
  push deliver subject is no longer forwarded to the user handler as if it were a message (#121).
  `handlePushControlMessage()` only intercepted status 100 (idle heartbeat / flow control); other
  status frames fell through and were delivered as empty "data". They are now intercepted for every
  push subscription: an ordered consumer treats such a terminal status as a gone consumer and
  recreates from the last in-order point, while a caller-owned push consumer surfaces a terminal
  (4xx/5xx) status through the error listener as a descriptive `JetStreamException` instead of
  silently dropping it. Status-0 data messages (including those carrying user headers) are unaffected.
- `[bugfix]` A JetStream publish ack that carries neither an `error` nor a `stream` is now rejected
  with a `JetStreamException` instead of being accepted as a bogus `PubAck('', 0)` success (#121),
  matching nats.go, which rejects an empty-stream ack as invalid.
- `[bugfix]` `directGetBatch()` and `KeyValueBucket::history()` no longer silently return a truncated
  prefix when their bounded wait elapses before completion (#121). A Direct Get batch that never
  receives its end-of-batch marker (204 / `Nats-Num-Pending: 0`), or a history replay that never
  catches up (`num_pending` never reaches 0), now throws a `JetStreamException` reporting the
  incomplete result rather than returning whatever partial data was collected as if it were complete.
  Both bounds are PROGRESS-BASED (reset on each inbound frame, mirroring #153's missed-heartbeat
  approach), so a healthy-but-slow large replay that keeps making progress no longer throws - only a
  genuinely stalled server (no progress for the interval) does. `history()` gained an optional
  per-call progress-timeout argument (defaulting to the previous bound).

### Documentation

- `[docs]` `NatsConnection::publish()` now documents its at-least-once, nats.go-parity semantics while
  reconnecting (#121): a publish issued during a reconnect is buffered and reports success immediately
  - before the frame reaches any server - and if the reconnect ultimately exhausts every attempt the
  buffered frames are discarded, with the loss signalled only out-of-band via the connection-level
  `Closed` event and the "Reconnect exhausted: N bytes ... discarded" async error (#123), never
  through the returned `Future`. The related write-order note - a publish whose direct write fails is
  re-sent AFTER the frames concurrent publishers buffered during the same outage - is confirmed as the
  intended buffered-before-direct ordering (#148/#165), not a defect: the re-send is deliberately not
  seeded into the flush so recovery success stays independent of the failing frame (#145) and the
  post-recovery delivery drain runs before the retry (#144); per-publisher order is preserved. No
  behavior change.

## [2.5.2] - 2026-07-12

### Fixed

- `[bugfix]` KV, Object Store, and atomic-batch header requests now share the same no-responders
  exception taxonomy as every other JetStream path (#161). `KeyValueBucket::publishWithHeadersAck`
  (every KV put/update/delete with headers), `ObjectStoreBucket::publishMeta` (the meta-record
  rollup publish), and `BatchPublisher`'s start and commit requests called `requestWithHeaders()`
  directly, so on a JetStream-disabled server or an unbound subject they surfaced a bare
  `NatsException('No responders...')` instead of the `JetStreamException(503)` that
  `JetStreamContext::jsRequest()`/`publish()` produce - a caller catching `JetStreamException`
  missed it. The normalization is extracted into a shared `JetStreamRequest` helper that all four
  sites (including `jsRequest()`) now funnel through. Only the no-responders case is normalized; the
  batch start/commit reply-shape detection and version pre-flight (#130/#138/#152) are unchanged.
- `[bugfix]` A FAILED initial `connect()` that recovers via `recoverConnection()` (reconnect enabled)
  now emits `Connected` for the first-ever successful handshake instead of `Disconnected` then
  `Reconnected`, and no longer bumps the reconnect count for what is really an initial connect (#161).
  A process whose very first dial needed one retry previously observed `Disconnected -> Reconnected`
  for a connection that was never up and never saw `Connected`, so listener state machines keyed on
  `Connected` (metrics, readiness gates) never fired. The connection state machine (#144/#145/#148)
  is untouched: only which lifecycle event fires on the initial-connect recovery path changed,
  gated on a new "has ever been open" flag set by `markConnectionOpen()`.
- `[bugfix]` On a server-initiated WebSocket Close frame the transport now writes an echo Close frame
  (mirroring the received status code) before surfacing `TransportClosedException`, per RFC 6455
  section 5.5.1 (#161). Previously the client threw without echoing, which strict intermediaries and
  servers treat as an abnormal closure (1006). The echo is best-effort (write failures are ignored -
  the socket may already be gone) and the `TransportClosedException` the connection layer relies on
  to reconnect is unchanged.
- `[bugfix]` The per-inbound-chunk pending-message drain no longer scans every live subscription
  (#162), a performance regression introduced by #139. To avoid a per-message `SplQueue` alloc/free,
  #139 began keeping each subscription's queue allocated but EMPTY for the subscription's lifetime;
  `drainAllPending()` then iterated `array_keys($this->pendingMessages)` after every inbound chunk, so
  the drain scan became O(all live subscriptions) plus a fresh `array_keys()` copy of every sid - paid
  on every chunk INCLUDING each message-free heartbeat self-read (measured ~213 us/chunk at 10,000
  idle subscriptions, ~0 in v2.4.0). The drain now iterates a dirty set of only the sids whose queue
  actually holds a message: a sid is recorded when a message is enqueued to it and removed once its
  queue drains empty, so the per-chunk cost is O(sids-with-backlog) and a message-free chunk returns
  in O(1) with no allocation. #139's no-per-message-realloc win is preserved (the empty queue objects
  are still retained; only the scan set changed), and delivery is byte-for-byte unchanged: per-sid
  FIFO holds, and cross-sid delivery keeps the ascending-sid (registration) order of the old full-map
  scan. The `dispatchingSids` re-entrancy guard (#112/#156), auto-unsubscribe completion (#112), and
  `drain()`'s bounded backlog round-up (#149/#150) are unaffected - `hasUndeliveredDrainBacklog()` now
  keys on the same dirty set, staying consistent with what the drain iterates.
- `[bugfix]` Restore inbound hot-path throughput lost in #140 and drop the extra per-chunk read
  fiber (#163). First, `ProtocolParser::splitControlLine()` tokenized MSG/HMSG control lines with an
  `explode(' ')` + per-token canonical scan fast path that measured slower per line than the
  `preg_split('/\s+/')` it replaced on a PCRE-JIT build (roughly 5-7% on typical single-space lines
  and larger on non-canonical lines; JIT is on by default since PHP 7.3 and this package requires
  8.2+): the canonical scan cost more than the JIT-compiled regex on typical single-space lines, and
  any non-canonical line then ran `preg_split()` anyway. The split reverts
  to `preg_split('/\s+/')`, which is byte-identical to the fast path for every input (the fast path
  already fell back to this exact call off the canonical path), so the whitespace tolerance is
  unchanged - multi-space, tab, and other whitespace runs still separate fields, pinned by the
  differential fuzz and the tokenization tests - and only the speed changes. Second,
  `AmpSocketTransport::readLine()` wrapped the socket read in its own `async()`, so each inbound
  chunk spawned a SECOND fiber on top of `processIncoming()`'s read fiber; the read now runs inline
  in the caller's fiber and returns an already-resolved future (mirroring the write path #136),
  removing one fiber and future allocation per chunk. Read cancellation (a bounded read's timeout
  still surfaces as `CancelledException`), EOF-to-`TransportClosedException`, and the empty-string
  no-socket poll all still surface through the returned future exactly as before.
- `[bugfix]` Frames the server coalesces BEHIND the handshake PONG in one TCP segment are no longer
  dropped, and a frame left partly buffered at the handshake boundary no longer corrupts the stream
  (#157). `awaitInitialPong()` returned the moment it saw the PONG, discarding every frame the parser
  had already extracted after it in the same batch - an async INFO with `connect_urls`, a lame-duck
  notice, an -ERR - so discovered cluster peers vanished with no trace. Separately, `connectOnce()`
  then replaced the parser wholesale to couple the frame bound to the negotiated `max_payload`; if
  the handshake segment ended mid-frame, those buffered bytes were thrown away, the next read resumed
  at an arbitrary offset, parsed a bogus control line, and raised a spurious `ProtocolException` that
  forced an unnecessary reconnect. `awaitInitialPong()` now hands the frames parsed behind the PONG
  back to `connectOnce()`, which dispatches them through the normal enqueue/deliver path (an INFO
  updates the discovered-server pool; a MSG reaches its handler); and the post-handshake bound change
  is applied in place on the same parser (`ProtocolParser::setMaxFrameSize()`) instead of replacing
  it, so a partial trailing frame completes cleanly on the next read. The connect-start parser reset
  (#125) is preserved, so no framing state leaks across a reconnect. A lame-duck INFO coalesced behind
  a RECONNECT PONG, now dispatched during `connectOnce()`, would ask to reconnect while a recovery was
  already running on the same fiber; that re-entrant request is guarded to a no-op so the in-flight
  recovery still completes instead of deadlocking on its own future.
- `[bugfix]` Frame-dispatch errors and a discarded inbound backlog can no longer vanish silently
  (#158), closing three gaps in tension with the "a drop must never be silent" principle (#134).
  First, the per-chunk `finally { drainAllPending(); }` in `processIncoming()` could REPLACE the
  in-flight dispatch exception: when a fatal frame (a server -ERR, a PONG-write failure) had thrown
  and a handler then threw while the enqueued backlog drained, PHP propagated the finally's exception
  and swallowed the fatal one, so the connection continued as if the server never errored. The drain
  is now contained so a handler failure during it is routed to the error listener and the primary
  dispatch exception still reaches the caller's escalation path. Second, `dispatchFrames()` kept only
  the FIRST failure (rethrown after the loop) and dropped the second and later frame failures from the
  same chunk without a trace; each suppressed failure is now emitted through the error listener (the
  first is still rethrown). Third, a terminal close reached from reconnect exhaustion, an auth abort,
  or reconnect being disabled cleared the parsed-but-undelivered INBOUND backlog silently, asymmetric
  with the loud OUTBOUND reconnect-buffer discard (#123); such a close now emits an error naming the
  count of inbound messages being discarded before releasing state (`drain()`'s own bounded-deadline
  discard (#149) and `disconnect()`'s documented nats.go `Close()` parity path are unchanged).
- `[bugfix]` `drain()` no longer silently discards the backlog of a subscription whose handler is
  suspended mid-dispatch (#149). When a handler awaited inside the dispatch loop while messages
  were still queued for its sid, the `dispatchingSids` re-entrancy guard made drain()'s final
  delivery skip that sid, `releaseRuntimeState()` then cleared the subscription registry, and the
  resumed dispatch loop broke on the missing subscription - dropping the remainder on the
  documented lossless path. drain() now waits for every in-flight dispatch to finish and every
  sid's queue to empty before releasing state (nats.go `Drain()` waits for per-subscription
  delivery to complete before closing). The wait is bounded by a single overall drain budget
  computed once at entry - one deadline covers BOTH the flush-wait and the backlog-wait phases, so
  total drain time cannot exceed ~`requestTimeoutMs` (the earlier fix added a second sequential
  deadline that roughly doubled worst-case drain latency). When a handler stays suspended PAST that
  deadline so the remaining buffered messages cannot be delivered, drain() no longer drops them
  silently: it counts the still-buffered messages and emits an error naming that count ("drain
  deadline exceeded: N buffered message(s) were not delivered before close") through the error
  listener before closing, so the loss is always observable (mirrors the #123/#134 observable-drop
  principle).
- `[bugfix]` `drain()` no longer breaks when a handler publishes during the drain (#150). A
  JetStream ack, a `Service` reply, or `NatsMessage::respond()` invoked from a handler while the
  connection is `Draining` previously threw `ConnectionException` ("Connection is not open"): the
  publish path only wrote to the socket when `Open` and only buffered while a reconnect was in
  flight. The unguarded final backlog delivery then propagated that exception out of drain(), so
  `releaseRuntimeState()`/`transport->close()` never ran - the connection stranded in `Draining`
  with the socket open and the delivered-but-unacked message was redelivered by the server. Now a
  publish during `Draining` writes straight to the still-live socket (nats.go drains by publishing
  then closing), and drain's final delivery is contained per pass so a handler exception is routed
  to the error listener while drain() always reaches `Closed`. A publish after the connection has
  `Closed` still throws (#146); pong-slot correlation (#117) and auto-unsubscribe counting (#112)
  are preserved.

- `[bugfix]` JetStream push/ordered subscriptions now run an idle-heartbeat watchdog, so a consumer
  that stops delivering is no longer silently dead forever (#113). An ordered consumer, and any push
  consumer the caller created with `idle_heartbeat`, receives a status-100 heartbeat at least every
  interval while it is alive; previously nothing noticed when those heartbeats STOPPED, so a
  consumer reaped after an `inactive_threshold` lapse, a `mem_storage` R1 ordered-consumer restart,
  or an interest gap left the client holding a live core subscription to a deliver inbox no consumer
  would ever publish to again - no data, no heartbeat, no error, forever. The sequence-gap logic
  could never catch this because it only runs when a frame arrives. A monotonic watchdog now fires
  when no frame (data, heartbeat, or flow-control) has arrived for two heartbeat intervals: for an
  ordered consumer it triggers the same recreate path the gap logic uses (resuming from the last
  in-order point via `opt_start_seq`), matching nats.go's `ErrConsumerNotActive` monitor; for a
  caller-owned push consumer, which the library cannot recreate, it surfaces a descriptive
  "not active" error through the error listener. The watchdog rearms on every inbound frame (so a
  quiet-but-alive consumer is never falsely recreated), fires at most once per silence episode (no
  recreate/error storm; a failed recreate falls back to the existing bounded-retry + error-listener
  path), and holds the connection weakly and self-cancels the moment its subscription is torn down,
  so it never leaks a timer or roots an abandoned connection (mirroring the #126 ping timer).
  `subscribeOrderedConsumer()` gains an optional `idleHeartbeatNs` argument to tune the interval, and
  KV watchers now request a default idle heartbeat too (tunable via the new
  `KeyWatchOptions::$idleHeartbeat`), so a silent or reaped watch surfaces a "not active" error instead
  of hanging forever - previously the default KV watch requested no idle heartbeat, so total silence
  was indistinguishable from an idle stream and no watchdog armed. The ordered-consumer recreate is
  serialized by an in-flight guard so the dispatch-handler (sequence-gap / tail-gap) and watchdog-timer
  paths cannot both drive a recreate at once and orphan a transient ephemeral consumer, and a
  successful recreate clears the miss latch and rebases the silence clock so the watchdog re-arms for
  the new consumer - a replacement reaped again before its first heartbeat is recovered rather than
  leaving the watchdog wedged. The watchdog also rebases (and neither fires nor cancels) while the
  connection is mid-reconnect, so it survives a transient reconnect.
- `[bugfix]` `flush()`, `drain()`, `drainSubscription()`, and `rtt()` now correlate PONGs to
  their PINGs through a FIFO slot queue (nats.go `nc.pongs` parity) instead of shared booleans
  that ANY PONG cleared (#117). Previously a stale PONG - one answering an earlier heartbeat
  PING whose bounded self-read timed out without consuming it, or a previously timed-out flush's
  PING - satisfied the wait immediately, so `flush()` returned before the server had processed
  the writes issued after that older PING, and `drain()`/`drainSubscription()` closed or dropped
  state with in-flight MSGs still unread: silent loss on the documented lossless path. A
  concurrent flush timing out also cleared the shared flag, releasing sibling flushes that had
  seen zero pongs. Now every outbound PING (heartbeats included, as placeholder slots) occupies
  one queue position, the PONG handler completes the oldest slot (TCP preserves PING/PONG
  order), a timed-out flush leaves its slot queued so its late PONG cannot release a later
  waiter, and every epoch end (reconnect handshake, terminal close) errors out all parked slots
  so a flush caught mid-reconnect fails fast with `ConnectionException` instead of idling out
  its deadline against the new socket. The `maxPingsOut` liveness watchdog still resets on any
  PONG.
- `[bugfix]` Pull-consumer robustness (#153): the 409 pull statuses "Message Size Exceeds
  MaxBytes" and "Batch Completed" are now classified as pull-completion statuses instead of
  terminal errors, so an infinite `consume()` loop with `setMaxBytes()` survives an oversized
  pending head message and keeps pulling (nats.go excludes `ErrMaxBytesExceeded`/
  `ErrBatchCompleted` from terminal handling); genuinely terminal 409s (Consumer Deleted,
  Consumer is push based) still stop the loop. Infinite mode also paces immediately answered
  empty pulls - a `setNoWait(true)` loop against an idle consumer used to busy-poll the server
  with an unthrottled 404/re-pull storm, and the non-terminal 409s re-pulled just as hot. Each
  consecutive empty window now backs off with an escalating delay (10ms doubling, capped at
  500ms, reset on delivery), settling an idle consumer at about 2 pulls per second.
- `[bugfix]` Pull idle heartbeats (#153): `fetchBatch()`/`fetchNext()` now validate the ADR-13
  rule `idle_heartbeat <= 50% of expires` client-side and reject violations (and non-positive
  values) with a clear `InvalidArgumentException` instead of forwarding a value the server
  refuses. When idle heartbeats are requested, the fetch loop now tracks frame arrivals on the
  reply inbox (heartbeats included) and fails fast with a "missed idle heartbeats"
  `JetStreamException` once two heartbeat intervals pass in silence (nats.go `ErrNoHeartbeat`
  parity) - previously status-100 frames were discarded untracked and a dead server/route left
  the fetch waiting out the full `expires`+grace deadline. A partial batch collected before the
  silence is still returned.
- `[bugfix]` A reconnect now stays in `Connecting` until the subscription replay and the
  reconnect-buffer flush have completed, and flips `Open` (arming the ping timer) only then -
  nats.go RECONNECTING parity. Previously `connectOnce()` flipped `Open` before the replay ran,
  with three consequences (#148): a publish from a concurrent fiber during the replay wrote
  straight to the wire ahead of the buffered earlier publishes, inverting per-publisher ordering
  and breaking JetStream `Nats-Expected-Last-Subject-Sequence` chains; a replay-leg failure left
  `state = Open` plus an armed ping timer on a dead socket for the whole backoff window, so user
  publishes surfaced spurious write errors instead of buffering; and the replay's own poll reads
  could collide with a user read admitted by the premature `Open` (Amp `PendingReadError`),
  aborting an otherwise-successful attempt. Publishes issued during the replay window keep
  buffering and the flush now drains in a loop, so frames appended mid-flush still go out - in
  publish order - before the connection opens. The heartbeat self-read additionally re-checks the
  state after its PING write, so a tick that raced into a recovery cannot read against the
  recovery's socket (#148).
- `[bugfix]` A message handler throwing during the post-recovery delivery drain no longer closes
  a healthy, fully recovered connection: the exception used to escape `recoverConnection()` into
  its callers' failure handling, so the heartbeat paths (`pingTimerTick()` maxPingsOut escalation
  and `consumeHeartbeatResponse()` peer-closed recovery) flipped a SUCCESSFULLY recovered
  connection to Closed on a live socket - with no Closed event and no runtime-state release -
  and `publish()`'s write-failure retry surfaced an unrelated handler exception for a frame that
  was neither written nor buffered. Handler exceptions from that drain are now contained inside
  `recoverConnection()` and reported through the error listener (nats.go parity: handler errors
  during post-reconnect delivery are async errors, not connection failures); genuine recovery
  failures (exhaustion, auth, reconnect disabled) still throw unchanged (#144).
- `[bugfix]` `connect()` no longer races an in-flight recovery (nats.go `conn.mu` parity). Calling
  `connect()` while a recovery was mid-flight (backoff, dial, or handshake) started a second
  concurrent `connectOnce()` chain against the same transport and parser; the recovery loop's next
  attempt then closed the healthy socket the user's `connect()` had just established and replayed
  only the pre-outage subscriptions, silently losing every subscription created on the new epoch
  (a runtime repro observed 4 dials for one outage). `connect()` now joins the in-flight recovery
  and shares its outcome, a concurrent `connect()` awaits the first dial instead of dialing in
  parallel, and `connect()` during `drain()` throws `ConnectionException`
  (`Cannot connect: drain in progress`) instead of dialing into the teardown. Re-entry semantics:
  a `connect()` called from a connection/error listener throws `ConnectionException` instead of
  joining - the listener runs inside the connecting/recovery fiber, so awaiting the join there
  could never complete (a permanent deadlock, including when the terminal `Closed` event is emitted
  by a failed initial connect); schedule supervision reconnects with `Revolt\EventLoop::queue()`
  and do not await the scheduled connect from inside the listener. The in-flight `connect()`
  deferred is now settled (and cleared) before every synchronous lifecycle emission
  (`Connected`/`Closed`), so it is never pending while a listener runs - closing the deadlock at its
  source in addition to the fiber guard. A dial that ends without the connection Open (a recovery or
  coalesced connect aborted by a concurrent `disconnect()`/`drain()`) throws `ConnectionException`
  ("aborted before the connection opened") - for the OWNER `connect()` (whose owned recovery was
  aborted mid-flight) exactly as for joiners, so an aborted owner no longer resolves as success on a
  Closed connection. The reverse direction is guarded too: `recoverConnection()` ignores recovery
  requests from stale failure continuations (a write/read that suspended before a terminal close and
  resumed failing later) while a user `connect()` is dialing - but that guard now also requires the
  state not be Open, so a genuine live-epoch failure while a `Connected` listener is still parked
  starts a recovery instead of being swallowed onto a dead socket. The `closing = false` reset also
  moved onto the fresh-dial path only, so a `connect()` racing a concurrent `disconnect()` can no
  longer disarm the user's close intent and let the recovery re-open a connection the user just
  closed - close intent wins and the connection stays Closed. A manual `connect()` after a
  terminal close (exhaustion, reconnect disabled, auth failure, user close) still starts a clean
  epoch exactly as before (#145).
- `[bugfix]` Ordered consumer: a `TimeoutException` or `ConnectionException` from the best-effort
  `deleteConsumer()` leg of a recreate (sequence-gap or heartbeat tail-gap recovery) no longer
  bypasses the create-retry loop and permanently silences the consumer. Those exceptions extend
  `NatsException`, not `JetStreamException`, so the delete-leg catch missed them and the failure
  fell straight into the outer containment - the terminal "recreate failed" error was emitted with
  zero create attempts made, and no consumer, heartbeat, or message would ever arrive on the
  deliver inbox again. The delete leg now tolerates any failure (a timed-out delete may well have
  succeeded server-side), so control always proceeds to the create attempts and the terminal error
  is emitted only when the create leg itself is exhausted (#151).
- `[bugfix]` The reconnect-disabled terminal path in `performRecovery()` now closes the transport
  best-effort and releases runtime state, matching every other terminal transition to Closed
  (the #127/#133 invariant). Previously the socket stayed pinned open and
  `subscriptions`/`subscriptionMeta`/`pendingMessages` (handler closures and payload bytes)
  survived the close, so a later manual `connect()` could deliver frames carrying the dead
  epoch's sids to stale handlers. The `Reconnect is disabled` exception and Closed-event
  semantics are unchanged. `bufferFrame()` additionally refuses publishes once the state is
  Closed, so a publish racing a terminal path's transport-close await fails loudly with
  `Connection is not open` instead of buffering bytes the state release would silently
  discard (#146).
- `[bugfix]` A parse failure no longer silently discards valid sibling frames from the same
  chunk: `ProtocolParser::push()` retains frames parsed before a mid-chunk `ProtocolException`
  (drained via `takeParsedFrames()`, or prepended to the next `push()` result), and every read
  path that can hit one - `processIncoming()`, the heartbeat self-read, and the reconnect
  subscription-replay poll - now delivers them to their handlers instead of dropping them: their
  bytes are already consumed, and core NATS never resends, so they were permanently lost. The
  `ProtocolException` surfaces through the error listener on each of those paths instead of
  vanishing, and on `processIncoming()` the error emission and the recovery both run even when a
  handler throws while the recovered frames are delivered (the handler's exception still
  propagates afterwards, matching #128's containment semantics) (#147).
- `[bugfix]` `BatchPublisher::commit()` now pre-flights the INFO-advertised server version and
  throws `UnsupportedFeatureException` BEFORE anything reaches the wire when the connected server
  is parseably older than 2.12 (#152). Previously the pre-2.12 detection (#130) fired only on the
  reply to the batch START request - by then the old server had already durably stored the start
  message as a plain publish, leaving one orphan message in the stream on the "nothing" path of an
  all-or-nothing API (and a silent plain publish for a single-message batch). Version parsing is
  numeric-prefix (nats.go-style): pre-releases such as `2.12.0-beta.1` count as 2.12 and proceed;
  unparseable versions (proxies, custom builds) and mixed-version clusters where the JS leader is
  older than the connected server still fall through to the reply-shape detection as defense in
  depth. Also documents that `BatchPublisher::MAX_MESSAGES = 1000` is ADR-50's server DEFAULT
  batch limit, not a protocol constant - the server's error reply stays authoritative for the
  configured limit.
- `[bugfix]` JetStream errors: the API error envelope's stable `err_code` (ADR-1) is now parsed at
  every envelope decode site and exposed via the new `JetStreamException::getErrCode()` accessor
  (null when the envelope carried none or the error is client-side). Error-kind discrimination now
  matches `err_code` first - `createOrUpdateStream()` detects "stream name already in use" by 10058
  and KV `createKey()` detects "wrong last sequence" by 10071 - falling back to description
  substrings only when `err_code` is absent (old servers), so server rewording no longer breaks the
  create-or-update and exclusive-create semantics. The previous KV check compared `getCode()` to
  10071 and could never match a real server rejection (those carry the HTTP-like 400). The synthetic
  "Key already exists" exception now carries 400 in `getCode()` and 10071 in `getErrCode()` instead
  of minting an API err_code into the transport-code slot (#154).
- `[bugfix]` `$JS.ACK` reply-subject parsing now tolerates trailing tokens:
  `JsMessageMetadata::fromMessage()` and `extractStreamSequence()` accept the expanded v2 form
  with >= 11 tokens
  instead of exactly 11 or 12, anchoring field offsets from the front and ignoring everything
  after index 10 - nats.go parser parity, whose comment warns the parser must not be strict about
  trailing tokens because servers may append them (the 12th, a random suffix, was itself a later
  addition). A future server appending a 13th token no longer nulls out every delivery's metadata.
  The exact 9-token v1 form is unchanged. Additionally, the ordered consumer's null-metadata path
  is no longer a silent trapdoor: a reply subject that claims the `$JS.ACK` form but cannot be
  parsed used to route the message to the handler with BOTH the consumer-sequence gap check and
  the stale-consumer filter bypassed and zero errors emitted - the entire ordering guarantee
  evaporated quietly. Such a delivery now surfaces a descriptive `JetStreamException` through the
  error listener - once per consumer instance, re-armed on recreate, so an unparseable stream
  cannot become an error storm - and the message is still delivered best-effort (at-most-once,
  ordering unverified), matching the previous delivery behavior. Parse failures deliberately do
  not trigger a recreate: the replacement consumer would produce the same unparseable form, and
  the tolerant parser makes the branch nearly unreachable. Absent or plain (non-ack) reply
  subjects keep the silent best-effort path (#155).
- `[bugfix]` WebSocket inbound performance for large frames (#164): a single WebSocket frame larger
  than 65 535 bytes (which must carry a 64-bit length) used to grow `$readBuffer` with a
  payload-sized `.=` copy per 8 KiB socket read - superlinear, the #140 issue the TCP path already
  fixed. Such a frame is now sized from its header (`WebSocketFrameCodec::frameRequiredBytes()`) and
  its remaining reads accumulate in a chunk list joined exactly once by a new spanning-consume path,
  so each payload byte is copied a bounded number of times regardless of how many reads it spans;
  fragmented-message continuation payloads likewise collect in a list joined once at the final
  fragment. Frames that fit a 7-bit or 16-bit length (<= 65 535 bytes, including every fragmented
  message's per-frame payloads) are inherently bounded and keep the pre-#164 `.=` + batch-decode
  path byte-for-byte - they are never even sized - so the small-frame and fragmented paths are
  unchanged. Measured through `readLine()` fed exact 8 KiB reads by an in-memory socket (medians of
  21 interleaved before/after process rounds, min-of-5 each, one pinned core, WSL2/PHP 8.5): a single
  10 MB frame drops ~22 ms to ~7 ms (~3x); a 10 MB message fragmented into 8 KiB continuation frames
  (~20 ms) and a flood of 100k 200-byte frames (~190 ms) stay at parity (within run-to-run noise).
  Outbound masking is unchanged - measured allocator-bound, with no stable win on PHP 8.5 (dropping
  the `substr` trim was within noise at 1 MB and slower at 8 KiB; PHP-level 8-byte-word masking was
  ~15x slower than the native whole-string XOR). Wire behavior is unchanged, pinned by the existing
  decode, reassembly and fragment-bound tests plus new multi-chunk, partial-next-frame,
  ping-between-fragments and read-boundary torture pins (a 64-bit-length frame and a large masked
  frame in one-byte reads, and continuation-frame headers split across reads).
- `[bugfix]` Auto-unsubscribe armed with `max <= already-delivered` while a backlog was still
  queued no longer over-delivers exactly one message past the cap (#156). `drainPendingForSid()`
  enforced the delivery cap only AFTER delivering each message, so when `unsubscribe(sid, max)` was
  armed with `max` at or below the current delivered count while messages were still queued,
  `completeAutoUnsubIfSatisfied()` deferred (backlog not yet drained) and the next drain dequeued and
  delivered one more message before the post-delivery check fired - contradicting the #112 contract
  that the handler is never invoked more than `max` times. The drain loop now checks the cap at the
  TOP of the loop, before dequeuing/delivering, and drops the sid without invoking the handler once
  more when `delivered >= max` (nats.go `AutoUnsubscribe` gates delivery, not the aftermath). The
  existing post-delivery check is preserved for the #112 backlog-flush case where `max > delivered`
  on entry.
- `[bugfix]` `SlowConsumerPolicy::Error`'s overflow drop is now always observable, and its
  auto-unsubscribe accounting is documented and self-consistent (#159). The overflowing message is
  still lost - core NATS does not resend it - but the loss was surfaced inconsistently: the
  polling-queue (`SubscriptionQueue`) variant threw WITHOUT counting the drop through
  `droppedCount()`/the error listener, so it did not match the observable-drop contract the
  DropOldest/DropNewest paths honour (#134). The polling-queue Error variant now counts the drop via
  `droppedCount()` and reports it through the error listener before it throws. Accounting is
  deliberately unchanged: the dropped message still counts toward the auto-unsub max at intake
  (`receivedCounts`), exactly like DropOldest/DropNewest and exactly as the server counts a message
  the moment it writes it (#112). A client-side drop must NOT roll that count back - doing so would
  leave `receivedCounts` short of the max forever, so `completeAutoUnsubIfSatisfied()` would never
  fire and the subscription would leak (the #112 invariant). The documented, tested semantics: an
  Error-policy auto-unsub can therefore complete having delivered fewer than `max` messages, with each
  overflow surfaced loudly rather than lost silently. On the push (handler) path the overflow is
  surfaced exactly once - the thrown `ConnectionException` is rethrown to the caller (or, for a second
  frame in the same chunk, reported through the error listener) by `dispatchFrames()` (#158); the
  connection layer no longer also emits that same exception, which would have reported it twice. The
  per-subscription pending bound is message-COUNT based only; there is no byte-based bound (nats.go's
  pending limits are both count- and byte-based).
- `[bugfix]` `requestMany()` no longer returns more than `maxResponses` when replies coalesce into a
  single TCP chunk (#160). The inbox collector appended every reply unconditionally while the wait
  loop enforced the cap only between reads, so one `processIncoming()` dispatching several replies
  could return more than requested. The collector now caps at `maxResponses`, dropping replies past
  the limit; stall/total-deadline semantics for under-cap collections are unchanged.

## [2.5.1] - 2026-07-11

### Fixed

- `[bugfix]` Static analysis: `JsMessageMetadata::fromMessage()` rewritten with literal token
  offsets per `count()` branch so PHPStan 2.2.5's stricter array-shape inference can prove every
  access (the shared base-offset arithmetic tripped `offsetAccess.notFound` and failed CI's
  `Unit + Static` jobs; CI resolves dependencies fresh and picked up 2.2.5 while the local gate
  ran an older vendor). Byte-identical parsing behavior, pinned by the existing 9/11/12-token
  ack-subject tests.

## [2.5.0] - 2026-07-11

### Added

- `[feature]` `NatsOptions::$pingIntervalSeconds` now accepts `int|float`, so sub-second heartbeat
  intervals (e.g. `0.05`) are expressible; integer values keep working unchanged (backward
  compatible for every existing caller) and `0` still disables the heartbeat. The underlying
  timer (`EventLoop::repeat()`) and the heartbeat read budget already operate on floats, so no
  runtime behavior changes for existing configurations. Motivation (#142): the integer floor made
  1 s the minimum observable interval, forcing every ping-timer unit test to wall-clock-sleep past
  it (~10 s per unit-suite run); those tests now run 50 ms intervals with the same deterministic
  assertions.

### Changed

- `[bugfix]` Concurrent requests no longer poll: a request waiting while another fiber owns the
  socket read used to wake every 1ms (allocating a Future per wakeup), so N concurrent requests
  burned O(N x 1000/s) wakeups - a KV `getAll()` on a large bucket became CPU-bound. Waiters now
  park on their reply or on a read-slot-release signal and one of them takes over the read pump
  when it frees; `requestMany()` waiters additionally wake per delivery so stall detection is
  unchanged. Measured with 200 concurrent requests idling 300ms against a live server: CPU time
  dropped from 425ms (a full core for the whole window) to 92ms (#135).
- `[bugfix]` The outbound hot path no longer stacks 2-3 `async()` fiber hops per message (#136):
  transport `write()` runs inline in the caller's fiber and returns an already-resolved future
  (failures still surface through the future, never as a synchronous throw, so the #124 error
  contract is unchanged), and the JetStream ack/nak/term/inProgress helper returns the publish
  future directly instead of wrapping a third fiber around a replyTo null-check. Publish and
  request-target subjects are also memoized after first validation (bounded at 512 entries, full
  reset at the cap) so repeat publishes skip the regex + per-token scan; per-request reply inboxes
  are never cached. Measured against a live server: 50k serial small publishes went from ~4.5s
  wall / ~4.4s CPU (~11k msg/s) to ~3.9s / ~3.8s (~13k msg/s), and a 5k serial JetStream
  fetch-and-ack loop from ~1.0s wall / ~0.9s CPU (~4.9k acks/s) to ~0.5s / ~0.5s (~9.2k acks/s).
- `[bugfix]` Reconnect subscription replay no longer has a ~5ms x N-subscriptions latency floor
  (#137): `resubscribeAll()` used to issue an awaited SUB write (plus the optional #112 UNSUB
  re-arm) and then a ~5ms drain poll per sid - with verbose off the server sends nothing after a
  successful SUB, so the poll always ate its full timeout serially inside the reconnect critical
  section (publishes buffering, no dispatch; 500 subscriptions added ~2.5s of blackout). The
  replay is now coalesced into O(1) transport writes - one buffer with every SUB (+UNSUB re-arm)
  frame, byte-identical on the wire and in order - followed by a single bounded drain poll, so
  prompt `-ERR` responses still abort the attempt exactly as before.
- `[bugfix]` `BatchPublisher::commit()` no longer sends each intermediate batch message as its own
  awaited write (#138): per ADR-50 only the start and commit legs are request/reply, yet every
  intermediate paid ~1 syscall + 2 fiber hops, so a max-size 1000-message commit burned ~998
  unnecessary syscalls of pure overhead in the library's designated atomic bulk API. The
  intermediates are now coalesced into bounded segments (at most 512 KiB per segment, so a
  1000 x 1MB batch never concatenates into a ~1GB string) and each segment goes out as ONE
  transport write - byte-identical HPUB frames, same order, same batch headers. Per-message
  subject and `max_payload` validation now runs for the WHOLE block before any intermediate hits
  the wire, and the start/commit request legs (including the #130 pre-2.12 guards) are unchanged.
  Measured against a live 2.12 server: a 1000-message commit (128-byte payloads) dropped from
  ~55ms to ~21ms median wall time.
- `[bugfix]` JetStream push deliveries (push consumers, ordered consumers, KV watches) no longer
  pay a per-message `async()` hop and duplicate parsing (#139): the push control-frame check runs
  synchronously in the dispatch fiber instead of spawning a fiber per message (a Future allocation,
  an event-loop hop, and at least one added tick of delivery latency each) and skips header parsing
  entirely for header-less data messages - the overwhelmingly common delivery; the rare
  flow-control/stalled acks are still sent, byte-identical. The ordered consumer reads
  `Nats-Last-Consumer` from the control frame's already-parsed headers instead of re-parsing the
  block, NATS header blocks are split with `explode("\r\n")` instead of `preg_split` (same pieces,
  cheaper), and a subscription's pending-message queue is now reused across drains instead of being
  freed when emptied and reallocated on the next delivery. Measured with an ordered consumer
  receiving 20k small messages from a live server (window includes the 20k publishes): median wall
  2.20s -> 1.95s and CPU 2.06s -> 1.80s, ~9.1k -> ~10.3k msg/s end to end.
- `[bugfix]` Inbound micro-overheads roundup (#140), behavior-identical: MSG/HMSG control lines are
  tokenized with a plain `explode(' ')` fast path instead of `preg_split('/\s+/')` per message
  (~5-10% of a core at 100k msg/s), falling back to the regex whenever the space-split result shows
  an empty token, a wrong token count, or embedded non-space whitespace - so tab/multi-space
  leniency is preserved bit-for-bit; the per-frame `strtoupper()` verb fold is skipped when the verb
  already matches a canonical upper-case form. While a large MSG/HMSG payload is incomplete,
  subsequent socket chunks accumulate in a list joined once on completion instead of growing the
  buffer with a copy per 8 KiB read (measured ~2-3x constant-factor overhead on multi-MB frames).
  Service endpoints no longer parse request headers (observer context / correlation id) on every
  request: the context is resolved lazily and memoized, so a service with no observers and a
  successful handler skips the parse entirely, while observer events and error-reply correlation
  ids are unchanged.

### Fixed

- `[bugfix]` `SubscriptionQueue` slow-consumer drops are no longer silent (#134): an overflow under
  `DropOldest`/`DropNewest` now reports through the client's `errorListener` and logger with the
  same "Slow consumer on sid ..." debug-level signal the connection layer already emits for its own
  queue, and a new monotonic `SubscriptionQueue::droppedCount()` lets polling consumers detect
  delivery gaps. This matters because for `subscribeQueue()` consumers the connection queue drains
  into this second-level queue on every `processIncoming()` cycle - so this is where real overflow
  lands, and it previously produced no signal anywhere. The `Error` policy is unchanged (it already
  throws).
- `[bugfix]` Resource-release roundup from the July review (#133): `keyValue()`/`objectStore()`
  no longer memoize bucket wrappers - the per-name cache had no eviction (not even
  `deleteBucket()`), so a long-lived client touching many bucket names (e.g. one per tenant)
  retained one wrapper per name forever; the wrappers are all-readonly value objects, so a fresh
  instance per call is behavior-equivalent. Every terminal connect/reconnect failure (failed
  initial connect, exhausted or auth-aborted recovery) now closes the transport socket
  best-effort, mirroring `disconnect()` - previously the last failed attempt's socket stayed
  pinned by the transport until the client object was GC'd. `BatchPublisher::commit()` releases
  the staged payloads once the batch is sent - a retained committed publisher (e.g. kept keyed by
  `batchId()` to correlate acks) previously pinned up to 1000 full payloads for its lifetime; as
  a consequence, `count()` now returns 0 after `commit()` (it previously kept reporting the
  staged total).
- `[bugfix]` `fetchBatch()`/`fetchNext()` no longer silently drop unrecognized `$pull` fields: an
  unknown key now throws a `JetStreamException` naming the offending key and the supported set, so
  a typo (or a field this client does not implement) can no longer make the caller believe the
  option took effect - a bug-driven behavior change treated as a bugfix. The ADR-13 `idle_heartbeat`
  field (nanoseconds) is now an accepted pull-request field and reaches the wire (the fetch loop
  already absorbs the resulting status-100 heartbeat frames). Ordered consumers additionally pin
  `num_replicas: 1` (ADR-17 / nats.go `ordered.go` parity), so an interest-retention stream's
  replica count is no longer inherited by the ephemeral ordered consumer (#132).
- `[bugfix]` Spec-conformance corrections from the July review (#132): KV `create()` defaults now
  include `deny_delete: true` and `discard: new` (ADR-8 / nats.go `CreateKeyValue` parity; both
  stay user-overridable, `discard: new` expects NATS server 2.7.2+), so bucket revision history can
  no longer be deleted out from under other tooling and a full bucket rejects writes instead of
  silently evicting old keys. KV key validation is tightened to the ADR-8 rules (charset
  `[-/_=.a-zA-Z0-9]`, reserved `_kv` prefix rejected), so entries written from PHP can no longer be
  unreadable via nats.go/nats.java/the `nats` CLI. Publishing with headers against a server whose
  INFO advertises `"headers": false` now fails client-side with a clear `ConnectionException`
  (nats.go `ErrHeadersNotSupported` parity) instead of the server killing the connection on an
  unknown HPUB operation. The services framework `started` timestamp is now generated in UTC, so
  its RFC3339 `Z` suffix is truthful on non-UTC hosts (ADR-32) and `nats micro` shows correct
  uptimes.
- `[bugfix]` JetStream stream and consumer (durable) names are now validated client-side before
  being interpolated into a `$JS.API.*` subject, rejecting empty names and names containing
  spaces, tabs, CR/LF, `.`, `*`, `>`, `/` or `\` (nats.go `checkStreamName` / `checkConsumerName`
  parity). Previously a dotted name silently changed which API endpoint the request hit:
  `createConsumer('S', 'a.b')` was routed by the server as the filtered-create form (consumer
  "a", filter "b"), `getConsumer()`/`deleteConsumer()` for that name hit no API route at all and
  surfaced a misleading 503 "subject is not bound to a stream", and `directGetStreamMessage()` on
  a dotted stream name could be routed as `DIRECT.GET.<stream>.<last_by_subject>` and silently
  return data from a SIBLING stream (#131).
- `[bugfix]` Atomic batch publish no longer degrades silently to non-atomic storage on servers
  without batch support (pre-2.12): such a server treats `Nats-Batch-*` headers as opaque and
  acknowledges the batch start/commit as plain publishes, and `commit()` previously reported
  success while the "batch" had been stored message-by-message. The batch start now requires
  ADR-50's zero-byte ack (a normal PubAck aborts with `UnsupportedFeatureException` carrying the
  server version, before the remaining messages are published), and a multi-message commit ack
  must carry the batch id/count. The README "Server Version Requirements" section and the
  `JetStreamContext::batch()` docblock now describe when `UnsupportedFeatureException` can
  actually fire per feature class (#130).
- `[bugfix]` `NatsClient::subscribeQueue()` no longer silently drops messages delivered between
  the SUB hitting the wire and the `SubscriptionQueue` object being constructed: the subscription
  handler is registered before the SUB write (so the sid is immediately routable, and a concurrent
  read or the heartbeat self-read can dispatch for it while `subscribeQueue()` is still suspended),
  but the handler discarded anything arriving before the queue existed. Early deliveries are now
  buffered and replayed into the queue (through the normal cap and slow-consumer policy) (#129).
- `[bugfix]` An exception while handling one inbound frame no longer discards the frames already
  parsed from the same chunk. The parser has consumed the bytes, so an undispatched trailing frame
  was silently and permanently lost (core NATS does not resend) - e.g. a slow-consumer overflow on
  one subscription (Error policy) destroyed messages for healthy sibling subscriptions delivered
  in the same TCP chunk, and a failing PONG reply destroyed the messages behind the server PING.
  Dispatch is now contained per frame: every frame is handled, buffered deliveries are drained,
  and the first failure surfaces afterwards. The heartbeat self-read additionally reports a fatal
  frame (e.g. a server `-ERR`) through the `errorListener` instead of swallowing it whole (#128).
- `[bugfix]` Every terminal transition to `Closed` now releases per-connection runtime state
  (subscription registry and handler closures, queued messages, counters, parser bytes, reconnect
  buffer) - previously only user `disconnect()`/`drain()` did. An exhausted reconnect or a
  terminal auth failure left everything referenced; worse, calling `connect()` again on the same
  instance silently believed it was subscribed (nothing was re-SUBbed) and a later automatic
  recovery would resurrect the dead epoch's sids as ghost subscriptions, duplicating deliveries
  into stale handler closures. Subscriptions now never survive a terminal close: re-`connect()`
  starts from a clean slate and the application re-creates its subscriptions (nats.go parity,
  documented on `connect()`) (#127).
- `[bugfix]` A `NatsConnection` abandoned without `disconnect()`/`drain()` is now garbage-collectable:
  the ping timer's repeat closure previously bound `$this` strongly, so the event loop rooted the
  whole connection graph forever - the open socket, every subscription handler closure, and all
  buffers leaked per abandoned client, and the zombie timer kept PINGing and even delivering
  messages to abandoned handlers (stealing queue-group deliveries from live workers). The timer
  now holds the connection through a `WeakReference` and cancels itself once the application drops
  its last reference, and a new destructor cancels the heartbeat and closes the socket
  best-effort (#126).
- `[bugfix]` The reconnect handshake now starts from a clean protocol parser. Previously the new
  connection's INFO/PONG bytes were fed into the parser state left by the dead connection; after a
  drop mid-message-payload the pending frame swallowed each attempt's INFO as phantom payload
  bytes, so every reconnect attempt failed with "Expected INFO during connect" and the client
  closed permanently against a healthy server once the attempt budget was exhausted (#125).
- `[bugfix]` Transport `write()` on a closed/never-connected socket now throws
  `TransportClosedException` instead of silently succeeding (both TCP and WebSocket transports).
  Previously a publish, JetStream ACK, or flow-control reply racing a reconnect (or a concurrent
  `disconnect()`) could hit the nulled socket and report success while sending nothing - a silent
  message loss. The connection now also leaves the `Open` state before recovery's first await, so
  publishes issued while the dead socket is being torn down are routed into the reconnect buffer
  and replayed after the new handshake instead of racing the closing socket (#124).
- `[bugfix]` A reconnect-flush failure no longer silently destroys publishes accepted during the
  reconnect window: `flushReconnectBuffer()` cleared the buffer before awaiting the write, so a
  socket failure during the flush left the next (successful) attempt with nothing to replay while
  every affected `publish()` had already reported success. The buffer is now cleared only after
  the flush write succeeds (a partially transmitted flush may duplicate frames on the retry -
  duplication beats loss, matching nats.go pending-buffer semantics), and exhausting reconnect
  attempts with a non-empty buffer reports the abandoned bytes through the `errorListener` and
  clears the buffer so a later manual `connect()` cannot replay frames from a dead epoch (#123).
- `[bugfix]` `unsubscribe($sid, $max)` (auto-unsubscribe) sent `UNSUB <sid> <max>` but dropped the local
  handler immediately, so every message the server legitimately kept delivering up to the max was
  silently discarded. The handler now stays registered until `$max` total messages have been received
  (nats.go `AutoUnsubscribe` parity), a reconnect re-arms the server with the remaining allowance, and
  reaching the max removes the subscription locally (#112). The accounting is anchored to messages
  **received** (not delivered), so a message dropped by the slow-consumer policy still advances toward
  the max exactly as the server counts it - without this, under the default `DropOldest` policy the
  subscription could stall below its max forever (a permanent leak) and a reconnect would re-arm and
  over-deliver live messages past the intended max. Handler delivery is separately capped at the max so
  a batched-in or replayed extra frame is never over-delivered, and arming while a reconnect is in
  flight now defers to recovery instead of destroying the subscription (which would have silently lost
  the remaining armed deliveries).
- `[bugfix]` Subscription state no longer leaks on failure paths: `unsubscribe()` releases local state
  even when the connection is not open or the UNSUB write fails (previously it threw first, leaking the
  entry and its handler closure, and `resubscribeAll()` would revive dead inboxes as ghost
  subscriptions), and `subscribe()` rolls its registry entry back when the SUB write fails.
  `unsubscribe()` on a connection that is not open now cleans up silently instead of throwing
  `ConnectionException` - a bug-driven behavior change treated as a bugfix (#116).
- `[bugfix]` A failed ordered-consumer recreate (after a sequence gap) is no longer silently swallowed:
  the create is retried up to 3 times with backoff and a terminal failure is surfaced through the
  configured `errorListener`, so the application learns the consumer went permanently silent instead of
  waiting on dead air forever (#114). Adds `NatsClient::options()` exposing the client's runtime options.

### Testing & CI

- `[docs]` New nightly mutation-testing workflow (`mutation-nightly.yml`, 03:17 UTC daily +
  manual dispatch): re-scores the whole unit-covered tree against the 90% MSI gate every day and
  uploads the Infection logs as artifacts, catching mutation-score drift between pushes. The
  `composer infection` script now disables Composer's 300 s process timeout, which killed any
  full mutation run mid-flight (the full sweep takes ~30 minutes; current score: 91% covered MSI
  over 5234 mutants at 100% mutation coverage).
- `[docs]` Test-suite hygiene roundup from the July review (#142), dev-only: deleted
  `testDirectGetBatchDelaysOnZeroFrames`, whose assertions could not fail for its stated purpose
  (the pacing delay was never observed) while burning ~1 s per run - the sibling
  `testDirectGetBatchReturnsEmptyArrayOnTimeout` keeps the empty/timeout path covered; test
  comments no longer pin production line numbers (several were already stale) and reference the
  method or branch by name instead - deliberate per-mutant line pins in `tests/Unit/Mutation`
  are exempt; the ping-timer unit tests use fractional 50 ms intervals instead of ~10 s of
  wall-clock sleeps (see the `pingIntervalSeconds` entry above); the behat exception steps
  compare via `is_a()` (instanceof semantics) instead of strict class-string equality, so
  introducing a more precise exception subclass no longer breaks scenarios.
- `[docs]` The reconnect path is now exercised against a live server (#141): a new
  `SeveringTransport` test decorator over the real `AmpSocketTransport` force-closes the live TCP
  socket mid-session, and two new integration tests (severing mid-idle and mid-traffic) assert the
  client observes the genuine EOF, reconnects, replays its subscriptions with a real SUB, and
  delivers post-reconnect traffic published from a second independent client. The four scripted
  "reconnect" tests that lived in the integration suite but never contacted the fixture (they ran
  only against injected fakes, so they were skipped by the local unit gate) were relocated to
  `tests/Unit/NatsConnectionTest.php`; one of them duplicated an existing unit test
  (`testProcessIncomingReconnectsAndResubscribesAfterReadFailure` covers the identical FlakyTransport
  script with stronger assertions) and was deleted instead. Dev-only - no runtime/library change.

### Documentation

- `[docs]` README fixes: the feature table now shows the real named arguments for KV tombstones
  (`delete/purge(..., tombstoneTtl:)` - the documented `ttl:` threw "Unknown named parameter"),
  and the Schedule FQCN in the scheduling note renders with single backslashes (the doubled
  `IDCT\\NATS\\...` form inside a code span displayed literally and broke copy-paste) (#143).
- `[docs]` `disconnect()` and plain `unsubscribe()` docblocks (connection and client facade) plus
  the README drain section now state that locally queued, undelivered messages are discarded
  (intentional nats.go `Close()`/`Unsubscribe()` parity) and name `drain()`/`drainSubscription()`
  as the lossless teardown paths (#134). No behavior change.
- `[docs]` The README "NATS Server Version Requirements" section now states the real server floor:
  core NATS works against any server, but all JetStream consumer helpers use the 2.9+ named
  `CONSUMER.CREATE` API with no fallback to the legacy `DURABLE.CREATE` form, so consumer
  management requires NATS 2.9+ (documented in the feature table; pre-2.9 servers fail with a
  generic 503, not an `UnsupportedFeatureException`) (#132).

## [2.4.1] - 2026-06-15

### Testing & CI

- `[docs]` Added mutation testing with [Infection](https://infection.github.io/) (`composer infection`,
  `scripts/run-mutation.sh`, `infection.json5`). 517 new unit tests under `tests/Unit/Mutation/` raised the
  suite's mutation score (Covered MSI) from **75% to 93%**, killing ~870 previously-surviving mutants. CI
  now enforces a **strict mutation gate** (a dedicated `mutation` job that fails the build below 90% MSI) -
  a quality bar on top of line coverage that catches assertions which pass but don't actually pin behavior.
  Mutation runs against the fast `unit` testsuite (no Docker); the remaining ~6% are mutants verified to be
  equivalent (no observable behavioral difference), documented in each test's reasoning rather than chased
  with meaningless assertions. Dev-only - no runtime/library change. **PHP 8.2 support is unchanged:**
  Infection requires PHP 8.3+ and is intentionally not in `require-dev`, so `composer install` still works
  on PHP 8.2; the `mutation` CI job runs on PHP 8.3 and installs Infection itself.

### Documentation

- `[docs]` Added a "PHP Support Policy" section to the README: the library follows PHP's official release
  schedule, so PHP 8.2 support will be dropped by the end of 2026 (when PHP 8.2 reaches end-of-life),
  raising the minimum to PHP 8.3 at that point.
- `[docs]` Pointed the "Made in the EU" badge at the renamed `ideaconnect/made-in-the-eu` repository.
- `[docs]` Replaced AI-style typography in the README, CHANGELOG, TESTS.md, and PHP docblocks/comments
  with plain ASCII: em/en dashes become `-`, the ellipsis character becomes `...`, and arrow / `x` for the
  arrow and multiplication signs. Functional non-ASCII (the `µs` duration unit, `©`, `§`) is left intact.

## [2.4.0] - 2026-06-14

### Added

- `[feature]` Protocol parser now recognizes operation verbs case-insensitively and accepts any whitespace
  (space or tab) between a verb and its arguments, aligning with the NATS wire spec. Real servers always
  send upper-case verbs, so this only adds leniency; argument/payload bytes are preserved verbatim. Resolves
  the long-standing README TODO (which has been removed).

### Fixed

- `[bugfix]` JetStream: `createStream()` no longer rejects an empty `subjects` list when a non-empty
  `sources` configuration is provided. A pure aggregate/sourcing stream legitimately has no subjects of its
  own (the server allows it); the client previously only exempted `mirror`, so creating a sources-only
  aggregate stream failed with "Stream subjects must not be empty...".
- `[bugfix]` Connection: a malformed async `INFO` frame is no longer allowed to throw out of the core
  `processIncoming()` read loop. Previously a non-JSON async INFO (corruption in flight, or a non-conformant
  server push) raised an uncaught `JsonException` that aborted the read cycle and skipped delivery of the
  `MSG` frames parsed from the same chunk. The runtime INFO decode is now contained (the bad update is
  skipped and surfaced via the error listener), mirroring the dispatch-containment principle from #97.
  Handshake INFO is still validated strictly and fails the connect on bad JSON.
- `[bugfix]` WebSocket transport: the frame decoder no longer re-slices the entire remaining receive buffer
  once per frame. A single read carrying many coalesced frames is now decoded in O(total bytes) instead of
  O(frames x bytes) by advancing a cursor and trimming once, improving throughput under bursty high-fanout
  traffic. Behavior (including the "leave an incomplete trailing frame buffered" contract) is unchanged.

### Documentation

- `[docs]` Added `TESTS.md` - a catalogue of every unit, integration, and Behat test with a one-line
  description of what it verifies - linked from the README's test baseline section.
- `[docs]` Added an `examples/` directory: one runnable, self-contained script per README example (42
  files), plus `scripts/run-examples.sh` which runs them all against dockerized NATS and reports
  pass/skip/fail - a gate that keeps the README examples honest. Linked from the README Usage section.
- `[docs]` Distributed Counter example now creates its backing stream with `allow_direct: true` (required
  because `counterValue()` reads via Direct Get); without it the documented example threw "no responders
  for $JS.API.DIRECT.GET". Prose updated accordingly.
- `[docs]` Each `examples/*.php` script now opens with a file-level intro docblock describing exactly what
  it does and which README section it mirrors.
- `[docs]` Every example heading in the README now carries a "Runnable example" pointer linking to the
  matching `examples/*.php` script, so each documented feature is one click from a runnable, verified file.
- `[docs]` `scripts/run-examples.sh` now defaults `NATS_NKEY_SEED` to the dev seed trusted by
  `build/nats/nkey.conf`, so `auth-standalone-nkey.php` runs as a real functional test in the dev stack
  instead of self-skipping. With this, all 42 examples pass against the full dockerized stack.
- `[docs]` CI now runs every example as a required gate (a dedicated `examples` job in
  `.github/workflows/ci.yml` that boots the full dockerized stack and runs `scripts/run-examples.sh`).
  The runner gained an `EXAMPLES_STRICT` mode (used by CI) that treats a skipped example as a failure, so
  the build fails unless every example actually executes and passes.

## [2.3.0] - 2026-06-13

### Security

- **Credential exposure via a configured `tlsContext` (#95).** Versions before 2.3.0 could transmit the
  CONNECT frame - which carries the configured credentials (token / user-password / JWT signature / NKey
  signature) - in **cleartext** when a `NatsOptions::$tlsContext` was supplied but `tlsRequired` was off,
  the DSN used the `nats://` scheme, and the server's INFO did not advertise `tls_required`. The TLS-required
  check ignored `tlsContext`, so the upgrade and the cleartext fail-safe were both skipped. Fixed: a
  configured `tlsContext` now forces the TLS upgrade (and fails fast if TLS cannot be established).
  **Upgrading is recommended for anyone using the `tlsContext` escape hatch.** See the Fixed entry below.

### Added

- `[feature]` Object Store: `ObjectStoreBucket::watch()` now accepts an optional `ObjectStoreWatchOptions`
  to select the delivery policy, mirroring the KeyValue watch matrix and the reference ObjectStore.Watch.
  With no options (`null`) the watcher stays updates-only (`deliver_policy=new`, unchanged). Passing an
  `ObjectStoreWatchOptions` instance opts into "snapshot then follow" - replay the current metadata of
  every existing object first, then live updates (`last_per_subject`, the reference default) - or full
  history (`includeHistory`) / explicit updates-only (`updatesOnly`). (#98)
- `[feature]` Services: a declared endpoint `schema` is now also surfaced in the standard `$SRV.INFO`
  response endpoint entries. ADR-32 stabilizes only PING/INFO/STATS, so spec-conformant tooling (nats CLI
  micro, nats.go) never queries the non-spec `$SRV.SCHEMA` verb; carrying the schema in INFO makes it
  discoverable. The `$SRV.SCHEMA` verb is retained for backward compatibility. (#101)

### Fixed

- `[bugfix]` Object Store: an object stored with empty/default metadata is now readable by the official
  NATS clients. Empty `metadata` was serialized as a JSON array (`"metadata":[]`), which the Go client
  rejects with "object-store meta information invalid" because it expects a `map`; the field is now omitted
  when empty (matching `omitempty`), restoring interoperability with the `nats` CLI / nats.go for the
  common default-metadata case. Verified live against the `nats` CLI. (#109)
- `[bugfix]` KeyValue: `watch()`'s `onCaughtUp` (end-of-initial-data) signal now fires on an empty or
  no-match bucket. Previously it could only fire from a delivered message reporting `num_pending = 0`, so
  with nothing to deliver it never fired and a caller blocking on it hung forever. The signal is now also
  derived from the created consumer's `num_pending` and fires immediately when the consumer starts with
  nothing pending. (#99)
- `[bugfix]` Protocol: the inbound MSG/HMSG frame bound is now coupled to the server's negotiated
  `max_payload` instead of a fixed 8 MiB. On a server with a raised `max_payload` (e.g. 16/32/64 MiB), a
  legitimately large message larger than 8 MiB was rejected as an oversized frame - throwing a
  `ProtocolException` that the connection turned into a reconnect, so the message was effectively
  undeliverable. The parser bound is raised from INFO (`max_payload` + a header-block margin, never below
  the historical 8 MiB), with a generous 64 MiB fallback when `max_payload` is unknown. (#94)
- `[bugfix]` Services: the endpoint success path no longer lets a `json_encode` failure escape the shared
  dispatch loop. A handler returning a value that cannot be JSON-encoded (binary / non-UTF-8 data, NAN/INF)
  previously threw a `JsonException` out of the subscription callback, aborting delivery for every
  subscription on the connection. The response publish is now guarded: an encode failure is recorded and
  answered with a controlled `HANDLER_ERROR`/500 reply (mirroring the handler-exception path), so one
  endpoint returning binary data can no longer take down the whole client's dispatch. (#97)
- `[bugfix]` KeyValue: `history()` no longer uses the throwing `messageMetadata()` path. A delivery
  lacking a parseable `$JS.ACK` reply subject (a control / non-conformant frame) is now skipped instead of
  throwing out of the shared dispatch loop - which would tear down delivery for every subscription on the
  connection (the same class fixed for `watch()` in #90) - and is no longer recorded as a bogus history
  entry. (#96)
- `[bugfix]` TLS: a configured `NatsOptions::$tlsContext` now correctly forces the TLS upgrade, matching
  its documented "treated as TLS-required" contract. Previously `requiresTls()` ignored `tlsContext`, so
  a `tlsContext`-only configuration over a `nats://` DSN to a server that did not advertise `tls_required`
  connected in plaintext and wrote CONNECT (carrying credentials) in cleartext. The credentials fail-safe
  now also covers this path, so a `tlsContext` whose handshake cannot establish TLS fails fast instead of
  leaking credentials. (#95)
- `[bugfix]` WebSocket: a corrupt permessage-deflate frame no longer emits an uncaught native `E_WARNING`
  from `inflate_add()`/`deflate_add()` before the typed `ProtocolException`. The warning is now suppressed
  (the return-value check already raises `ProtocolException`), so apps that promote warnings to exceptions
  get the intended `ProtocolException` instead of a generic `ErrorException` leaking from the codec. (#100)

### Documentation

- `[docs]` README "Reconnect Behavior" no longer wrongly states that publishes during reconnect are lost.
  It now documents the outbound reconnect buffer (publishes are buffered up to `reconnectBufferSize`,
  default 8 MiB, and flushed on reconnect; rejected only when the buffer is full, buffering is disabled, or
  the connection is closed/not reconnecting), with test citations. (#102)
- `[docs]` README "Configuration Option Mapping" table now lists the 11 previously-omitted `NatsOptions`
  fields - `connectionListener`, `errorListener`, `jwtProvider`, `tokenProvider`, `reconnectBufferSize`,
  `tlsContext`, `randomizeServers`, `retryOnFailedInitialConnect`, `webSocketHeaders`,
  `webSocketCompression`, `logger` - with types/defaults. `NatsOptionsTest::testDefaultsMatchDocumentedValues`
  now asserts these defaults too, keeping the table's "asserted by" claim accurate. (#103)
- `[docs]` README: new "WebSocket Transport" section (with an Index entry) showing how to wire
  `WebSocketTransport`, the `ws://` / `wss://` expectations, and the `webSocketHeaders` /
  `webSocketCompression` options. (#104)
- `[docs]` README: the Observability note now documents the typed `connectionListener` /
  `errorListener` closures, not just the PSR-3 logger. (#105)
- `[docs]` README: added a standalone-NKey authentication example (nkey + nonceSigner, no JWT) to the
  Authentication Options block. (#106)
- `[docs]` PHPDoc: `KeyWatchOptions` and `KeyValueBucket::watch()` now make clear that the
  last-per-subject "snapshot then follow" default applies only when a `KeyWatchOptions` instance is
  supplied; `watch()` called with `$options = null` is updates-only and replays nothing. (#107)
- `[docs]` PHPDoc: `ObjectInfo::$digest` is no longer described as "Server-provided" - it is the content
  digest recorded by the writing client and verified on read. (#108)
- `[docs]` Added a runnable performance baseline script (`scripts/benchmark.php`, request/reply + publish
  throughput) and a sample-results table in the README's Performance section.

## [2.2.0] - 2026-06-10

### Added

- `[feature]` Server-version awareness for version-gated features. Each feature's minimum NATS version
  is documented (PHPDoc `Requires NATS X.Y+` notes + a compatibility table in the README) and exposed
  programmatically via the new `IDCT\NATS\JetStream\FeatureSupport` registry
  (`FeatureSupport::requiredVersion('allow_atomic')` -> `"2.12"`).
- `[feature]` New `IDCT\NATS\Exception\UnsupportedFeatureException` (a subclass of `JetStreamException`).
  When a JetStream request fails because the connected server is too old for a feature (the server
  rejects the config field with `unknown field "X"`), the client now raises this typed exception
  carrying the feature, the required version, and the server's reported version - instead of an opaque
  error. The detection is **reactive** (derived from the server's own response on failure); there is no
  per-request version probe. `JetStreamException` is no longer `final` so it can be specialized
  (existing `catch (JetStreamException)` handlers are unaffected).

## [2.1.1] - 2026-06-10

Verification pass for the 2.1.0 roadmap features against a live NATS 2.12.9 server.

### Fixed

- `[bugfix]` Atomic batch publish (#8): the stream-config field is **`allow_atomic`** - the server
  rejects the previously-documented `allow_atomic_publish` with `unknown field`. Corrected the
  `batch()`/`BatchPublisher` docblocks (the `BatchPublisher` code itself was already correct and is now
  verified end-to-end: a 3-message batch commits 3/3 with the `batch`/`count` ack parsed).

### Added

- Live integration tests for atomic batch publish (#8) and batched/multi Direct Get (#13), and a
  connection-level regression test for the fragmented-INFO handshake (#2, the `trim($chunk)` bug fixed
  in v1.0.1 previously had no test). Full integration suite (76 tests) passes against NATS 2.12.9.

## [2.1.0] - 2026-06-10

NATS 2.11/2.12 client feature support (roadmap milestone, GitHub issues #4-#14). All changes are
backward compatible (new optional parameters / new methods); the one behavior change (#5 delete
markers) is bug-driven and flagged `[bugfix]`, so this is a minor release.

### Changed

- `[bugfix]` Honor JetStream subject delete-markers (`Nats-Marker-Reason`: MaxAge/Remove/Purge, ADR-43,
  issue #5). A server-written delete-marker is now treated as a tombstone rather than a live value:
  `KeyValueBucket::get()` returns a `PURGE` entry with a null value (was an empty-string `PUT`),
  `getAll()` omits the key, `watch()` emits a tombstone, and `ObjectStoreBucket::watch()`/`info()` skip
  the marker. **Behavior change** (flagged `bc-break` on the issue, but bug-driven so versioned as a
  bugfix): only reachable when a stream has `subject_delete_marker_ttl` set, which this client now also
  forwards as a create option.

### Added

- `[feature]` Batched / multi Direct Get (ADR-31, issue #13). New `directGetBatch()` collects a
  multi-response Direct Get stream (terminated by a 204 EOB or `Nats-Num-Pending: 0`), and
  `directGetLastForSubjects()` fetches the latest message for many subjects in one request via
  `multi_last`. Additive - the existing per-subject bulk paths (`getAll()`/`list()`) are unchanged
  pending live verification on a 2.11+ server.
- `[feature]` Pull-consumer priority groups and richer pull options (ADR-42, issue #7).
  `fetchBatch()`/`fetchNext()` accept a `$pull` array (`group`, `id`, `min_pending`,
  `min_ack_pending`, `priority`, `max_bytes`, `no_wait`); `PullConsumerIterator` gains
  `setGroup()`/`setPriority()`/`setMinPending()`/`setMinAckPending()`/`setMaxBytes()`/`setNoWait()`
  and transparently captures the `Nats-Pin-Id` and re-pins on a 423 stale-pin status. New
  `unpinConsumer()` (CONSUMER.UNPIN) and `pinIdOf()`; consumer-create validates `priority_groups`/
  `priority_policy`.
- `[feature]` Atomic (all-or-nothing) batch publish (ADR-50, issue #8). `JetStreamContext::batch()`
  returns a `BatchPublisher`: `add()` stages messages and `commit()` sends them with a shared
  `Nats-Batch-Id`, an incrementing `Nats-Batch-Sequence`, and `Nats-Batch-Commit: 1` on the final
  message, returning a single PubAck exposing the committed `batchCount`/`batchId`. Capped at 1000
  messages; an aborted batch surfaces as a `JetStreamException`. Requires `allow_atomic_publish` on
  the stream.
- `[feature]` Multi-subject consumer filters (issue #10, NATS 2.10+). The consumer-create methods now
  accept a `filter_subjects` array (via options), validated client-side and mutually exclusive with the
  singular filter subject (combining the two is rejected with a clear error instead of an opaque server
  rejection).
- `[feature]` Distributed counter CRDT (ADR-49, issue #9). `JetStreamContext::incrementCounter()`
  publishes a `Nats-Incr` delta (signed/unsigned integer string) and returns the new total;
  `counterValue()` reads the current value via Direct Get ("0" when absent). Values are handled as
  strings (decoded with `JSON_BIGINT_AS_STRING`) so arbitrary-precision counters are not truncated.
  The target stream must be created with `allow_msg_counter` enabled.
- `[feature]` `JetStreamContext::publish()` now accepts optional message headers - a generic
  `array $headers`, a `$msgId` (`Nats-Msg-Id`) for server-side de-duplication within the stream's
  `duplicate_window` (issue #11), and a per-message `$ttl` (`Nats-TTL`; requires `allow_msg_ttl` on
  the stream - issue #4). `KeyValueBucket::put()` takes an optional per-key `$ttl`, and
  `delete()`/`purge()` take an optional tombstone TTL. TTL values (integer seconds, a Go duration
  string, or "never") are validated client-side via the new `MessageTtl` helper.
- `[feature]` Recurring and cron scheduled publishing (ADR-51, issue #6). `Schedule::every()` builds
  an `@every <interval>` expression (from an integer number of seconds or a Go-style duration string)
  and `Schedule::cron()` validates/returns a 6-field (seconds-resolution) cron expression.
  `Schedule::predefined()` returns a predefined alias (`@daily`, `@hourly`, ...).
  `JetStreamContext::publishScheduled()` now accepts `@at` (with `Z` or a numeric RFC3339 offset),
  `@every`, cron, and the predefined aliases (previously only `@at` with `Z`) and emits the optional
  `Nats-Schedule-Source`, `Nats-Schedule-Time-Zone` (cron/alias only, rejected otherwise), and
  `Nats-Schedule-Rollup: sub` headers alongside the existing
  `Nats-Schedule`/`-Target`/`-TTL`. The target stream must be created with `allow_msg_schedules`
  enabled (e.g. `createStream(..., ['allow_msg_schedules' => true])`).

## [2.0.0] - 2026-06-07

Findings from a deep review against a live NATS 2.12 server (README correctness,
real-server behavior, bugs, and performance). Object Store interoperability with
the `nats` CLI, idle-connection heartbeat survival, and request-timeout recovery
were all verified working and are unchanged.

### Fixed

- `[feature]` Added `flush()` (on `NatsClient`/`NatsConnection`): sends a PING and waits for the
  server's PONG, confirming the server has processed everything written so far (e.g. a SUBSCRIBE
  before publishing a dependent request). Bounded by the request timeout.
- `[feature]` Service endpoints accept optional per-endpoint `metadata` (`addEndpoint(..., metadata:)`),
  advertised in the `$SRV.INFO` response per the NATS micro spec.
- `[bugfix]` The protocol parser now rejects a size/sid token that would overflow a PHP int (which
  `(int)` silently saturates to `PHP_INT_MAX`) as a `ProtocolException`.
- `[bugfix]` `NkeySeedSigner` now zeroes the raw seed and key-pair buffers (`sodium_memzero`) once the
  Ed25519 key is derived; `ProtocolCodec` fails fast if a configured nkey does not match the seed
  signer's public key. The service `started` timestamp now carries sub-second precision.
- `[bugfix]` `ObjectStoreBucket::putStream()` no longer recopies the buffer tail per chunk (O(n^2)
  for a producer block much larger than `chunkSize`); it advances a read offset and compacts once per
  block. The constructor now rejects a non-positive `chunkSize` (which made `put()`/`putStream()` loop
  forever) with a `JetStreamException`.
- `[bugfix]` Object Store `info()`/`get()`/`list()` now populate `ObjectInfo::revision` from the
  record's stream sequence (the `Nats-Sequence` Direct Get header, or the `seq` of the STREAM.MSG.GET
  fallback) instead of always leaving it null.
- `[bugfix]` KeyValue/Object Store bucket names are now validated (`^[A-Za-z0-9_-]+$`); a name with
  dots or wildcards would otherwise mis-scope the backing stream subjects.
- `[bugfix]` JetStream `publish()`/`publishScheduled()` now translate a no-responders reply into a
  `JetStreamException` (code 503) - e.g. publishing to a subject not bound to any stream - so a
  `catch (JetStreamException)` no longer misses it as a bare `NatsException`.
- `[bugfix]` `drain()` now always closes the socket and clears state even if a fatal frame surfaces
  mid-flush, instead of escaping the flush loop and leaving the connection wedged in `Draining`.
- `[bugfix]` Reconnect no longer deadlocks when a subscription handler publishes during recovery.
  Subscription-replay (`drainImmediateServerFrames`) previously delivered buffered messages to user
  callbacks while still inside the reconnect critical section; a callback that published and hit a
  write failure re-entered `recoverConnection()` and awaited the in-progress reconnect, hanging the
  recovery fiber. Buffered messages are now delivered after recovery completes (outside the critical
  section), so such a callback starts a fresh recovery instead of deadlocking.
- `[bugfix]` Microservice endpoint error replies now carry the NATS micro-spec `Nats-Service-Error`
  and `Nats-Service-Error-Code` reply headers (400 for validation, 500 for handler errors), so a
  generic client (Go `micro`, `nats` CLI) detects the failure by header instead of treating the
  header-less JSON error body as success. The description is collapsed to a single line so a crafted
  message cannot break header framing; the JSON error body is unchanged.
- `[bugfix]` KeyValue `getAll()` now paginates the STREAM.INFO subjects map (via `offset`) instead
  of reading a single page, so a bucket with more keys than the server's subjects-map cap is no longer
  silently truncated (mirroring Object Store `list()`), and it now throws on a STREAM.INFO API error
  instead of swallowing it into an empty result.
- `[bugfix]` Single-record Direct Get reads now fall back to the leader `STREAM.MSG.GET` path
  when Direct Get is unavailable (a stream with `allow_direct` disabled, or an older server). The
  no-responders error is translated to a clear `JetStreamException` (code 503); KeyValue `get()` and
  Object Store `info()`/`get()` (single-chunk fast path) then retry on the leader, so reads keep
  working on interop buckets (e.g. created by the `nats` CLI without `allow_direct`) instead of
  surfacing an opaque error.
- `[bugfix]` Ordered-consumer gap detection and `streamSequenceOf()` (used for KV/Object Store
  revision) now parse the 11-token domain-qualified ACK reply subject
  (`$JS.ACK.<domain>.<account>.<stream>...` without the trailing random token), not just the 9- and
  12-token forms. Previously the sequence fell through to null on JetStream-domain/leaf deployments,
  silently disabling gap detection and revision tracking there.
- `[bugfix]` The plaintext-credentials fail-safe now also covers the handshake-first TLS path. The
  guard that refuses to write CONNECT (which carries jwt/sig/nkey/user/pass/token) over a still-plain
  socket was gated on the non-handshake-first branch, so `tlsHandshakeFirst=true` combined with no TLS
  materials (and a `nats://` DSN) while the server's INFO advertised `tls_required` could leak
  credentials in cleartext. The fail-fast now runs whenever TLS is required and the handshake did not
  establish it, regardless of `tlsHandshakeFirst`.
- `[bugfix]` A JetStream flow-control STALL heartbeat is now answered. The server leaves the message
  reply empty for a stall and puts the flow-control reply subject in the `Nats-Consumer-Stalled`
  header value; the client previously detected the stall but published to the empty reply, so the
  ack never reached the server and a throttled ordered/flow-controlled consumer could stall
  indefinitely with no error surfaced. The normal `$JS.FC.` flow-control-request reply path is
  unchanged.
- `[bugfix]` Subscription dispatch is now non-reentrant per SID. If a handler awaits on the
  connection (e.g. an ordered consumer recreating itself during gap recovery), a heartbeat tick
  or a nested `request()` self-pump could previously re-enter the per-SID drain and deliver that
  subscription's next message on top of the still-suspended handler - corrupting ordered-consumer
  recovery state (stale by-reference sequence/consumer-name -> duplicate `deleteConsumer`/recreate)
  and causing overlapping/duplicate delivery. Delivery for a SID in flight is now deferred until
  the suspended handler returns (FIFO preserved); other SIDs stay deliverable so nested requests
  still complete.
- `[bugfix]` The CONNECT frame now advertises the resolved client library version (from the
  installed Composer package, with a constant fallback) instead of the stale hardcoded
  `0.1.0-dev`, so server `connz`/monitoring attributes traffic to the correct version.
- `[bugfix]` Header publishes (`publishWithHeaders()`, KV/Object Store metadata writes) now
  build and CR/LF-validate the header wire block once and reuse it for sizing and each write
  attempt, instead of re-running `toWireBlock()` two or three times per publish.
- `[bugfix]` The per-chunk subscription drain no longer rescans every subscription that has
  ever received a message: a drained (or undeliverable) per-SID queue is now released, so the
  drain stays proportional to the subscriptions with pending messages. This also fixed a latent
  coupling where the request UNSUB cleanup was gated on the (now-released) pending queue.
- `[bugfix]` Object Store `get()`/`getToCallback()` now fetch a single-chunk object with one
  Direct Get on its chunk subject, instead of creating, pulling from, and deleting a transient
  ephemeral consumer - turning the common small-object download from 4 round-trips into 1 (plus
  the metadata read). Multi-chunk objects still use the batched pull-consumer path.
- `[bugfix]` Object Store `put()` and `delete()` now run the previous-revision lookup
  concurrently with the chunk upload / tombstone publish, awaiting it only just before the
  best-effort chunk purge it feeds. Previously the lookup was a serial round-trip on the
  critical path before the first byte was written, roughly doubling small-object write
  latency. The lookup is issued at the same coroutine depth as the upload, so request
  ordering stays deterministic.
- `[bugfix]` Ephemeral push consumers (KeyValue/Object Store `watch()`, ordered consumer)
  now set an `inactive_threshold`, so the server reaps them once the subscription ends
  instead of leaking server-side consumers when a long-running app re-subscribes. An active
  subscription keeps the consumer alive; callers may override the threshold.
- `[bugfix]` `SubscriptionQueue` now bounds its polling backlog with
  `maxPendingMessagesPerSubscription` and the configured slow-consumer policy. Previously
  the connection's per-chunk drain emptied its (capped) queue into the unbounded polling
  queue, so a queue consumed slower than it was fed could grow until OOM.
- `[bugfix]` Object Store `list()` now paginates the meta-subject enumeration (via the
  STREAM.INFO `offset`) instead of reading a single page, so a bucket with more objects
  than the server's subjects-map cap is no longer silently truncated. The loop terminates
  on the first empty/duplicate page, so it is safe even against a server that ignores
  `offset`.
- `[bugfix]` `NatsHeaders::toWireBlock()` now rejects an empty/blank header name or one
  containing whitespace or a colon (previously only CR/LF were rejected, so a bad name
  silently produced a malformed/mutated block), and trims surrounding whitespace from
  values so they round-trip symmetrically with decode (which already trims).
- `[bugfix]` Object Store digest verification now compares the decoded digest *bytes*
  (tolerating missing base64url padding) with `hash_equals()`, instead of a string compare
  that spuriously rejected a byte-identical object whose metadata used unpadded base64url
  (some non-Go clients).
- `[bugfix]` KeyValue `get()`/`update()`/`delete()`/`purge()`/`getAll()` now wrap a
  malformed (non-JSON) reply in a `JetStreamException` instead of leaking a raw
  `JsonException`, consistent with `put()` and the rest of the API.
- `[bugfix]` The protocol parser now bounds an unterminated control line (no CRLF) to 1 MiB
  and raises a `ProtocolException` instead of buffering it without limit. `maxFrameSize`
  only bounded MSG/HMSG payloads (parsed after their control line completes), so a peer
  streaming bytes without a CRLF could drive the client to OOM.
- `[bugfix]` `Service::start()` is now atomic: if a subscribe fails partway, it rolls back
  the subscriptions already made and rethrows, instead of leaving the service
  half-initialized with the idempotency guard then masking a retried `start()` as a no-op.
  A separate `started` flag tracks completion.
- `[bugfix]` Microservice request observers now receive the terminal `request_end` event
  on the schema-validation rejection path too (previously only `request_start` ->
  `request_error` fired), so observer spans/timers/gauges are not leaked for rejected
  (often hostile) traffic.
- `[bugfix]` `NatsClient::service()` now validates the service name
  (`^[A-Za-z0-9_-]+$`) and requires a semantic version, failing fast instead of crashing
  `start()` mid-loop or over-subscribing to discovery subjects when the name contains a
  dot/space/wildcard.
- `[bugfix]` `request()` (and every JetStream/KV/Object Store call built on it) no longer
  throws a spurious `TimeoutException` when the reply is delivered in the same event-loop
  tick the deadline fires. The wait loop now checks for completion before the deadline, so
  a reply that lands as the timeout expires is returned instead of discarded.
- `[bugfix]` Ordered-consumer gap recovery now contains a failed consumer recreate
  (pruned/deleted stream, leadership change, transient timeout) instead of throwing out of
  the shared subscription dispatch loop and aborting delivery for every other subscription
  on the connection.
- `[bugfix]` `PullConsumerIterator` infinite mode (`setIterations(null)`) now survives a
  transient `409` (`Exceeded MaxAckPending`, `Leadership Change`, `Server Shutdown`,
  `Exceeded MaxWaiting`) and keeps polling, instead of treating every non-404/408 status
  as terminal and silently exiting forever. A terminal `409 Consumer Deleted` still stops
  the loop, and finite mode is unchanged.
- `[bugfix]` `drain()` no longer busy-spins (100% CPU) or hangs when the server never
  sends the flush PONG. The flush loop now yields between empty reads so its deadline can
  fire; previously a synchronous 0-frame read starved the event loop, so the
  `TimeoutCancellation` could never fire and `drain()` never returned.
- `[bugfix]` `drain()` no longer resurrects the connection on a read failure mid-flush. A
  peer close during drain previously triggered `recoverConnection()` - reconnecting and
  re-SUBscribing the very subscriptions `drain()` had just removed (and possibly
  re-delivering messages). `processIncoming()` now skips recovery while the connection is
  `Draining` and treats the read failure as end-of-flush.
- `[bugfix]` `CredentialsParser` now parses real `nsc`-generated `.creds` files. The
  marker regex required exactly five dashes on both the BEGIN and END lines, but the
  NATS toolchain emits five dashes on BEGIN and **six** on END, so
  `CredentialsParser::fromFile()` threw `Credentials file does not contain a NATS USER
  JWT block` on essentially every genuine credentials file - making the documented
  JWT-via-`.creds` auth path unusable. Both markers now accept five-or-more dashes.
- `[bugfix]` Object Store now stores a 0-byte object with `chunks=0` and publishes no
  chunk message, matching the official Object Store layout; previously it wrote one
  empty chunk and recorded `chunks=1`. `get()` of an empty object also returns
  immediately instead of blocking until the download batch expiry waiting for a chunk
  that never arrives.
- `[bugfix]` Object Store `get()` and `getToCallback()` now return `null` for a deleted
  (tombstoned) object, consistent with a missing object and the official not-found
  semantics; the tombstone metadata remains observable via `info()`. Previously `get()`
  returned an `ObjectData` with `null` data and `getToCallback()` returned the
  `ObjectInfo`.
- `[bugfix]` Microservice handler errors no longer leak the raw exception message to the
  requester: the reply carries a generic `Internal server error` under the
  `HANDLER_ERROR` code, while the full detail stays server-side (endpoint `lastError`,
  `$SRV.STATS`, and the `request_error` observer event).
- `[bugfix]` Service `$SRV.STATS` no longer emits the non-spec `requests`/`errors`
  aliases; only the spec-compliant `num_requests`/`num_errors` remain.
- `[bugfix]` Connections now disable Nagle's algorithm (`TCP_NODELAY`). NATS is a
  small-message request/reply protocol, and Nagle combined with delayed ACKs added
  roughly 40 ms of latency per round trip; local request/reply throughput improved
  about 16x in a single-process benchmark (~22 to ~365 req/s) after this change.
- `[bugfix]` Ordered consumers (`subscribeOrderedConsumer()`) now deliver in order,
  gap-free, and without duplicates. Gap detection was based on the stream sequence,
  which is non-contiguous for a filtered consumer, so every filtered delivery looked
  like a gap; and on a gap the out-of-order message was forwarded and the expected
  sequence advanced past it, causing duplicate/out-of-order delivery and a cascading
  consumer delete+recreate storm. Detection now uses the JetStream consumer
  (delivery) sequence, the out-of-order message is discarded, and the consumer is
  recreated from the last in-order stream sequence (resuming from the next available
  message if the restart point was pruned).
- `[bugfix]` `NatsOptions` now rejects genuinely-invalid configuration at construction
  (non-positive `connectTimeoutMs`/`requestTimeoutMs`, `maxPendingMessagesPerSubscription`
  below 1, and negative reconnect/`maxPingsOut` values) with an `InvalidArgumentException`,
  instead of misbehaving later. Legitimate edge values stay valid: `pingIntervalSeconds`
  `<= 0` disables the heartbeat, `maxPingsOut` 0 is allowed, and an empty `servers` list
  falls back to the default - so this is input validation, not a breaking change.
- `[bugfix]` KeyValue keys with a leading, trailing, or consecutive dot (which produce a
  malformed `$KV.<bucket>.<key>` subject) are now rejected up front; dots, colons and
  slashes elsewhere in a key remain valid.
- `[bugfix]` Object Store `put()` now pipelines chunk publishes in bounded in-flight
  windows instead of awaiting one PubAck round-trip per chunk, so large-object uploads
  are no longer strictly round-trip-bound. PUB frames are written to the single
  connection in chunk order, so stream order (and download reassembly) is preserved.
- `[bugfix]` Single-record reads - KeyValue `get()` and Object Store `info()` (and the
  metadata read behind `get()`/`getToCallback()`) - now use the Direct Get API (served by
  any replica) instead of leader-only `STREAM.MSG.GET`, consistent with `getAll()`/`list()`.
  On clustered/replicated streams this stops concentrating reads on the stream leader. (The
  internal put/delete cleanup lookup stays on `STREAM.MSG.GET` for deterministic ordering.)
- `[bugfix]` KeyValue `getAll()` and Object Store `list()` now read the latest record
  per key/object via the Direct Get API issued concurrently, instead of N+1 sequential
  leader-only `STREAM.MSG.GET` reads. For large buckets this stops hammering the stream
  leader and collapses O(keys) serial round-trips into roughly one round-trip of
  wall-clock. (Concurrent request/reply on a single connection is covered by a new
  integration test.)
- `[bugfix]` `publish()` and `publishScheduled()` now wrap a malformed (non-JSON)
  acknowledgment in a `JetStreamException` instead of leaking a raw `JsonException`,
  consistent with the other JetStream API calls.
- `[bugfix]` Direct Get now rejects an unrecognized response (no status line and no
  `Nats-Stream`/`Nats-Sequence` headers) with a `JetStreamException` instead of
  returning a garbage body, guarding against a non-conformant server/proxy.
- `[bugfix]` KeyValue `watch()` now delivers updates through a JetStream push consumer
  (`deliver_policy=new`, ack-free) so each entry carries its `revision` (the stream
  sequence). Previously it used a plain core subscription and always reported
  `revision=null`, so a watcher could never feed an entry back into `update()`/CAS.
  Live-updates-only semantics are unchanged.
- `[feature]` `JetStreamContext::streamSequenceOf()` returns the stream sequence of a
  JetStream-delivered message (from its `$JS.ACK` reply).
- `[feature]` `ObjectStoreBucket::putStream()` uploads an object from a producer callback
  without holding the whole payload in memory (the streaming counterpart to
  `getToCallback()`): blocks of any size are re-chunked to `chunkSize`, published in bounded
  in-flight windows, and the SHA-256 digest is computed incrementally.
- `[feature]` Object Store `watch()` now delivers updates through a JetStream push consumer
  (consistent with KeyValue `watch()`) and exposes each update's stream sequence via the new
  `ObjectInfo::$revision` field. Previously it used a plain core subscription that carried no
  sequence/revision. Live-updates-only semantics (`deliver_policy=new`, ack-free) are
  unchanged; `$revision` is `null` on `ObjectInfo`s from `get()`/`info()`/`list()`.
- `[bugfix]` `Service::stop()` now tolerates a closed/lost connection: it unsubscribes
  each endpoint best-effort and always clears its subscription state, instead of
  aborting on the first failure (which leaked the remaining subscriptions and broke a
  later `start()` restart).
- `[bugfix]` `Service::addEndpoint()` now rejects a duplicate subject with an
  `InvalidArgumentException` instead of silently overwriting the earlier endpoint and
  handler (which also under-reported them in INFO/SCHEMA/STATS).
- `[bugfix]` `Service::run()` now stops when the connection is unrecoverable (closed
  for good) and backs off interruptibly, instead of busy-spinning at ~50 Hz silently
  swallowing the error.
- `[bugfix]` The microservice discovery handler now swallows an encode/publish failure
  (e.g. invalid-UTF-8 metadata) instead of throwing out of the shared dispatch loop,
  which would abort delivery of buffered frames for other subscriptions.
- `[feature]` `NatsClient::state()` exposes the current connection state.
- `[feature]` `SubscriptionQueue::unsubscribe()` / `close()` cancel the queue's own
  subscription (convenience for `$client->unsubscribe($queue->sid)`).
- `[feature]` `AmpSocketTransport` now accepts `nats://` DSNs directly (self-normalizing
  to `tcp://`), so the transport is usable standalone, not only via the connection layer.
- `[bugfix]` Object Store downloads now use a no-ack (`ack_policy=none`) consumer. The
  read-only download previously used an explicit-ack consumer and acked each chunk; on
  a slow link an ack stalling past `ack_wait` triggered redelivery, which re-hashed a
  chunk and produced a spurious digest mismatch.
- `[bugfix]` Object Store downloads now fail on a truncated transfer (fewer chunks than
  the metadata declares) via a digest-independent completeness check, instead of
  silently returning a partial object when the metadata carries no digest.
- `[bugfix]` Object Store `watch()` now tolerates a malformed metadata payload (skips
  it) instead of throwing out of the dispatch loop, which would abort delivery of
  buffered frames for other subscriptions.
- `[bugfix]` `listStreams()` and `listConsumers()` now paginate through the JetStream
  LIST API (`offset`/`total`). Previously they read only the first page, silently
  truncating accounts with more than the server page size (256) of streams, or a
  stream with more than 256 consumers.
- `[bugfix]` `PullConsumerIterator` infinite mode (`setIterations(null)`) now keeps
  polling past routine empty windows (404/408) instead of terminating on the first
  idle gap, so a long-running worker is no longer killed by a quiet period. Terminal
  errors (e.g. 409 consumer deleted) still stop the loop, and finite mode is unchanged.
- `[bugfix]` The heartbeat watchdog now resets the outstanding-ping counter only when
  an actual PONG is received, not on any inbound bytes. Previously a server that
  stopped answering PINGs but kept trickling data (or a proxy replaying buffered data)
  never tripped `maxPingsOut`, defeating dead-link detection on busy connections.
- `[bugfix]` `drain()` now waits for the server's PONG (bounded by a deadline) before
  closing, instead of bailing on a transient partial/empty read. A larger message
  split across socket reads no longer cuts the flush short and drops in-flight
  deliveries.
- `[bugfix]` `SubscriptionQueue::fetchAll()` no longer returns early on a transient
  empty read (e.g. the heartbeat self-read briefly owning the socket) while its
  configured timeout window still has time remaining.
- `[bugfix]` `recoverConnection()` now coalesces concurrent reconnect attempts. A
  suspended ping-timer callback resuming while the read path already began recovering
  can no longer launch a second reconnect that races on the parser, state, and socket.
- `[bugfix]` The protocol parser now rejects malformed frames instead of silently
  misframing the stream: non-numeric or negative MSG/HMSG sizes and sids, and HMSG
  header bytes exceeding total bytes, raise a `ProtocolException`. A parse failure now
  resyncs past the offending bytes instead of leaving them buffered to re-throw on
  every subsequent read, and `processIncoming()` treats an unparseable stream as a
  transport failure (reconnect) rather than letting the exception escape the read loop.
- `[bugfix]` The client no longer transmits credentials in plaintext to a TLS-required
  server. When the server advertises `tls_required` (or the option/`tls://` scheme
  requires TLS) but no TLS materials were configured at connect time, the previous
  code performed a no-op "upgrade" and then wrote CONNECT (token/user/pass/JWT/sig)
  over the still-plaintext socket, hanging until the handshake deadline. The client
  now fails fast with a clear error and never writes CONNECT before TLS is active.
- `[bugfix]` A graceful peer close (socket EOF) now triggers reconnect from the read
  path. `readLine()` previously collapsed the EOF `null` into an empty string, which
  the connection treated as "no data this tick", so a server restart / idle-timeout /
  load-balancer reap left the client believing it was connected to a dead socket
  (never recovering when pings are disabled, recovering only after ~90s otherwise).
  Transports now signal EOF via a `TransportClosedException`, which `processIncoming()`
  and the heartbeat self-read escalate to `recoverConnection()`.
- `[bugfix]` `SubscriptionQueue::fetch()`, `next()` (with no/zero/negative timeout),
  and `fetchAll()` (with no timeout) no longer block the calling fiber forever on an
  idle subject against a real socket. Each now bounds its single poll with a small
  cancellation, honoring the documented non-blocking contract.
- `[bugfix]` `Service::run()` now passes its cancellation into `processIncoming()`,
  not only the outer `await()`. Previously a timed/cancelled run loop left the idle
  socket read running detached, wedging the shared connection (every later read
  short-circuited and the heartbeat stalled). The read is now torn down on cancel.
- `[bugfix]` `getStreamMessage()` no longer returns an empty payload when the stored
  body is the single character `0`. The decoded body was passed through a falsy
  fallback, so a legitimate `"0"` payload was replaced with an empty string.
- `[bugfix]` `getStreamMessage()` now preserves headers stored with the message.
  Previously the stored header block was dropped and the returned message had no
  headers.
- `[bugfix]` The heartbeat keep-alive read now delivers any application message it
  happens to read while consuming the server reply, instead of leaving it buffered
  until the next manual read. This removes a rare case where a reply could be
  delayed until its own timeout.
- `[bugfix]` Microservice endpoints now default to a shared queue group (`q`) so
  multiple instances of the same service load-balance requests, matching the NATS
  micro specification. Previously every instance handled every request, which
  duplicated side effects and work across instances. **Behavior change:** with more
  than one instance, each request is now handled by exactly one of them. Pass `null`
  or `''` as the endpoint queue group to opt out and fan out to all instances.
  (Reclassified from a breaking change to a bugfix because the previous behavior
  defeated the framework's scaling model.)

### Changed

- `[feature]` Faster Object Store downloads: object chunks are pulled in bounded
  batches rather than one request/reply round-trip per chunk, which significantly
  reduces latency for large, multi-chunk objects while keeping peak memory bounded.
  Digest verification, in-order delivery, the chunk-by-chunk `getToCallback()`
  contract, and `nats` CLI interoperability are unchanged.

### Documentation

- `[docs]` Corrected the Performance Benchmark Recipe, which previously stalled after
  roughly 50 requests because the responder consumed only one transport chunk per
  request. The recipe now drives the responder with a single continuous read loop,
  and the `processIncoming()` single-chunk semantics are spelled out.
- `[docs]` Corrected the Scheduled Publish example. It now creates the backing stream
  with `allow_msg_schedules` (and `allow_msg_ttl` when a schedule TTL is used) so the
  example runs as written; without those flags the server rejects the publish.
- `[docs]` Renamed the "Stream Message Direct Get" section to "Stream Message Get" and
  clarified that `getStreamMessage()` uses the standard stream message get API (not
  the JetStream direct-get API) and preserves the stored body and headers.
