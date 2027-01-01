<?php

declare(strict_types=1);

namespace IDCT\NATS\Connection;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\Enum\InboxRetirement;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Core\Inbox;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Core\Subject;
use IDCT\NATS\Exception\AuthenticationException;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Exception\NatsThrowable;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Exception\SlowConsumerException;
use IDCT\NATS\Exception\SubscriptionLimitException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Protocol\Enum\ProtocolFrameType;
use IDCT\NATS\Protocol\ProtocolCodec;
use IDCT\NATS\Protocol\ProtocolFrame;
use IDCT\NATS\Protocol\ProtocolParser;
use IDCT\NATS\Protocol\ServerInfo;
use IDCT\NATS\Transport\CancellableDialTransportInterface;
use IDCT\NATS\Transport\PeerCloseAwareTransportInterface;
use IDCT\NATS\Transport\TlsAwareTransportInterface;
use IDCT\NATS\Transport\TransportClosedException;
use IDCT\NATS\Transport\TransportInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Revolt\EventLoop;
use SplQueue;

use function Amp\async;
use function Amp\delay;
use function Amp\Future\awaitAny;
use function Amp\Future\awaitFirst;

/**
 * Manages low-level NATS protocol connection lifecycle and frame processing.
 */
final class NatsConnection
{
    /** Cap on the validated-subject memo (#136); hitting it resets the memo to stay bounded. */
    private const VALIDATED_SUBJECTS_MAX = 512;

    /**
     * Max bytes per coalesced publish segment in {@see publishHeaderBlock()} (#138). Frames are
     * concatenated up to this cap and flushed as one transport write, bounding peak buffer memory
     * (a 1000 x 1MB batch must not concatenate into a ~1GB string). A single frame larger than the
     * cap is written alone - frames cannot be split.
     */
    private const PUBLISH_BLOCK_SEGMENT_BYTES = 512 * 1024;

    /**
     * Hard cap on {@see flushReconnectBuffer()} drain passes before it SEALS the reconnect buffer
     * (#165). Each pass writes the whole pending buffer; a fiber publishing during a write's
     * suspension re-fills the buffer, so an uncapped loop can defer the Open flip indefinitely (the
     * connection stays Connecting and subscribe/request/flush/rtt/processIncoming all wait out their
     * budget, or throw when waiting for a reconnect is disabled). After
     * this many passes the flush stops admitting new buffered frames - late publishers park on
     * {@see $reconnectFlushGate} and write directly once Open - so the drain converges within one more
     * pass. Sized above a normal multi-publisher burst (which drains in one or two passes) so the seal
     * only ever engages under sustained publish pressure, leaving the common path unchanged.
     */
    private const RECONNECT_FLUSH_MAX_PASSES = 8;

    /** No connection's {@see $connectionGeneration}: frames dispatched with it are a lost connection's (#472). */
    private const NO_GENERATION = -1;

    /** The scheme at the start of a server URL or a `connect_urls` entry, `://` included (#306). */
    private const URL_SCHEME_PATTERN = '#^[a-z][a-z0-9+.\-]*://#i';

    private ConnectionState $state = ConnectionState::Idle;
    private ?ServerInfo $serverInfo = null;
    private ProtocolParser $parser;
    private int $nextSid = 1;
    private int $serverCursor = 0;
    /** @var array<int, callable(NatsMessage):void> */
    private array $subscriptions = [];
    /** @var array<int, array{subject: string, queue: ?string}> */
    private array $subscriptionMeta = [];
    /** @var array<int, SplQueue<NatsMessage>> */
    private array $pendingMessages = [];
    /**
     * Dirty set: the sids whose pending queue currently holds at least one undelivered message. Since
     * #139 keeps a subscription's SplQueue allocated (EMPTY) for the subscription's whole lifetime to
     * avoid a per-message alloc/free, iterating {@see $pendingMessages} to drain would scan O(all live
     * subscriptions) on every inbound chunk - including message-free heartbeat self-reads - re-inverting
     * the #139 win for many-idle-subscription workloads. drainAllPending() iterates this set instead, so
     * the per-chunk drain cost is O(sids-with-backlog), independent of the idle-subscription count (#162).
     *
     * Invariant: a sid is present here IFF its queue is non-empty. enqueueMessage() adds on enqueue;
     * drainPendingForSid()/dropSubscriptionState() remove once the queue empties or the sid is dropped.
     * Only the SCAN set changes - the empty queue objects are still retained (the #139 no-realloc win).
     *
     * @var array<int, true>
     */
    private array $pendingDirty = [];
    /**
     * Messages RECEIVED from the server per sid, counted at intake (before any slow-consumer drop),
     * for auto-unsubscribe accounting. Counting at receive - not at handler delivery - mirrors the
     * server's own `UNSUB <sid> <max>` counter: a message the slow-consumer policy drops still counts
     * toward the max, exactly as the server counts a message it sent. Counting at delivery instead
     * would let a dropped message stall the counter below max forever (the terminal cleanup never
     * fires, so the subscription leaks), and a reconnect would then re-arm with a positive remaining
     * and over-deliver live messages past the intended max (#112).
     *
     * @var array<int, int>
     */
    private array $receivedCounts = [];
    /**
     * Messages actually DELIVERED to each subscription's handler, used to cap handler delivery at the
     * auto-unsubscribe max so the client never over-delivers past it - even if a server (or a replayed
     * read after reconnect) sends an extra frame. Distinct from {@see $receivedCounts}: under a
     * slow-consumer drop, delivered can lag received, so cleanup keys on received while the delivery
     * cap keys on delivered (#112).
     *
     * @var array<int, int>
     */
    private array $deliveredCounts = [];
    /**
     * Per-sid auto-unsubscribe limits armed via unsubscribe($sid, $max): the handler stays registered
     * until this many TOTAL messages have been received, matching the server-side UNSUB count (#112).
     *
     * @var array<int, int>
     */
    private array $autoUnsubMax = [];
    /**
     * SIDs whose queue is currently being delivered. A subscription handler may await on the
     * connection (e.g. an ordered consumer recreating itself), which suspends the dispatch fiber
     * with readInProgress already cleared; a heartbeat tick or nested request() self-pump would then
     * re-enter the drain for the SAME sid and deliver its next message on top of the suspended one.
     * This per-sid guard makes same-sid delivery non-reentrant (FIFO preserved - the suspended loop
     * resumes and continues), while leaving OTHER sids deliverable so nested requests still complete.
     * Each sid maps to the object id of the fiber that delivers it ({@see isDeliveringInThisFiber()}, #453).
     *
     * @var array<int, int>
     */
    private array $dispatchingSids = [];
    /**
     * How many dispatches have queued their chunk and now wait for a PONG they owe the server, or run a listener
     * ({@see dispatchFrames()}): what they queued is not delivered yet, so the bound of a subscription's queue does not
     * count for what other reads bring meanwhile ({@see enqueueMessage()}, #488).
     */
    private int $dispatchesHeldUp = 0;
    /** Counts the chunks dispatched, which tells the messages of one read from those of the next (#490). */
    private int $chunksDispatched = 0;
    /**
     * How many messages a subscription's queue held before the chunk being dispatched brought its first one, by sid
     * ({@see enqueueMessage()}, #490).
     *
     * @var array<int, int>
     */
    private array $queuedBeforeTheChunk = [];
    /**
     * Sids whose delivery a pass stopped at a handler failure it held to throw ({@see drainPendingForSid()}, #177),
     * the rest of their queue left for the next pass: your own next read continues them before it reads
     * ({@see deliverStoppedSubscriptions()}, #186). A subset of {@see $pendingDirty}, cleared where that one is: a sid
     * leaves the set when its queue empties, or with the subscription. A sid is marked when a pass stops it, not when
     * that pass ends: a read in another fiber can continue it while the read that stopped it is still held up in
     * another subscription's handler that awaits, and throw its next failure before that read throws the first. The
     * order of each subscription's deliveries is unchanged.
     *
     * @var array<int, true>
     */
    private array $stoppedByAFailure = [];
    /** Application reads share this one-shot wake-up while waiting for the socket or its read slot (#199). */
    private ?DeferredCancellation $stoppedSubscriptionWake = null;
    /**
     * Muxed request inbox base subject for the current connection epoch (e.g. "_INBOX.<24hex>"), null
     * until the first request establishes it. One long-lived wildcard subscription "<base>.*" serves
     * EVERY request()/requestMany() reply instead of a fresh inbox + SUB/UNSUB per request (#118).
     * Retained across reconnect; cleared by releaseRuntimeState(), so a fresh connect() starts a new
     * random base, when the server rejects the subscription (#167, {@see dropUnconfirmedMux()}), and when
     * its set-up fails.
     */
    private ?string $muxBase = null;
    /**
     * sid of the long-lived "<muxBase>.*" subscription, null until established. Stable across reconnect:
     * it is a normal subscribe() registration in subscriptionMeta[$muxSid], replayed by resubscribeAll()
     * with the same sid and subject (the map key is reused, nextSid is not consulted) (#118).
     */
    private ?int $muxSid = null;
    /**
     * Latched once the mux inbox subscription "<muxBase>.*" is rejected by server permissions (#167).
     * The -ERR is async: it lands after ensureMuxInbox() recorded the (now dead) muxSid/muxBase, which it
     * does before the SUB is written, so whichever fiber reads the -ERR finds them. On detection the mux
     * state is dropped (so a reconnect does not replay the rejected SUB) and every request()/requestMany()
     * then fails fast with a clear, catchable error instead of a silent permanent timeout. Reset by
     * releaseRuntimeState() so a fresh connect() re-attempts the mux inbox.
     */
    private bool $muxRejected = false;
    /**
     * The requests in flight on the mux inbox, keyed by their suffix token ({@see MuxRequest}, #291). Each one's
     * handler routes one reply: a single request completes its DeferredFuture; requestMany appends to its collector.
     * Registered before the request's PUB is written ({@see registerMuxWaiter()}) and removed on EVERY request exit
     * ({@see removeMuxWaiter()}) - the no-late-leak mechanism that replaces per-request sid removal (#118) - so that no
     * wake-up is left behind for a request that is gone (#180).
     *
     * Each one's wake-up ends its waits: request()'s fires with its reply, requestMany()'s with each reply, which rotates
     * it ({@see renewMuxWake()}). The request reads with it, and waits with it for the read slot while another fiber's
     * read holds the socket. The connection fires every one of them when it drops or rejects the reply inbox
     * ({@see wakeMuxWaiters()}, #180), so that a request whose read is parked on the socket, or which waits for the read
     * slot, while another fiber's read met the -ERR looks again at once, instead of with the server's next bytes, when
     * that read ends, or at its deadline.
     *
     * A token made only of digits is an int key here, as PHP makes it: the key indexes, and the token is read from the
     * record.
     *
     * @var array<array-key, MuxRequest>
     */
    private array $muxRequests = [];
    /**
     * The requests of {@see $muxRequests} that an -ERR for their subject can still refuse, by that subject and then by
     * their token: a permissions violation for a publish names the subject alone, so every request listed under it is
     * refused by it, with one lookup ({@see refuseRequestsTo()}), and leaves the list then. A request is listed when it
     * is registered and leaves the list when it is removed, when it is refused, or at requestMany()'s first reply (#258),
     * a message on the inbox being proof that this request's own publish got through, so it can no longer be the one
     * an -ERR for the subject answers ({@see confirmMuxPublish()}). Every request listed here is in {@see $muxRequests},
     * and a subject with no request left is no key.
     *
     * @var array<array-key, array<array-key, MuxRequest>>
     */
    private array $muxRequestsBySubject = [];
    /**
     * The publishes of operations with a reply inbox of their own watched for a refusal, such as pulls in flight, keyed
     * by the sid of that inbox ({@see watchPublishRefusal()}, {@see PublishRefusalWatch}): such an operation publishes
     * with an inbox of its own, not through a request, so {@see refuseRequestsTo()} does not know it. Registered before
     * the publish and removed when the operation ends ({@see unwatchPublishRefusal()}), with the refusal it recorded
     * and its callback; not at a terminal close, which each operation outlives to remove its own.
     *
     * @var array<int, PublishRefusalWatch>
     */
    private array $publishRefusalWatches = [];
    /**
     * The watches of {@see $publishRefusalWatches} not refused yet, by the subject they publish to and then by their
     * sid: an -ERR for the subject refuses every one listed under it, with one lookup
     * ({@see refuseWatchedPublishesTo()}), and they leave the list then. Every watch listed here is in
     * {@see $publishRefusalWatches}, and a subject with no watch left is no key.
     *
     * @var array<array-key, array<int, PublishRefusalWatch>>
     */
    private array $publishRefusalWatchesBySubject = [];
    /**
     * Strictly-increasing per-connection token counter. Guarantees pairwise-distinct request tokens
     * within an epoch by construction (never reset); the random $muxBase provides unguessability (#118).
     */
    private int $muxTokenSeq = 0;
    /**
     * Serializes concurrent first-request mux establishment so exactly one "<base>.*" SUB is written
     * even when several requests race before any completes (subscribe()->await() suspends) (#118).
     * Completes once the inbox is set up, and also when the request that set it up stopped waiting for it - its
     * own timeout or cancellation, or the end of a drain's delivery phase - having released what it registered: a
     * request that joined it then finds no inbox, and sets it up itself (#213). It errors for what fails every
     * request alike: a rejection, a closed connection.
     *
     * @var Future<null>|null
     */
    private ?Future $muxInboxSetup = null;
    /**
     * Whether the server is known to hold the mux subscription: the PONG of the PING written right behind its
     * SUB has arrived ({@see $muxFence}), or something was delivered on it. Reset whenever its SUB is written,
     * by a first request or by a reconnect's replay. Until then a 'maximum subscriptions exceeded' -ERR, which
     * names no subject, may be the one rejecting that SUB, and the client drops the mux rather than trust it
     * ({@see dropUnconfirmedMux()}); once the mux is confirmed, such an -ERR is another SUB's.
     */
    private bool $muxConfirmed = false;
    /**
     * The pong slot of the PING written in the same write as the mux SUB, right behind it. The server answers
     * a SUB it rejects with an -ERR ahead of that PING's PONG, so the PONG confirms the mux. Null once it has
     * arrived, or once the mux it was written for is gone.
     *
     * @var DeferredFuture<null>|null
     */
    private ?DeferredFuture $muxFence = null;
    /**
     * Bumped whenever the client drops the mux subscription ({@see dropUnconfirmedMux()}), so that a request
     * waiting on the dropped one, or about to be sent on it, fails fast instead of waiting out its timeout.
     */
    private int $muxGeneration = 0;
    /**
     * Set when the client drops the mux subscription, cleared once a mux is confirmed: meanwhile a request
     * waits for the mux it is about to be sent on to be confirmed, so that while the server keeps rejecting
     * the SUB, requests fail without being sent.
     */
    private bool $awaitMuxFence = false;
    /**
     * Sids of dropped mux subscriptions whose UNSUB is still owed on the connection they were dropped on:
     * when the -ERR was another SUB's after all, the server still holds the dropped one. The next mux install
     * releases it before its SUB is counted, or the drain releases it when delivery ends. A replayed mux dropped
     * by the replay's drain is released by finishReplayWindow(). connectOnce() forgets releases from the replaced
     * connection, whose subscriptions died with it. The server ignores an UNSUB for a sid it does not hold.
     *
     * @var list<int>
     */
    private array $muxSidsToRelease = [];
    /**
     * Counts terminal closes ({@see releaseRuntimeState()}), so that a request that was setting the mux up when
     * one happened reports the closed connection, even when a connect() has opened a new one since, and so that a
     * request waiting for its reply ends with the closed connection at its next look, whatever woke it (#180).
     */
    private int $terminalCloses = 0;
    /**
     * SIDs exempt from the per-subscription slow-consumer count bound: the mux inbox sid and those marked through
     * {@see markSubscriptionUnbounded()}, an ordered consumer's deliver sid among them (#446). Every
     * in-flight reply shares the mux sid's queue, and a dropped reply silently breaks whichever
     * request owns it with no backpressure path, so the mux queue must never drop (#118).
     *
     * @var array<int, true>
     */
    private array $unboundedSids = [];
    /**
     * Per-sid callbacks invoked when the server rejects THAT subscription with an async permissions
     * -ERR (generalizing the #167 mux latch): a long-lived reply inbox (the pull-pipeline engine's
     * "<inboxPrefix>.JS.PULL.<nuid>.*") whose SUB is rejected can never deliver a reply, so every pull
     * retires as a silent client-side deadline and the engine would spin forever with zero signal.
     * The owning layer registers a handler to fail fast instead. Cleared with the sid's state.
     *
     * @var array<int, \Closure(string):void>
     */
    private array $subscriptionRejectionHandlers = [];
    /**
     * Pull consumer inboxes being retired ({@see retirePullInbox()}, #211), by sid, with their subject: the record that
     * keeps the run's rejection observer ({@see $subscriptionRejectionHandlers}) after the sid has left the replay and
     * its routing has been sealed, so that a permissions violation naming the inbox still reaches the run while its
     * terminal onError and its hand-over run. Diagnostic ownership only: it never makes the sid replayable or routable.
     * The run's final {@see unsubscribe()} removes it, with the callback; a terminal close clears it.
     *
     * @var array<int, string>
     */
    private array $retiringInboxes = [];
    /**
     * Sids subscribed through {@see subscribeGuarded()}: the reply inboxes of the JetStream pull fetch, the pull
     * pipeline and the batched Direct Get, whose rejection by the subscription limit must reach the operation
     * waiting on them, whichever fiber's read meets the -ERR (#175). Each gets the reply inbox's rule: a PING is
     * written right behind its SUB, and the sid is unconfirmed ({@see $unconfirmedSids}) until that PING's PONG or a
     * delivery on it. {@see resubscribeAll()} replays them the same way. Cleared with the sid's state.
     *
     * @var array<int, true>
     */
    private array $guardedSids = [];
    /**
     * The guarded sids the server is not yet known to hold, each with the pong slot of the PING written behind its
     * SUB ({@see $muxFence} for the reply inbox's). The server answers a SUB it rejects ahead of that PONG, and a
     * rejected SUB delivers nothing, so until the PONG or a delivery arrives a 'maximum subscriptions exceeded' -ERR,
     * which names no subject, may be the one rejecting the SUB: such an -ERR rejects every sid still here
     * ({@see rejectUnconfirmedSubscriptions()}). A sid leaves the map when it is confirmed or rejected, and with
     * its state; a confirmed sid costs nothing afterwards.
     *
     * @var array<int, DeferredFuture<null>>
     */
    private array $unconfirmedSids = [];
    /**
     * Sids of guarded subscriptions the client treated as rejected whose UNSUB is still to be written: when the -ERR
     * was another SUB's after all, the server still holds the subscription, and the UNSUB frees its slot. Written
     * on the connection the -ERR was read on, when the operation that owned the sid unsubscribes it
     * ({@see unsubscribe()}, {@see releaseRejectedSubscription()}), or by the replay for a replayed sid the new
     * server rejected ({@see finishReplayWindow()}). A sid still queued once that connection is gone is forgotten
     * ({@see connectOnce()}): the server dropped whatever it held with the connection. The server ignores an UNSUB
     * for a sid it does not hold.
     *
     * @var list<int>
     */
    private array $guardedSidsToRelease = [];
    /** @var array<int, int> Generation of a budgeted SUB write still in progress. */
    private array $subscriptionWrites = [];
    /** @var array<int, array{generation: int, future: Future<null>}> */
    private array $subscriptionReleases = [];
    private int $outstandingPings = 0;
    private ?string $pingTimerId = null;
    /**
     * FIFO pong-correlation queue (#117, nats.go `nc.pongs` parity): every outbound PING except
     * the connect handshake's enqueues one slot, in the step that hands the PING to the transport
     * ({@see enqueuePongSlot()}), and the PONG handler completes the OLDEST slot - TCP delivers
     * PONGs in PING order, so head-of-queue is exactly the PING this PONG answers.
     * Heartbeat PINGs enqueue a slot nobody awaits purely to hold their queue position; a
     * timed-out flush leaves its slot queued because its PONG is still owed and must consume that
     * slot (not a later waiter's) when it arrives. Epoch ends - the reconnect handshake and every
     * terminal close - error out and clear all slots so none survives into a new TCP connection.
     * The handshake PING is excluded because awaitInitialPong() consumes its PONG before frames
     * ever reach handleFrame().
     *
     * @var list<DeferredFuture<null>>
     */
    private array $pongWaiters = [];
    /**
     * In-progress reconnect, so concurrent callers wait for it instead of starting a second one.
     *
     * @var ?DeferredFuture<void>
     */
    private ?DeferredFuture $reconnecting = null;
    /**
     * The fiber that owns the in-flight recovery (the only one that can complete {@see $reconnecting}).
     * The listeners called during the recovery - Disconnected, the Closed of a recovery that gives up, the
     * error listener, say - run synchronously inside it, so a listener-initiated connect() that joined the
     * recovery would await a deferred its own fiber must complete - a permanent deadlock. connect()
     * compares its caller's fiber against this to refuse such a join loudly (#145). Connected and
     * Reconnected are announced once the recovery is over ({@see announceOpen()}).
     *
     * @var ?\Fiber<mixed, mixed, mixed, mixed>
     */
    private ?\Fiber $recoveryFiber = null;
    /**
     * In-progress user connect(), so a concurrent connect() shares its outcome instead of starting
     * a parallel dial chain against the same transport and parser (#145).
     *
     * @var ?DeferredFuture<void>
     */
    private ?DeferredFuture $connecting = null;
    /**
     * The fiber running the in-flight user connect()'s performConnect(). Lifecycle/error listeners
     * fire synchronously inside that fiber, so a listener-initiated connect() would run on it too: a
     * join of the still-pending $connecting deferred (or a fresh dial after the deferred was settled)
     * awaits an outcome only the suspended emitting fiber can produce - a permanent deadlock. connect()
     * compares its caller's fiber against this to refuse such a re-entry loudly, mirroring the
     * recovery-fiber guard. Held until connect()'s finally so the refusal stays armed through the
     * terminal Closed emission, where $connecting has already been settled (#145).
     *
     * @var ?\Fiber<mixed, mixed, mixed, mixed>
     */
    private ?\Fiber $connectFiber = null;
    /** Guards against two overlapping socket reads (user read vs heartbeat self-read). */
    private bool $readInProgress = false;
    /**
     * Completed and rotated whenever the shared read slot frees, so request waiters parked behind
     * another fiber's read wake to take over pumping instead of polling on 1ms timers (#135).
     *
     * @var DeferredFuture<null>
     */
    private DeferredFuture $readSlotReleased;
    /**
     * The wake-up of each subscription an operation's read waits on ({@see nextDeliveryTo()}). The next delivery to
     * the sid, whichever fiber makes it, cancels it and removes it; so do the subscription's removal and a terminal
     * close. Created when an operation reads for its own subscription, and shared by every read made for that sid
     * until it fires. A read keeps the one it was given: a cancellation fires at most once and is never reset, and the
     * next read gets a new one, so no later state can match the one a read started from (#174).
     *
     * @var array<int, DeferredCancellation>
     */
    private array $deliveryWakes = [];
    /**
     * The wake-ups a terminal close released while a reconnect was still in flight, kept until that reconnect has
     * published its outcome ({@see recoverConnection()}). Fired at the close, they woke an operation waiting for the
     * reconnect before its error was out whenever a listener the close calls suspended, and the operation went on to
     * fail with "Connection is not open" instead of the reconnect's own error. Kept referenced, since a
     * DeferredCancellation cancels itself when it is destroyed.
     *
     * @var list<DeferredCancellation>
     */
    private array $wakesAfterRecovery = [];
    /**
     * The wake-up of each pong slot a read waits for ({@see wakeOnPong()}): one per slot, whichever reader asks, so that
     * a flush, a drain's flush or a mux confirmation that reads many chunks before its PONG does not pile a callback per
     * read onto the slot. A slot that completed is forgotten with its last reader.
     *
     * @var \WeakMap<DeferredFuture<null>, Cancellation>|null
     */
    private ?\WeakMap $pongWakes = null;
    /**
     * Set by disconnect()/drain() to signal user close-intent. The reconnect paths bail when it is set
     * so an in-flight heartbeat/read-path recovery cannot re-open a connection the user just closed
     * (#84). Cleared on a fresh connect().
     */
    private bool $closing = false;
    /**
     * Monotonic deadline of the drain in progress; set when drain() computes its budget, before it waits for a
     * reconnect, so that a delivery that goes on meanwhile stops at it as well (#489), and cleared in
     * its teardown. Shared with {@see writePublishFrame()}'s Draining branch and
     * {@see drainPendingForSid()} so a handler ack/reply published while drain delivers backlog is
     * bounded by the REMAINING drain budget - not a fresh full request timeout per publish - and a
     * delivery pass stops delivering (past its head message) once the budget is exhausted: K queued
     * messages whose handlers each publish could otherwise serially extend drain() to
     * ~K x requestTimeoutMs, far past its documented single ~requestTimeoutMs bound (#149).
     */
    private ?float $drainDeadline = null;
    /**
     * Set for the whole of a {@see drain()}, including the parts where the state is not Draining: the
     * wait for an in-flight reconnect, and a drain that winds down without a connection because the
     * reconnect outlasted its budget. connect() refuses while it is set - the drain's teardown would
     * destroy a connection opened meanwhile - and a second drain() fails.
     */
    private bool $drainInProgress = false;
    /**
     * What a {@see drain()} waits for besides the connection's own backlog ({@see DrainParticipant}), by the id
     * {@see addDrainParticipant()} gave each: the JetStream pull consumer runs, each from the moment its inbox is
     * subscribed to the end of the run (#207). A drain asks each of them once its flush is done and waits for their
     * hand-overs within its budget. Not part of the per-connection state a close releases: a participant removes
     * itself.
     *
     * @var array<int, DrainParticipant>
     */
    private array $drainParticipants = [];
    /** The id {@see addDrainParticipant()} gave last. */
    private int $lastDrainParticipantId = 0;
    /**
     * Whether the {@see drain()} under way still hands over what the connection's participants hold
     * ({@see isDiscardingUndelivered()}, #207), and still takes requests ({@see drainStillDelivers()}, #213): set as the
     * drain enters Draining, and cleared once its delivery phase is over (every hand-over done, or its budget run out,
     * before its deadline report: {@see sealDrainDelivery()}) and by a disconnect() that interrupts it. The state alone
     * cannot say it: the drain's teardown and a disconnect() both await the transport's close with the state still
     * Draining, and a handler that went on meanwhile got what the drain had just reported as discarded, or what the
     * disconnect() was discarding.
     */
    private bool $drainDelivers = false;
    /**
     * Whether the delivery phase of the {@see drain()} under way is over ({@see sealDrainDelivery()}, #213): from then on
     * no message is handed to a handler, the first of a new delivery pass included, so that what the drain reports as
     * discarded is what it discards. Only a drain that had a connection to drain seals its delivery: one without a
     * connection keeps its final backlog pass, whose first message a pass hands over whatever the deadline. Cleared as
     * a drain begins.
     */
    private bool $drainDeliverySealed = false;
    /**
     * Whether the flush of the {@see drain()} under way is over, so that the server sends no subscription but the reply
     * inbox anything more ({@see isServing()}, #453). Set back as the next drain enters Draining.
     */
    private bool $drainFlushed = false;
    /**
     * What the drain's deadline left undelivered, counted where it was when the deadline sealed the delivery phase
     * ({@see sealDrainDelivery()}, #213), for the drain's "drain deadline exceeded" report: null while nothing was
     * counted. Counted at the seal, before the requests waiting are woken, rather than once the drain looks again: a
     * pull consumer run whose handler a woken request lets go on hands over, or discards, what it holds and ends, and
     * the count made then missed it. What is read behind the seal is added as it comes ({@see enqueueMessage()}, #500);
     * up to 2.52.31 it was in no count.
     */
    private ?int $drainDiscarded = null;
    /** The timer that seals the delivery phase at the drain's deadline ({@see armDrainSeal()}, #213), while it waits. */
    private ?string $drainSealTimer = null;
    /**
     * The lifetime of the requests made on the connection the application opened last (#213): every request() and
     * requestMany() waits with its cancellation besides its own timeout and its caller's cancellation, from its first
     * wait to its last - the wait for a reconnect, the reply inbox's set-up, its PUB and its reply - so that the
     * application's close ends the request wherever it waits, rather than once the transport's close fails its read.
     * Made by a connect() that dials afresh, and kept across reconnects. Ended by the application's close: a
     * disconnect(), and a drain() once its delivery phase is over ({@see sealDrainDelivery()}), or as it begins when it
     * has no connection to drain. A close the connection comes to on its own, a reconnect that gave up, ends its
     * requests as it always did, with the close count ({@see $terminalCloses}).
     */
    private DeferredCancellation $requestLifetime;
    /**
     * Whether the current close has been announced with a Closed event, or is about to be: by the
     * disconnect() that set it, or by the connect or reconnect that gave up on the connection
     * ({@see markClosedForGood()}). Both set it before their awaited transport close, so whatever closes
     * the connection meanwhile ends quietly. drain() announces the close it performed only when nothing
     * else did (a reconnect that gave up, a disconnect() issued during the drain), so every close is
     * announced once. With reconnect off, or no attempt allowed, a failure that comes behind the announced close
     * closes nothing ({@see performRecovery()}, #498). Cleared on a fresh connect(), and again once the
     * connection is open ({@see markConnectionOpen()}): a disconnect() that the connect() overtook sets it meanwhile.
     */
    private bool $closedAnnounced = false;
    /**
     * How many Connected or Reconnected listener calls are running. A reconnect that opens the connection while
     * one runs - typically one that an operation called from that listener had to start - has its own
     * announcement delivered from the event loop instead of from the operation ({@see announceOpen()}), so that
     * listener calls do not nest one level deeper with every new connection a flapping server drops.
     */
    private int $openListenerCalls = 0;
    /**
     * A connection a reconnect opened that the connection listener has yet to hear about: the event announcing
     * it and the connection's {@see $connectionGeneration}. Set by {@see announceOpen()} until the listener is
     * called. When that connection is lost first, the listener hears of neither the open nor the loss
     * ({@see performRecovery()}).
     *
     * @var ?array{event: ConnectionEvent, generation: int}
     */
    private ?array $unannouncedOpen = null;
    /**
     * Cancels the backoff delay of the reconnect in progress, so close-intent stops a reconnect at once
     * instead of when its current delay ends ({@see setCloseIntent()}).
     */
    private ?DeferredCancellation $reconnectBackoff = null;

    /**
     * Stops the dial in progress - a connect()'s or a reconnect's - when the user closes the connection
     * ({@see setCloseIntent()}), for a transport that can stop its dial
     * ({@see CancellableDialTransportInterface}).
     */
    private ?DeferredCancellation $dialStop = null;
    /**
     * Counts the connections this client has made: bumped by every handshake attempt. A read, write or
     * heartbeat captures it before its I/O and hands it to {@see recoverConnection()} when that I/O
     * fails, so a failure from a connection the application has since closed and reopened cannot tear
     * down the new, healthy one.
     */
    private int $connectionGeneration = 0;
    /**
     * Sids drainSubscription() left to the delivery already under way for them: drainPendingForSid()
     * removes the subscription once it has delivered everything queued (see drainSubscription()).
     *
     * @var array<int, true>
     */
    private array $removeAfterDelivery = [];
    /**
     * Overflows already reported through the error listener, so none is reported twice. With
     * {@see NatsOptions::$slowConsumerErrorsFailOperations} a SubscriptionQueue's overflow is reported and
     * then thrown; a read that goes on to report what it caught - because a failure of its own takes
     * precedence - must not report it again. Weak: an entry goes away with its exception.
     *
     * @var \WeakMap<SlowConsumerException, true>
     */
    private \WeakMap $reportedOverflows;
    /**
     * The failures of frames that end the connection ({@see frameFailureEndsConnection()}): a fatal -ERR, which
     * the server sends right before it closes the connection, and, outside a drain, a PONG the socket would not
     * take. Marked where they are raised, so that no other failure a frame raises can end the connection. Weak:
     * an entry goes away with its exception.
     *
     * @var \WeakMap<\Throwable, true>
     */
    private \WeakMap $connectionEndingFailures;
    /**
     * The failures of PONGs the socket would not take ({@see pongFailure()}), a drain's included. A request goes on
     * past one where it can ({@see requestInternal()}), never past a fatal -ERR, which can be the server's answer to
     * the request's own frame. One exception: when the PING comes first and the -ERR behind it in the same read, the
     * failed PONG is the one thrown, so a publish that may go out again does, and the -ERR is reported. Weak: an
     * entry goes away with its exception.
     *
     * @var \WeakMap<\Throwable, true>
     */
    private \WeakMap $failedPongs;
    /**
     * Publish callback bound onto every delivered {@see NatsMessage} so it can reply to its own
     * reply subject via {@see NatsMessage::respond()}. Built once and reused for all messages.
     *
     * @var \Closure(string,string,array<string,string>|null):Future<void>
     */
    private readonly \Closure $messageResponder;
    /** Whether a LameDuck event has already been emitted for the current server, to avoid repeats. */
    private bool $lameDuckAnnounced = false;
    /**
     * The last set of discovered cluster endpoints, so a DiscoveredServers event fires only when the
     * advertised `connect_urls` actually change. Also merged into the reconnect server pool. Each entry is kept as
     * advertised without the userinfo it carried (#306, {@see adoptConnectUrls()}).
     *
     * @var list<string>
     */
    private array $knownConnectUrls = [];
    /**
     * The scheme and userinfo a server of {@see $knownConnectUrls} is dialled with, such as `tls://alice:s3cret@` or
     * `nats://`: those of the server whose INFO listed them, recorded with the list (#306, {@see serverPool()}).
     */
    private string $discoveredServerPrefix = 'nats://';
    /**
     * Set when {@see connectOnce()} left the pool unseeded because the connection's INFO was read in plaintext
     * before the TLS upgrade (#307) and the server is 2.12 or later ({@see sendsInfoAfterPong()}): on such a
     * server, the INFO it sends right after the first PONG fills the pool without a DiscoveredServers event, as
     * the seed would have. Before 2.12, the first later INFO instead announces its list, as nats.go does. Cleared
     * by that INFO ({@see handleServerInfoUpdate()}).
     */
    private bool $discoveryAwaitsInfoInsideTls = false;
    /** The server URL the transport is currently attached to (set on each successful connect). */
    private ?string $connectedServer = null;
    /** Traffic counters surfaced via {@see statistics()}. */
    private int $inMsgs = 0;
    private int $outMsgs = 0;
    private int $inBytes = 0;
    private int $outBytes = 0;
    private int $reconnectCount = 0;
    /**
     * Whether the connection has ever completed a handshake and gone Open. Set once by
     * {@see markConnectionOpen()}. Lets the recovery loop tell a FAILED initial connect() (which
     * hands off to recoverConnection() and reaches the first-ever open through the reconnect path)
     * apart from a genuine reconnect: the former must emit Connected, not a spurious
     * Disconnected/Reconnected, and must not count as a reconnect (#161).
     */
    private bool $everConnected = false;
    /** Encoded publishes buffered while reconnecting (flushed on a successful reconnect); see #49. */
    private string $reconnectBuffer = '';
    /**
     * Set while {@see flushReconnectBuffer()} has SEALED the reconnect buffer after
     * {@see self::RECONNECT_FLUSH_MAX_PASSES} drain passes (#165): a publish that would otherwise keep
     * re-filling the buffer parks on this future in {@see writePublishFrame()} instead, then writes
     * directly once the connection flips Open (or fails loudly once it flips Closed). Completed and
     * cleared by {@see recoverConnection()}'s finally after the state is finalized, so a parked
     * publisher always wakes to a settled state. The buffered frames are fully flushed before the flip,
     * so the parked (later) writes always land after them - buffered-before-direct ordering (#148).
     *
     * @var ?DeferredFuture<void>
     */
    private ?DeferredFuture $reconnectFlushGate = null;
    /**
     * Subjects that already passed publish-path validation (#136), so repeat publishes skip the
     * regex + per-token scan. Bounded by {@see self::VALIDATED_SUBJECTS_MAX} with a full reset at
     * the cap: unique $JS.ACK reply subjects flow through here as ack publish subjects and would
     * otherwise grow it without limit.
     *
     * @var array<string,true>
     */
    private array $validatedSubjects = [];
    /**
     * Configured servers in dial order - shuffled once when {@see NatsOptions::$randomizeServers} is
     * set (#55), otherwise the configured order. Discovered peers are appended in {@see serverPool()}.
     *
     * @var list<string>
     */
    private readonly array $orderedServers;

    /** Structured logger for lifecycle/error events; NullLogger when none is configured (#69). */
    private readonly LoggerInterface $logger;

    /**
     * Creates a connection runtime with transport and protocol dependencies.
     *
     * @param NatsOptions $options Connection/runtime settings controlling handshake flags, auth, reconnect, heartbeat,
     *                             TLS, request defaults, and subscription buffering policies.
     * @param TransportInterface $transport Byte-stream transport implementation responsible for socket I/O.
     * @param ProtocolCodec $codec Encoder used to serialize NATS wire commands (CONNECT, PUB/HPUB, SUB, UNSUB, PING/PONG).
     */
    public function __construct(
        private readonly NatsOptions $options,
        private readonly TransportInterface $transport,
        private readonly ProtocolCodec $codec = new ProtocolCodec(),
    ) {
        $this->parser = new ProtocolParser();
        $this->reportedOverflows = new \WeakMap();
        $this->connectionEndingFailures = new \WeakMap();
        $this->failedPongs = new \WeakMap();
        $this->readSlotReleased = new DeferredFuture();
        $this->readSlotReleased->getFuture()->ignore();
        $this->requestLifetime = new DeferredCancellation();

        $servers = $this->options->servers;
        if ($this->options->randomizeServers && count($servers) > 1) {
            shuffle($servers);
        }
        $this->orderedServers = $servers;
        $this->logger = $this->options->logger ?? new NullLogger();

        $this->messageResponder = $this->publishReply(...);
    }

    /**
     * @param array<string,string>|null $headers
     *
     * @return Future<void>
     */
    private function publishReply(string $subject, string $payload, ?array $headers): Future
    {
        return $headers === null
            ? $this->publish($subject, $payload)
            : $this->publishWithHeaders($subject, $payload, $headers);
    }

    /**
     * Returns the current connection state.
     */
    public function state(): ConnectionState
    {
        return $this->state;
    }

    /**
     * Returns server capabilities discovered during handshake.
     */
    public function serverInfo(): ?ServerInfo
    {
        return $this->serverInfo;
    }

    /**
     * Which connection this is: the count of connections this client has made ({@see $connectionGeneration}), bumped
     * by every handshake attempt. A different value means a different connection: the client reconnected, or the
     * application closed and connected again.
     *
     * @internal For {@see \IDCT\NATS\JetStream\JetStreamContext::diagnoseNoResponders()}; not part of the supported API.
     */
    public function connectionGeneration(): int
    {
        return $this->connectionGeneration;
    }

    /**
     * The server URL the connection is currently attached to, or null when not connected.
     *
     * It is the URL dialled, with the userinfo it was dialled with: a configured URL's own, and for a server
     * discovered through INFO `connect_urls` the scheme and userinfo of the server whose INFO listed it (#306), so
     * after a failover to a discovered server it shows the credentials that server inherited.
     */
    public function connectedUrl(): ?string
    {
        return $this->state === ConnectionState::Open ? $this->connectedServer : null;
    }

    /**
     * Additional cluster endpoints advertised by the server (INFO `connect_urls`).
     *
     * The entries are returned as advertised, without the userinfo an entry carries (#306): `user@host:4222` is
     * `host:4222`. A discovered server is dialled with the scheme and credentials of the server that listed it, never
     * with its entry's own.
     *
     * On a connection that starts TLS after the server's INFO (the standard flow, without `tlsHandshakeFirst`), only an
     * INFO received inside TLS fills this list: the plaintext INFO read before the handshake adds nothing (#307). A
     * server before 2.12 sends no INFO inside TLS right after the first PONG, so the list stays empty until it sends a
     * later one.
     *
     * @return list<string>
     */
    public function discoveredServers(): array
    {
        return $this->knownConnectUrls;
    }

    /**
     * The server's maximum accepted payload size (`max_payload`), or null when unknown.
     */
    public function maxPayload(): ?int
    {
        return $this->serverInfo?->maxPayload;
    }

    /**
     * The account the connection is bound to (INFO `remote_account`), or null when unknown: `$G` on a server without
     * accounts.
     *
     * nats-server 2.12+ sends it in the INFO that answers CONNECT, which it writes right after the first PONG;
     * `connect()` does not wait for that INFO. When it comes in the same read as the PONG (the usual case), the
     * account is known when `connect()` resolves; otherwise after the next read, which `flush()` makes sure of. A
     * server before 2.12 never sends it: null. Later INFOs of the same connection (cluster topology, lame duck mode)
     * keep it; every new connection, a reconnect included, starts over at null, whatever its greeting carries. Like
     * {@see maxPayload()}, it reads the last INFO: nothing clears it at a close.
     */
    public function remoteAccount(): ?string
    {
        return $this->serverInfo?->remoteAccount;
    }

    /**
     * Whether the account the connection is bound to is the server's system account (INFO `acc_is_sys`). Known, kept
     * and started over like {@see remoteAccount()}; false while unknown.
     */
    public function isSystemAccount(): bool
    {
        return $this->serverInfo->isSystemAccount ?? false;
    }

    /**
     * The server's id of this connection (INFO `client_id`), the `cid` that `connz`, `$SYS` events and the server log
     * name it by, or null when unknown. The server puts it in every INFO it sends a client, so it follows the last
     * INFO.
     */
    public function clientId(): ?int
    {
        return $this->serverInfo?->clientId;
    }

    /**
     * The connection's address as the server sees it (INFO `client_ip`), or null when unknown. Follows the last INFO,
     * like {@see clientId()}.
     */
    public function clientIp(): ?string
    {
        return $this->serverInfo?->clientIp;
    }

    /**
     * Returns a snapshot of traffic counters for this connection.
     */
    public function statistics(): ConnectionStats
    {
        return new ConnectionStats(
            inMsgs: $this->inMsgs,
            outMsgs: $this->outMsgs,
            inBytes: $this->inBytes,
            outBytes: $this->outBytes,
            reconnects: $this->reconnectCount,
        );
    }

    /**
     * Measures the round-trip time to the server by timing a PING/PONG exchange.
     *
     * Bounded by one request-timeout budget. While a reconnect is in flight it first waits for it within
     * that budget ({@see NatsOptions::$waitForReconnect}); the wait is not part of the measured time.
     *
     * @return Future<float> Round-trip time in seconds.
     */
    public function rtt(): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($issuedDuringRecovery): float {
            $deadline = $this->monotonicSeconds() + max(0.1, $this->options->requestTimeoutMs / 1000);

            if ($this->state !== ConnectionState::Open) {
                try {
                    $this->awaitOpenConnection($this->remainingBudgetCancellation($deadline), $issuedDuringRecovery);
                } catch (CancelledException) {
                    throw new TimeoutException('RTT measurement timed out waiting for the connection to be re-established');
                }
            }

            $start = $this->monotonicSeconds();
            $this->flushWithin(
                $deadline,
                $issuedDuringRecovery,
                reportOverflows: !$this->options->slowConsumerErrorsFailOperations,
                reportHandlerFailures: !$this->options->handlerErrorsFailOperations,
            );

            return $this->monotonicSeconds() - $start;
        });
    }

    /** Captured synchronously before an operation queues its own fiber (#145, #203). */
    private function operationIsIssuedDuringRecovery(): bool
    {
        $caller = \Fiber::getCurrent();

        return $caller !== null && $caller === $this->recoveryFiber;
    }

    /**
     * Monotonic clock in seconds (hrtime-based) for deadline/elapsed math, immune to wall-clock
     * jumps (NTP steps, suspend/resume) that make the wall clock non-monotonic (#70). The hard
     * timeout bound on every wait is already a monotonic TimeoutCancellation; this keeps the
     * surrounding loop-guard/elapsed arithmetic monotonic too.
     */
    private function monotonicSeconds(): float
    {
        return hrtime(true) / 1e9;
    }

    /**
     * Opens a transport connection and completes NATS CONNECT/PING handshake.
     *
     * Subscriptions do not survive a terminal close (user disconnect()/drain(), auth failure, or
     * an exhausted reconnect): connecting the same instance again starts from a clean slate, and
     * the application must re-create its subscriptions (nats.go parity, #127).
     *
     * Dial-chain ownership (nats.go conn.mu parity, #145) - what is enforced, exactly: connect()
     * during an in-flight recovery joins the recovery (throwing when the recovery ends without the
     * connection Open, and refusing outright when called from inside the recovery fiber - see the
     * guards below); connect() while another connect() is dialing awaits that dial (same not-Open
     * rule); connect() during drain() throws; and {@see recoverConnection()} ignores recovery
     * requests from stale failure continuations while a user connect() is dialing. A recovery that
     * starts BETWEEN user connects (no connect() in flight) still owns its own dial loop.
     *
     * @return Future<void>
     */
    public function connect(): Future
    {
        // Captured on the CALLER's fiber: the closure below runs on its own async() fiber, so a
        // connect() issued from a listener inside the recovery fiber is only recognizable by the
        // fiber connect() was called from.
        $caller = \Fiber::getCurrent();
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($caller, $issuedDuringRecovery): void {
            // Checked first: a drain waiting for a reconnect, or winding down after its budget ran out,
            // is not in the Draining state, and its teardown would destroy a connection opened now.
            if ($this->drainInProgress) {
                throw new ConnectionException('Cannot connect: drain in progress');
            }

            if ($this->state === ConnectionState::Open) {
                return;
            }

            // An in-flight recovery owns the dial loop: join it and share its outcome instead of
            // racing it with a second connectOnce() chain - the recovery closes the transport at
            // the start of every attempt, which would tear down the socket a concurrent connect()
            // just established and silently drop subscriptions created on that epoch (#145).
            // Checked before the state checks because a concurrent disconnect() may already have
            // moved state to Closed while the recovery fiber is still winding down.
            $recovery = $this->reconnecting;
            if ($recovery !== null) {
                // A connection/error listener runs synchronously inside the recovery fiber - the
                // only fiber that can complete the recovery deferred. Joining from there would
                // await that deferred forever: refuse loudly instead of deadlocking (#145).
                if ($issuedDuringRecovery) {
                    throw new ConnectionException(
                        'connect() cannot join the in-flight recovery from a connection/error listener: '
                        . 'the listener runs inside the recovery fiber, and awaiting the join there '
                        . 'deadlocks. Schedule supervision reconnects with Revolt\EventLoop::queue() and '
                        . 'do not await the scheduled connect from inside the listener (that only moves '
                        . 'the same dependency cycle one fiber away).',
                    );
                }

                // A recovery that disconnect()/drain() stopped never opens the connection, so joining it
                // could only fail - and would hang for good when this caller is itself awaited, however
                // indirectly, by that recovery: a Closed listener that reconnects after a drain() which
                // the recovery's own listener awaits. The close wins over this connect() either way (#145).
                if ($this->closing) {
                    throw new ConnectionException('Recovery was aborted before the connection opened');
                }

                $recovery->getFuture()->await();
                $this->throwUnlessOpenAfterJoin('Recovery was aborted before the connection opened');

                return;
            }

            // A user connect()'s performConnect() emits lifecycle events (Connected/Closed)
            // synchronously on its own fiber, and a listener that calls connect() from there runs on
            // that same fiber. Joining the still-pending $connecting deferred - or dialing afresh once
            // it was settled - would await an outcome only the suspended emitting fiber can produce: a
            // permanent deadlock. Refuse loudly, mirroring the recovery-fiber guard above (#145).
            if ($caller !== null && $caller === $this->connectFiber) {
                throw new ConnectionException(
                    'connect() cannot be re-entered from a connection/error listener: the listener runs '
                    . 'inside the connecting fiber, and awaiting the re-entrant connect there deadlocks. '
                    . 'Schedule supervision reconnects with Revolt\EventLoop::queue() and do not await '
                    . 'the scheduled connect from inside the listener (that only moves the same '
                    . 'dependency cycle one fiber away).',
                );
            }

            // Coalesce concurrent user connects the same way recoverConnection() coalesces
            // recoveries: the second caller awaits the first dial's outcome (#145).
            $inFlight = $this->connecting;
            if ($inFlight !== null) {
                $inFlight->getFuture()->await();
                $this->throwUnlessOpenAfterJoin('Connect was aborted before the connection opened');

                return;
            }

            $deferred = new DeferredFuture();
            // Suppress unhandled-error reporting for the no-waiter case; awaiting callers still
            // receive the error from await().
            $deferred->getFuture()->ignore();
            $this->connecting = $deferred;
            // The fiber that runs performConnect() below, so the caller-fiber guard above can refuse a
            // listener-initiated re-entry. Held until the finally (not settleConnecting()) so it stays
            // armed through the terminal Closed emission, where $connecting is already settled (#145).
            $this->connectFiber = \Fiber::getCurrent();

            // A fresh connect re-arms the recovery paths after a prior disconnect()/drain() (#84).
            // Only this fresh-dial path resets close-intent: the joining paths above must not
            // disarm a concurrent disconnect() (#145).
            $this->closing = false;
            $this->closedAnnounced = false;
            // The requests of the connection this dials live until the application closes it (#213); those of the
            // connection before keep the lifetime they had, which that connection's close ended, or its close count.
            $this->requestLifetime = new DeferredCancellation();

            try {
                $this->performConnect();
            } catch (\Throwable $e) {
                // performConnect() settles $connecting before each of its own emissions; this covers
                // the owned-recovery hand-off, whose failure leaves $connecting pending. Idempotent.
                $this->settleConnecting($e);

                throw $e;
            } finally {
                $this->connectFiber = null;
            }

            // A success, direct or through the owned recovery hand-off, already settled $connecting before
            // emitting Connected; it is still pending here only when a close stopped the hand-off.
            $this->settleConnecting(null);
            // The dial can RESOLVE without the connection opening: an owned recovery aborted by a
            // concurrent disconnect()/drain() returns without throwing, leaving state Closed. Callers
            // treat a resolved connect() as "connected", so a not-Open outcome must surface as a
            // failure - for the owner exactly as it already does for joiners (#145).
            $this->throwUnlessOpenAfterJoin('Connect was aborted before the connection opened');
        });
    }

    /**
     * A joined dial can RESOLVE without the connection opening: performRecovery() completes (rather
     * than errors) its deferred when a concurrent disconnect()/drain() set close-intent mid-recovery,
     * and the connecting deferred inherits that outcome through the recovery hand-off. Callers of
     * connect() treat resolution as "connected", so a join whose outcome is not Open must surface as
     * a failure, not as success (#145).
     *
     * @phpstan-impure Reads state mutated across the caller's suspension points.
     */
    private function throwUnlessOpenAfterJoin(string $message): void
    {
        if ($this->state !== ConnectionState::Open) {
            throw new ConnectionException($message);
        }
    }

    /**
     * Waits for an in-flight reconnect before an operation that needs an open connection, instead of
     * failing the operation at once ({@see NatsOptions::$waitForReconnect}).
     *
     * Failing on the spot starved synchronous applications. A recovery only advances while something
     * waits on the event loop - its dials, handshake reads and backoff timers are loop callbacks - and
     * awaiting an operation that fails immediately never gets the loop past its microtask phase. A
     * long-running synchronous process (a queue worker, a daemon) whose operations all failed that way
     * left a recovery the heartbeat had started in the background parked for good: the state stayed
     * Connecting and every operation failed until the process restarted. Awaiting the PENDING recovery
     * future suspends the caller for real, which is what lets the loop run the recovery to its end.
     *
     * Loops, because a finished recovery can be followed by another one before the caller resumes.
     * Refuses - the fail-fast behaviour - when waiting is disabled, when the user is closing the
     * connection, when no recovery is in flight (Idle, or terminally Closed: nothing will reopen the
     * connection), and when the operation was issued inside the active recovery fiber: a listener called during recovery (a
     * Disconnected or error listener) runs inside it, and waiting there would await a deferred only that
     * suspended fiber can complete (#145). A recovery that a failed initial connect() hands off to runs in
     * the connect fiber, which is then the recovery fiber; any other caller - a Connected or Reconnected
     * listener included, which runs once the recovery is over - can wait safely. A
     * recovery that fails surfaces its own error (e.g. "Reconnect attempts exhausted"), exactly as a
     * joined connect() does.
     *
     * The wait is bounded only by $cancellation. Callers derive it from their own single budget, so the
     * reconnect wait and the operation itself share one timeout.
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param bool $acceptDraining Whether a Draining connection is usable (the read path's rule).
     * @param bool $duringDrainDelivery Whether a Draining connection is usable while the drain still delivers (a
     *        request's rule, #213): checked as the wait ends, so that what follows it without suspending - the
     *        registration of a SUB, the write of a PUB - is admitted by the drain as it is then, never as it was.
     *
     * @throws ConnectionException When the connection is not open and there is nothing to wait for.
     * @throws CancelledException When $cancellation fires first; callers map it to their timeout error.
     */
    private function awaitOpenConnection(?Cancellation $cancellation, bool $issuedDuringRecovery, bool $acceptDraining = false, bool $duringDrainDelivery = false): void
    {
        while (!$this->isUsableForOperations($acceptDraining, $duringDrainDelivery)) {
            $recovery = $this->reconnecting;
            if (
                $recovery === null
                || !$this->options->waitForReconnect
                || $this->closing
                || $issuedDuringRecovery
            ) {
                throw new ConnectionException('Connection is not open');
            }

            $recovery->getFuture()->await($cancellation);
        }
    }

    /**
     * Whether the connection currently accepts operations: Open, or also Draining for the read path, and for a request
     * while the drain still delivers ({@see drainStillDelivers()}, #213).
     */
    private function isUsableForOperations(bool $acceptDraining, bool $duringDrainDelivery = false): bool
    {
        if ($this->state === ConnectionState::Open) {
            return true;
        }

        return $this->state === ConnectionState::Draining
            && ($acceptDraining || ($duringDrainDelivery && $this->drainStillDelivers()));
    }

    /**
     * Gives the event loop one tick after a publish was buffered during a reconnect
     * ({@see NatsOptions::$waitForReconnect}). Buffering returns without ever suspending, so a
     * synchronous publisher that only buffered would never let the loop run the recovery that flushes
     * the buffer: the recovery stayed parked until the buffer filled and every later publish threw.
     * The frame is already buffered in order, so yielding here cannot reorder anything.
     */
    private function yieldToInFlightRecovery(): void
    {
        if ($this->options->waitForReconnect) {
            delay(0);
        }
    }

    /**
     * Recovers a connection whose socket failed a bounded write - a request's PUB/HPUB, a SUB, or the
     * PING of flush() or rtt() - and waits for it the way an operation waits for a recovery already in flight
     * ({@see awaitOpenConnection()}): within the caller's own budget, and not at all when waiting is
     * disabled. A recovery that outlasts the budget carries on without the caller. A reconnect that the
     * recovery's Reconnected listener leaves in flight is waited for within the same budget.
     *
     * Such a write used to leave the connection Open on the dead socket, its raw error reaching the caller,
     * and every operation that wrote a control frame failed the same way until the heartbeat noticed. These
     * hand the recovery to its own fiber, as the heartbeat does, so that a caller with a budget keeps to it; a
     * plain publish does as well, and hands its frame to the reconnect buffer ({@see handOverFailedPublish()}).
     * It joins a recovery another fiber already runs, and starts none for a connection since replaced
     * ({@see recoverConnection()}). With reconnect off it closes the connection for good, and the caller gets
     * its "Reconnect is disabled".
     *
     * A request's PUB/HPUB that fails again, on the connection this brought back, does not come here a second time:
     * it fails, and starts the next recovery without waiting for it ({@see secondWriteFailure()}, #471).
     *
     * @param int $generation The {@see $connectionGeneration} the failed write ran on.
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param bool $duringDrainDelivery Whether the operation, a request's, may go on on a connection a drain() took
     *        over meanwhile, while that drain still delivers (#213): a drain that waited for this recovery, which
     *        kept the reply inbox, replayed with the rest. Only for a write made while the connection was Open: one
     *        made while it was Draining is not retried ({@see publishFrameWithin()}).
     *
     * @throws ConnectionException When the connection does not come back, or at once when waiting is disabled.
     * @throws CancelledException When $cancellation fires first; callers map it to their timeout error.
     */
    private function recoverAfterFailedWrite(int $generation, \Throwable $writeError, Cancellation $cancellation, bool $issuedDuringRecovery, bool $duringDrainDelivery = false): void
    {
        $recovery = async(function () use ($generation, $writeError): void {
            $this->recoverConnection(failedGeneration: $generation, cause: $writeError);
        });
        // A recovery nobody waits for fails on its own terms: the connection closes, and says so.
        $recovery->ignore();

        if (!$this->options->waitForReconnect) {
            throw new ConnectionException('Connection is not open', 0, $writeError);
        }

        $recovery->await($cancellation);

        // A drain() holds the connection whose write failed - the write was made while it was Draining, or the drain
        // took it over before the recovery could replace it - and close-intent kept the recovery from reconnecting: the
        // drain closes that connection, and a request does not go on, or write again, on it (#213).
        if ($this->state === ConnectionState::Draining && $this->connectionGeneration === $generation) {
            throw new ConnectionException('Connection is not open', 0, $writeError);
        }

        if (!$this->isUsableForOperations(false, $duringDrainDelivery)) {
            try {
                // The recovery announced the new connection before it ended, and the listener, or what it
                // called, may have started another reconnect since: waited for within the same budget, like
                // any reconnect in flight.
                $this->awaitOpenConnection($cancellation, $issuedDuringRecovery, duringDrainDelivery: $duringDrainDelivery);
            } catch (ConnectionException) {
                // Nothing to wait for, or it did not reopen the connection: the user is closing it, a connect()
                // owns the dial, or the connection was closed for good.
                throw new ConnectionException('Connection is not open', 0, $writeError);
            }
        }
    }

    /**
     * What a call whose write failed on the new connection too fails with (#471): a ConnectionException, with that
     * write's own error - Amp's StreamException, say, which is not a NatsThrowable - as its previous one. The
     * recovery of the connection the write ran on is started in a fiber of its own and not waited for, since the call
     * fails either way; without it the connection stayed Open on the dead socket. It joins a recovery another fiber
     * already runs, and starts none for a connection since replaced or one the user is closing
     * ({@see recoverConnection()}). With reconnect off it closes the connection for good.
     *
     * @param int $generation The {@see $connectionGeneration} the failed write ran on.
     */
    private function secondWriteFailure(int $generation, \Throwable $writeError): ConnectionException
    {
        async(function () use ($generation, $writeError): void {
            $this->recoverConnection(failedGeneration: $generation, cause: $writeError);
        })->ignore();

        return new ConnectionException('Connection lost again: the write failed on the new connection too', 0, $writeError);
    }

    /**
     * Whether a frame whose dispatch failed means the connection is finished: a fatal -ERR, which the server
     * sends right before it closes the socket, or, outside a drain, a PONG the socket would not take. Nothing
     * else does: not an -ERR the server sends while keeping the connection open, such as the one rejecting a
     * SUB beyond the maximum subscriptions ({@see isServerErrorKeepingTheConnectionOpen()}), which since 2.10.1
     * had ended healthy connections; not a full subscription queue, where one subscriber fell behind; not
     * anything else a frame throws. During a drain a PONG the socket would not take ends the drain's flush
     * instead ({@see handleFrame()}): the connection is closing anyway.
     */
    private function frameFailureEndsConnection(\Throwable $failure): bool
    {
        return ($this->connectionEndingFailures[$failure] ?? false) === true;
    }

    /**
     * Whether $failure, which a read of this connection threw, is the failure of a frame that ended the connection
     * ({@see frameFailureEndsConnection()}): a fatal -ERR, such as 'Stale Connection' or 'User Authentication
     * Expired', which the server sends right before it closes the connection, or, outside a drain, a PONG the socket
     * would not take. The read that met such a frame recovered the connection before it threw (#171), within its own
     * wait when waiting for a reconnect is enabled: by the time the caller sees the failure, the connection can be
     * open again on a new socket, still reconnecting, or closed for good, and the failure says only why the old one
     * ended. Every other failure answers false: an -ERR the server keeps the connection open for, a full
     * subscription queue, a handler's exception, and what a read throws when the socket itself went (the connection
     * reports the socket's own error as it starts the reconnect).
     *
     * The one classifier of such a failure: the library's operations that outlive a connection ask it, through
     * NatsClient, to tell a failure that ended the connection from one that ended only their read. The pull
     * consumer engine does, whose infinite run goes on after such a failure as it goes on after a lost connection
     * ({@see \IDCT\NATS\JetStream\JetStreamContext::consumePipelined()}, #210), and so does
     * JetStreamContext::fetchBatch(), which returns what it received when its read meets such a failure, as
     * requestMany() does, also once the reconnect has reopened the connection (#196).
     *
     * @internal Low-level mechanism for the library's own operations; not general API.
     */
    public function endedTheConnection(\Throwable $failure): bool
    {
        return $this->frameFailureEndsConnection($failure);
    }

    /**
     * Recovers a connection that a frame said was finished ({@see frameFailureEndsConnection()}), so that the
     * read that met the frame is the only operation to fail (#171). Left Open, the connection had the next
     * operation write into the socket the server had closed, where it failed as well, or with reconnect on
     * waited out its whole timeout first.
     *
     * The recovery runs in its own fiber, like the one a failed control write starts, and the read waits for
     * it only within its own budget, the way it waits for a reconnect already in flight. With reconnect off
     * the recovery just closes the connection for good, so the caller's next operation finds it Closed. With
     * reconnect on, a read that may not wait for a reconnect ({@see NatsOptions::$waitForReconnect}) does
     * not wait for this one: the recovery has left Open before any later operation runs, since it was queued
     * first. It joins a recovery another fiber already runs, and starts none for a connection since replaced
     * or one the user is closing ({@see recoverConnection()}).
     *
     * The read then fails with the frame's own error, which says why the connection ended. How the recovery
     * ends - reopened, closed because reconnect is off, given up - is announced by the connection events.
     *
     * @param int $generation The {@see $connectionGeneration} the frame was read on.
     * @param \Throwable $frameError The frame's error, the cause of the recovery's own failure (#172).
     */
    private function recoverAfterEndingFrame(int $generation, \Throwable $frameError, ?Cancellation $cancellation): void
    {
        $recovery = async(function () use ($generation, $frameError): void {
            $this->recoverConnection(failedGeneration: $generation, cause: $frameError);
        });
        // A recovery nobody waits for fails on its own terms: the connection closes, and says so.
        $recovery->ignore();

        // With reconnect off, or no attempt allowed (#268), the read waits for the recovery that closes the connection.
        if ($this->reconnectsAfterLoss() && !$this->options->waitForReconnect) {
            return;
        }

        try {
            $recovery->await($cancellation);
        } catch (\Throwable) {
            // Closed for good (reconnect off, attempts used up, credentials refused), or the read's own
            // deadline ended the wait while the recovery carries on: either way the caller gets the frame's
            // error.
        }
    }

    /**
     * Recovers a connection whose socket failed the read of one of the library's operations - a read with a
     * wake-up ({@see readChunk()}): the read of an operation that waits for a result of its own, or a flush's
     * read for its PONG - and waits for it the way the operation waits for a reconnect another fiber runs:
     * within the operation's own wait. With waiting disabled it does not wait at all, and the operation fails
     * at once with "Connection is not open", the read's error its cause, as one whose control write noticed
     * the loss does (#178).
     *
     * Such a read used to run the recovery inline, as your own processIncoming() still does, so neither the
     * operation's deadline nor its wake-up could end the wait: with the server down for two seconds, a request
     * with a one-second timeout returned after two, and so did a poll whose message a delivery still under way
     * brought during the outage. The recovery runs in its own fiber instead, like the one a failed control write
     * or a connection-ending frame starts ({@see recoverAfterFailedWrite()}, {@see recoverAfterEndingFrame()}),
     * and $waitCancellation, the operation's deadline composed with its wake-up, bounds the wait: the deadline
     * ends it with the caller's cancellation, so that the operation times out, and the wake-up ends it with the
     * read returning, so that the operation looks again. Either way the recovery carries on, announces the new
     * connection once it is over, and fails on its own terms when it gives up. A recovery that ends while the
     * read waits ends the wait as well, with its outcome: the read returns and the operation looks again before
     * it reads the new connection, as after a reconnect it joined, or gets the recovery's error. A recovery
     * another fiber already runs is joined within the same wait, as before. Successful recovery releases this
     * read alongside joiners, before the Reconnected listener and replay delivery finish (#202).
     *
     * The recovery fiber is then the one started here, not the read's: a listener called during the recovery
     * runs inside it, and an operation issued from there is refused a join, as for a failed write
     * ({@see awaitOpenConnection()}).
     *
     * @param int $generation The {@see $connectionGeneration} the failed read ran on.
     * @param \Throwable $readError The read's error, the cause of the recovery's own failure (#172).
     * @param Cancellation|null $waitCancellation What the read waits with: the caller's cancellation and the
     *        read's wake-up, whichever are given.
     *
     * @throws CancelledException When $waitCancellation fires first, or had fired by the time the read's error was
     *         reported; the read tells the deadline from the wake-up.
     * @throws ConnectionException When the recovery gives up, or closes the connection because reconnect is off (or
     *         allows no attempt, #268); at once, with $readError as its previous, when waiting for a reconnect is
     *         disabled and there is a reconnect to wait for.
     */
    private function recoverAfterFailedOperationRead(int $generation, \Throwable $readError, ?Cancellation $waitCancellation): void
    {
        if ($this->reconnecting !== null) {
            $this->recoverConnection(joinCancellation: $waitCancellation, failedGeneration: $generation, cause: $readError);

            return;
        }

        $ready = new DeferredFuture();
        $ready->getFuture()->ignore();
        $recovery = async(function () use ($generation, $readError, $ready): void {
            try {
                $this->recoverConnection(failedGeneration: $generation, cause: $readError, operationReady: $ready);
                // A guard or a joined recovery may have returned without running our own recovery.
                if (!$ready->isComplete()) {
                    $ready->complete();
                }
            } catch (\Throwable $error) {
                if (!$ready->isComplete()) {
                    $ready->error($error);
                }

                throw $error;
            }
        });
        // A recovery nobody waits for fails on its own terms: the connection closes, and says so.
        $recovery->ignore();

        // Waiting disabled: the operation fails at once, as every operation does while a reconnect is in flight,
        // rather than find the connection not open at its next read. A flush that read on instead met either
        // the PONG the recovery's first attempt fails or the closed connection, depending on how long the
        // transport's close took. Not when the operation's wait ended while the read's error was reported:
        // what it waits for came meanwhile, in a delivery still under way, or its deadline passed, and the read
        // tells which from the cancellation. Reconnect off, or no attempt allowed (#268): the operation waits for the
        // recovery, which closes the connection and fails with "Reconnect is disabled".
        if ($this->reconnectsAfterLoss() && !$this->options->waitForReconnect) {
            $waitCancellation?->throwIfRequested();

            throw new ConnectionException('Connection is not open', 0, $readError);
        }

        $ready->getFuture()->await($waitCancellation);
    }

    /**
     * Runs one user-initiated connect - dial + handshake with the standing failure policy (auth
     * failures fail fast; other failures hand off to recovery or the initial-connect retry loop;
     * otherwise the connection closes terminally). Serialized by {@see connect()}.
     */
    private function performConnect(): void
    {
        try {
            $this->connectOnce();
        } catch (AuthenticationException $e) {
            $this->abandonConnectIfClosed($e);

            // An auth failure will not resolve by retrying: fail fast instead of entering reconnect.
            $this->markClosedForGood();
            $this->closeTransportBestEffort();
            $this->releaseRuntimeState();
            // Settle before emitting Closed so the deferred is never pending under a listener (#145).
            $this->settleConnecting($e);
            $this->emitEvent(ConnectionEvent::Closed, $e);

            throw $e;
        } catch (\Throwable $e) {
            $this->abandonConnectIfClosed($e);

            if ($this->reconnectsAfterLoss()) {
                // ownedByConnect: this hand-off runs inside the connect fiber while $connecting is
                // still set - it is the one recovery request the in-flight-connect guard must admit.
                $this->recoverConnection(ownedByConnect: true);

                return;
            }

            // retry-on-failed-initial-connect (#56): keep retrying the first connect even when
            // ongoing reconnect is disabled.
            if ($this->options->retryOnFailedInitialConnect
                && $this->options->maxReconnectAttempts > 0
                && $this->retryInitialConnect()
            ) {
                return;
            }

            $this->markClosedForGood();
            $this->closeTransportBestEffort();
            $this->releaseRuntimeState();
            // Settle before emitting Closed (deferred never pending under a listener, #145) and with
            // the SAME wrapped exception the direct caller receives, so joiners see one error type.
            $wrapped = new ConnectionException($e->getMessage(), (int) $e->getCode(), $e);
            $this->settleConnecting($wrapped);
            $this->emitEvent(ConnectionEvent::Closed, $e);
            throw $wrapped;
        }

        $this->abandonConnectIfClosed();

        $this->markConnectionOpen();
        // Settle $connecting before running the listener: the deferred must never be pending while user
        // code runs, or a listener-initiated connect() join would await an outcome only this (now
        // suspended-in-the-listener) fiber can produce - a deadlock - and a concurrent live-epoch failure
        // could be swallowed by recoverConnection()'s guard (#145).
        $this->settleConnecting(null);
        $this->emitEvent(ConnectionEvent::Connected);
    }

    /**
     * Ends the connect() in progress when disconnect() overtook it while it was dialling
     * ({@see abandonConnectAfterClose()}); otherwise does nothing.
     *
     * @phpstan-impure Reads close-intent, which disconnect() sets while this connect is suspended.
     */
    private function abandonConnectIfClosed(?\Throwable $cause = null): void
    {
        if ($this->closing) {
            $this->abandonConnectAfterClose($cause);
        }
    }

    /**
     * Ends a connect() that disconnect() overtook while it was dialling: the close wins (#145), so the
     * socket this connect opened is closed again, nothing reconnects, and - disconnect() having announced
     * the close - no second Closed event is emitted. The caller gets the failure a connect() that joins a
     * stopped reconnect gets. Without this the dial went Open behind the close: a connection that
     * reported Closed, with close-intent still set so that nothing would ever recover it.
     */
    private function abandonConnectAfterClose(?\Throwable $cause): never
    {
        $this->state = ConnectionState::Closed;
        $this->closeTransportBestEffort();
        $aborted = new ConnectionException('Connect was aborted before the connection opened', 0, $cause);
        $this->settleConnecting($aborted);

        throw $aborted;
    }

    /**
     * Marks the connection Closed for good on a path that gave up on it - a connect or a reconnect that
     * failed for good - and claims the Closed event that path emits once its clean-up is done. Claimed
     * now, before the clean-up's awaited transport close: a disconnect() issued meanwhile, or a drain()
     * whose budget runs out meanwhile, then ends quietly instead of announcing the same close again.
     */
    private function markClosedForGood(): void
    {
        $this->state = ConnectionState::Closed;
        $this->closedAnnounced = true;
    }

    /**
     * Resolves and clears the in-flight connect() deferred exactly once. Called before every
     * synchronous lifecycle emission on a direct performConnect() exit path so the deferred is never
     * pending while user code (a connection/error listener) runs: a pending $connecting under a
     * listener re-opens the join deadlock (a listener's connect() awaiting a deferred only the
     * suspended emitting fiber can complete) and the swallowed-recovery window (#145). The
     * owned-recovery hand-off settles it before its Connected as well ({@see recoverConnection()}).
     * Idempotent - connect() settles it again after performConnect() returns, for a hand-off that a
     * close stopped or that failed.
     */
    private function settleConnecting(?\Throwable $error): void
    {
        $deferred = $this->connecting;
        if ($deferred === null) {
            return;
        }

        $this->connecting = null;
        if ($error === null) {
            $deferred->complete();
        } else {
            $deferred->error($error);
        }
    }

    /**
     * Closes the transport and marks the runtime as closed.
     *
     * Locally queued, undelivered messages (already parsed and counted in `inMsgs`, awaiting
     * dispatch) are discarded without being delivered - nats.go Close() parity (#134). Use
     * {@see drain()} for the lossless path: it delivers the buffered backlog before closing. What a
     * JetStream pull consumer run's pulls hold is discarded the same way, wherever the run is
     * ({@see isDiscardingUndelivered()}, #207).
     *
     * @return Future<void>
     */
    public function disconnect(): Future
    {
        // Captured on the CALLER's fiber, as connect() does: a disconnect() issued from a listener inside the
        // reconnect it stops must not wait for that reconnect ({@see awaitStoppedDials()}).
        $caller = \Fiber::getCurrent();

        return async(function () use ($caller): void {
            // A close already announced - by a drain(), a reconnect that gave up, an earlier (or a
            // concurrent) disconnect() - is not announced again: this closes quietly (drain() then
            // disconnect() is a common shutdown idiom).
            $announce = !$this->closedAnnounced;

            // Signal close-intent BEFORE closing the socket so an in-flight reconnect/heartbeat read
            // cannot race to re-open the connection after the user asked to close it (#84).
            $this->setCloseIntent();
            // A drain() this interrupts hands nothing more over, also while the close below is awaited with the
            // state still Draining (#207), and takes no request more (#213).
            $this->drainDelivers = false;
            // The requests in flight end now, wherever they wait, rather than once the close below fails their reads,
            // which a close that takes a while holds up (#213).
            $this->requestLifetime->cancel();
            $stopped = $this->stoppedDials();
            // This disconnect announces the close below: a drain() it interrupts must not announce it
            // again when it ends, even if it ends first.
            $this->closedAnnounced = true;
            $this->transport->close()->await();
            $this->state = ConnectionState::Closed;

            // Release per-connection state so a long-lived/pooled client (or one disconnect()ed and
            // later reused) does not retain handler closures, buffered messages, parser bytes, or the
            // reconnect buffer until the whole object is GC'd (#85). Mirrors drain()'s teardown.
            $this->releaseRuntimeState();

            if ($announce) {
                $this->emitEvent(ConnectionEvent::Closed);
            }

            $this->awaitStoppedDials($stopped, $caller);
        });
    }

    /**
     * Records the user's close-intent (disconnect()/drain()): an in-flight reconnect stops at its next
     * check instead of reopening the connection (#84), and its backoff delay is cut short so it stops at
     * once - rather than keep running, and keep a connect() that joins it waiting, until the delay ends.
     * The dial in progress, a reconnect's or a connect()'s, is stopped too where the transport can stop
     * it ({@see dialTransport()}).
     */
    private function setCloseIntent(): void
    {
        $this->closing = true;
        $this->cancelPingTimer();
        $this->reconnectBackoff?->cancel();
        $this->dialStop?->cancel();
    }

    /**
     * The reconnect and the connect() in progress, each with the fiber that runs it: what a close that has
     * just set close-intent stops, for {@see awaitStoppedDials()}. Taken before the close announces itself,
     * so the wait is not for a connect() that a Closed listener starts.
     *
     * @return list<array{DeferredFuture<void>, ?\Fiber<mixed, mixed, mixed, mixed>}>
     */
    private function stoppedDials(): array
    {
        $stopped = [];
        if ($this->reconnecting !== null) {
            $stopped[] = [$this->reconnecting, $this->recoveryFiber];
        }

        if ($this->connecting !== null) {
            $stopped[] = [$this->connecting, $this->connectFiber];
        }

        return $stopped;
    }

    /**
     * Waits for the reconnect or the connect() that a close stopped to end, so that disconnect() and drain()
     * resolve with nothing they stopped still running. A connect() issued after the close then dials afresh.
     * It used to meet the stopped reconnect still dialling, and fail with "Recovery was aborted before the
     * connection opened"; in a synchronous application that reconnect never got the event-loop time to end,
     * and every connect() failed that way.
     *
     * Bounded by the connect timeout, which is how long a transport that cannot stop its dial may take to
     * end it ({@see CancellableDialTransportInterface}); a connection listener could take any time at all.
     * Skipped for the fiber that runs what was stopped: a close called from a listener called during it (a
     * Disconnected or error listener) runs inside it, and waiting there would await what only that suspended
     * fiber can complete (#145). A Reconnected listener runs once the reconnect is over, and is not waited for.
     *
     * @param list<array{DeferredFuture<void>, ?\Fiber<mixed, mixed, mixed, mixed>}> $stopped From {@see stoppedDials()}.
     * @param ?\Fiber<mixed, mixed, mixed, mixed> $caller The fiber that called the close.
     */
    private function awaitStoppedDials(array $stopped, ?\Fiber $caller): void
    {
        if ($stopped === []) {
            return;
        }

        // A referenced timer, unlike a TimeoutCancellation's: what the stopped dial waits for may hold no watcher
        // that keeps the event loop running, and the close must still return at the bound.
        $bound = new DeferredCancellation();
        $timer = EventLoop::delay($this->options->connectTimeoutMs / 1000, static function () use ($bound): void {
            $bound->cancel();
        });
        foreach ($stopped as [$deferred, $fiber]) {
            if ($caller !== null && $caller === $fiber) {
                continue;
            }

            try {
                $deferred->getFuture()->await($bound->getCancellation());
            } catch (\Throwable) {
                // However it ended, or if it is still running at the bound, the close stands.
            }
        }

        EventLoop::cancel($timer);
    }

    /**
     * Releases per-connection runtime state: subscription registry and handler closures, queued
     * messages, delivery counters, parser bytes, and the reconnect buffer. Must run on every
     * terminal transition to Closed - not just user disconnect() - so payloads and closures never
     * outlive the connection, and a later manual connect() starts from a clean slate instead of
     * resurrecting sids from a dead epoch when a future recovery replays subscriptionMeta (#127).
     */
    private function releaseRuntimeState(): void
    {
        $this->subscriptions = [];
        $this->subscriptionMeta = [];
        $this->pendingMessages = [];
        $this->pendingDirty = [];
        $this->stoppedByAFailure = [];
        $this->receivedCounts = [];
        $this->deliveredCounts = [];
        $this->autoUnsubMax = [];
        // Mux request inbox (#118): a terminal close ends the epoch. Clearing muxSid/muxBase forces a
        // fresh ensureMuxInbox() (new random base + sid) on the next connect(); clearing muxRequests drops
        // any still-registered in-flight request - its fiber terminates via the wait-loop state
        // gate / recovery exception, not via the map. muxTokenSeq is intentionally NOT reset (the new
        // random base makes any cross-epoch token undeliverable regardless). The requests' wake-ups are
        // dropped with them, not fired (#180): nothing waits on past a terminal close - a read on the socket
        // fails with the closed transport, one parked for the read slot is released with it, one waiting for a
        // recovery that gave up fails with it - and each request's loop exits on the close count anyway
        // ({@see $terminalCloses}), as the one a rejection woke right before this close does.
        $this->forgetMux();
        $this->muxRequests = [];
        $this->muxRequestsBySubject = [];
        // A fresh connect() may target an account/server that permits the reply-inbox wildcard, so a
        // terminal close clears the rejection latch and lets ensureMuxInbox() re-attempt the mux (#167).
        $this->muxRejected = false;
        // The next connection's first mux starts afresh too: nothing to release, no fence to wait for, and no
        // set-up still under way for this one to join (it fails with the closed connection).
        $this->awaitMuxFence = false;
        $this->muxSidsToRelease = [];
        $this->muxInboxSetup = null;
        $this->terminalCloses++;
        $this->unboundedSids = [];
        $this->subscriptionRejectionHandlers = [];
        $this->retiringInboxes = [];
        // The guarded inboxes went with their subscriptions, and the server dropped whatever it held with the
        // connection: nothing is left to confirm, reject or release (#175).
        $this->guardedSids = [];
        $this->unconfirmedSids = [];
        $this->guardedSidsToRelease = [];
        $this->removeAfterDelivery = [];
        $this->reconnectBuffer = '';
        $this->parser = new ProtocolParser();
        // Terminal close: no PONG will ever arrive for a queued PING, so parked flush/rtt waiters
        // must observe the close instead of idling out their deadlines (#117).
        $this->failPongWaiters(new ConnectionException('Connection closed before the server answered the PING'));
        // Nothing more will be delivered to the subscriptions released above: an operation's read still waiting for
        // one looks again, and finds the connection closed.
        $wakes = array_values($this->deliveryWakes);
        $this->deliveryWakes = [];
        if ($this->reconnecting !== null) {
            array_push($this->wakesAfterRecovery, ...$wakes);

            return;
        }

        foreach ($wakes as $wake) {
            $wake->cancel();
        }
    }

    /**
     * Releases the runtime state of a connection that a terminal close ends ({@see releaseRuntimeState()}), and emits a
     * loud error naming the count of parsed-but-undelivered inbound messages discarded with it, mirroring the
     * outbound reconnect-buffer discard (#123) so an inbound backlog dropped at close is never silent - the same
     * observable-drop principle as #134. drain() reports its own bounded-deadline discard (#149), except when it cannot
     * wait for a reconnect and closes instead, and disconnect() is the documented lossy nats.go Close() path, so it does
     * not route through here (#158).
     *
     * Counted, then released, then reported (#494): the error listener can await, and a delivery under way went on
     * meanwhile and handed over messages that the report had just counted as discarded. Clearing the queues alone would
     * not stop it, since it holds its subscription's queue: it stops because the subscription is gone.
     */
    private function reportDiscardedInboundBacklog(): void
    {
        $undelivered = 0;
        foreach ($this->pendingMessages as $queue) {
            $undelivered += $queue->count();
        }

        $this->releaseRuntimeState();

        if ($undelivered > 0) {
            // emitErrorSafely, not emitError: this runs on terminal-close paths immediately before
            // emitEvent(Closed), and emitError() logs BEFORE its listener-throw
            // guard - a throwing user logger here would otherwise skip what follows (#158).
            $this->emitErrorSafely(new NatsException(sprintf(
                'Connection closed: %d parsed inbound message(s) were discarded undelivered',
                $undelivered,
            )));
        }
    }

    /**
     * Best-effort transport close for terminal failure exits, mirroring disconnect(), and before each
     * reconnect attempt dials. connectOnce() opens the socket before the handshake can fail, so every
     * path that gives up (terminal connect failure, exhausted or auth-aborted recovery) must close it -
     * otherwise the fd stays pinned by the transport until the client object itself is GC'd (#133).
     * Close failures are irrelevant here: the socket may already be gone, and the terminal state
     * transition, or the next attempt, is what matters.
     */
    private function closeTransportBestEffort(): void
    {
        try {
            $this->transport->close()->await();
        } catch (\Throwable) {
            // Ignore: already closed/broken sockets must not mask the original failure.
        }
    }

    /**
     * Writes raw bytes with the WAIT bounded by $cancellation. A transport write suspends the
     * calling fiber on backpressure (a peer stalling with a full send buffer) and cannot be
     * cancelled mid-flight, so the write runs on its own fiber and only the wait is bounded: on
     * cancellation the caller proceeds - drain() treats it as a wedged transport and tears down
     * (its socket close then errors the abandoned write out), flush() times out - while the
     * fiber's late outcome is ignored. Only bounded-time contracts (drain, flush) pay the extra
     * fiber; hot paths keep the direct single-fiber write.
     *
     * @param DeferredFuture<null>|null $pongSlot The pong slot of the PING that $bytes end with ({@see newPongSlot()}).
     *        The writer queues it right before it hands the bytes to the transport, so that its place in the queue is
     *        its PING's place on the wire ({@see enqueuePongSlot()}). A writer that runs after the caller stopped
     *        waiting still queues it with its PING, whose PONG is then owed to it; a write that fails takes it out
     *        again, since its PING never reached the wire.
     * @param (\Closure():void)|null $beforeWrite A guarded publish's guard ({@see publishGuarded()}, #206), called by
     *        the writer before it queues anything or hands the bytes over: the writer runs in a fiber of its own, after
     *        the caller's last check, so a rejection recorded in between still stops the write. What it throws fails the
     *        write, nothing written. Must not suspend.
     */
    private function writeBounded(string $bytes, Cancellation $cancellation, ?DeferredFuture $pongSlot = null, ?\Closure $beforeWrite = null): void
    {
        $write = async(function () use ($bytes, $pongSlot, $beforeWrite): void {
            $beforeWrite?->__invoke();
            if ($pongSlot !== null) {
                $this->pongWaiters[] = $pongSlot;
            }

            try {
                $this->writeControlFrame($bytes)->await();
            } catch (\Throwable $writeError) {
                if ($pongSlot !== null) {
                    $this->discardPongSlot($pongSlot);
                }

                throw $writeError;
            }
        });
        $write->ignore();
        $write->await($cancellation);
    }

    /**
     * The remaining budget until $deadline as a cancellation for one bounded drain write; never
     * zero so a deadline razor-edge still surfaces as a cancellation, not an invalid timeout.
     */
    private function remainingBudgetCancellation(float $deadline): Cancellation
    {
        return new TimeoutCancellation(max(0.001, $deadline - $this->monotonicSeconds()));
    }

    /**
     * Gracefully drains all subscriptions, flushes pending messages, then closes.
     *
     * One budget (~requestTimeoutMs) bounds the whole drain. While a reconnect is in flight the drain
     * first waits for it within that budget ({@see NatsOptions::$waitForReconnect}): the reconnect
     * flushes the publishes buffered during the outage, then the new connection is drained as usual. If
     * the budget runs out first the drain still ends Closed - it stops the reconnect, runs its usual
     * backlog pass and reports the buffered publishes it discards through the error listener. A drain
     * that cannot wait (waiting disabled, or called from a listener that runs inside the reconnect - a
     * Disconnected or error listener) closes the connection and throws, like nats.go's Drain() while
     * reconnecting, rather than leaving the reconnect to reopen a connection the application is shutting
     * down.
     *
     * A connection the server has closed, with nothing having read that yet, is reconnected first as well, within the
     * same budget (#477): what the server had sent before is read, and handed over on the new connection, where the
     * handlers' acks go out. With nothing to hand over and nothing to send, no server is dialled. A client that may not
     * reconnect, or not wait for it, gets the messages without a connection: what a handler publishes then fails. Such a
     * drain used to resolve with none of them handed over, and no word of it.
     *
     * Every drain ends with the connection Closed and one {@see ConnectionEvent::Closed} event - emitted
     * by the drain, or by what closed the connection before it could (a reconnect that gave up, a
     * disconnect() issued meanwhile). connect() is refused until the drain is over. A full subscription
     * queue (SlowConsumerPolicy::Error), a handler that throws, or an -ERR the server keeps the connection
     * open for, that the drain's flush runs into, is reported and does not end the flush.
     *
     * What a JetStream pull consumer run's pulls hold is delivered too (#207): the run is a drain participant
     * ({@see DrainParticipant}), and once the flush is done, while the connection is Draining, the drain asks it to
     * hand its pulls over to its handler and waits for that within the same budget, as it waits for its own backlog,
     * the handler's acks going out meanwhile; the run then ends, and its handle() resolves with its count. A run used
     * to lose them: they had left the connection's queues long before, and the drain closed the connection under them.
     * A drain whose budget runs out first closes the connection all the same, and what the run still holds is
     * discarded from the "drain deadline exceeded" report on, which counts it, as a disconnect() discards it, also
     * while the transport's close is under way ({@see $drainDelivers}). A drain without a connection (the budget ran
     * out before the reconnect it waited for was done, or that reconnect gave up) asks no run: nothing was flushed, and
     * a run whose read then fails discards what it holds; nor does a drain whose flush a disconnect() cut short. A
     * drain awaited from code the run calls (its handler, its onError, the error listener while the run reports to it)
     * waits for the very run that waits for it, to the end of its budget, as one awaited from a subscription's handler
     * waits for that handler.
     *
     * Requests work while the drain delivers (#213), so that a handler it runs - a subscription's, or a pull consumer
     * run's in its hand-over - can ack with ackSync(), publish to JetStream or read and write Key/Value: the drain
     * keeps the reply inbox subscribed through its delivery phase ({@see unsubscribeAndFlushForDrain()}), lets a
     * request set it up when the connection has none, takes requests through the bounded request writers while it
     * delivers ({@see drainStillDelivers()}), and unsubscribes it once that phase is over
     * ({@see releaseMuxAfterDrainDelivery()}). The delivery phase ends once everything is delivered and every
     * hand-over done, or at the drain's deadline, wherever the drain is then ({@see sealDrainDelivery()}): no handler
     * gets another message from there, the first of a new pass included; at the deadline what is left is counted,
     * where it is, for the "drain deadline exceeded" report, and what is read from then on is added to it (#500); and
     * every request still waiting ends with "Connection is not open", whichever fiber made it, so that the drain closes
     * within its budget. A request of another fiber is taken while the drain delivers but does not extend it: its reply
     * can come too late although the server acted on it. Subscriptions, and the operations that need one of their own,
     * stay refused while Draining. A drain without a connection has no delivery phase: its final backlog pass may still
     * hand over its first message past the deadline, and requests are refused.
     *
     * When the server's PONG was not read within the budget, the drain reports that as well, behind the count if there is
     * one (#500): it has not read everything the server had sent, and how much is missing is not known.
     *
     * @return Future<void>
     */
    public function drain(): Future
    {
        $caller = \Fiber::getCurrent();
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($caller, $issuedDuringRecovery): void {
            // Nothing to drain, and no side effects: a drain is already running, or the connection is not
            // open and no live reconnect will reopen it - Idle, Closed (even while the reconnect that just
            // gave up is still reporting it through a listener), or closing.
            if (
                $this->drainInProgress
                || ($this->state !== ConnectionState::Open
                    && ($this->reconnecting === null || $this->closing || $this->state === ConnectionState::Closed))
            ) {
                throw new ConnectionException('Connection is not open');
            }

            $this->drainInProgress = true;
            try {
                $this->drainConnection($issuedDuringRecovery);
            } finally {
                $this->drainInProgress = false;
                // The drain is over, however it ended: its timer seals nothing more, and the delivery of the next
                // connection, which a Closed listener may open at once, is not sealed (#213), nor held to its deadline.
                $this->drainDeadline = null;
                $this->disarmDrainSeal();
                $this->drainDeliverySealed = false;
                // A reconnect the drain stopped, when its budget ran out before the reconnect was done.
                $stopped = $this->stoppedDials();
                // Announced once the drain is over, so a Closed listener may connect() again at once - and
                // not a second time when the path that closed the connection already announced it. The
                // connection is Closed here however drainConnection() ended: every exit closes it.
                if (!$this->closedAnnounced) {
                    $this->emitEvent(ConnectionEvent::Closed);
                }

                $this->awaitStoppedDials($stopped, $caller);
            }
        });
    }

    /**
     * The body of {@see drain()}, once it is known there is something to drain.
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     */
    private function drainConnection(bool $issuedDuringRecovery): void
    {
        // One overall drain budget (monotonic), computed once at entry, bounds every phase - the wait
        // for an in-flight reconnect, the flush-wait and the backlog-wait: total drain time cannot
        // exceed ~requestTimeoutMs. A second sequential deadline for a later phase would roughly
        // double worst-case drain latency; #149 requires the wait be bounded by the existing
        // (singular) drain deadline.
        $drainDeadline = $this->monotonicSeconds() + max(0.1, $this->options->requestTimeoutMs / 1000);
        // Recorded on the instance so mid-drain handler publishes (writePublishFrame's Draining branch)
        // and the per-sid delivery loop (drainPendingForSid) share this same budget. Before the reconnect below:
        // another fiber's delivery hands over meanwhile what the recovery reads (#489).
        $this->drainDeadline = $drainDeadline;

        // The server may have closed the connection with nothing having read that yet (#477).
        if ($this->state === ConnectionState::Open) {
            $this->reconnectForDrain($drainDeadline);
        }

        // Not connected: the budget ran out before the reconnect finished, the reconnect gave up (it
        // reported what it discarded and closed the connection), or the user disconnect()ed meanwhile.
        // The drain then winds down without a connection - for the last two there is nothing left.
        $connected = $this->state === ConnectionState::Open || $this->awaitReconnectForDrain($drainDeadline, $issuedDuringRecovery);

        if ($connected) {
            $this->state = ConnectionState::Draining;
            $this->drainDelivers = true;
            $this->drainFlushed = false;
        }
        // Close-intent: a recovery triggered mid-drain must not re-open the connection (#84) - and one
        // still in flight when the budget ran out stops now, its backoff cut short.
        $this->setCloseIntent();
        $this->drainDeliverySealed = false;
        $this->drainDiscarded = null;
        if ($connected) {
            // The delivery phase ends at the deadline at the latest, wherever the drain is then: in its flush, in a
            // handler it runs, or waiting for a participant's hand-over (#213). A request a handler waits on ends with
            // it, so that the handler returns and the drain closes within its budget.
            $this->armDrainSeal($drainDeadline);
        } else {
            // Without a connection there is no delivery phase: the requests in flight end now (#213).
            $this->requestLifetime->cancel();
        }

        // Without a connection there is nothing to unsubscribe or flush: only the backlog pass and the
        // teardown below apply.
        $flushSlot = null;
        if ($connected) {
            $flushSlot = $this->unsubscribeAndFlushForDrain($drainDeadline);
            $this->drainFlushed = true;
        }

        // The drain's participants hold messages the connection handed them long before, which their handlers have not
        // got yet: the JetStream pull consumer runs, whose pulls are handed over only when they complete (#207). Once
        // the flush is done the server has stopped delivering to them and the drain has read what it sent before the
        // UNSUBs, so each is asked to hand over what it holds now, while the connection is Draining and the handlers'
        // acks still go out, and the loop below waits for those hand-overs as it waits for the backlog. They used to be
        // left out: the drain closed the connection under them, and a run whose read then failed discarded them. Not
        // without a connection: nothing was flushed, and such a run discards what it holds, as a disconnect() does. Nor
        // once a disconnect() has interrupted the flush: the connection is closed, and a run asked then returned a
        // count, having discarded what it held, where a disconnect() fails it with "Connection is not open". A drain
        // whose deadline sealed its delivery phase during the flush still asks (#213): the seal counted what each run
        // holds, and a run asked then hands nothing over and ends with its count, rather than fail at the close.
        $handOvers = $this->drainDelivers || $this->drainDeliverySealed ? $this->askDrainParticipants() : [];

        // Deliver the remaining buffered backlog before closing. A handler may await mid-delivery
        // (suspending on ANOTHER fiber, its sid guarded by dispatchingSids with messages still queued)
        // or publish an ack/reply (which now reaches the wire during Draining, #150). Wait - bounded by
        // the single drain deadline computed at entry - for every sid's queue to empty and every
        // in-flight dispatch to finish before releasing state, so a suspended dispatch loop cannot
        // resume into a cleared registry and silently drop its remainder on the lossless path (#149).
        // Each delivery pass is contained so a handler exception is surfaced rather than stranding the
        // connection in Draining - drain() always reaches Closed (#150). The participants' hand-overs are
        // waited for within the same deadline (#207).
        while (true) {
            // A handler that throws, or a full SubscriptionQueue, is reported without cutting the pass short.
            $this->deliverReportingFailures();

            // The deadline sealed the delivery phase meanwhile ({@see sealDrainDelivery()}, #213): what it left
            // undelivered is counted already, and nothing more is handed over. Checked ahead of the completion below:
            // a pull consumer run whose handler the seal let go on, its request ended, completes its hand-over having
            // handed nothing more over, and the count made at the seal is what it discarded.
            if ($this->drainDeliverySealed) {
                break;
            }

            if (!$this->hasUndeliveredDrainBacklog() && !self::anyHandOverPending($handOvers)) {
                break;
            }

            if ($this->monotonicSeconds() >= $drainDeadline) {
                // Deadline reached with backlog still undelivered (a handler suspended past it):
                // releaseRuntimeState() below clears the registry, and the resumed dispatch loop then
                // breaks on the missing subscription and discards the remainder. Make that discard
                // LOUD, never silent (#149 acceptance: either delivered or an error naming the count;
                // mirrors the #123/#134 observable-drop principle). What a participant still holds is
                // discarded the same way from here, before the report counts it, so that a handler that
                // goes on while the report is made or the close below is awaited gets none of it (#207).
                // A drain with a connection seals its delivery phase, as its timer would have (#213); one without
                // a connection, or one a disconnect() interrupted, has no delivery phase left to seal.
                if ($this->drainDelivers) {
                    $this->sealDrainDelivery(expired: true);
                } else {
                    $this->drainDiscarded = $this->countUndeliveredDrainBacklog() + self::countHeldByParticipants($handOvers);
                    // Counted, so gone (#494): a drainSubscription() that ends while the report below is made would hand
                    // them over, or count them again. A delivery under way stops at the drain's deadline.
                    $this->pendingMessages = [];
                    $this->pendingDirty = [];
                }

                break;
            }

            // Yield so a dispatch loop suspended on another fiber can resume and drain its sid's queue;
            // without this the loop would spin while that fiber is never scheduled.
            delay(0.001);
        }
        // The delivery phases are over: from here the close discards what a participant still holds (#207), no
        // request is taken, and the requests still waiting end (#213), an unrelated fiber's included, whose reply
        // would come too late.
        $this->disarmDrainSeal();
        $this->sealDrainDelivery(expired: false);

        // Looked at before the count is reported (#500): while an error listener awaits in that report, another fiber can
        // read on, up to the PONG, and what it reads then is in no report.
        $pongMissing = $flushSlot !== null && !$flushSlot->isComplete();

        // Made by the drain's own fiber, once delivery is sealed: an error listener that awaits, or makes a request,
        // runs with nothing more handed over and nothing taken (#213).
        if ($this->drainDiscarded !== null && $this->drainDiscarded > 0) {
            $this->emitErrorSafely(new ConnectionException(
                'drain deadline exceeded: ' . $this->drainDiscarded
                . ' buffered message(s) were not delivered before close',
            ));
        }

        // The server's PONG was not read within the budget: more messages may have been on their way, in no count (#500).
        if ($pongMissing) {
            $this->emitErrorSafely(new TimeoutException('Flush timed out waiting for server PONG'));
        }

        if ($connected) {
            $this->releaseMuxAfterDrainDelivery($drainDeadline);
        }

        if (!$connected && !$this->closedAnnounced) {
            // The budget ran out before the reconnect finished: the publishes buffered during the
            // outage already reported success, so discarding them must be loud (#123). A reconnect
            // that gave up, or a disconnect() issued meanwhile, closed the connection and announces
            // that close itself: the discard is theirs to report (disconnect() being the documented
            // lossy close).
            $this->reportDiscardedReconnectBuffer('Drain ran out of time waiting for the reconnect');
        }

        // The drain budget ends with the delivery phases and the release of the reply inbox above;
        // writePublishFrame()'s Draining branch falls back to its fixed per-publish bound once cleared. Not before the
        // report just made: without a connection the deadline is what keeps a delivery under way from handing over what
        // the drain has counted, while the error listener awaits (#494).
        $this->drainDeadline = null;

        // Clear subscription state (also errors out any still-parked pong slots, e.g. this drain's own
        // slot when the flush ended via the deadline).
        $this->releaseRuntimeState();

        // Best-effort like every other terminal path: TransportInterface::close() gives no no-throw
        // guarantee, and drain deliberately routes known-broken sockets here (the dead-socket write
        // failures contained above), so a throwing close() must not rethrow out of drain() and strand
        // the state in Draining - drain() always reaches Closed (#150).
        $this->closeTransportBestEffort();
        $this->state = ConnectionState::Closed;
    }

    /**
     * The start of a {@see drain()} on an Open connection that the server may have closed, with nothing having read the
     * close yet (#477): looks for it, and reconnects first, within the drain's budget. The recovery reads what stood
     * unread in front of the close ({@see queueTheServersLastFrames()}), and the drain then drains the new connection, on
     * which the handlers' acks go out. Before the drain's first write: over TLS, PHP marks the stream as ended at the
     * second write into a closed socket, and what stood unread can no longer be read.
     *
     * Waits for the recovery as an operation whose read noticed the loss does, so not for the Reconnected listener. When
     * the budget runs out first, or the reconnect gives up, the drain winds down without a connection. A recovery with
     * nothing to reconnect for closes the connection without a dial ({@see nothingIsLeftForADrain()}).
     *
     * Does nothing for a client that may not reconnect, or not wait for it: {@see unsubscribeAndFlushForDrain()} looks
     * then, and the messages are handed over without a connection.
     */
    private function reconnectForDrain(float $drainDeadline): void
    {
        if (!$this->options->waitForReconnect || !$this->reconnectsAfterLoss()) {
            return;
        }

        $generation = $this->connectionGeneration;
        try {
            $this->failIfThePeerHasClosed();
        } catch (TransportClosedException $peerClosed) {
            try {
                $this->recoverAfterFailedOperationRead($generation, $peerClosed, $this->remainingBudgetCancellation($drainDeadline));
            } catch (\Throwable) {
                // The budget ran out, or the reconnect gave up and said so: the drain winds down without a connection.
            }
        }
    }

    /**
     * The connection phase of {@see drain()}: UNSUB every subscription but the reply inbox, then flush (PING/PONG) so
     * the deliveries the server already emitted are read - all within the remaining drain budget. Failures
     * are contained so drain() still reaches Closed: a wedged write skips the rest of the phase, and
     * anything else goes to the error listener (#149/#150). A full subscription queue
     * (SlowConsumerPolicy::Error), a handler that throws and an -ERR the server keeps the connection open
     * for are reported without ending the flush: the deliveries still in flight are behind them.
     *
     * A connection the server has closed is looked for before the first UNSUB. After that, and after any other failure
     * that ends the phase, what the server had sent before it closed is read, for the delivery that follows
     * ({@see takeTheLastFramesForDrain()}, #477), and the failure is then reported.
     *
     * The reply inbox stays subscribed through the delivery phase that follows, for the requests a handler makes
     * meanwhile - a pull consumer handler's ackSync(), a JetStream publish, a Key/Value read or write - whose replies
     * would otherwise never come (#213); the drain releases it once that phase is over
     * ({@see releaseMuxAfterDrainDelivery()}). nats.go keeps its response mux out of the first phase of its drain the
     * same way. A set-up a request began just before is recognised too: the inbox is recorded before its SUB is
     * written.
     *
     * @return DeferredFuture<null>|null The slot of the flush's PONG, for {@see drain()} to report when it is not
     *         complete at the deadline (#500). Null when the flush failed: that is reported, and what the server had
     *         sent before is read.
     */
    private function unsubscribeAndFlushForDrain(float $drainDeadline): ?DeferredFuture
    {
        $flushSlot = $this->newPongSlot();
        try {
            // Before the first write: after a failed one, what stands unread may be out of reach (#477).
            $this->failIfThePeerHasClosed();

            // Send UNSUB for all active subscriptions so no new messages arrive. Each write's
            // WAIT is bounded by the remaining drain budget: a peer stalling with a full send
            // buffer suspends transport writes indefinitely (they cannot be cancelled, only
            // abandoned), and drain() has already cancelled the heartbeat - the one escalation
            // that could otherwise break such a wedge - so an unbounded write here hung drain()
            // forever in violation of its documented ~requestTimeoutMs bound (#149).
            foreach (array_keys($this->subscriptionMeta) as $sid) {
                if ($sid === $this->muxSid) {
                    continue;
                }

                $this->writeBounded(
                    $this->codec->encodeUnsubscribe($sid),
                    $this->remainingBudgetCancellation($drainDeadline),
                );
            }

            // Flush in-flight deliveries already emitted by the server before closing. The FIFO
            // pong slot pairs this PING with ITS pong (#117): a stale PONG answering an earlier
            // heartbeat PING (whose bounded self-read timed out without consuming it) completes
            // that older slot instead of ending this flush early - ending early would close the
            // socket with in-flight MSGs unread, silent loss on the documented lossless path. The
            // writer queues the slot as it writes the PING. A write that wedged past the deadline
            // leaves it queued, since its bytes may still reach the wire when the queue drains (or
            // die with drain()'s socket close), and the epoch teardown clears it; a failed write,
            // whose PING never hit the wire, takes it out again.
            $this->writeBounded($this->codec->encodePing(), $this->remainingBudgetCancellation($drainDeadline), $flushSlot);

            // Read until the server's PONG for THIS ping confirms the flush (handleFrame completes
            // the slot, or a concurrent teardown errors it - drain()'s close-and-clean-up is right
            // either way), bounded by the REMAINING drain budget (shared with drain()'s backlog wait)
            // so a slow/wedged server cannot hang drain() forever. A partial chunk (0 complete frames
            // yet) must NOT end the flush early - only the PONG or the deadline does. The slot is checked
            // before every read, the first included: another fiber's read (an application's
            // processIncoming() loop, a service's run()) can take the PONG before this loop starts, and
            // a read then waited for that fiber's next one, on a socket with nothing more to come, until
            // the budget ran out.
            $flushCancellation = new TimeoutCancellation(max(0.001, $drainDeadline - $this->monotonicSeconds()));
            try {
                while (!$flushSlot->isComplete() && !$flushCancellation->isRequested()) {
                    // A full subscription queue, a throwing handler or an -ERR the server keeps the connection
                    // open for (its answer to a SUB beyond the maximum subscriptions, say) is reported, not
                    // thrown: ending the flush on it would close the socket on the deliveries still in flight,
                    // lost without a trace. A failure that ends the connection still ends the flush.
                    $read = $this->readChunk(
                        $flushCancellation,
                        $this->operationIsIssuedDuringRecovery(),
                        reportOverflows: true,
                        reportHandlerFailures: true,
                        reportFailuresKeepingTheConnection: true,
                        pongSlot: $flushSlot,
                    )->await();

                    if (!$read->consumedBytes) {
                        // Genuinely idle read (empty socket, or another fiber owns the read). Yield so
                        // the event loop advances and the deadline can fire - without this the loop
                        // would busy-spin and starve the timer forever. A read that consumed bytes but
                        // did not complete this drain PONG frame (a large payload arriving in chunks)
                        // loops immediately: the rest is already buffered, so no idle sleep is paid per
                        // partial chunk (#119). A slot completed during any read ends the loop at its head.
                        delay(0.001, cancellation: $flushCancellation);
                    }
                }
            } catch (CancelledException) {
                // Flush deadline reached; close with whatever was delivered. drain() reports the missing PONG (#500).
            }
        } catch (CancelledException) {
            // A drain WRITE wedged past the deadline (backpressure-stalled peer): the socket is
            // unusable, so skip the flush phase - drain()'s teardown closes it, which errors the
            // abandoned write's fiber out. The drain bound now covers the write phase too (#149).
        } catch (\Throwable $flushError) {
            // A failed drain write (dead socket) or a frame's failure that ends the connection (a fatal
            // -ERR) surfaced here. Route it to the error listener (a swallowed failure during the lossless
            // path was invisible before) and return to drain()'s cleanup so it still closes
            // rather than leaving the connection wedged in Draining with the socket open (#150). Once the
            // last frames are queued: an error listener that outlasts the budget would leave them unread
            // and uncounted (#485).
            $this->takeTheLastFramesForDrain($drainDeadline);
            $this->emitErrorSafely($flushError);

            return null;
        }

        return $flushSlot;
    }

    /**
     * Queues what the server sent before it closed the connection a {@see drain()} holds, once the drain's flush has
     * failed, and closes the socket (#477). The drain's delivery then hands the messages over as it does any backlog, or
     * counts them at its deadline. They used to go with the socket, unreported. No connection is left to publish on:
     * what a handler publishes fails ({@see writePublishFrameWhileDraining()}), and a JetStream message comes again after
     * its `ack_wait`. A core message would not, so it is handed over all the same.
     *
     * A read another fiber has under way is waited for first, within the drain's budget, also with a transport that
     * cannot tell whether the server has closed the connection. What one that outlasts the drain brings until the close
     * is delivered or counted with the rest.
     *
     * What the reading has to report, such as an -ERR, is reported once everything is read and the socket is closed: an
     * error listener that outlasted the budget left what stood behind the -ERR unread and uncounted (#494).
     */
    private function takeTheLastFramesForDrain(float $drainDeadline): void
    {
        $budget = $this->remainingBudgetCancellation($drainDeadline);
        $this->awaitFreeReadSlot($budget);
        $reports = $this->queueTheServersLastFrames($budget);
        $this->closeTransportBestEffort();
        $this->makeReports($reports);
    }

    /**
     * The start of a {@see drain()} that finds a reconnect in flight: waits for it within the drain
     * budget and returns whether the connection is open to be drained. It is not when the budget ran out
     * first, when the reconnect gave up, or when the user disconnect()ed meanwhile.
     *
     * A drain that cannot wait - waiting disabled, or called from a listener that runs inside the
     * reconnect (a Disconnected or error listener) and would wait on itself (#145) - closes the connection
     * and throws, like nats.go's Drain() while reconnecting: otherwise the reconnect would reopen a
     * connection the application is shutting down.
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     */
    private function awaitReconnectForDrain(float $drainDeadline, bool $issuedDuringRecovery): bool
    {
        if (!$this->options->waitForReconnect || $issuedDuringRecovery) {
            $this->closeInsteadOfDrain();

            throw new ConnectionException('Cannot drain while reconnecting: the connection was closed instead');
        }

        try {
            $this->awaitOpenConnection($this->remainingBudgetCancellation($drainDeadline), $issuedDuringRecovery);
        } catch (\Throwable) {
            // The budget ran out, or the reconnect ended without reopening the connection - however it
            // ended: the drain still winds down and closes.
        }

        // Also when the budget ran out: the connection can come back in the same tick the budget runs out,
        // and must then still be drained (UNSUB, flush), not just closed.
        return $this->state === ConnectionState::Open;
    }

    /**
     * Closes the connection for a {@see drain()} that cannot wait for an in-flight reconnect: sets
     * close-intent so the reconnect stops at its next check, tears down like {@see disconnect()}, and
     * reports what it discards - the buffered publishes and the messages received but not yet delivered.
     * drain() announces the close.
     */
    private function closeInsteadOfDrain(): void
    {
        $this->setCloseIntent();
        // A reconnect that another call has just started, a publish() awaited right before say, can still be reading what
        // the server sent before it closed: it reads on to the end and then stops, where closing the socket under it lost
        // the rest without a word (#494).
        $this->letTheRecoveryRead();
        $this->closeTransportBestEffort();
        $this->state = ConnectionState::Closed;
        // Reported after the close: no publish can be buffered once close-intent is set, and the
        // reconnect may still have written part of the buffer meanwhile.
        $this->reportDiscardedReconnectBuffer('Drain could not wait for the reconnect');
        $this->reportDiscardedInboundBacklog();
    }

    /**
     * Reports, through the error listener, the publishes still in the reconnect buffer that a close is
     * about to discard: each already reported success to its caller, so dropping them must be loud,
     * like the reconnect-exhausted path (#123).
     */
    private function reportDiscardedReconnectBuffer(string $context): void
    {
        if ($this->reconnectBuffer === '') {
            return;
        }

        $this->emitErrorSafely(new NatsException(sprintf(
            '%s: %d bytes of buffered publishes were discarded',
            $context,
            strlen($this->reconnectBuffer),
        )));
    }

    /**
     * True while drain() still has backlog to deliver: a sid has queued messages, or a dispatch loop
     * is suspended mid-delivery on another fiber (dispatchingSids non-empty) and may yet enqueue-drain
     * more for its sid. drain() waits on this - bounded by its deadline - before tearing down (#149).
     */
    private function hasUndeliveredDrainBacklog(): bool
    {
        if ($this->dispatchingSids !== []) {
            return true;
        }

        // The dirty set holds exactly the sids with a non-empty queue (its maintained invariant), so a
        // non-empty dirty set is precisely "a sid still has buffered messages" - equivalent to the old
        // full-queue scan but O(1), and consistent with what drainAllPending() iterates (#162).
        return $this->pendingDirty !== [];
    }

    /**
     * Whether a {@see drain()} whose connection is lost has no use for a new one (#477): no message to hand over, no
     * publish waiting in the reconnect buffer, and no pull consumer run, whose handler could still have an ack to send.
     * The recovery then closes the connection instead of dialling: against a server that is gone, the drain of an idle
     * client would otherwise take its whole budget.
     */
    private function nothingIsLeftForADrain(): bool
    {
        return $this->reconnectBuffer === '' && $this->drainParticipants === [] && !$this->hasUndeliveredDrainBacklog();
    }

    /**
     * Sums the messages still buffered across every sid's queue - the backlog drain() would discard
     * if its deadline is reached before delivery completes. A sid guarded by a suspended dispatch
     * keeps its not-yet-delivered messages in its queue, so summing all queue sizes counts them too.
     * Used to name the count in the loud deadline-exceeded error so the drop is never silent (#149).
     * Not the replies queued on the reply inbox, which the drain keeps through its delivery phase (#213):
     * they are for requests, which end with that phase, not messages a handler would have got.
     */
    private function countUndeliveredDrainBacklog(): int
    {
        $count = 0;
        foreach ($this->pendingMessages as $sid => $queue) {
            if ($sid !== $this->muxSid) {
                $count += $queue->count();
            }
        }

        return $count;
    }

    /**
     * Asks each drain participant registered now to hand over what it holds ({@see DrainParticipant::handOver()}),
     * for a {@see drain()} whose flush is done (#207). Asking does not suspend: a participant only records the request
     * and wakes what waits on its behalf.
     *
     * @return list<array{DrainParticipant, Future<null>}> Each participant asked, with the future of its hand-over.
     */
    private function askDrainParticipants(): array
    {
        $handOvers = [];
        foreach ($this->drainParticipants as $participant) {
            $handOvers[] = [$participant, $participant->handOver()];
        }

        return $handOvers;
    }

    /**
     * Whether a hand-over {@see askDrainParticipants()} asked for is still under way (#207).
     *
     * @param list<array{DrainParticipant, Future<null>}> $handOvers
     */
    private static function anyHandOverPending(array $handOvers): bool
    {
        foreach ($handOvers as [, $handOver]) {
            if (!$handOver->isComplete()) {
                return true;
            }
        }

        return false;
    }

    /**
     * What the participants whose hand-over is still under way hold and have not handed to a handler: for the "drain
     * deadline exceeded" report, which names it with the backlog the deadline leaves (#207). A hand-over that is over
     * holds nothing the drain could still deliver.
     *
     * @param list<array{DrainParticipant, Future<null>}> $handOvers
     */
    private static function countHeldByParticipants(array $handOvers): int
    {
        $held = 0;
        foreach ($handOvers as [$participant, $handOver]) {
            if (!$handOver->isComplete()) {
                $held += $participant->undelivered();
            }
        }

        return $held;
    }

    /**
     * Arms the timer that seals the delivery phase of a drain with a connection at its deadline (#213): the drain may be
     * anywhere then, in its flush, in a handler it runs, or waiting for a participant's hand-over, and a handler waiting
     * on a request holds it until that request ends. Referenced, unlike a TimeoutCancellation's: what the drain waits
     * for may hold no watcher that keeps the event loop running, and the deadline must still come. A stale timer cannot
     * seal the delivery of a connection opened since: it checks the request lifetime it was armed with.
     */
    private function armDrainSeal(float $drainDeadline): void
    {
        $lifetime = $this->requestLifetime;
        $this->drainSealTimer = EventLoop::delay(max(0.0, $drainDeadline - $this->monotonicSeconds()), function () use ($lifetime): void {
            $this->drainSealTimer = null;
            if ($this->requestLifetime === $lifetime) {
                $this->sealDrainDelivery(expired: true);
            }
        });
    }

    /** Cancels the timer {@see armDrainSeal()} armed, if it has not fired. */
    private function disarmDrainSeal(): void
    {
        if ($this->drainSealTimer !== null) {
            EventLoop::cancel($this->drainSealTimer);
            $this->drainSealTimer = null;
        }
    }

    /**
     * Ends the delivery phase of the drain under way, once every hand-over is done or at its deadline (#213); does
     * nothing when the drain does not deliver: it has no connection, it sealed already, or a disconnect() interrupted
     * it. In this order, with nothing suspending: no handler gets another message from here
     * ({@see $drainDeliverySealed}), and a pull consumer run hands nothing more over ({@see isDiscardingUndelivered()});
     * at the deadline, what is still undelivered is counted for the drain's report ({@see $drainDiscarded}), the queued
     * messages of the connection's subscriptions and what every participant holds, asked yet or not, each where it is;
     * and only then do the requests still waiting end ({@see $requestLifetime}), since a handler whose request ends goes
     * on and a run that ends then takes what it held with it. A message read after that, by the drain's flush or by
     * another fiber, is added to the count ({@see enqueueMessage()}, #500). The message a handler has already is not
     * counted, nor the replies queued on the reply inbox, which go to requests that end. Never calls an application
     * listener: the drain's own fiber reports the count.
     */
    private function sealDrainDelivery(bool $expired): void
    {
        if (!$this->drainDelivers) {
            return;
        }

        $this->drainDelivers = false;
        $this->drainDeliverySealed = true;
        if ($expired) {
            $held = 0;
            foreach ($this->drainParticipants as $participant) {
                $held += $participant->undelivered();
            }

            $this->drainDiscarded = $this->countUndeliveredDrainBacklog() + $held;
        }

        $this->requestLifetime->cancel();
    }

    /**
     * Whether the drain under way still takes requests ({@see $drainDelivers}, #213): its delivery phase is not over and
     * its deadline has not passed. A deadline that passed before the timer could seal the delivery phase seals it here,
     * as the timer would have.
     */
    private function drainStillDelivers(): bool
    {
        if (!$this->drainDelivers) {
            return false;
        }

        if ($this->drainDeadline !== null && $this->monotonicSeconds() >= $this->drainDeadline) {
            $this->sealDrainDelivery(expired: true);

            return false;
        }

        return true;
    }

    /**
     * Releases the reply inbox once the drain's delivery phase is over (#213): the drain kept it subscribed for the
     * requests of that phase ({@see unsubscribeAndFlushForDrain()}), and the UNSUB goes out now, with those of muxes
     * dropped before, in one write whose wait the rest of the drain's budget bounds; the drain's teardown releases its
     * local state right after. A SUB still being written, of a set-up a request began, is not unsubscribed here: an
     * UNSUB written now could reach the server ahead of it, and its writer, or the close, releases it
     * ({@see subscribeWithin()}). Nothing is written once the budget is spent, nor on a connection that is not this
     * drain's any more: the close releases what the server holds. A write that fails is reported, and the drain still
     * closes.
     */
    private function releaseMuxAfterDrainDelivery(float $drainDeadline): void
    {
        if (!$this->drainDeliverySealed) {
            // A disconnect() interrupted the drain: its close releases the reply inbox.
            return;
        }

        $sids = $this->muxSidsToRelease;
        $this->muxSidsToRelease = [];
        if ($this->muxSid !== null) {
            $sids[] = $this->muxSid;
        }

        $generation = $this->connectionGeneration;
        $bytes = '';
        foreach ($sids as $sid) {
            if (($this->subscriptionWrites[$sid] ?? null) !== $generation) {
                $bytes .= $this->codec->encodeUnsubscribe($sid);
            }
        }

        if ($bytes === '' || $this->state !== ConnectionState::Draining || $this->monotonicSeconds() >= $drainDeadline) {
            return;
        }

        $write = async(function () use ($bytes, $generation): void {
            // Checked as the write starts, which may be after the drain stopped waiting for it: never on a connection
            // a Closed listener has opened since.
            if ($this->connectionGeneration === $generation && $this->state === ConnectionState::Draining) {
                $this->transport->write($bytes)->await();
            }
        });
        try {
            $write->await($this->remainingBudgetCancellation($drainDeadline));
        } catch (CancelledException) {
            // A wedged write: the close below releases what the server holds.
        } catch (\Throwable $releaseError) {
            $this->emitErrorSafely($releaseError);
        }
    }

    /**
     * Reports an asynchronous error through the listener/logger, swallowing a throw from a
     * user-supplied logger/listener: a throwing logger could otherwise re-open the very escape a
     * containment closes (#150). The logger is guarded on its own, so it cannot keep the error from the
     * listener either - for an overflow that is reported instead of thrown, or a message a drop policy
     * discarded, that would hide it altogether. Every report goes through here ({@see emitError()}
     * included), so a secondary/handler error is surfaced WITHOUT masking a primary exception already in
     * flight (drain teardown, and the per-chunk dispatch/drain containment in processIncoming/dispatchFrames,
     * #158). An overflow logs at error level: under SlowConsumerPolicy::Error the application asked to
     * treat a dropped message as an error (the drop policies' reports pass 'debug'). It is reported at
     * most once, whichever path reports it ({@see $reportedOverflows}).
     */
    private function emitErrorSafely(\Throwable $error, string $logLevel = 'error'): void
    {
        if ($error instanceof SlowConsumerException) {
            if (isset($this->reportedOverflows[$error])) {
                return;
            }

            $this->reportedOverflows[$error] = true;
        }

        try {
            $this->logError($error, $logLevel);
        } catch (\Throwable) {
            // A throwing user logger must never break connection handling, nor keep the error from the
            // listener below.
        }

        $this->notifyErrorListener($error);
    }

    /**
     * Makes the reports that were collected while nothing could wait for a listener ({@see dispatchFrames()},
     * {@see queueTheServersLastFrames()}).
     *
     * @param list<array{\Throwable, string}> $reports What to report, with its log level.
     */
    private function makeReports(array $reports): void
    {
        foreach ($reports as [$report, $logLevel]) {
            $this->emitErrorSafely($report, $logLevel);
        }
    }

    /**
     * Publishes payload bytes to the given subject.
     *
     * At-least-once, nats.go-parity semantics while reconnecting: a publish issued while a reconnect is
     * in flight is normally buffered and reports success IMMEDIATELY - the returned Future resolves as
     * soon as the frame is queued, before it has reached any server (after one event-loop tick, which
     * lets a synchronous publisher drive the reconnect - {@see NatsOptions::$waitForReconnect}). If the
     * reconnect then succeeds the buffered frames are flushed in publish order; if it exhausts every
     * attempt, those frames are DISCARDED and this reported success is retroactively void. That
     * exhaustion loss is signalled only out-of-band - via the connection-level
     * {@see ConnectionEvent::Closed} event and the "Reconnect exhausted: N bytes ... discarded" async
     * error (#123) - never through this Future. A caller needing end-to-end delivery confirmation must
     * use a JetStream publish-with-ack rather than treating this success as proof the bytes were
     * transmitted.
     *
     * A publish issued on an Open connection writes directly. If that write fails, the frame goes to the
     * reconnect buffer the same way, and the Future resolves once it is accepted there, while the reconnect
     * the failure starts runs in a fiber of its own (#244): the publish does not wait for the reconnect, with
     * either {@see NatsOptions::$waitForReconnect}. A frame the buffer has no room for - buffering disabled,
     * or the buffer full - fails the publish at once with "Connection is not open", the write's error its
     * previous, and the reconnect goes on. A failed write that finds the connection closed, being closed, or
     * closed and reopened since the write began fails the publish with its own error: nothing sends the frame
     * then, nor on a later connection. Accepted, the frame is subject to what happens to every buffered
     * publish: sent once the reconnect has replayed the subscriptions, before the connection is Open again,
     * in the order frames were accepted; discarded and reported out of band when the reconnect gives up or
     * fails authentication; discarded without a report by a disconnect(), the deliberately lossy close; sent
     * again on the next attempt after a flush write that failed, so possibly twice. Only the original write,
     * and a sealed flush (below), can still hold the Future up. To wait for the frame to go out call
     * {@see flush()}; for the server's confirmation use a JetStream publish or ackSync(). publish() has no
     * timeout or caller cancellation; requests use their own bounded write path.
     *
     * The one exception to "resolves immediately" is sustained publish pressure during the reconnect
     * flush: once the buffer has been drained {@see self::RECONNECT_FLUSH_MAX_PASSES} times it is sealed
     * so recovery can reach Open in a bounded number of passes (#165). A publish that arrives after the
     * seal does NOT buffer - it parks on the flush gate until the connection flips Open (then writes
     * directly, still ordered after the buffered frames) or Closed (then throws ConnectionException
     * through this Future). So under that narrow window this Future can block, and can surface the
     * connection-closed failure directly, rather than resolving success out of hand.
     *
     * @return Future<void>
     */
    public function publish(string $subject, string $payload, ?string $replyTo = null): Future
    {
        return async(function () use ($subject, $payload, $replyTo): void {
            $frame = $this->encodePublishFrame($subject, $payload, null, $replyTo);

            $this->writePublishFrame($frame);
            $this->recordOutbound($payload);
        });
    }

    /**
     * Publishes as {@see publish()} does, reconnect buffering included, but for a write that fails on an Open
     * connection: a guarded publish does not hand its frame to the reconnect buffer (#244), it runs that write's
     * recovery inline and sends again afterwards, so that the guard decides once more after the replay. Throughout,
     * $beforeWrite is called before each attempt to send the frame, in the step that makes it: before the frame is
     * written or buffered, before the retry that follows a failed write's recovery, once a sealed reconnect flush lets
     * it go on, and, while the connection drains, in the writer that hands it to the transport. The guard refuses the
     * send by throwing: the publish then fails with its exception, nothing written and no recovery run for it. A write
     * that an earlier attempt handed to the transport is not recalled, nor a frame already buffered.
     *
     * For the pull consumer engine, whose pull must not go out on a reply inbox the server rejected, whichever fiber's
     * read recorded the rejection, also while the pull's write waited for the socket or for the recovery whose replay
     * of the inbox the new server rejected ({@see \IDCT\NATS\JetStream\JetStreamContext::consumePipelined()}, #206).
     *
     * @internal For the pull consumer engine (#206); not part of the supported API.
     *
     * @param \Closure():void $beforeWrite Must not suspend.
     * @return Future<void>
     */
    public function publishGuarded(string $subject, string $payload, string $replyTo, \Closure $beforeWrite): Future
    {
        return async(function () use ($subject, $payload, $replyTo, $beforeWrite): void {
            $frame = $this->encodePublishFrame($subject, $payload, null, $replyTo);

            $this->writePublishFrame($frame, $beforeWrite);
            $this->recordOutbound($payload);
        });
    }

    /**
     * Publishes payload bytes with NATS headers to the given subject. A header value may be a single
     * string or a list of strings for multi-value (multimap) headers (ADR-4).
     * Delivery and recovery follow the same rules as {@see publish()}.
     *
     * @param array<string,string|list<string>> $headers
     * @return Future<void>
     */
    public function publishWithHeaders(
        string $subject,
        string $payload,
        array $headers,
        ?string $replyTo = null,
    ): Future {
        return async(function () use ($subject, $payload, $headers, $replyTo): void {
            $frame = $this->encodePublishFrame($subject, $payload, $headers, $replyTo);

            $this->writePublishFrame($frame);
            $this->recordOutbound($payload);
        });
    }

    /**
     * Validates and encodes one PUB/HPUB for both ordinary publishes and bounded request writes.
     * The frame is built once and reused for a retry.
     *
     * @param array<string,string|list<string>>|null $headers Null selects PUB; even an empty array selects HPUB.
     */
    private function encodePublishFrame(string $subject, string $payload, ?array $headers, ?string $replyTo): string
    {
        $this->validatePublishSubjects($subject, $replyTo);
        if ($headers === null) {
            $this->enforceMaxPayload(strlen($payload));

            return $this->codec->encodePublish($subject, $payload, $replyTo);
        }

        // Without the advertised capability, HPUB closes the server connection (#132).
        if ($this->serverInfo?->headersSupported === false) {
            throw new ConnectionException('Server does not advertise headers support; cannot publish with headers (HPUB)');
        }

        // Build and CR/LF-validate once, for both sizing and encoding.
        $headerBlock = NatsHeaders::toWireBlock($headers);
        $this->enforceMaxPayload(strlen($headerBlock) + strlen($payload));

        return $this->codec->encodeHeaderPublishBlock($subject, $payload, $headerBlock, $replyTo);
    }

    /**
     * Publishes a block of header-carrying messages (no reply subjects) coalesced into bounded
     * segment writes: every message is validated up front, then consecutive HPUB frames are
     * concatenated and flushed in segments of at most {@see self::PUBLISH_BLOCK_SEGMENT_BYTES}, so
     * one transport write carries many frames instead of one awaited write per message (#138).
     * Each frame is byte-identical to a publishWithHeaders() call for the same message, and frame
     * order is preserved; segments are consecutive writes with no server round-trip in between.
     *
     * @internal Used by BatchPublisher to send atomic-batch intermediates; not part of the
     *           supported API.
     *
     * @param list<array{subject:string,payload:string,headers:array<string,string|list<string>>}> $messages
     * @return Future<void>
     */
    public function publishHeaderBlock(array $messages): Future
    {
        return async(function () use ($messages): void {
            if ($messages === []) {
                return;
            }

            // A server that does not advertise the `headers` capability treats HPUB as an unknown
            // protocol operation and closes the connection; fail client-side instead (nats.go
            // ErrHeadersNotSupported parity, #132).
            if ($this->serverInfo?->headersSupported === false) {
                throw new ConnectionException('Server does not advertise headers support; cannot publish with headers (HPUB)');
            }

            // Validate EVERY message (subject rules + max_payload) before any bytes hit the wire:
            // an invalid message must abort the whole block with nothing written, not fail midway
            // through a partially-sent block. The validated header wire blocks are kept for the
            // encode pass below - they are small next to the payloads, which stay referenced in
            // $messages either way (PHP strings are refcounted, not copied).
            $headerBlocks = [];
            foreach ($messages as $index => $message) {
                $this->validateSubjectCached($message['subject']);
                $headerBlock = NatsHeaders::toWireBlock($message['headers']);
                $this->enforceMaxPayload(strlen($headerBlock) + strlen($message['payload']));
                $headerBlocks[$index] = $headerBlock;
            }

            $segment = '';
            /** @var list<string> $segmentPayloads */
            $segmentPayloads = [];
            foreach ($messages as $index => $message) {
                $frame = $this->codec->encodeHeaderPublishBlock(
                    $message['subject'],
                    $message['payload'],
                    $headerBlocks[$index],
                );

                // Flush BEFORE appending would overflow the cap, so a segment never exceeds it
                // unless a single frame alone does (an unsplittable frame is written by itself).
                if ($segment !== '' && strlen($segment) + strlen($frame) > self::PUBLISH_BLOCK_SEGMENT_BYTES) {
                    $this->writePublishSegment($segment, $segmentPayloads);
                    $segment = '';
                    $segmentPayloads = [];
                }

                $segment .= $frame;
                $segmentPayloads[] = $message['payload'];
            }

            $this->writePublishSegment($segment, $segmentPayloads);
        });
    }

    /**
     * Writes one coalesced publish segment with the same shape publish() uses for a single frame:
     * while not Open the WHOLE segment goes through the reconnect buffer (or fails), otherwise one
     * transport write, whose failure hands the WHOLE segment to the reconnect buffer (or fails it) as it
     * hands a single frame (#244). Outbound stats are recorded per message once the segment is buffered
     * or written, matching per-message publishes.
     *
     * @param list<string> $payloads The payloads carried by the segment, in frame order.
     */
    private function writePublishSegment(string $segment, array $payloads): void
    {
        $this->writePublishFrame($segment);

        foreach ($payloads as $payload) {
            $this->recordOutbound($payload);
        }
    }

    /**
     * Validates a publish subject (cached) and its optional reply subject. The reply is validated
     * uncached: a publish replyTo is typically a per-request unique inbox, so caching it would only
     * churn the memo (see validateSubjectCached()). Shared by ordinary publishes and requests.
     */
    private function validatePublishSubjects(string $subject, ?string $replyTo): void
    {
        $this->validateSubjectCached($subject);
        if ($replyTo !== null) {
            $this->validateSubject($replyTo);
        }
    }

    /**
     * Writes an already-encoded publish frame with the state-appropriate delivery:
     *   - Open: write to the socket. A write that fails hands the frame to the reconnect buffer and starts the
     *     recovery in a fiber of its own ({@see handOverFailedPublish()}, #244). A guarded publish, and one with
     *     reconnect off, recover inline instead and retry once; the retry is sent the way a publish issued after
     *     the recovery would be, by the state it finds. A socket the server has already closed, whatever stands
     *     unread in front of the close, fails the write before it is made ({@see failIfThePeerHasClosed()}).
     *   - Draining: write straight to the still-live socket. A draining connection keeps its socket
     *     open until drain() closes it, and a handler's ack/reply (a JetStream ack, respond(), a
     *     request reply) MUST reach the wire - nats.go drains by publishing then closing. Buffering
     *     is wrong (no reconnect will flush it) and refusing would redeliver the just-acked message;
     *     recovery is not attempted (drain is tearing down). #150 A write that fails there fails the publish (#480).
     *   - otherwise: buffer while a reconnect is in flight (flushed on reconnect) and yield one
     *     event-loop tick so a synchronous publisher drives that reconnect, else fail loudly - a
     *     publish after the connection has Closed still throws (#146).
     *
     * $beforeWrite, a guarded publish's ({@see publishGuarded()}, #206), is called before each attempt to send the
     * frame: first, whatever the state, before the retry after a failed write's recovery, on every pass the frame
     * makes through here once the state has changed, so also once a sealed flush lets it go on, and in the Draining
     * branch's writer as well, right before the transport takes the bytes, since that writer runs in a fiber of its
     * own. It is never called inside a try whose catch recovers a failed write, so that what it throws fails the
     * publish as it is, with no recovery run for it.
     *
     * When the retry after an inline recovery fails too, the publish fails with a ConnectionException, and the
     * recovery of that connection is started without being waited for ({@see secondWriteFailure()}, #471).
     *
     * @param (\Closure():void)|null $beforeWrite Must not suspend.
     */
    private function writePublishFrame(string $frame, ?\Closure $beforeWrite = null): void
    {
        $beforeWrite?->__invoke();
        if ($this->state === ConnectionState::Open) {
            $generation = $this->connectionGeneration;
            $closes = $this->terminalCloses;
            try {
                $this->failIfThePeerHasClosed();
                $this->transport->write($frame)->await();
            } catch (\Throwable $writeError) {
                // An ordinary publish hands its frame to the reconnect buffer and resolves once the frame is
                // accepted there, while the recovery runs in a fiber of its own (#244). It used to run the whole
                // recovery inline and send again afterwards: with the default policy the caller of a plain
                // publish() or ack() waited about 100 s for a server that did not come back.
                if ($beforeWrite === null && $this->reconnectsAfterLoss()) {
                    $this->handOverFailedPublish($frame, $generation, $closes, $writeError);

                    return;
                }

                // A guarded publish ({@see publishGuarded()}, #206), whose guard must run again after the replay,
                // and a publish with reconnect off or no reconnect attempt allowed (#268), whose recovery only closes
                // the connection and fails it with "Reconnect is disabled" (#172), recover inline and send again on
                // the fresh socket. The re-send stays AFTER recovery (it is NOT seeded into the flush): the
                // post-recovery delivery drain runs before the retry write (#144), and the frame lands after any
                // frames other publishers buffered during the outage, the buffered-before-direct ordering #148/#165
                // make global. Per-publisher order still holds: this publish() does not return until the frame is
                // (re-)written, so the same publisher's next frame follows it on the wire.
                $this->recoverConnection(failedGeneration: $generation, cause: $writeError);

                // The connection may have moved on while the reconnect announced it: the listener, or what it
                // called, closed it or started another reconnect, or a drain() that waited for the reconnect began
                // meanwhile ({@see recoverConnection()}). Sent as a publish issued now would be, the frame is then
                // buffered behind that reconnect, or written to the connection being drained. Written directly, it
                // would go into a socket already closed, or reach a new one ahead of its CONNECT, which a server
                // that requires authentication answers by closing the connection.
                if ($this->state !== ConnectionState::Open) {
                    // Closed, or being closed other than by a drain() still flushing (which takes the frame, as it
                    // takes any publish): nothing will send the frame. The write's own error says why, as an error
                    // of this library - a built-in transport's raw stream error is wrapped.
                    if (
                        $this->state === ConnectionState::Closed
                        || ($this->closing && $this->state !== ConnectionState::Draining)
                    ) {
                        throw $writeError instanceof NatsThrowable
                            ? $writeError
                            : new TransportClosedException('Transport is not connected', 0, $writeError);
                    }

                    $this->writePublishFrame($frame, $beforeWrite);

                    return;
                }

                // The recovery ran other fibers' reads and the replay of every subscription: a guarded publish's inbox
                // can have been rejected meanwhile (#206).
                $beforeWrite?->__invoke();
                // Read again: a failure of this write is one of the connection it runs on, which the recovery, or the
                // application's own connect(), brought in.
                $generation = $this->connectionGeneration;
                try {
                    $this->transport->write($frame)->await();
                } catch (\Throwable $retryError) {
                    throw $this->secondWriteFailure($generation, $retryError);
                }
            }

            return;
        }

        if ($this->state === ConnectionState::Draining) {
            $this->writePublishFrameWhileDraining($frame, $beforeWrite);

            return;
        }

        // A sealed reconnect flush (#165) parks late publishers here so they stop re-filling the
        // buffer: once the flush completes the connection is Open (retry writes directly) or Closed
        // (bufferFrame() refuses -> throw), and either way these frames are ordered AFTER the buffered
        // frames the flush already emitted. The gate is always completed by recoverConnection()'s
        // finally with the state finalized, so this await cannot outlive the recovery.
        $flushGate = $this->reconnectFlushGate;
        if ($flushGate !== null) {
            $flushGate->getFuture()->await();
            $this->writePublishFrame($frame, $beforeWrite);

            return;
        }

        if (!$this->bufferFrame($frame)) {
            throw new ConnectionException('Connection is not open');
        }

        $this->yieldToInFlightRecovery();
    }

    /**
     * The Draining branch of {@see writePublishFrame()}: writes straight to the socket the drain keeps open.
     *
     * Bounded by drain()'s own REMAINING budget, not a fresh full request timeout: a handler ack/reply published
     * while drain delivers backlog rides a socket whose heartbeat is already cancelled, so an unbounded write on a
     * backpressure-stalled peer would wedge the drain with no escalation left - and a fresh per-publish bound would
     * let K queued handlers serially extend drain() to ~K x requestTimeoutMs past its documented single budget
     * (#149). The fixed fallback covers a Draining state with no recorded deadline (defensive: drain() always
     * records one before delivering). On the wedge the caller's failure is contained by drain's handler-error paths.
     *
     * A write that fails, or would go into a socket the server has closed ({@see failIfThePeerHasClosed()}), fails the
     * publish with a ConnectionException, the write's own error - Amp's StreamException, say, which is not a
     * NatsThrowable - as its previous one (#480). Nothing reconnects: the drain is closing the connection. What
     * $beforeWrite throws is not a failed write and passes unchanged.
     *
     * @param (\Closure():void)|null $beforeWrite Must not suspend.
     */
    private function writePublishFrameWhileDraining(string $frame, ?\Closure $beforeWrite = null): void
    {
        $drainDeadline = $this->drainDeadline;
        /** @var bool $admitted Set by the writer below, by reference, once $beforeWrite let the frame go. */
        $admitted = false;
        try {
            $this->writeBounded(
                $frame,
                $drainDeadline !== null
                    ? $this->remainingBudgetCancellation($drainDeadline)
                    : new TimeoutCancellation(max(0.1, $this->options->requestTimeoutMs / 1000)),
                beforeWrite: function () use ($beforeWrite, &$admitted): void {
                    $beforeWrite?->__invoke();
                    $admitted = true;
                    $this->failIfThePeerHasClosed();
                },
            );
        } catch (CancelledException) {
            throw new TimeoutException('Publish during drain timed out (transport backpressure)');
        } catch (\Throwable $writeError) {
            if (!$admitted) {
                throw $writeError;
            }

            throw new ConnectionException('Connection lost during the drain: the publish was not sent', 0, $writeError);
        }
    }

    /**
     * Hands an ordinary publish whose write failed on an Open connection to the reconnect buffer (#244): the
     * publish resolves once its frame is accepted there, as a publish issued during the reconnect does, and the
     * recovery runs in a fiber of its own. The frame is then sent by the reconnect's flush, after the subscription
     * replay and before the connection is Open again; if the reconnect gives up, or fails authentication, it is
     * discarded with the other buffered publishes and reported out of band ("Reconnect exhausted: N bytes of
     * buffered publishes were discarded"); a disconnect() discards it without a report, as it discards every
     * buffered publish. The publish used to run the whole recovery inline and write again afterwards: with the
     * default policy the caller waited about 100 s for a server that did not come back, while the same frame
     * published a moment later, once the heartbeat had noticed the loss, was buffered at once.
     *
     * Routed by the state found once the write failed, again after each wait:
     *   - the connection's lifetime ended since the write began ({@see $terminalCloses}), or it is Closed, or being
     *     closed other than by a drain(): nothing will send the frame, and the write's own error says why, as an
     *     error of this library. A disconnect() and connect() made meanwhile do not get the old frame.
     *   - Draining: written to the socket the drain keeps open, within its budget, as any publish then is.
     *   - a reconnect in flight: appended to its buffer at once, without joining the reconnect, also when that one
     *     already dials past the connection this write failed on. A sealed flush (#165) is waited for first, and the
     *     frame then routed by what it left.
     *   - Open on the connection the write failed on, with no reconnect in flight: a recovery is started in a fiber
     *     of its own, and the frame is accepted, or refused, in that recovery's claim, right as it leaves Open and
     *     before any listener or log call ({@see claimRecoveryForFailedPublish()}).
     *   - Open on a newer connection: that connection is healthy and left alone; the frame gets the single direct
     *     retry it got before, after the same look for a closed socket as the first write. When that fails too, the
     *     frame is routed again by the state, as after any failed write on that connection (#471).
     *   - Connecting for a connect() of the application's, with no reconnect: refused, since the frame would wait in
     *     a buffer that nothing flushes.
     *
     * A frame that does not fit - buffering disabled ({@see NatsOptions::$reconnectBufferSize} 0), or the buffer full -
     * fails the publish at once with "Connection is not open", the write's error its previous, while the recovery of
     * the connection goes on. A frame accepted stays accepted. A publisher is never left waiting for the recovery:
     * only the original write, and a sealed flush's gate, can hold it up.
     *
     * @param int $generation The {@see $connectionGeneration} the failed write ran on.
     * @param int $closes The {@see $terminalCloses} when the write began.
     *
     * @throws ConnectionException When the frame is refused: no room in the buffer, or nothing that would send it.
     */
    private function handOverFailedPublish(string $frame, int $generation, int $closes, \Throwable $writeError): void
    {
        while (true) {
            if (
                $this->terminalCloses !== $closes
                || $this->state === ConnectionState::Closed
                || ($this->closing && $this->state !== ConnectionState::Draining)
            ) {
                throw $writeError instanceof NatsThrowable
                    ? $writeError
                    : new TransportClosedException('Transport is not connected', 0, $writeError);
            }

            if ($this->state === ConnectionState::Draining) {
                $this->writePublishFrameWhileDraining($frame);

                return;
            }

            if ($this->reconnecting !== null) {
                $flushGate = $this->reconnectFlushGate;
                if ($flushGate !== null) {
                    $flushGate->getFuture()->await();

                    continue;
                }

                if (!$this->bufferFrame($frame)) {
                    throw new ConnectionException('Connection is not open', 0, $writeError);
                }

                $this->yieldToInFlightRecovery();

                return;
            }

            if ($this->state !== ConnectionState::Open) {
                throw new ConnectionException('Connection is not open', 0, $writeError);
            }

            if ($this->connectionGeneration !== $generation) {
                $generation = $this->connectionGeneration;
                try {
                    $this->failIfThePeerHasClosed();
                    $this->transport->write($frame)->await();
                } catch (\Throwable $retryError) {
                    $writeError = $retryError;

                    continue;
                }

                return;
            }

            if ($this->claimRecoveryForFailedPublish($frame, $generation, $closes, $writeError)) {
                $this->yieldToInFlightRecovery();

                return;
            }
        }
    }

    /**
     * Starts the recovery of the connection a publish's write failed on, in a fiber of its own, and waits only for
     * the frame's admission to its reconnect buffer ({@see handOverFailedPublish()}, #244).
     *
     * The admission is decided inside the recovery's claim ({@see recoverConnection()}): right after the recovery
     * owns the connection and has left Open, before it calls a listener or the logger, closes the socket or dials.
     * Decided in the publisher once the recovery had claimed the connection, it came after the Disconnected
     * listener: a publish the listener made could take the buffer's room first, and a disconnect() it made closed the
     * connection before the frame was accepted. The frame is accepted when it fits, or refused with "Connection is
     * not open", the write's error its previous; either way the recovery goes on. A recovery another fiber started
     * meanwhile takes the frame into its buffer instead: the recovery's fiber then joins it, the publisher does not.
     *
     * @param int $generation The {@see $connectionGeneration} the failed write ran on.
     * @param int $closes The {@see $terminalCloses} when the write began.
     * @return bool True once the frame is in the buffer; false when the recovery did not apply by the time its fiber
     *         ran - the connection was being closed, was replaced, or was found closed - and the frame is to be
     *         routed again by the state then.
     *
     * @throws ConnectionException When the frame does not fit in the buffer.
     */
    private function claimRecoveryForFailedPublish(string $frame, int $generation, int $closes, \Throwable $writeError): bool
    {
        /** @var DeferredFuture<bool> $admission */
        $admission = new DeferredFuture();
        // Called once, by the recovery's claim or ahead of a join of the recovery another fiber runs, past the
        // close-intent guard of each. Never suspends.
        $admit = function () use ($frame, $closes, $writeError, $admission): void {
            // The application closed and reopened the connection meanwhile, the recovery joined is in its terminal
            // close, or its flush is sealed: the publisher routes the frame by the state.
            if (
                $this->terminalCloses !== $closes
                || $this->state === ConnectionState::Closed
                || $this->reconnectFlushGate !== null
            ) {
                $admission->complete(false);

                return;
            }

            if ($this->bufferFrame($frame)) {
                $admission->complete(true);

                return;
            }

            $admission->error(new ConnectionException('Connection is not open', 0, $writeError));
        };

        $recovery = async(function () use ($generation, $writeError, $admit, $admission): void {
            try {
                $this->recoverConnection(failedGeneration: $generation, cause: $writeError, admitFailedPublish: $admit);
            } finally {
                // A guard returned before the claim: the publisher routes the frame by the state now.
                if (!$admission->isComplete()) {
                    $admission->complete(false);
                }
            }
        });
        // A recovery nobody waits for fails on its own terms: the connection closes, and says so.
        $recovery->ignore();

        return $admission->getFuture()->await();
    }

    /**
     * Buffers an encoded publish while a reconnect is in flight (flushed on reconnect). Returns false
     * when buffering does not apply - no active reconnect, buffering disabled, the connection closing
     * or closed, or the buffer is full.
     */
    private function bufferFrame(string $frame): bool
    {
        if ($this->reconnecting === null || $this->options->reconnectBufferSize <= 0) {
            return false;
        }

        // A terminal path can flip to Closed and then suspend in its transport-close await while
        // $reconnecting is still set; accepting bytes there would report success for a publish
        // that releaseRuntimeState() is about to discard with no error signal (#146). The same holds
        // once close-intent is set (disconnect(), drain()): the reconnect is stopping, so nothing will
        // flush the buffer, and bytes accepted then would otherwise outlive the close and go out on a
        // later connection. Refusing keeps the failure loud and immediate on every terminal path
        // (#123 invariant).
        if ($this->closing || $this->state === ConnectionState::Closed) {
            return false;
        }

        if (strlen($this->reconnectBuffer) + strlen($frame) > $this->options->reconnectBufferSize) {
            return false;
        }

        $this->reconnectBuffer .= $frame;

        return true;
    }

    /**
     * Fails a write that would go into a socket the server has already closed, whatever stands unread in front of the
     * close ({@see PeerCloseAwareTransportInterface}), so that the caller handles it as the write that fails there: a
     * publish hands its frame to the reconnect buffer ({@see handOverFailedPublish()}), or, guarded or with reconnect
     * off, recovers inline first; a request recovers and writes again within its budget
     * ({@see publishFrameWithin()}); a drain() reconnects before it begins ({@see reconnectForDrain()}), and a publish made
     * while it drains fails. The recovery then reads what stood there ({@see queueTheServersLastFrames()}).
     *
     * The connection reads the socket only while an operation waits for a reply, so a close the server sends while
     * nothing reads - a restart, a rolling upgrade, `docker stop` - stays unread. A frame that waits for no reply, an
     * ACK or a NAK of a JetStream message say, was still taken by the socket and reached no server: the message came
     * back after its `ack_wait` and was handled again (measured in ideaconnect/symfony-nats-messenger#98 on a
     * three-server cluster, the server stopped while the handler ran). A request's frame was lost the same way, and
     * the request waited for its reply on the recovered connection until its timeout.
     *
     * What nothing reads also stays in front of the close: the server's PING, from about 2 s after the connect on, over
     * TLS the close_notify of every clean stop, the messages of a push consumer, the -ERR 'Stale Connection' that a
     * server sends a client whose handler has blocked PHP for more than about 4 minutes. Up to 2.52.20 any such byte hid
     * the close (#469), and in 2.52.21 a delivery or an -ERR still did (#472).
     *
     * Another fiber's read can wait for the bytes that stand there, a processIncoming() loop's. The check then takes
     * them and wakes that read, which returns them. Up to 2.52.27 they hid the close (#489).
     *
     * The write is still lost when the check cannot tell: with more than 4 MiB in front of the close, and, for a handler
     * that publishes many times without a turn of the event loop while more keeps coming in, from the eleventh time on
     * that a check finds something new.
     *
     * @throws TransportClosedException When the server has closed the socket.
     */
    private function failIfThePeerHasClosed(): void
    {
        if ($this->transport instanceof PeerCloseAwareTransportInterface && $this->transport->peerClosed()) {
            throw new TransportClosedException('Socket closed by peer (EOF), found before a write');
        }
    }

    /**
     * Writes a frame that is of no use to a server that has closed the connection: a SUB, an UNSUB, a PING or a PONG.
     * Into a socket the server has closed ({@see PeerCloseAwareTransportInterface}) nothing is written, and that is no
     * failure: the next read, publish or request finds the close, and the reconnect replays the subscriptions.
     *
     * Written there, the frame reached no server, and the server's end answered it with a reset, which could take what
     * stood unread in front of the close: part of a large backlog over plain TCP, and over TLS and wss:// all of it once
     * a second write followed (#482). A publish and a request have to be sent again, so they fail instead
     * ({@see failIfThePeerHasClosed()}).
     *
     * @return Future<null>
     */
    private function writeControlFrame(string $bytes): Future
    {
        if ($this->transport instanceof PeerCloseAwareTransportInterface && $this->transport->peerClosed()) {
            return Future::complete();
        }

        return $this->transport->write($bytes);
    }

    /**
     * Records an outbound message in the traffic counters.
     */
    private function recordOutbound(string $payload): void
    {
        $this->outMsgs++;
        $this->outBytes += strlen($payload);
    }

    /**
     * Reports whether a subscription with the given sid is still registered. False once it has been
     * dropped by unsubscribe/drain or a terminal close (which clears the registry). Used by the
     * JetStream idle-heartbeat watchdog to self-cancel the moment the subscription it guards is torn
     * down, so no timer outlives its subscription (#113).
     */
    public function isSubscriptionActive(int $sid): bool
    {
        return isset($this->subscriptions[$sid]);
    }

    /**
     * Whether messages for $sids are still queued or in a handler, once {@see drainSubscriptions()} has drained them:
     * what a service's drain() waits for. The delivery that was under way removes such a subscription when its queue is
     * empty, so one that is still registered is not done. That does not hold while the client's own drain() is Draining:
     * it removes the subscriptions only after every handler it runs has returned, and a handler waiting for that would
     * wait for itself (#453). What counts then is the queue and the running handler themselves and, with $flushToo, the
     * client's flush, which can still bring messages for $sids.
     *
     * @internal For the service framework's drain(); not part of the supported API.
     *
     * @param array<int, int> $sids
     * @param bool $flushToo Whether the flush of the client's drain() counts: not for a caller that a delivery runs
     *        ({@see isDeliveringInThisFiber()}), since the flush can be waiting for that very handler.
     */
    public function isServing(array $sids, bool $flushToo): bool
    {
        if ($this->state !== ConnectionState::Draining) {
            return array_filter($sids, $this->isSubscriptionActive(...)) !== [];
        }

        foreach ($sids as $sid) {
            if (isset($this->dispatchingSids[$sid]) || isset($this->pendingDirty[$sid])) {
                return true;
            }
        }

        return $flushToo && !$this->drainFlushed;
    }

    /**
     * Whether the caller is a subscription's handler, or code it calls: its fiber is delivering a subscription's
     * messages, and the read that delivers them, the flush of a drain() for one, goes on only once it returns. The
     * handler of a pull consumer runs in the run's own fiber, and does not count.
     *
     * @internal For the service framework's drain(); not part of the supported API.
     */
    public function isDeliveringInThisFiber(): bool
    {
        return in_array($this->currentFiberId(), $this->dispatchingSids, true);
    }

    /** The object id of the current fiber, or this connection's own outside of any, for {@see $dispatchingSids}. */
    private function currentFiberId(): int
    {
        return spl_object_id(\Fiber::getCurrent() ?? $this);
    }

    /**
     * Whether the application has closed the connection, or is closing it: disconnect() or drain() was called since the
     * last connect(). The pull consumer engine asks it to tell whether an infinite run goes on past a frame that ended
     * the connection ({@see \IDCT\NATS\JetStream\JetStreamContext::consumePipelined()}, #210): any close, a drain()
     * still Draining included, ends the run instead. Whether what the run holds is then handed over or discarded is not
     * this answer's to say but {@see isDiscardingUndelivered()}'s (#207): a drain() in its delivery phase hands it over.
     *
     * @internal For the pull consumer engine (#197, #210); not part of the supported API.
     */
    public function isCloseRequested(): bool
    {
        return $this->closing;
    }

    /**
     * Whether a close of the application's owns what the connection has received and not handed to a handler, so that
     * deliveries leave it alone: the application closed the connection, or is closing it, other than by a drain() still
     * in its delivery phase. A disconnect() discards it (nats.go Close() parity), and so does a drain() with what it
     * cannot deliver itself: from its deadline report on, once its budget has run out, or all of it when it found no
     * connection to drain. A drain() in its delivery phase, the connection Draining, lets deliveries go on, and the
     * handlers' acks out. The pull consumer engine asks it before each message it hands to the handler, wherever the
     * run is, so that what a run's pulls hold follows the rule of the connection's own queues
     * ({@see leftoversBelongToAClose()}, #207): the retire phase, the hand-over before a run fails (#197), the hand-over
     * of an infinite run going on past a frame that ended the connection (#210) and the hand-over a drain() asks for
     * ({@see DrainParticipant}). A disconnect() under way or done, from the handler or from another fiber, then leaves
     * the rest undelivered and unacked, rather than run the handler after it has returned with every ack failing.
     *
     * The state alone cannot tell a drain() in its delivery phase ({@see $drainDelivers}): the drain's teardown, from
     * its deadline report on, and a disconnect() that interrupts a drain both await the transport's close with the state
     * still Draining, and a handler that went on meanwhile got what the drain had just reported as discarded, or what
     * the disconnect() was discarding.
     *
     * @internal For the pull consumer engine (#207); not part of the supported API.
     */
    public function isDiscardingUndelivered(): bool
    {
        return $this->closing && !($this->state === ConnectionState::Draining && $this->drainDelivers);
    }

    /**
     * Registers what a {@see drain()} waits for besides the connection's own backlog ({@see DrainParticipant}) and
     * returns the id {@see removeDrainParticipant()} takes. The pull consumer engine registers each run once its inbox
     * is subscribed (#207): a drain that has flushed asks it to hand over what its pulls hold, and waits for that.
     *
     * @internal For the pull consumer engine (#207); not part of the supported API.
     */
    public function addDrainParticipant(DrainParticipant $participant): int
    {
        $id = ++$this->lastDrainParticipantId;
        $this->drainParticipants[$id] = $participant;

        return $id;
    }

    /**
     * Removes a participant {@see addDrainParticipant()} registered: a drain that has not asked it yet will not. A
     * drain that has already asked it waits for the future it was given, which the participant completes as it goes, so
     * a drain never waits for a participant that has gone (#207). An id no longer registered is ignored.
     *
     * @internal For the pull consumer engine (#207); not part of the supported API.
     */
    public function removeDrainParticipant(int $id): void
    {
        unset($this->drainParticipants[$id]);
    }

    /**
     * Registers a subscription callback and sends a SUB command.
     *
     * While a reconnect is in flight it first waits for it, within the request timeout
     * ({@see NatsOptions::$waitForReconnect}), and then subscribes on the new connection.
     *
     * @param callable(NatsMessage):void $handler
     * @return Future<int>
     */
    public function subscribe(string $subject, callable $handler, ?string $queue = null): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(fn(): int => $this->subscribeInternal($subject, $handler, $queue, $issuedDuringRecovery));
    }

    /**
     * Body of {@see subscribe()}, also used for the guarded inboxes ({@see subscribeGuarded()}); the reply inbox subscribes
     * through {@see subscribeWithin()}, within the budget of the request that sets it up.
     *
     * @param callable(NatsMessage):void $handler
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param (\Closure(int): void)|null $registered Called with the sid once the subscription is registered, before
     *        its SUB is written, so that whichever fiber reads the server's answer to the SUB finds what it records.
     * @param string $after Frames written right behind the SUB, in the same write.
     * @param Cancellation|null $budget The operation's budget, which bounds the whole subscribe; its running out is a
     *        TimeoutException naming the subject.
     */
    private function subscribeInternal(
        string $subject,
        callable $handler,
        ?string $queue,
        bool $issuedDuringRecovery,
        ?\Closure $registered = null,
        string $after = '',
        ?Cancellation $budget = null,
    ): int {
        if ($budget !== null) {
            try {
                return $this->subscribeWithin($subject, $handler, $queue, $issuedDuringRecovery, $registered, null, $after, $budget);
            } catch (CancelledException $error) {
                throw new TimeoutException(sprintf('Subscribe to "%s" timed out within the operation budget', $subject), previous: $error);
            }
        }

        if ($this->state !== ConnectionState::Open) {
            try {
                $this->awaitOpenConnection(new TimeoutCancellation($this->options->requestTimeoutMs / 1000), $issuedDuringRecovery);
            } catch (CancelledException) {
                throw new TimeoutException(sprintf('Subscribe to "%s" timed out waiting for the connection to be re-established', $subject));
            }
        }

        $this->validateSubject($subject, allowWildcards: true);
        if ($queue !== null) {
            $this->validateQueueGroup($queue);
        }
        $sid = $this->nextSid++;
        // Register before the write: once SUB hits the wire another fiber's read may deliver for
        // this sid immediately, so the handler must already be routable.
        $this->subscriptions[$sid] = $handler;
        $this->subscriptionMeta[$sid] = ['subject' => $subject, 'queue' => $queue];
        $this->pendingMessages[$sid] = new SplQueue();
        if ($registered !== null) {
            $registered($sid);
        }

        $generation = $this->connectionGeneration;
        try {
            $this->writeControlFrame($this->codec->encodeSubscribe($subject, $sid, $queue) . $after)->await();
        } catch (\Throwable $writeError) {
            // The socket is dead. The subscription stays registered while the connection recovers, so the
            // reconnect subscribes it on the new connection; it is rolled back only when the connection does
            // not come back in time, so that the registry does not keep an entry whose sid the caller never
            // learns (#116).
            try {
                $this->recoverAfterFailedWrite($generation, $writeError, new TimeoutCancellation($this->options->requestTimeoutMs / 1000), $issuedDuringRecovery);
            } catch (CancelledException) {
                $this->releaseTemporarySubscription($sid);

                throw new TimeoutException(sprintf('Subscribe to "%s" timed out waiting for the connection to be re-established', $subject));
            } catch (\Throwable $recoveryError) {
                $this->dropSubscriptionState($sid);

                throw $recoveryError;
            }

            // A terminal close released it, and a connect() opened a fresh connection since: nothing
            // subscribed it there. (The reply inbox's and a guarded inbox's registration also go when the
            // server rejects their replayed SUB; ensureMuxInbox() and subscribeGuarded() report that instead.)
            if (!isset($this->subscriptionMeta[$sid])) {
                throw new ConnectionException(sprintf('Subscribe to "%s" failed: the connection was closed', $subject), 0, $writeError);
            }
        }

        return $sid;
    }

    /**
     * Budgeted SUB, including inline transport backpressure: a guarded inbox's ({@see subscribeGuarded()}) and the
     * reply inbox's ({@see ensureMuxInbox()}). Recovery replays its registration; this writer never retries SUB itself.
     * Abandoned registrations cannot be replayed or resurrected. The writer registers the subscription and writes the
     * SUB in one step, with no suspension between the last check of the budget and the connection and the write: a
     * writer that first runs after its caller stopped waiting writes nothing, and queues no pong slot.
     *
     * @param callable(NatsMessage):void $handler
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param (\Closure(int):void)|null $registered
     * @param (\Closure():string)|null $before Frames written ahead of the SUB, in the same write, taken in that step: the
     *        UNSUBs the reply inbox's set-up owes for the muxes dropped before ({@see $muxSidsToRelease}), which a writer
     *        that never writes leaves owed.
     * @param bool $duringDrainDelivery Whether the SUB may go out on a connection a drain() holds while that drain still
     *        delivers (the reply inbox's, #213), and an UNSUB that follows a SUB abandoned meanwhile. A SUB whose write
     *        fails on such a connection fails without a reconnect ({@see recoverAfterFailedWrite()}): the drain closes
     *        the connection.
     *
     * @throws CancelledException When $budget fires first, the registration released.
     */
    private function subscribeWithin(
        string $subject,
        callable $handler,
        ?string $queue,
        bool $issuedDuringRecovery,
        ?\Closure $registered,
        ?\Closure $before,
        string $after,
        Cancellation $budget,
        bool $duringDrainDelivery = false,
    ): int {
        $this->validateSubject($subject, allowWildcards: true);
        if ($queue !== null) {
            $this->validateQueueGroup($queue);
        }
        $sid = $this->nextSid++;
        $closes = $this->terminalCloses;
        $subscribe = $this->codec->encodeSubscribe($subject, $sid, $queue) . $after;

        try {
            $budget->throwIfRequested();
            $write = async(function () use ($subject, $handler, $queue, $issuedDuringRecovery, $registered, $budget, $sid, $closes, $before, $subscribe, $duringDrainDelivery): ?array {
                $budget->throwIfRequested();
                $this->awaitOpenConnection($budget, $issuedDuringRecovery, duringDrainDelivery: $duringDrainDelivery);
                $budget->throwIfRequested();
                if ($this->terminalCloses !== $closes) {
                    throw new ConnectionException('Connection was closed while the reply inbox was being set up');
                }

                $this->subscriptions[$sid] = $handler;
                $this->subscriptionMeta[$sid] = ['subject' => $subject, 'queue' => $queue];
                $this->pendingMessages[$sid] = new SplQueue();
                $registered?->__invoke($sid);
                $bytes = ($before === null ? '' : $before()) . $subscribe;
                $generation = $this->connectionGeneration;
                $this->subscriptionWrites[$sid] = $generation;
                try {
                    $this->writeControlFrame($bytes)->await();
                } catch (\Throwable $error) {
                    if ($budget->isRequested()) {
                        async(fn() => $this->recoverConnection(failedGeneration: $generation, cause: $error))->ignore();
                    }

                    return [$generation, $error];
                } finally {
                    unset($this->subscriptionWrites[$sid]);
                }

                if (!$this->isSubscriptionActive($sid)) {
                    // The caller abandoned a pending SUB. Its UNSUB must follow that SUB, on that session.
                    $this->sendSubscriptionRelease($sid, $generation, $duringDrainDelivery);
                }

                return null;
            });
            $write->ignore();
            $failure = $write->await($budget);
            if ($failure !== null) {
                [$generation, $error] = $failure;
                $this->recoverAfterFailedWrite($generation, $error, $budget, $issuedDuringRecovery, $duringDrainDelivery);
            }
            $budget->throwIfRequested();
            if (!isset($this->subscriptionMeta[$sid])) {
                throw new ConnectionException(sprintf('Subscribe to "%s" failed: the connection was closed', $subject));
            }

            return $sid;
        } catch (\Throwable $error) {
            $this->releaseTemporarySubscription($sid, $duringDrainDelivery);

            throw $error;
        }
    }

    /**
     * Subscribes a reply inbox whose rejection by the connection's subscription limit must reach the operation
     * waiting on it, whichever fiber's read meets the -ERR: the JetStream pull fetch, the pull pipeline and the
     * batched Direct Get inboxes (#175). It is the reply inbox's rule ({@see ensureMuxInbox()}, {@see $muxFence}),
     * generalised: a PING is written right behind the SUB, in the same write, and the sid is unconfirmed
     * ({@see $unconfirmedSids}) until the PONG answering that PING or a delivery on it, both of which prove the
     * server holds it. The server answers a SUB it rejects with 'maximum subscriptions exceeded' ahead of that
     * PONG, and the -ERR names no subject, so one read before the sid is confirmed is taken as the SUB's: the
     * subscription is dropped, an UNSUB is owed for it ({@see $guardedSidsToRelease}, since the -ERR may have
     * been another SUB's after all), and $onRejected is called with the -ERR text, in the dispatch of the -ERR,
     * before any read it ended returns ({@see rejectUnconfirmedSubscriptions()}). The -ERR then fails the read that
     * met it, or is reported, as it always did. $onRejected is also the sid's rejection handler for a permissions
     * violation naming its subject ({@see markSubscriptionRejectionHandler()}), which leaves the subscription for
     * the operation to unsubscribe, as before.
     *
     * Several SUBs unconfirmed at once - two fetches, a fetch and the reply inbox - cannot be told apart by an -ERR
     * that names none: each is treated as rejected and each operation fails, as the reply inbox is dropped. The
     * window is one round trip, plus the time the SUB write waits behind earlier writes. A reconnect replays the
     * subscription with a PING behind it again ({@see resubscribeAll()}), with the same consequence. The
     * registration is recorded before the SUB is written, so whichever fiber reads the server's answer finds it.
     *
     * The subscribe part behaves as {@see subscribe()}: it waits for a reconnect in flight, within the request
     * timeout unless an operation budget is supplied. That budget also bounds SUB write backpressure. A failed
     * write leaves the registration for the reconnect to replay. When the new server rejects
     * that replay, the replay's drain drops the registration, $onRejected called, and this reports the rejection,
     * with a ConnectionException naming the subject and the limit, where {@see subscribeInternal()} sees a closed
     * connection - as {@see ensureMuxInbox()} reports a dropped reply inbox; the replay writes the UNSUB
     * ({@see finishReplayWindow()}). Otherwise the caller unsubscribes the sid when its operation ends, whether or
     * not it was rejected: {@see unsubscribe()} then writes the UNSUB a rejection owes.
     *
     * @internal Low-level mechanism for the JetStream reply inboxes; not general API.
     *
     * @param callable(NatsMessage):void $handler
     * @param \Closure(string): void $onRejected Called with the -ERR text once the server may have rejected, or has
     *        rejected, the subscription; at most once for the limit. It must not suspend: it runs inside the
     *        dispatch of the -ERR.
     * @return Future<int>
     */
    public function subscribeGuarded(string $subject, callable $handler, \Closure $onRejected, ?Cancellation $budget = null): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $handler, $onRejected, $issuedDuringRecovery, $budget): int {
            // Recorded here as well, so that a rejection read while this fiber waits in its subscribe - by the
            // drain of the reconnect a failed write started - is told from a connection that closed.
            /** @var string|null $rejection */
            $rejection = null;
            $recordingRejection = static function (string $error) use ($onRejected, &$rejection): void {
                $rejection ??= $error;
                $onRejected($error);
            };

            try {
                return $this->subscribeInternal(
                    $subject,
                    $handler,
                    null,
                    $issuedDuringRecovery,
                    registered: function (int $sid) use ($recordingRejection): void {
                        $this->guardedSids[$sid] = true;
                        $this->subscriptionRejectionHandlers[$sid] = $recordingRejection;
                        // Queued in the step that hands its PING to the transport, as every PING's slot is, so that
                        // whatever PINGs other fibers write, this slot completes on the PONG answering that PING.
                        $this->unconfirmedSids[$sid] = $this->enqueuePongSlot();
                    },
                    after: $this->codec->encodePing(),
                    budget: $budget,
                );
            } catch (ConnectionException $e) {
                throw $this->guardedSubscribeFailure($subject, $rejection, $e);
            }
        });
    }

    /**
     * The error a guarded subscribe fails with ({@see subscribeGuarded()}): $failure itself, unless the server
     * rejected the subscription while the subscribe waited - the SUB write failed, the reconnect replayed the SUB,
     * and the new server rejected it, which dropped the registration - and the connection is open: then
     * {@see subscribeInternal()} reports a closed connection, and this says what happened instead, as
     * {@see ensureMuxInbox()} does for the reply inbox, with $failure as the cause. A
     * {@see SubscriptionLimitException} when the server rejected it for the subscription limit (#242).
     *
     * @param string|null $rejection The -ERR text the rejection handler recorded, or null while it recorded none.
     */
    private function guardedSubscribeFailure(string $subject, ?string $rejection, ConnectionException $failure): ConnectionException
    {
        if ($rejection === null || $this->state !== ConnectionState::Open) {
            return $failure;
        }

        if ($this->isSubscriptionLimitError($rejection)) {
            return new SubscriptionLimitException(
                sprintf(
                    'Subscribe to "%s" failed: the server may have rejected it because the connection is at its '
                    . 'subscription limit (maximum subscriptions exceeded)',
                    $subject,
                ),
                0,
                $failure,
            );
        }

        return new ConnectionException(sprintf('Subscribe to "%s" failed: the server rejected it: %s', $subject, $rejection), 0, $failure);
    }

    /**
     * Exempts a subscription from the per-subscription slow-consumer pending-queue bound, so its
     * replies are never dropped by {@see enqueueMessage()}'s overflow policy. Used for the muxed
     * request inbox (#118) and the pipelined pull inbox (#120), where every in-flight reply shares
     * one sid's queue and a dropped reply silently breaks a request/pull with no backpressure path.
     * Synchronous (no await) so it takes effect in the same tick the caller received the sid from
     * {@see subscribe()}, before any reply can be enqueued. Memory is then bounded by the caller's
     * in-flight concurrency, not by the queue cap (#159).
     *
     * Also used for an ordered consumer's deliver inbox (#446), where a dropped message makes the consumer again.
     * The server's flow control bounds that queue: a flow-control request is answered only when the handler
     * reaches it, and the server sends no further than its window past the last one answered.
     *
     * A sid that is no longer registered is left alone: another fiber's read can have dropped it between the
     * SUB write and this call, when the server rejected it ({@see subscribeGuarded()}), and nothing is queued
     * for a sid that is gone.
     *
     * @internal Low-level mechanism for the JetStream request, pull and ordered consumer inboxes; not general API.
     */
    public function markSubscriptionUnbounded(int $sid): void
    {
        if (!isset($this->subscriptions[$sid])) {
            return;
        }

        $this->unboundedSids[$sid] = true;
    }

    /**
     * Registers a callback invoked (with the raw -ERR text) when the server rejects this sid's
     * subscription with an async permissions violation. See {@see $subscriptionRejectionHandlers}.
     * A sid that is no longer registered is left alone, as by {@see markSubscriptionUnbounded()}.
     *
     * @internal Low-level mechanism for long-lived JetStream reply inboxes; not general API.
     */
    public function markSubscriptionRejectionHandler(int $sid, \Closure $handler): void
    {
        if (!isset($this->subscriptions[$sid])) {
            return;
        }

        $this->subscriptionRejectionHandlers[$sid] = $handler;
    }

    /**
     * Removes a subscription callback and sends an UNSUB command.
     *
     * With $maxMessages, arms auto-unsubscribe instead of removing immediately: the server keeps
     * delivering until $maxMessages TOTAL messages (counting those already delivered) have been sent
     * on the sid, and the local handler stays registered until that point so the remaining deliveries
     * reach the application instead of the unknown-sid discard (#112). Mirrors nats.go AutoUnsubscribe.
     *
     * On a connection that is not open the server cannot be told, but local state is still released
     * without throwing: finally-based inbox cleanup runs on broken connections and must neither leak
     * the subscription entry nor mask the caller's original error (#116).
     *
     * A plain unsubscribe (no $maxMessages) discards the sid's locally queued, undelivered backlog -
     * messages already parsed and counted in `inMsgs` but not yet dispatched to the handler - matching
     * nats.go Unsubscribe() (#134). Use {@see drainSubscription()} (or a full {@see drain()}) for the
     * lossless path that delivers the backlog first.
     *
     * For a guarded inbox the client treated as rejected ({@see subscribeGuarded()}), already dropped, this
     * writes the UNSUB the rejection owes, on an open connection ({@see releaseRejectedSubscription()}).
     *
     * @return Future<void>
     */
    public function unsubscribe(int $sid, ?int $maxMessages = null): Future
    {
        return async(function () use ($sid, $maxMessages): void {
            if (!isset($this->subscriptionMeta[$sid])) {
                // A pull consumer inbox retired before (#211): its rejection observer goes now, with nothing to write.
                if (isset($this->retiringInboxes[$sid])) {
                    unset($this->retiringInboxes[$sid], $this->subscriptionRejectionHandlers[$sid]);
                }
                $this->releaseRejectedSubscription($sid);

                return;
            }

            if ($maxMessages !== null) {
                // Auto-unsubscribe: keep the subscription registered so the remaining deliveries up to
                // the max still reach the handler - INCLUDING across a reconnect, where resubscribeAll()
                // replays SUB + re-arms UNSUB with the remaining allowance. This is checked BEFORE the
                // not-open guard on purpose: arming while a reconnect is in flight must defer the arm to
                // recovery, never destroy the subscription (which would silently lose the remaining
                // deliveries with the caller still believing they will arrive) (#112).
                $this->autoUnsubMax[$sid] = $maxMessages;

                if ($this->state === ConnectionState::Open) {
                    // On a broken connection the server cannot be told now; recovery re-arms it.
                    try {
                        $this->writeControlFrame($this->codec->encodeUnsubscribe($sid, $maxMessages))->await();
                    } catch (\Throwable) {
                        // The socket is dead: the arm stays recorded for the recovery that the next operation
                        // needing the socket starts, which arms it on the new connection. Not thrown, as on a
                        // connection that is not open.
                    }
                }

                // Already satisfied (max <= messages already received) with nothing left to deliver:
                // complete immediately rather than waiting for a delivery that will never come.
                $this->completeAutoUnsubIfSatisfied($sid);

                return;
            }

            if ($this->state !== ConnectionState::Open) {
                // Plain unsubscribe on a broken connection: release local state without throwing, so
                // finally-based inbox cleanup neither leaks the entry nor masks the caller's error (#116).
                $this->dropSubscriptionState($sid);

                return;
            }

            try {
                $this->writeControlFrame($this->codec->encodeUnsubscribe($sid, $maxMessages))->await();
            } catch (\Throwable) {
                // The socket is dead, and the server dropped the subscription with the connection, so this
                // unsubscribe has what it asked for. Not thrown, exactly as on a connection that is not open:
                // unsubscribe() runs in finally-based clean-up, where an error would mask the caller's own
                // (#116). The next operation that needs the socket recovers the connection.
            }

            // Dropped even when the write failed, so that recovery does not subscribe the sid again (#116).
            $this->dropSubscriptionState($sid);
        });
    }

    /**
     * @internal Releases a temporary inbox locally, and bounds only the wait for its wire cleanup.
     * @return Future<void>
     */
    public function releaseSubscriptionWithin(int $sid, Cancellation $budget): Future
    {
        return async(function () use ($sid, $budget): void {
            $release = $this->releaseTemporarySubscription($sid);
            if ($release !== null) {
                try {
                    $release->await($budget);
                } catch (CancelledException) {
                    // Cleanup continues without delaying or masking the operation's result.
                }
            }
        });
    }

    /**
     * @param bool $duringDrainDelivery Whether the UNSUB goes out on a connection a drain() holds as well: for the reply
     *        inbox, which the drain did not unsubscribe (#213). A drain unsubscribes every other subscription itself.
     * @return Future<null>|null
     */
    private function releaseTemporarySubscription(int $sid, bool $duringDrainDelivery = false): ?Future
    {
        $held = isset($this->subscriptionMeta[$sid]);
        $owed = $this->takeOwedRelease($sid);
        $this->dropSubscriptionState($sid);
        if ((!$held && !$owed) || !$this->isUsableForOperations($duringDrainDelivery)) {
            // A reconnect's finishReplayWindow releases anything already replayed while Connecting.
            return null;
        }
        if (($this->subscriptionWrites[$sid] ?? null) === $this->connectionGeneration) {
            // The writer releases the SID after its pending SUB completes, preserving wire order.
            return null;
        }

        return $this->sendSubscriptionRelease($sid, $this->connectionGeneration, $duringDrainDelivery);
    }

    /**
     * @param bool $duringDrainDelivery Whether the UNSUB goes out on a connection a drain() holds as well (the reply
     *        inbox's, {@see releaseTemporarySubscription()}): also once the drain's delivery phase is over, since it
     *        releases what the server holds rather than starts anything.
     * @return Future<null>
     */
    private function sendSubscriptionRelease(int $sid, int $generation, bool $duringDrainDelivery = false): Future
    {
        $existing = $this->subscriptionReleases[$sid] ?? null;
        if ($existing !== null && $existing['generation'] === $generation) {
            return $existing['future'];
        }
        $write = async(function () use ($sid, $generation, $duringDrainDelivery): null {
            try {
                if ($this->connectionGeneration === $generation && $this->isUsableForOperations($duringDrainDelivery)) {
                    $this->writeControlFrame($this->codec->encodeUnsubscribe($sid))->await();
                }
            } catch (\Throwable) {
                // A failed UNSUB on a dead socket has no remaining server subscription to release.
            } finally {
                if (($this->subscriptionReleases[$sid]['generation'] ?? null) === $generation) {
                    unset($this->subscriptionReleases[$sid]);
                }
            }

            return null;
        });
        $write->ignore();
        $this->subscriptionReleases[$sid] = ['generation' => $generation, 'future' => $write];

        return $write;
    }

    /**
     * Drains a single subscription: sends UNSUB so the server stops delivering, flushes so any
     * messages already in flight are received and dispatched to the handler, then removes the local
     * subscription state. Mirrors nats.go / nats.java per-subscription `Drain()` (#43).
     *
     * One budget (~requestTimeoutMs) bounds the wait for a reconnect, the UNSUB and the flush. While a
     * reconnect is in flight it first waits for it, like flush() ({@see NatsOptions::$waitForReconnect}),
     * and then drains on the new connection: the reconnect never re-subscribes a sid being drained, but
     * one that had already re-subscribed it keeps it until just before it goes live, and the server can
     * deliver on it until then. When it cannot wait - waiting disabled, a caller inside the reconnect
     * (a Disconnected or error listener), or the budget ran out - it delivers the messages already received
     * and removes the subscription; should the reconnect already have re-subscribed the sid, messages
     * the server sends on it before the reconnect's UNSUB lands are then dropped. During a drain() the
     * drain takes the subscription over: drain() has already unsubscribed it, its flush may still bring
     * messages for it, and it delivers those, and what is queued, before it removes every subscription.
     *
     * A connection the server has closed is looked for before the UNSUB. That, or an UNSUB that fails, starts the
     * reconnect, which reads what the server had sent before it closed, and this waits for it within the budget (#477).
     * With waiting disabled it gives the reconnect one turn of the event loop to read it, also one that another call has
     * just started (#489). The reconnect reads before it calls a listener or the logger, so one that suspends costs no
     * message, however long it takes (#494). With reconnect off the messages are reported.
     *
     * A failed UNSUB or flush and a handler that throws are reported through the error listener: like
     * drain(), it does not reject for them, and a throwing handler does not cost the messages behind it.
     * Nor does another subscription's full queue (SlowConsumerPolicy::Error), or an -ERR the server keeps
     * the connection open for: either is reported and the flush reads on to its PONG. A connection lost
     * during the flush (when the server closes the connection right after such an -ERR, say) is recovered
     * by the flush's own read, as by any read that is first to notice it; the reconnect runs on in a fiber
     * of its own, and the flush fails as soon as its first attempt ends the lost connection's PONGs, since
     * the one it waited for died with the socket (#178). That failure is reported, and the subscription is
     * removed; the reconnect never re-subscribes it. The call used to last until the reconnect ended.
     *
     * When a delivery for the sid is already under way - on another fiber, or it is the handler that
     * called this, draining its own subscription - that delivery hands over the messages queued behind
     * the current one and then removes the subscription, and this resolves without waiting for it
     * (waiting could mean waiting on itself). A call for a sid that is unknown, already removed or
     * already being drained resolves at once, as does one made during a drain().
     *
     * @return Future<void>
     */
    public function drainSubscription(int $sid): Future
    {
        return $this->drainSubscriptions([$sid]);
    }

    /**
     * {@see drainSubscription()} for several subscriptions, with one budget and one flush for all of them: every UNSUB
     * is written before the flush's PING, so its PONG says that the server sends nothing more on any of them, and a
     * flush that fails is reported once. They go out in one write, so that a peer that has stopped reading cannot take
     * the first and leave the others unwritten once the budget has run out: the server would go on sending to sids
     * nothing handles any more. The subscriptions are then delivered and removed one after the other, in the order
     * given; one whose delivery is under way elsewhere is left to that delivery, and does not hold up the next.
     *
     * @internal For the service framework's drain(); not part of the supported API.
     *
     * @param array<int, int> $sids
     * @return Future<void>
     */
    public function drainSubscriptions(array $sids): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($sids, $issuedDuringRecovery): void {
            $sids = array_filter($sids, fn(int $sid): bool => isset($this->subscriptionMeta[$sid]));
            if ($sids === []) {
                return;
            }

            // From here on no reconnect may re-subscribe these sids: the server would go on delivering to a
            // sid nothing handles any more - for a queue group, taking a share of the group's messages.
            // The handlers and the queues stay until the end, so the flush below still delivers.
            foreach ($sids as $sid) {
                unset($this->subscriptionMeta[$sid]);
            }

            // One budget for the whole call, like flush(): the reconnect wait, the UNSUB and the flush.
            $deadline = $this->monotonicSeconds() + max(0.1, $this->options->requestTimeoutMs / 1000);

            if ($this->state !== ConnectionState::Open && $this->state !== ConnectionState::Draining) {
                try {
                    // A reconnect that already re-subscribed the sid unsubscribes it only just before it
                    // goes live, and the server can deliver on it until then: draining on the new
                    // connection delivers those messages too.
                    $this->awaitOpenConnection($this->remainingBudgetCancellation($deadline), $issuedDuringRecovery);
                } catch (\Throwable) {
                    // Nothing to wait for, waiting disabled or impossible, the budget ran out, or the
                    // reconnect gave up: what already arrived is delivered below.
                    $this->letTheRecoveryRead();
                }
            }

            if ($this->state === ConnectionState::Open) {
                $generation = $this->connectionGeneration;
                try {
                    // Stop new deliveries for these sids, then flush so in-flight messages are received...
                    // The UNSUB's wait is bounded like drain()'s writes (#149): a peer that stopped reading
                    // must not hold this call past its budget.
                    try {
                        $unsubscribes = implode('', array_map(fn(int $sid): string => $this->codec->encodeUnsubscribe($sid), $sids));
                        $this->failIfThePeerHasClosed();
                        $this->writeBounded($unsubscribes, $this->remainingBudgetCancellation($deadline));
                    } catch (CancelledException) {
                        throw new TimeoutException('drainSubscription timed out writing UNSUB (transport backpressure)');
                    } catch (\Throwable $writeError) {
                        // The recovery reads what the server sent before it closed (#477). The UNSUB is not written
                        // again: the reconnect does not bring these sids back.
                        try {
                            $this->recoverAfterFailedWrite($generation, $writeError, $this->remainingBudgetCancellation($deadline), $issuedDuringRecovery);
                        } catch (\Throwable) {
                            // Not waited for, not over within the budget, or given up, which the Closed event says: the
                            // write's error is reported either way.
                        }

                        throw $writeError;
                    }

                    // Neither a full queue, a throwing handler nor an -ERR the server keeps the connection open
                    // for ends the flush early: the messages still in flight for these subscriptions would arrive
                    // after they are removed, and be dropped. A drain() that began while the UNSUB was written flushes
                    // behind it, and delivers them.
                    if ($this->state !== ConnectionState::Draining) {
                        $this->flushWithin(
                            $deadline,
                            $issuedDuringRecovery,
                            reportOverflows: true,
                            reportHandlerFailures: true,
                            reportFailuresKeepingTheConnection: true,
                        );
                    }
                } catch (\Throwable $flushError) {
                    // A failed UNSUB or flush (a dead socket, a timeout, a frame's failure that ends the
                    // connection) is reported the way drain() reports it (#150). Removing the subscriptions
                    // below is still safe: a lost connection takes the server-side ones with it.
                    $this->emitErrorSafely($flushError);
                    $this->letTheRecoveryRead();
                }
            }

            foreach ($sids as $sid) {
                $this->deliverAndRemoveDrained($sid);
            }
        });
    }

    /**
     * With waiting for a reconnect disabled, gives one under way a turn of the event loop before
     * {@see drainSubscriptions()} removes its subscriptions, or {@see closeInsteadOfDrain()} closes the socket. A
     * recovery just started, by that call or by another, has not run yet, or still reads: in that turn it reads what the
     * server sent before it closed, all of it, ahead of anything that can take longer, a listener or the logger (#494).
     */
    private function letTheRecoveryRead(): void
    {
        if (!$this->options->waitForReconnect) {
            delay(0);
        }
    }

    /**
     * The end of {@see drainSubscriptions()} for one of its sids, once the flush is over: delivers what is queued for it
     * and removes the subscription, or leaves both to the drain() or the delivery that has them already.
     */
    private function deliverAndRemoveDrained(int $sid): void
    {
        if ($this->state === ConnectionState::Draining) {
            // drain() has unsubscribed every subscription, and its flush may still bring messages for
            // this one: removing it now would drop them. The drain delivers them, and what is queued,
            // within its budget, reports what it cannot deliver, and then removes every subscription.
            return;
        }

        if (isset($this->dispatchingSids[$sid])) {
            // A delivery for this sid is under way - on another fiber, or it is the very handler that
            // called this. Waiting for it could mean waiting on itself, and removing the subscription
            // now would drop what is queued behind the current message: hand both over to that
            // delivery instead (drainPendingForSid() removes the subscription once its queue is empty).
            $this->removeAfterDelivery[$sid] = true;

            return;
        }

        // ...deliver whatever arrived for it. A handler that throws is reported and delivery goes on
        // with the next message, as in drain() (#150); past the budget of a drain() that winds down
        // without a connection it ends there instead, like that drain's own delivery.
        while (true) {
            try {
                $this->drainPendingForSid($sid);

                break;
            } catch (\Throwable $handlerError) {
                $this->emitErrorSafely($handlerError);
                if ($this->drainDeadline !== null && $this->monotonicSeconds() >= $this->drainDeadline) {
                    break;
                }
            }
        }

        // ...then remove the handler and local state, reporting what could not be delivered. Removed first: a drain()
        // that gives up while the error listener awaits would count the same messages again (#494).
        $undelivered = isset($this->pendingMessages[$sid]) ? $this->pendingMessages[$sid]->count() : 0;
        $this->dropSubscriptionState($sid);
        if ($undelivered > 0) {
            $this->emitErrorSafely(new NatsException(sprintf(
                'drainSubscription: %d buffered message(s) for sid %d were discarded undelivered',
                $undelivered,
                $sid,
            )));
        }
    }

    /**
     * Closes a JetStream pull consumer run's inbox to new deliveries before the run hands what it holds to its handler
     * (#212): the server stops serving the run's pulls, so that what is published meanwhile stays in the stream for the
     * next pull, rather than go to a run that is ending, where it was dropped unacked. What the server sent the inbox
     * before it had the UNSUB is still routed to the run, through the inbox's own router, before the local state goes.
     *
     * For a guarded, unbounded pull inbox ({@see subscribeGuarded()}, {@see markSubscriptionUnbounded()}) whose router
     * never suspends and never calls application code, with one run owning it; not a replacement for
     * {@see drainSubscription()}, whose public contract is unchanged. One budget, max(0.1 s, requestTimeoutMs), on a
     * referenced timer, bounds the whole operation, whatever it waits for: the pull's expiry, which can be 30 s or more,
     * never does. The stop and the connection's request lifetime ({@see $requestLifetime}), which a disconnect() and the
     * seal of a drain()'s delivery phase cancel, end it as well. What it does depends on the state it finds:
     *
     * - Open: the sid leaves the replay first ({@see resubscribeAll()} never subscribes it again), then `UNSUB <sid>`
     *   and a PING go out in one write, whose pong slot is queued in the step that hands the bytes to the transport, and
     *   whose guard refuses the write once the operation has ended, on another connection generation, or once a close
     *   discards what the connection holds. A read driver of its own reads until that PONG, the inbox's router still
     *   in place, so that what the server sent before the UNSUB reaches the run. The operation waits for the PONG
     *   itself, not for the read: a handler of another subscription that the read runs and that suspends cannot hold it
     *   past its budget. When it ends before the write was admitted, a bare UNSUB goes out instead, detached, on the
     *   same connection only.
     * - Draining: the client's drain() owns the UNSUB (its scan still finds the sid) and its flush; the operation waits
     *   for $drainReady, the run's drain participant's wake-up, which the drain fires once its flush phase is over, or
     *   the end of its budget, the stop, or the seal of the drain's delivery.
     * - A reconnect under way, or closed: the sid leaves the replay, and {@see finishReplayWindow()} releases it if the
     *   reconnect had subscribed it again already; nothing waits for the reconnect.
     *
     * However it ends, it seals synchronously: unless the run was stopped or a close discards what the connection holds,
     * what the sid's queue holds goes through its router, and then the sid's local state goes, so that nothing more
     * reaches the run; a frame for the sid read after that is dropped as one for an unknown sid. A guarded inbox the
     * client already treated as rejected, whose UNSUB is owed ({@see rejectUnconfirmedSubscriptions()}), has that UNSUB
     * written once, within the same budget. The run's rejection observer, the callback its guarded subscribe registered,
     * outlives the routing (#211, {@see $retiringInboxes}): a permissions violation naming the inbox, read while the run's
     * terminal onError or hand-over runs, still reaches the run, until its final {@see unsubscribe()} removes it. A
     * timeout, and a read failure of the driver, are reported through the error listener in a fiber of their own, so
     * that a listener that suspends cannot hold the operation, and so is anything else that ends it early (a router that
     * throws while the seal routes the queue): nothing is thrown.
     * A plain {@see unsubscribe()} of the sid afterwards writes nothing.
     *
     * The fence is best effort: a timed-out UNSUB can still leave interest on the server until its write lands, and a
     * PONG proves the server processed the UNSUB, not that every topology (gateways, leaf nodes) has dropped the pulls.
     *
     * @internal For the pull consumer engine ({@see \IDCT\NATS\JetStream\JetStreamContext::consumePipelined()}); not
     *           part of the supported API.
     *
     * @param Cancellation $stop The run's stop() wake-up: ends the collection, and the routing of what is queued; the
     *        UNSUB still goes out.
     * @param Cancellation|null $drainReady Fires once a drain() of the connection has asked the run for its hand-over.
     * @return Future<InboxRetirement>
     */
    public function retirePullInbox(int $sid, Cancellation $stop, ?Cancellation $drainReady = null): Future
    {
        return async(function () use ($sid, $stop, $drainReady): InboxRetirement {
            $budget = max(0.1, $this->options->requestTimeoutMs / 1000);
            // Referenced, unlike a TimeoutCancellation's timer: what the operation waits for may hold no watcher that
            // keeps the event loop running (a handler waiting on a gate), and its deadline must still come.
            $deadline = new DeferredCancellation();
            $timer = EventLoop::delay($budget, static function () use ($deadline): void {
                $deadline->cancel();
            });
            $owner = new CompositeCancellation($deadline->getCancellation(), $stop, $this->requestLifetime->getCancellation());

            try {
                if (!isset($this->subscriptions[$sid])) {
                    // A guarded inbox the client treated as rejected (#175): its state went with the -ERR, and its UNSUB
                    // is owed. Written now, before the run's hand-over, rather than by the run's final unsubscribe().
                    if (!$this->takeOwedRelease($sid)) {
                        return InboxRetirement::Gone;
                    }

                    if ($this->state === ConnectionState::Open) {
                        try {
                            $this->sendSubscriptionRelease($sid, $this->connectionGeneration)->await($owner);
                        } catch (CancelledException) {
                            // The write goes on in its own fiber; the run does not wait for it.
                        }
                    }

                    return InboxRetirement::Released;
                }

                // The run's rejection observer outlives the sid's routing, until the run's final unsubscribe() (#211).
                $subject = $this->subscriptionMeta[$sid]['subject'] ?? null;
                if ($subject !== null && isset($this->subscriptionRejectionHandlers[$sid])) {
                    $this->retiringInboxes[$sid] = $subject;
                }

                if ($this->state === ConnectionState::Draining) {
                    // The drain unsubscribes the sid and flushes; its request for the hand-over says its flush is over.
                    $ready = false;
                    if ($drainReady !== null) {
                        try {
                            self::awaitSignal($drainReady, $owner);
                            $ready = true;
                        } catch (CancelledException) {
                            // Its budget, the stop, or the seal of the drain's delivery came first.
                        }
                    }
                    $this->sealRetiringInbox($sid, $stop);

                    return $ready ? InboxRetirement::DrainFlushed : InboxRetirement::Released;
                }

                // From here on no reconnect subscribes the sid again; a replay that already did is undone by
                // finishReplayWindow() before the connection goes Open. The router and the queue stay until the seal.
                unset($this->subscriptionMeta[$sid]);

                if ($this->state !== ConnectionState::Open) {
                    $this->sealRetiringInbox($sid, $stop);

                    return InboxRetirement::Released;
                }

                return $this->fencePullInbox($sid, $stop, $owner);
            } catch (\Throwable $failure) {
                // Nothing is thrown: the run's own outcome comes first. The seal has removed the inbox's local state
                // whatever failed (a router that threw while it routed the queue).
                $this->reportRetirementFailure($failure);

                return InboxRetirement::Released;
            } finally {
                EventLoop::cancel($timer);
            }
        });
    }

    /**
     * The Open branch of {@see retirePullInbox()}: UNSUB and PING in one write, a read driver until that PING's PONG,
     * then the seal. Returns how it ended.
     */
    private function fencePullInbox(int $sid, Cancellation $stop, Cancellation $owner): InboxRetirement
    {
        $generation = $this->connectionGeneration;
        $slot = $this->newPongSlot();
        // Fired by the seal: a writer that has not run by then writes nothing.
        $seal = new DeferredCancellation();
        $admitted = false;
        // Called by the writer right before it queues the slot and hands the bytes to the transport, with nothing
        // suspending in between: a write admitted here is the one whose PONG the slot waits for.
        $guard = function () use ($seal, &$admitted, $generation): void {
            if (
                $seal->isCancelled()
                || $this->connectionGeneration !== $generation
                || !$this->isUsableForOperations(acceptDraining: true)
                || $this->isDiscardingUndelivered()
            ) {
                throw new ConnectionException('The release of the pull consumer inbox was not written');
            }

            $admitted = true;
        };

        $outcome = InboxRetirement::Released;
        $diagnostic = null;
        $driverStop = new DeferredCancellation();
        try {
            // Ended before it began (a stop made already, the request lifetime over): no fence, the bare UNSUB below.
            $owner->throwIfRequested();
            $this->writeBounded($this->codec->encodeUnsubscribe($sid) . $this->codec->encodePing(), $owner, $slot, $guard);

            $readCancellation = new CompositeCancellation($owner, $driverStop->getCancellation());
            $driver = async(function () use ($sid, $slot, $readCancellation, $generation): void {
                try {
                    while (!$slot->isComplete() && !$readCancellation->isRequested() && $this->connectionGeneration === $generation) {
                        // The inbox's own queue first (ownSid), and what the server sent it before the UNSUB, through
                        // its router. A full queue elsewhere, a handler that throws and an -ERR the server keeps the
                        // connection open for are reported, as in drainSubscription()'s flush: the run already fails.
                        $read = $this->readChunk(
                            $readCancellation,
                            $this->operationIsIssuedDuringRecovery(),
                            reportOverflows: true,
                            ownSid: $sid,
                            reportHandlerFailures: true,
                            reportFailuresKeepingTheConnection: true,
                            pongSlot: $slot,
                        )->await();
                        if (!$read->consumedBytes) {
                            delay(0.001, cancellation: $readCancellation);
                        }
                    }
                } catch (CancelledException) {
                    // The operation ended, or its budget did.
                }
            });
            $driver->ignore();

            // The PONG, whichever fiber's read takes it, or the driver's failure; never the read itself, which can be
            // delivering another subscription's handler that suspends.
            awaitAny([$slot->getFuture(), $driver], $owner);
            if ($slot->isComplete()) {
                $slot->getFuture()->await();
                $outcome = InboxRetirement::Fenced;
            }
        } catch (CancelledException) {
            if (!$stop->isRequested() && !$this->isDiscardingUndelivered() && $admitted) {
                $diagnostic = new TimeoutException(sprintf(
                    'Releasing the pull consumer inbox (sid %d) timed out before the server answered its PING: what the server sent it before the UNSUB may be lost',
                    $sid,
                ));
            }
        } catch (\Throwable $failure) {
            // The write failed (a dead socket, or the guard refused it), or the connection ended under the fence, its
            // PONG gone with the socket; a read failure of the driver is reported, as nothing else reports it.
            if ($admitted && !$slot->isComplete()) {
                $diagnostic = $failure;
            }
        } finally {
            $driverStop->cancel();
        }

        $seal->cancel();
        $this->sealRetiringInbox($sid, $stop);
        if (!$admitted) {
            // The operation ended before its write was admitted: a bare UNSUB, detached, on this connection only.
            $this->sendSubscriptionRelease($sid, $generation);
        }

        if ($diagnostic !== null) {
            $this->reportRetirementFailure($diagnostic);
        }

        return $outcome;
    }

    /**
     * Reports what ended a {@see retirePullInbox()} without a completed fence, as a warning, from a fiber of its own: an
     * error listener that suspends must not hold the operation, nor keep the inbox routable.
     */
    private function reportRetirementFailure(\Throwable $failure): void
    {
        async(function () use ($failure): void {
            $this->emitErrorSafely($failure, 'warning');
        })->ignore();
    }

    /**
     * The seal of {@see retirePullInbox()}, with nothing suspending: unless the run was stopped or a close discards what
     * the connection holds, what the sid's queue holds goes through its router (which never suspends), in order, and
     * then the sid's local state goes, so that nothing more is routed to the run.
     */
    private function sealRetiringInbox(int $sid, Cancellation $stop): void
    {
        $queue = $this->pendingMessages[$sid] ?? null;
        $router = $this->subscriptions[$sid] ?? null;
        if (
            $queue !== null
            && $router !== null
            && !isset($this->dispatchingSids[$sid])
            && !$stop->isRequested()
            && !$this->isDiscardingUndelivered()
            && !$this->drainDeliverySealed
        ) {
            try {
                while (!$queue->isEmpty()) {
                    /** @var NatsMessage $message */
                    $message = $queue->dequeue();
                    $this->deliveredCounts[$sid] = ($this->deliveredCounts[$sid] ?? 0) + 1;
                    $router($message);
                }
            } finally {
                // The router of a pull inbox never throws; should one, the inbox still goes, and the caller reports it.
                $this->dropSubscriptionState($sid);
            }

            return;
        }

        $this->dropSubscriptionState($sid);
    }

    /** Waits until $signal fires, within $within, whose CancelledException ends the wait. */
    private static function awaitSignal(Cancellation $signal, Cancellation $within): void
    {
        if ($signal->isRequested()) {
            return;
        }

        /** @var DeferredFuture<null> $fired */
        $fired = new DeferredFuture();
        $id = $signal->subscribe(static function () use ($fired): void {
            if (!$fired->isComplete()) {
                $fired->complete();
            }
        });
        try {
            $fired->getFuture()->await($within);
        } finally {
            $signal->unsubscribe($id);
        }
    }

    /**
     * Flushes the outbound buffer and waits for the server to round-trip a PONG, confirming the server
     * has processed everything written so far. Useful to ensure a SUBSCRIBE is registered server-side
     * before relying on it (e.g. before publishing a request to a freshly-subscribed responder).
     * Bounded by the configured request timeout: one budget covers the whole flush. While a reconnect
     * is in flight it first waits for it within that budget ({@see NatsOptions::$waitForReconnect}).
     *
     * @return Future<void>
     */
    public function flush(): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($issuedDuringRecovery): void {
            $this->flushWithin(
                $this->monotonicSeconds() + max(0.1, $this->options->requestTimeoutMs / 1000),
                $issuedDuringRecovery,
                reportOverflows: !$this->options->slowConsumerErrorsFailOperations,
                reportHandlerFailures: !$this->options->handlerErrorsFailOperations,
            );
        });
    }

    /**
     * Body of {@see flush()} and {@see rtt()}, and the flush of {@see drainSubscriptions()}. One monotonic
     * deadline bounds every phase - the wait for an in-flight reconnect, the PING write and the PONG wait - so
     * the flush honours the single request-timeout bound it documents (the write and read phases used to get a
     * full budget each).
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param bool $reportOverflows Report a full queue of a subscription that one of the flush's reads runs
     *        into ({@see SlowConsumerException}) and read on, instead of ending the flush with it: for
     *        flush() and rtt(), which wait for a PONG of their own ({@see readIncomingForOperation()}), and
     *        for drainSubscription(), which needs the messages still in flight before the PONG.
     * @param bool $reportHandlerFailures Report a handler that throws while the flush delivers, and read on,
     *        instead of ending the flush with it: for flush() and rtt(), as for any operation that waits for a
     *        result of its own, unless {@see NatsOptions::$handlerErrorsFailOperations}; and for
     *        drainSubscription(), for the same reason as above.
     * @param bool $reportFailuresKeepingTheConnection Report a frame's failure that leaves the connection open,
     *        such as an -ERR the server keeps it open for, and read on, instead of ending the flush with it: for
     *        drainSubscription(), for the same reason. flush() and rtt() still fail with it: the server rejected
     *        something their caller sent, and they are to confirm what was sent.
     */
    private function flushWithin(
        float $deadline,
        bool $issuedDuringRecovery,
        bool $reportOverflows,
        bool $reportHandlerFailures = false,
        bool $reportFailuresKeepingTheConnection = false,
    ): void {
        if ($this->state !== ConnectionState::Open) {
            try {
                $this->awaitOpenConnection($this->remainingBudgetCancellation($deadline), $issuedDuringRecovery);
            } catch (CancelledException) {
                throw new TimeoutException('Flush timed out waiting for the connection to be re-established');
            }
        }

        // FIFO pong correlation (#117): completion of THIS slot means "the server processed
        // everything written before THIS flush's PING". A stale PONG answering an earlier
        // (heartbeat or timed-out) PING completes that PING's slot, never this one, and a
        // concurrent flush timing out cannot release this waiter. The writer queues the slot as
        // it writes the PING, so a PING another fiber writes meanwhile - the one behind the
        // reply inbox's SUB, say - keeps its own PONG.
        $slot = $this->newPongSlot();
        $generation = $this->connectionGeneration;
        try {
            // The WAIT is bounded (the write itself cannot be cancelled): flush() documents a
            // request-timeout bound, but a backpressure-suspended write held it forever before
            // the read phase's deadline could even start (#149's write-phase twin).
            $this->writeBounded($this->codec->encodePing(), $this->remainingBudgetCancellation($deadline), $slot);
        } catch (CancelledException) {
            // Write wedged past the flush budget. The PING may still reach the wire whenever
            // the queue drains, so its slot deliberately STAYS queued (same rule as the
            // read-phase timeout below); epoch teardown clears it if the PONG never comes.
            throw new TimeoutException('Flush timed out writing PING (transport backpressure)');
        } catch (\Throwable $writeError) {
            // The PING never hit the wire, and the writer took its slot out again, so correlation
            // stays aligned with wire order (nats.go removePongFromList parity).

            // The socket is dead. The connection recovers within this flush's budget, and the flush fails
            // anyway, as when its PONG dies with the socket: what it was to confirm went to the dead one.
            try {
                $this->recoverAfterFailedWrite($generation, $writeError, $this->remainingBudgetCancellation($deadline), $issuedDuringRecovery);
            } catch (CancelledException) {
                throw new TimeoutException('Flush timed out waiting for the connection to be re-established');
            }

            throw new ConnectionException('Connection lost before the server answered the PING', 0, $writeError);
        }

        $cancellation = $this->remainingBudgetCancellation($deadline);
        try {
            while (!$slot->isComplete()) {
                $read = $this->readChunk(
                    $cancellation,
                    $this->operationIsIssuedDuringRecovery(),
                    $reportOverflows,
                    reportHandlerFailures: $reportHandlerFailures,
                    reportFailuresKeepingTheConnection: $reportFailuresKeepingTheConnection,
                    pongSlot: $slot,
                )->await();

                // Only a genuinely idle read yields: without it the loop would busy-spin and
                // starve the deadline. A read that consumed bytes but produced no complete frame
                // yet (this flush's PONG arriving behind a large payload split across chunks) loops
                // immediately - the rest is already buffered, so no 1 ms sleep per chunk (#119). A
                // slot completed during any read exits at the loop head regardless.
                if (!$read->consumedBytes) {
                    delay(0.001, cancellation: $cancellation);
                }
            }
        } catch (CancelledException) {
            // The slot deliberately STAYS queued on timeout: its PONG is still owed and must
            // consume this slot when it lands - skipping an abandoned head keeps the FIFO
            // aligned, where removing it mid-queue would desynchronize later waiters. Epoch
            // teardown clears it if the PONG never comes.
            if (!$slot->isComplete()) {
                throw new TimeoutException('Flush timed out waiting for server PONG');
            }
        }

        // Completed: the PONG for THIS ping resolves the flush; an epoch end (reconnect or
        // terminal close) surfaces its ConnectionException to the waiter here.
        $slot->getFuture()->await();
    }

    /**
     * Reads one transport chunk, parses frames, and dispatches message callbacks, reporting BOTH the
     * number of complete frames dispatched and whether the read consumed bytes off the wire (#119).
     *
     * A wait loop uses {@see IncomingChunkResult::$consumedBytes} to tell partial-frame progress (a
     * large payload arriving in socket-sized chunks: bytes consumed, frame not yet complete) apart
     * from a genuinely idle read (empty socket / another fiber owned the read): it loops immediately in
     * the former case and yields 1 ms only in the latter. {@see processIncoming()} exposes the same
     * cycle as a frame count only, preserving its existing contract.
     *
     * When another fiber is reading the socket - a request waiting for its reply, the heartbeat, a
     * flush - this read waits for that one to finish, bounded like the read itself by $cancellation, and
     * returns without reading (no frames, no bytes consumed): that read delivered what it read. A loop
     * of these calls therefore always hands the event loop control, so timers and socket reads keep
     * running.
     *
     * While a reconnect is in flight the read first waits for it ({@see NatsOptions::$waitForReconnect}),
     * bounded like the read itself by $cancellation, and then reads from the new connection. A read that
     * fails while another fiber already runs the recovery likewise waits for it only until
     * $cancellation fires.
     *
     * A handler that throws in this read is thrown once the read has delivered the other subscriptions'
     * messages, and its own subscription's delivery stops at the failing message, the rest of it left queued
     * (#177). Before it reads, or waits for another fiber's read, the read continues every subscription whose
     * delivery an earlier read stopped like that, in sid order, so that their later messages are delivered with
     * nothing new on the wire (#186), and then any that a read in one of the handlers it runs, or another fiber's
     * delivery, stops meanwhile. It does so with its own rules: a handler that throws there is thrown once that
     * pass is over, and the read ends without reading; a second subscription that fails in the same pass is
     * reported. Otherwise the read goes on as it would have, waiting on an idle socket as any read does, and its
     * result counts only what it took off the wire, not what it continued: one that continued such a subscription
     * and then waited for another fiber's read returns no frames and no bytes consumed. The cancellation bounds
     * the read's waits, not this delivery: a read whose cancellation has already fired still continues the
     * remainder, then throws CancelledException. The later messages of a failing subscription used to wait for a
     * read that received anything, on an otherwise idle connection the server's next PING.
     *
     * Not continued: a subscription whose delivery is under way further up some fiber's stack, which delivers the
     * rest itself, and what a disconnect() already under way when the read starts is to discard
     * ({@see leftoversBelongToAClose()}); a pass already running when a disconnect() begins goes on to the other
     * stopped subscriptions, as any pass under way does. Nor the later subscriptions of a delivery held up in
     * another fiber's handler that awaits, unless a handler failure had already stopped one of them, which is then
     * continued whole, in order, the messages the held-up delivery brought for it included; the others wait for
     * that delivery, which goes on once the handler returns. A read already waiting on the socket, or for another
     * fiber's read, is woken when another fiber's read stops a subscription meanwhile, and returns no frames and no
     * bytes consumed: your next read continues that subscription before it reads, and throws its next handler failure
     * if there is one (#199). Keep reading after both an exception and a zero-frame result. It used to stay waiting,
     * the remainder with it, until the server's next bytes or the read's own cancellation.
     *
     * A frame that ends the connection - a fatal -ERR, which the server sends right before it closes the
     * socket, or a PONG the socket would not take - recovers it before its error reaches the caller: with
     * reconnect off the connection is then Closed, and with reconnect on the read waits for the reconnect
     * within $cancellation, as it would for one in flight, or not at all with waiting disabled (#171).
     *
     * Under {@see SlowConsumerPolicy::Error}, a full subscription queue this read runs into - whichever
     * subscription's - is thrown as a {@see SlowConsumerException}.
     *
     * @param Cancellation|null $cancellation Optional token that cancels the underlying socket read,
     *                                        so a timed-out caller does not orphan an in-flight read.
     * @return Future<IncomingChunkResult>
     *
     * @phpstan-impure Mutates connection state (e.g. completes queued pong slots / resets
     *                 outstandingPings via handled frames), so callers must not assume remembered
     *                 property values persist.
     */
    public function readIncoming(?Cancellation $cancellation = null): Future
    {
        return $this->readChunk($cancellation, $this->operationIsIssuedDuringRecovery(), reportOverflows: false, continueStoppedSubscriptions: true);
    }

    /**
     * {@see readIncoming()} for an operation that reads while it waits for a result of its own - a
     * request's reply, a fetch's messages, a polling queue's next message. Under
     * {@see SlowConsumerPolicy::Error}, a full queue of another subscription that the read runs into is
     * reported through the error listener instead of failing the operation: that subscriber fell behind,
     * the operation did not. An overflow of $ownSid still fails it. With
     * {@see NatsOptions::$slowConsumerErrorsFailOperations} every overflow fails it, as before that option.
     * Likewise a handler of another subscription that throws is reported, and the rest of the read is still
     * delivered: that handler failed, the operation did not. A handler of $ownSid that throws still fails it,
     * and with {@see NatsOptions::$handlerErrorsFailOperations} every handler does, as before that option, the
     * other subscriptions' messages behind it still delivered first ({@see deliverPending()}). An -ERR the
     * server keeps the connection open for still fails the operation: it names no subscription, and it is often
     * the answer to what the operation itself sent, its SUB or its PUB.
     *
     * With $ownSid the read first takes what is already queued for that subscription, before it reads or waits for
     * another fiber's read (#179): an earlier read can have queued the operation's message behind a delivery it has not
     * finished, held up in the handler of a lower sid that awaits, which is the handler the operation itself runs in
     * when a handler polls a SubscriptionQueue, or one awaiting an HTTP or a database call in another fiber. That one
     * subscription is delivered, with the rules below for its overflow and its handler, and the read returns without
     * reading, so that the operation looks again; the other subscriptions' queued messages stay in order for the
     * delivery under way. Not while that subscription's own delivery is under way, which delivers it, and not what a
     * disconnect() under way is to discard ({@see leftoversBelongToAClose()}). An operation used to get its message
     * once the in-order delivery reached it, so a handler ahead of it that outlasted its deadline made it time out.
     *
     * With $ownSid the read also ends, without reading and with nothing consumed, as soon as anything is delivered
     * to that subscription after this call, by whichever fiber's read: the read of another fiber whose delivery was
     * still under way, the one that took the socket during the hops before this read's own fiber started, or the
     * one that recovered a lost connection this read waited for. The read would otherwise wait on the socket, with
     * what the operation waits for already delivered, for the server's next bytes or the operation's deadline
     * (#174). The operation then looks again: call this right after looking for the result, with no await in
     * between, since what is delivered before the call does not end the read.
     *
     * A read with $ownSid, whose subscription still exists, that is the first to notice a lost connection starts the
     * reconnect and waits for it only within $cancellation and that wake-up, as it waits for a reconnect another
     * fiber runs, and only until the reconnect is over, not for the Reconnected listener or the delivery of what the
     * reconnect read (#202), or with waiting disabled fails at once with "Connection is not open" (#178); a read without a
     * wake-up - {@see readIncoming()}, a serving loop's read, one for a sid since removed - runs the reconnect itself
     * and waits for all of it.
     *
     * @internal For the library's own operations (JetStream, Key/Value, polling queues, services);
     *           applications read with {@see readIncoming()} or {@see processIncoming()}.
     *
     * @param int|null $ownSid The operation's own subscription, whose overflow or failing handler still fails
     *        the operation, and whose next delivery ends the read.
     * @param bool $alwaysReport Report every overflow and every handler that throws while the read delivers,
     *        whatever the options say, the messages behind it still delivered, and an -ERR the server keeps the
     *        connection open for: for a read whose caller would only swallow them, such as a serving loop. Such
     *        a read also delivers what an earlier or a concurrent read has queued and not reached - the later sids
     *        of a delivery held up in another fiber's handler, the rest of a subscription whose handler threw in
     *        the application's read - unless a disconnect() is closing the connection, which discards it. A read
     *        that receives anything during the close still delivers it with what it received, as any read does. A
     *        failure that ends the connection is still thrown, once the connection has recovered.
     * @param bool $reportServerErrors Report only nonfatal server -ERR failures, preserving handler/overflow
     *        policies and the operation's delivery/recovery rules: for a pull consumer pump.
     * @return Future<IncomingChunkResult>
     *
     * @phpstan-impure Mutates connection state, like readIncoming().
     */
    public function readIncomingForOperation(?Cancellation $cancellation = null, ?int $ownSid = null, bool $alwaysReport = false, bool $reportServerErrors = false): Future
    {
        // Taken here, in the operation's fiber, before the read's own fiber starts a few event-loop hops later: a
        // delivery made during those hops ends the read as well.
        return $this->operationRead($cancellation, $ownSid, $alwaysReport, $ownSid === null ? null : $this->nextDeliveryTo($ownSid), $reportServerErrors);
    }

    /**
     * {@see readIncomingForOperation()} with the wake-up given: for request() and requestMany(), whose replies come on
     * the reply inbox every request shares, so that their read ends on their own reply rather than on any delivery to
     * that inbox.
     *
     * @param Cancellation|null $wake Fires once what the operation waits for may have arrived ({@see readChunk()}).
     * @return Future<IncomingChunkResult>
     *
     * @phpstan-impure Mutates connection state, like readIncoming().
     */
    private function operationRead(?Cancellation $cancellation, ?int $ownSid, bool $alwaysReport, ?Cancellation $wake, bool $reportServerErrors = false): Future
    {
        return $this->readChunk(
            $cancellation,
            $this->operationIsIssuedDuringRecovery(),
            reportOverflows: $alwaysReport || !$this->options->slowConsumerErrorsFailOperations,
            ownSid: $ownSid,
            reportHandlerFailures: $alwaysReport || !$this->options->handlerErrorsFailOperations,
            reportFailuresKeepingTheConnection: $alwaysReport,
            deliverLeftovers: $alwaysReport,
            wake: $wake,
            reportServerErrors: $reportServerErrors,
        );
    }

    /** The next stop wakes application reads already waiting, not the read that continues it first (#199). */
    private function nextStoppedSubscription(): Cancellation
    {
        return ($this->stoppedSubscriptionWake ??= new DeferredCancellation())->getCancellation();
    }

    /** Remove before firing: a later application read must never take an already-fired wake-up. */
    private function wakeReadsContinuingStoppedSubscriptions(): void
    {
        $wake = $this->stoppedSubscriptionWake;
        if ($wake === null) {
            return;
        }

        $this->stoppedSubscriptionWake = null;
        $wake->cancel();
    }

    /**
     * What an operation's read for $sid waits on besides its deadline ({@see readIncomingForOperation()}): a
     * cancellation that the next delivery to $sid fires, whichever fiber's read makes it, and the subscription's
     * removal. Null when $sid has no subscription, since nothing will be delivered to it.
     */
    private function nextDeliveryTo(int $sid): ?Cancellation
    {
        if (!isset($this->subscriptions[$sid])) {
            return null;
        }

        return ($this->deliveryWakes[$sid] ??= new DeferredCancellation())->getCancellation();
    }

    /**
     * Ends the reads of operations waiting for a delivery to $sid ({@see nextDeliveryTo()}): one was just made, or the
     * subscription is gone. The next read for $sid gets a new wake-up.
     */
    private function wakeReadsWaitingFor(int $sid): void
    {
        $wake = $this->deliveryWakes[$sid] ?? null;
        if ($wake === null) {
            return;
        }

        unset($this->deliveryWakes[$sid]);
        $wake->cancel();
    }

    /**
     * The wake-up of a read that waits for a pong slot ({@see readChunk()}): fires once the slot completes, with its PONG
     * or with the end of the connection, whichever fiber completes it. A slot completes once and stays complete, so the
     * wake-up can be taken at any time: one taken after the slot completed fires at once.
     *
     * @param DeferredFuture<null> $slot
     */
    private function wakeOnPong(DeferredFuture $slot): Cancellation
    {
        $this->pongWakes ??= new \WeakMap();
        $known = $this->pongWakes[$slot] ?? null;
        if ($known !== null) {
            return $known;
        }

        $wake = new DeferredCancellation();
        $slot->getFuture()->finally($wake->cancel(...))->ignore();

        return $this->pongWakes[$slot] = $wake->getCancellation();
    }

    /**
     * What a wait of an operation's read waits with ({@see readChunk()}): the caller's cancellation and the read's
     * wake-up, whichever of the two are given.
     */
    private static function waitWith(?Cancellation $cancellation, ?Cancellation $wake): ?Cancellation
    {
        if ($wake === null || $cancellation === null) {
            return $wake ?? $cancellation;
        }

        return new CompositeCancellation($cancellation, $wake);
    }

    /**
     * Whether a wait of an operation's read ended because its wake-up fired ({@see readChunk()}). Not when the caller's
     * own cancellation fired as well: the caller's deadline wins, as before there was a wake-up.
     *
     * @phpstan-impure Reads cancellations that other fibers fire while the read is suspended.
     */
    private static function wokenUp(?Cancellation $wake, ?Cancellation $cancellation): bool
    {
        return ($wake?->isRequested() ?? false) && !($cancellation?->isRequested() ?? false);
    }

    /**
     * The read behind {@see readIncoming()} and {@see readIncomingForOperation()}.
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param bool $reportOverflows Report a full subscription queue the read runs into instead of throwing
     *        it, except one of $ownSid ({@see dispatchFrames()}).
     * @param int|null $ownSid The operation's own subscription ({@see readIncomingForOperation()}). What an earlier
     *        read has queued for it and not reached is delivered first, before the read-slot decision and after a
     *        wait for another fiber's read, next to the leftovers a serving loop's read delivers, and the read then
     *        returns without reading ({@see deliverQueuedForOwnSid()}, #179): that message is behind a delivery
     *        held up in a lower sid's handler, which can be the very handler the operation runs in, and nothing else
     *        would deliver it before that handler returned. Only that one subscription: the others' queued messages
     *        stay in order for the delivery under way.
     * @param bool $reportHandlerFailures Report a handler that throws while the read delivers, and deliver
     *        the rest of its subscription too, instead of throwing its exception once the other subscriptions'
     *        messages are delivered ({@see deliverPending()}), unless it is a handler of $ownSid: for a drain,
     *        for an operation's read, which waits for a result of its own ({@see readIncomingForOperation()}),
     *        and for a read whose caller would only swallow it.
     * @param bool $reportFailuresKeepingTheConnection Report a frame's failure that leaves the connection open,
     *        such as an -ERR the server keeps it open for, instead of throwing it: for a read whose caller would
     *        only swallow it ({@see readIncomingForOperation()}), and for the flushes of drain() and
     *        drainSubscription(), which read on to their PONG.
     * @param bool $reportServerErrors Report nonfatal server -ERR failures during frame dispatch, before
     *        selecting a failure to throw; preserve independently configured overflow/handler failures.
     * @param bool $deliverLeftovers Deliver what an earlier or a concurrent read has queued and not reached,
     *        before reading and after waiting for another fiber's read: for a serving loop's read
     *        ({@see readIncomingForOperation()}), since nothing else would deliver all of it until the server
     *        sent more - unless it is a close's to handle ({@see leftoversBelongToAClose()}). A delivery held up
     *        in another fiber's handler that awaits leaves the later sids queued until that handler returns, and
     *        a handler that threw leaves the rest of its own subscription queued ({@see deliverPending()}), which
     *        your own next read continues as well ($continueStoppedSubscriptions). Not for a flush: a handler it
     *        ran there could suspend while another fiber took the flush's PONG and started its next read, which
     *        the flush would then wait for until its deadline. A drain delivers that backlog itself.
     * @param bool $continueStoppedSubscriptions Continue, before reading and before the read-slot decision, the
     *        subscriptions whose delivery an earlier pass stopped at a handler failure it held to throw
     *        ({@see deliverStoppedSubscriptions()}, #186): for your own read ({@see readIncoming()}), which throws
     *        such failures one read at a time, so that what each one leaves queued does not wait for a read that
     *        receives anything. Only those: the later sids of a delivery held up in another fiber's handler that
     *        awaits stay queued for that delivery, as they do for every read but a serving loop's, unless a
     *        handler failure had already stopped one of them, which is continued whole, the messages that delivery
     *        brought for it included. With the read's own rules, so that a handler that throws there ends the read
     *        without reading; otherwise the read goes on as it would have, and its result counts only what it read.
     *        Its wait for the read slot or on the socket also ends when another fiber's read stops a subscription
     *        meanwhile ({@see wakeReadsContinuingStoppedSubscriptions()}, #199), the read then returning no frames, so
     *        that the next one continues it. Only those two waits: not a recovery the read runs or joins.
     *        Not what a disconnect() already under way when the read starts is to discard
     *        ({@see leftoversBelongToAClose()}): a pass already running when one begins goes on. Not for an
     *        operation's read, which reports the other subscriptions' failures and takes its own subscription's
     *        queue ($ownSid): it leaves the remainders to your next read, or to whichever read receives anything
     *        first.
     * @param DeferredFuture<null>|null $pongSlot The pong slot this read is for: a flush's, or that of the PING behind
     *        the mux SUB, which a request waits for ({@see awaitMuxConfirmation()}). When it is complete by the time
     *        the read would take the read slot, or wait for another fiber's read, the read returns without reading.
     *        The caller checks for its PONG before each read, but the read runs on a fiber of its own, and before
     *        that fiber starts another fiber's read can take the PONG and free the read slot: the read then waited
     *        on a socket with nothing more to come until the caller's deadline. A slot still pending is also the
     *        read's wake-up ({@see wakeOnPong()}), unless $wake is given: a slot that completes while the read waits
     *        ends it as well, such as one whose PONG another fiber's read brings while this one waits behind it, whatever
     *        that read's dispatch then waits for, or one that a reconnect fails, its PONG gone with the old socket.
     * @param Cancellation|null $wake An operation's wake-up: fires once what the operation waits for may have arrived
     *        since the operation last looked for it, whichever fiber's read delivered it. The caller takes it in its own
     *        fiber, right after it looked. The read then ends without reading, and returns as one that waited for
     *        another fiber's read does, wherever it is: about to wait for a reconnect, waiting for one, about to take
     *        the read slot, waiting for another fiber's read, or waiting on the socket, whose read it cancels. A
     *        transport's read that is cancelled has consumed nothing: what it had not returned is still there for the
     *        next read. Not once the read has bytes: it delivers them, as any read does. A read with a wake-up, an
     *        operation's or a flush's for its PONG, whose chunk fails to parse (#195) dispatches the frames ahead of
     *        the bad bytes, and then recovers the corrupt stream as a lost socket is recovered
     *        ({@see recoverAfterFailedOperationRead()}): in a fiber of its own, waited for only within the operation's
     *        wait, or not at all with waiting disabled. It used to recover it inline, past the operation's deadline and
     *        wake-up, also with waiting disabled. A read without a wake-up recovers it inline.
     * @return Future<IncomingChunkResult>
     *
     * @phpstan-impure Mutates connection state, like readIncoming().
     */
    private function readChunk(
        ?Cancellation $cancellation,
        bool $issuedDuringRecovery,
        bool $reportOverflows,
        ?int $ownSid = null,
        bool $reportHandlerFailures = false,
        bool $reportFailuresKeepingTheConnection = false,
        bool $deliverLeftovers = false,
        ?DeferredFuture $pongSlot = null,
        ?Cancellation $wake = null,
        bool $continueStoppedSubscriptions = false,
        bool $reportServerErrors = false,
    ): Future {
        if ($wake === null && $pongSlot !== null && !$pongSlot->isComplete()) {
            // A slot still pending is the read's wake-up. One already complete is not: that read returns at the slot
            // check below, once any reconnect it waits for is over. Made its wake-up, it fired before the read began, and
            // a caller that loops until something else happens (awaitMuxConfirmation()) polled through the whole
            // reconnect, a look every millisecond.
            $wake = $this->wakeOnPong($pongSlot);
        }

        return async(function () use ($cancellation, $issuedDuringRecovery, $reportOverflows, $ownSid, $reportHandlerFailures, $reportFailuresKeepingTheConnection, $deliverLeftovers, $pongSlot, $wake, $continueStoppedSubscriptions, $reportServerErrors): IncomingChunkResult {
            // What the read waits with: the caller's cancellation, and the operation's wake-up. Every wait below
            // subscribes to it before it suspends, and the checks before each wait run with no suspension between
            // them and the wait, so a wake-up that fires at any point either ends the wait or is seen by a check.
            $waitCancellation = self::waitWith($cancellation, $wake);

            // Delivered during the hops before this fiber started.
            if (self::wokenUp($wake, $cancellation)) {
                return new IncomingChunkResult(0, false);
            }

            if ($this->state !== ConnectionState::Open && $this->state !== ConnectionState::Draining) {
                // The recovery future resolves only once the recovery has finalized the state, so a
                // reader waiting here still never touches the new socket during the subscription
                // replay window (#148).
                try {
                    $this->awaitOpenConnection($waitCancellation, $issuedDuringRecovery, acceptDraining: true);
                } catch (CancelledException $cancelled) {
                    // Delivered while the connection was down: by the reconnect's delivery of what it read, or by
                    // a delivery still under way when the connection dropped.
                    if (!self::wokenUp($wake, $cancellation)) {
                        // The caller's own exception when both fired: the wake-up's may have won inside the composite.
                        $cancellation?->throwIfRequested();

                        throw $cancelled;
                    }

                    return new IncomingChunkResult(0, false);
                }

                // An operation's read that waited for a reconnect returns without reading, whether or not the
                // reconnect delivered anything to it: the operation may have to act on the new connection first, as
                // the pull engine ends its pulls in flight and pulls again, and would otherwise read the new socket
                // until the server's next bytes or its deadline before it looked.
                if ($wake !== null) {
                    return new IncomingChunkResult(0, false);
                }
            }

            // A serving loop's read first delivers what an earlier or a concurrent read has queued and not reached:
            // the later sids of a delivery that another fiber's handler holds up, awaiting, or the rest of a
            // subscription whose handler threw in the application's own read (#177), which the application's next
            // read also continues (below). A read that finds nothing new delivers nothing, so that would otherwise
            // wait for the server to send more. Done before the check below, so that a handler that suspends cannot
            // leave two fibers reading at once. Such a handler can outlast the connection, too: a recovery started
            // meanwhile is waited for, as above, before the socket is read, or this read would take the replies to
            // the recovery's handshake. What a disconnect() under way is to discard is left to it, as the delivery
            // after a reconnect leaves it, and that is checked before every pass: a handler that suspends can let a
            // close begin.
            while ($deliverLeftovers && $this->pendingDirty !== [] && !$this->leftoversBelongToAClose()) {
                $this->deliverPending($reportOverflows, $ownSid, $reportHandlerFailures);
                if ($this->state === ConnectionState::Open || $this->state === ConnectionState::Draining) {
                    break;
                }

                $this->awaitOpenConnection($cancellation, $issuedDuringRecovery, acceptDraining: true);
            }

            // Your own read first continues the subscriptions whose delivery an earlier pass stopped at a handler
            // failure it held to throw (#186): the rest of each is queued, in order, and would otherwise wait for a
            // read that receives anything, on an otherwise idle connection the server's next PING. Only those: the
            // later sids of a delivery held up in another fiber's handler stay queued for that delivery, which goes on
            // once the handler returns, unless a handler failure had already stopped one of them, which is continued
            // whole. With this read's own rules, so that a handler that throws there ends the read without reading;
            // otherwise the read goes on below, as it would have, and its result counts what it read. With the guards
            // of the leftovers above: a handler that suspends cannot leave two fibers reading at once, a recovery
            // started meanwhile is waited for before the socket is read, and what a disconnect() already under way is
            // to discard is left to it. A pass already running when a disconnect() begins goes on to the other stopped
            // subscriptions, as the one above does.
            while ($continueStoppedSubscriptions && $this->stoppedByAFailure !== [] && !$this->leftoversBelongToAClose()) {
                $this->deliverStoppedSubscriptions($reportOverflows);
                if ($this->state === ConnectionState::Open || $this->state === ConnectionState::Draining) {
                    break;
                }

                $this->awaitOpenConnection($cancellation, $issuedDuringRecovery, acceptDraining: true);
            }

            // An operation's read first takes what an earlier read has queued for the operation's own subscription
            // and not reached (#179): a message behind a delivery held up in the handler of a lower sid, awaiting. That
            // handler can be the one the operation runs in, a handler polling a SubscriptionQueue, whose message came
            // in the same chunk as the handler's own: nothing would deliver it before the handler returned, and the
            // handler waits for it. Only that subscription is delivered, the others' queued messages stay in order for
            // the delivery under way, and the read returns without reading, so that the operation looks again. Not a
            // subscription whose own delivery is under way, which delivers it, and not what a disconnect() under way
            // is to discard, as for the leftovers above.
            if ($ownSid !== null && $this->deliverQueuedForOwnSid($ownSid, $reportOverflows, $reportHandlerFailures)) {
                return new IncomingChunkResult(0, false);
            }

            // The PONG this read is for is already in: another fiber's read took it after the caller last checked.
            if ($pongSlot?->isComplete() ?? false) {
                return new IncomingChunkResult(0, false);
            }

            // Delivered by the reconnect waited for above, or by another fiber's read meanwhile.
            if (self::wokenUp($wake, $cancellation)) {
                return new IncomingChunkResult(0, false);
            }

            // Take this only after continuation, with no suspension before waiting. Keep it separate from
            // $wake: that one also chooses operation recovery semantics (#178, #195).
            $stoppedWake = $continueStoppedSubscriptions ? $this->nextStoppedSubscription() : null;
            $readWaitCancellation = self::waitWith($waitCancellation, $stoppedWake);

            if ($this->readInProgress) {
                // Another fiber owns the socket read - a request waiting for its reply, the heartbeat, a
                // flush - and the transport allows one read at a time. Wait for that read to finish,
                // bounded by this read's cancellation, and return without reading: it delivers what it
                // reads. Returning at once let a loop of reads run on futures that finish straight away,
                // which never hand the event loop control: no timer or socket read ran again, that other
                // read's included, and the process spun at 100% CPU. An operation's wake-up ends the wait
                // too: what that read delivers can be all the operation waits for, and the read can go on
                // for a long time after, in a handler that awaits.
                try {
                    $this->readSlotReleased->getFuture()->await($readWaitCancellation);
                } catch (CancelledException $cancelled) {
                    if (!self::wokenUp($wake, $cancellation) && !self::wokenUp($stoppedWake, $cancellation)) {
                        $cancellation?->throwIfRequested();

                        throw $cancelled;
                    }

                    return new IncomingChunkResult(0, false);
                }

                // Unless its delivery is held up in a handler, or stopped at a throwing one: what it has not reached
                // is delivered here, as above.
                if ($deliverLeftovers && $this->pendingDirty !== [] && !$this->leftoversBelongToAClose()) {
                    $this->deliverPending($reportOverflows, $ownSid, $reportHandlerFailures);
                }

                // And what that read queued for the operation's own subscription behind a handler it is held up in,
                // as above (#179): the operation then finds it as it looks again, rather than reading once more first.
                if ($ownSid !== null) {
                    $this->deliverQueuedForOwnSid($ownSid, $reportOverflows, $reportHandlerFailures);
                }

                return new IncomingChunkResult(0, false);
            }

            $this->readInProgress = true;
            $generation = $this->connectionGeneration;
            $closes = $this->terminalCloses;
            $parser = $this->parser;

            $readError = null;
            try {
                $chunk = $this->transport->readLine($readWaitCancellation)->await();
            } catch (CancelledException $cancelledException) {
                if (!self::wokenUp($wake, $cancellation) && !self::wokenUp($stoppedWake, $cancellation)) {
                    $cancellation?->throwIfRequested();

                    throw $cancelledException;
                }

                // Delivered by another fiber while this read waited on the socket: by a delivery still under way, whose
                // handler awaited, or by one that began only now, its chunk queued while the dispatch waited for the
                // PONG it owed the server or ran a listener. This read ends with nothing read, and the bytes still on
                // the socket stay there for the next read.
                $chunk = '';
            } catch (\Throwable $e) {
                $readError = $e;
                $chunk = '';
            } finally {
                // These belong only to the read wait. Release their subscriptions before recovery can suspend
                // or dispatch can fire the stop signal, including when the transport read failed.
                $readWaitCancellation = null;
                $stoppedWake = null;

                // Released before a failed read recovers below. The recovery runs listeners and delivers
                // what arrived meanwhile, and a read issued from any of them, or parked behind this one,
                // must not wait for this read, which cannot end before the recovery does. No reader can
                // touch the new socket meanwhile: the recovery keeps the state Connecting until it is done
                // (#148), and a reader woken here returns without reading.
                $this->readInProgress = false;
                $this->signalReadSlotFree();
            }

            if ($readError !== null) {
                // During drain() a read failure means the flush is finished, not a fault to recover
                // from: recovering would reconnect and re-SUBscribe the very subscriptions drain()
                // just UNSUBbed (and could re-deliver). Treat it as end-of-flush instead.
                if ($this->state !== ConnectionState::Draining) {
                    // emitErrorSafely: a throwing user logger must not skip the recovery below - the
                    // connection would stay Open on a dead socket, failing every later read the same way.
                    $this->emitErrorSafely($readError);
                    // A recovery another fiber already runs (typically the heartbeat's) is joined only
                    // until this read's own cancellation fires: a request whose read failed must not
                    // outlive its timeout waiting for the whole backoff schedule. Nor an operation's
                    // read its wake-up: what it waits for can come meanwhile, in a delivery still under
                    // way when the connection dropped. A read with a wake-up - an operation's, or a
                    // flush's for its PONG - waits only that long for a recovery it starts itself as well, which
                    // then runs in a fiber of its own, and with waiting disabled fails at once (#178); a read
                    // without one - your own, a serving loop's - runs it here, and waits for all of it.
                    try {
                        if ($wake !== null) {
                            $this->recoverAfterFailedOperationRead($generation, $readError, $waitCancellation);
                        } else {
                            $this->recoverConnection(joinCancellation: $waitCancellation, failedGeneration: $generation, cause: $readError);
                        }
                    } catch (CancelledException $cancelled) {
                        if (!self::wokenUp($wake, $cancellation)) {
                            $cancellation?->throwIfRequested();

                            throw $cancelled;
                        }
                    }
                } else {
                    // ...and end it now: the PONG the flush waits for died with the socket, so the flush
                    // would otherwise keep reading a dead socket until drain()'s budget ran out.
                    $this->failPongWaiters(new ConnectionException('Connection lost before the server answered the PING'));
                    // Every further read of this socket fails at once as well: see the empty read below.
                    delay(0.001);
                }

                return new IncomingChunkResult(0, false);
            }

            // Done waiting: let go of the composite, so that what this read delivers to its own subscription fires a
            // wake-up nobody is subscribed to, with no CancelledException made and no callback queued.
            $waitCancellation = null;

            if ($chunk === '') {
                // The socket is gone while a drain() still delivers: nothing recovers it, and every read returns at
                // once. A loop of reads beside the drain then never gave the event loop a turn, so that no timer fired
                // again, neither the one a handler waits for nor the drain's own (#477).
                if ($this->state === ConnectionState::Draining) {
                    delay(0.001);
                }

                return new IncomingChunkResult(0, false);
            }

            try {
                $frames = $parser->push($chunk);
            } catch (ProtocolException $parseError) {
                // An unparseable/corrupt stream is a transport-level failure: reconnect rather than
                // letting the exception escape the caller's processing loop. The parser has already
                // resynced past the offending bytes, so a recovery-disabled retry will not re-throw.
                // Frames that parsed before the failure are dispatched first - their bytes are
                // consumed, so recovery would lose them permanently (#147, parse-layer twin of #128)
                // - and the failure surfaces via the error listener before recovery runs.
                $recovered = $parser->takeParsedFrames();

                // Whatever a frame or a handler throws meanwhile, the recovered frames are delivered and the
                // corrupt stream is reported and recovered; then the first failure reaches the caller (#128
                // rethrow-after-containment) and a later one is reported rather than hiding it.
                $dispatchError = null;
                try {
                    // As on the clean path, a read with a wake-up waits for the PONGs the frames owe the server only
                    // within its own wait (review of #264).
                    $this->dispatchFrames($recovered, $reportOverflows, $ownSid, reportServerErrors: $reportServerErrors, generation: $generation, closes: $closes, pongWake: $wake, pongDeadline: $cancellation);
                } catch (\Throwable $e) {
                    $dispatchError = $e;
                }

                $failure = $dispatchError;
                try {
                    // Deliver the enqueued messages even when a frame failed to dispatch, mirroring the
                    // clean-path drain below.
                    $this->deliverPending($reportOverflows, $ownSid, $reportHandlerFailures);
                } catch (\Throwable $e) {
                    if ($failure === null) {
                        $failure = $e;
                    } else {
                        $this->emitErrorSafely($e);
                    }
                }

                // A frame's failure that leaves the connection open is reported instead, when the read reports
                // such failures, as on the clean path below: an -ERR read ahead of the corrupt line must not
                // end a drain's flush, or reach a serving loop that would only swallow it.
                if ($dispatchError !== null && $reportFailuresKeepingTheConnection && !$this->frameFailureEndsConnection($dispatchError)) {
                    $this->emitErrorSafely($dispatchError);
                    $failure = null;
                }

                // A handler that throws while the recovered frames are delivered must not leave the
                // connection Open on a corrupt stream with the failure unobservable: the error emission and
                // the recovery run regardless.
                $this->emitErrorSafely($parseError);
                try {
                    // As on the read-failure path above: a recovery another fiber already runs is joined only until
                    // this read's own cancellation fires, and a read with a wake-up - an operation's, or a flush's for
                    // its PONG - waits only that long for a recovery it starts itself, which runs in a fiber of its
                    // own, and with waiting disabled fails at once with "Connection is not open", the parse error its
                    // previous (#195). A read without one - your own, a serving loop's - runs it here and waits for
                    // all of it. It used to run it here for every read: an operation waited for the whole reconnect,
                    // past its deadline and its wake-up, also with waiting disabled.
                    // A corrupt late chunk belongs to the old stream. Do not join a recovery of
                    // the replacement connection: recoverConnection() checks joiners before generations.
                    if ($this->connectionGeneration === $generation && $this->terminalCloses === $closes) {
                        if ($wake !== null) {
                            $this->recoverAfterFailedOperationRead($generation, $parseError, self::waitWith($cancellation, $wake));
                        } else {
                            $this->recoverConnection(joinCancellation: self::waitWith($cancellation, $wake), failedGeneration: $generation, cause: $parseError);
                        }
                    }
                } catch (CancelledException $cancelled) {
                    // The read's deadline ended the wait, unless the read's wake-up did: then the recovered frames are
                    // delivered and the operation looks again. A failure already on its way still wins.
                    if (!self::wokenUp($wake, $cancellation) && $failure === null) {
                        $cancellation?->throwIfRequested();

                        throw $cancelled;
                    }
                } catch (\Throwable $recoveryError) {
                    if ($failure !== null) {
                        $this->emitErrorSafely($failure);
                    }

                    throw $recoveryError;
                }

                if ($failure !== null) {
                    throw $failure;
                }

                // A non-empty chunk was read and pushed, so bytes were consumed even though the
                // parse failed partway - the caller made wire progress and should not idle-sleep.
                return new IncomingChunkResult(count($recovered), true);
            }

            // Note: the outstanding-ping counter is reset only when an actual PONG is handled (see
            // handleFrame), not on any inbound bytes - otherwise a server that stops answering PINGs
            // but still trickles data would never trip maxPingsOut and the watchdog could not escalate.
            $dispatchError = null;
            try {
                // A read with a wake-up waits for the PONGs the chunk owes the server only within its own wait: its
                // deadline or its wake-up ends that wait, and the connection then watches the write (review of #264).
                $this->dispatchFrames($frames, $reportOverflows, $ownSid, reportServerErrors: $reportServerErrors, generation: $generation, closes: $closes, pongWake: $wake, pongDeadline: $cancellation);
            } catch (\Throwable $e) {
                // Held, not rethrown yet: the already-enqueued backlog must still drain (wire-order
                // delivery, #128) before this frame error reaches the caller below, recovering the
                // connection first when it ends it (a fatal -ERR, a failed PONG write).
                $dispatchError = $e;
            }

            try {
                // Drain buffered deliveries after each chunk to preserve wire-order delivery - even
                // when a frame failed to dispatch: the messages are already enqueued and their bytes
                // consumed, so they must not wait behind (or be lost to) the surfacing error.
                $this->deliverPending($reportOverflows, $ownSid, $reportHandlerFailures);
            } catch (\Throwable $drainError) {
                if ($dispatchError === null) {
                    // No primary error in flight: surface the handler failure to the caller unchanged.
                    throw $drainError;
                }

                // A fatal dispatch exception is already in flight. A handler throwing during this drain
                // must NOT replace it - PHP would propagate the later throw and swallow the fatal -ERR,
                // which then never reaches the caller's escalation path. Route the handler failure to the
                // error listener and let the primary exception propagate below (#158).
                $this->emitErrorSafely($drainError);
            }

            if ($dispatchError !== null) {
                // A frame that ends the connection recovers it before its error reaches the caller, as a
                // failed read does (#171). During drain() the close intent keeps that recovery from
                // reconnecting: drain() reports the error and closes, as it does when the socket fails.
                if ($this->frameFailureEndsConnection($dispatchError)) {
                    $this->recoverAfterEndingFrame($generation, $dispatchError, $cancellation);
                } elseif ($reportFailuresKeepingTheConnection) {
                    $this->emitErrorSafely($dispatchError);

                    return new IncomingChunkResult(count($frames), true);
                }

                throw $dispatchError;
            }

            // Bytes were consumed off the wire this read (the chunk was non-empty); $frames may still
            // be 0 when a large frame spans several chunks and this one did not complete it (#119).
            return new IncomingChunkResult(count($frames), true);
        });
    }

    /**
     * Whether what an earlier or a concurrent read has queued and not reached is a close's to handle, not a serving
     * loop's read's to deliver ({@see readChunk()}): close-intent is set and the connection is not Draining. A disconnect() under way
     * discards it - delivered, it reached handlers after disconnect() had been called - and a drain() without a
     * connection delivers it itself. A drain() that is Draining takes the backlog over and lets reads deliver as
     * they go, as its flush's reads do. Only the deliveries a read makes before it reads ask this - a serving loop's
     * leftovers, an operation's take of its own subscription ({@see deliverQueuedForOwnSid()}), and your own read's
     * continuation of the subscriptions a handler failure stopped ({@see deliverStoppedSubscriptions()}): a read
     * that receives anything during the close delivers the whole queue with what it received, as any read does
     * ({@see deliverPending()} does not look at close-intent). They ask it before each pass, not within one: a pass
     * under way when the close begins, in a handler that awaits, goes on to the end.
     */
    private function leftoversBelongToAClose(): bool
    {
        return $this->closing && $this->state !== ConnectionState::Draining;
    }

    /**
     * Reads one transport chunk, parses frames, and dispatches message callbacks, returning the
     * number of complete frames dispatched. Frame-count-only view of {@see readIncoming()} (whose
     * result also reports whether bytes were consumed); its contract is unchanged (#119).
     *
     * @param Cancellation|null $cancellation Optional token that cancels the underlying socket read,
     *                                        so a timed-out caller does not orphan an in-flight read.
     * @return Future<int>
     *
     * @phpstan-impure Mutates connection state (e.g. completes queued pong slots / resets
     *                 outstandingPings via handled frames), so callers must not assume remembered
     *                 property values persist.
     */
    public function processIncoming(?Cancellation $cancellation = null): Future
    {
        return $this->readIncoming($cancellation)->map(static fn(IncomingChunkResult $result): int => $result->frames);
    }

    /**
     * Dispatches parsed frames, containing per-frame failures so one frame cannot abort delivery
     * of the frames parsed from the same chunk: the parser has already consumed the bytes, so an
     * undispatched trailing frame is unrecoverable (core NATS does not resend, and a reconnect
     * replays SUBs, not missed messages) (#128). One failure is rethrown after every frame has been
     * dispatched, the one that matters most to the caller ({@see dispatchFailureRank()}): a failure that
     * ends the connection (a fatal -ERR, a failed PONG write) outranks any other met earlier in the chunk,
     * which outranks a full subscription queue; among equals the first in wire order wins, a PONG's failure
     * at the place of its PING. The caller decides from it what happens to the connection, and the others are
     * reported instead.
     *
     * Nothing waits, and no listener runs, before the whole chunk is queued (#488): during any wait another fiber's read,
     * or one that a listener makes, can bring the next chunk, whose messages belong behind this one's. So the PONG that
     * answers a PING is started in wire order but not waited for ({@see writePong()}), and the events of an INFO are
     * collected, as the reports are. Once every frame is handled, the dispatch waits for the PONGs, then announces the
     * events, then makes the reports. Up to 2.52.26 only a read with a wake-up, and one whose chunk carried a delivery
     * for a pull in flight, left the wait for the PONG to the end (review of #264), and every read announced an INFO's
     * events at the INFO. The next chunk's messages could then overtake the rest of the chunk, and a LameDuck listener
     * that called drain() lost that rest: it was queued only once the drain had closed the connection. What other reads
     * queue while the dispatch waits comes on top of a chunk nobody could deliver yet, so the bound of a subscription's
     * queue does not count for it ({@see enqueueMessage()}).
     *
     * A read with a wake-up waits for the PONGs only within its own wait ({@see awaitPongWrite()}): a write that did not
     * complete used to hold an operation past its deadline and its wake-up. A read without one waits for them in full,
     * as its caller waits for all of it. The PONG of a connection that drains stays bounded by the drain's budget, and is
     * the drain's once the read stops waiting.
     *
     * The frames are the server's that the chunk was read from, and that connection can be gone by now (#182, #205): a
     * read can complete after the connection was replaced ({@see $connectionGeneration} moved on) or ended
     * ({@see $terminalCloses} moved on). The chunk is then the old server's, and is not applied to the new connection
     * ({@see handleStaleFrame()}): its messages are still queued for their subscriptions, which the reconnect replays,
     * though a delivery on the reply inbox no longer counts as the new server's confirmation of the replayed inbox
     * ({@see handleFrame()}, its $stale); its PING is answered with a PONG on neither connection; its PONG completes no
     * slot of the new connection's; its INFO does not overwrite the new server's info; and its -ERR is reported instead
     * of being applied to the new connection or failing the read. Checked here, so that every caller gets the rule, and
     * once: handling a frame does not suspend, so the connection cannot go while the chunk is being queued. It can go
     * after that, while the dispatch waits for a PONG or in an event's listener. The events of the chunk's INFOs are
     * then no longer announced: a LameDuck behind the Reconnected would be taken for the new server's. A lame-duck INFO
     * only announces the server's shutdown and moves nothing (#265).
     *
     * @param list<ProtocolFrame> $frames
     * @param int|null $generation Connection generation captured before the read; null for the current one.
     * @param int|null $closes Terminal-close count captured before the read; null for the current one.
     * @param bool $reportOverflows Report a full subscription queue ({@see SlowConsumerException})
     *        through the error listener instead of rethrowing it - for a caller that must not fail on
     *        it: a reconnect has nobody to throw it to, a drain needs the messages behind it, an operation
     *        waits for a result of its own - so only the failures that matter to that caller, such as a
     *        fatal -ERR, are rethrown.
     * @param int|null $ownSid The caller's own subscription, whose overflow is rethrown all the same.
     * @param bool $reportServerErrors Report nonfatal server -ERR failures at their classification site,
     *        before selecting the chunk's thrown failure. Other callers keep the existing failure selection.
     * @param Cancellation|null $pongWake The wake-up of a read that has one ({@see readChunk()}): the wait for the PONGs
     *        of the chunk's PINGs then ends when it or $pongDeadline fires as well ({@see awaitPongWrite()}). Null waits
     *        for them in full.
     * @param Cancellation|null $pongDeadline That read's own cancellation, its caller's deadline. Only with $pongWake.
     * @param list<array{\Throwable, string}>|null $heldReports When an array, the reports are not made but added to it, for
     *        a caller that has more to read before a listener may run ({@see queueTheServersLastFrames()}, #494).
     * @param-out ($heldReports is null ? null : list<array{\Throwable, string}>) $heldReports
     */
    private function dispatchFrames(array $frames, bool $reportOverflows = false, ?int $ownSid = null, bool $reportServerErrors = false, ?int $generation = null, ?int $closes = null, ?Cancellation $pongWake = null, ?Cancellation $pongDeadline = null, ?array &$heldReports = null): void
    {
        $firstError = null;
        // Where in the chunk the failure held was met: a PONG's failure counts at the place of its PING.
        $firstErrorPosition = 0;
        /** @var list<array{\Throwable, string}> $reports What to report, with its log level. */
        $reports = [];
        /**
         * The PONGs written for the chunk's PINGs, not waited for yet ({@see handleFrame()}).
         *
         * @var list<array{write: Future<null>, generation: int, closes: int, position: int, drain: bool}> $pongWrites
         */
        $pongWrites = [];
        // Runtime reads provide the origin captured before I/O (#205). Other callers own their socket.
        $generation ??= $this->connectionGeneration;
        $closes ??= $this->terminalCloses;
        /** @var list<ConnectionEvent> $events The events of the chunk's INFOs, not announced yet. */
        $events = [];
        $replaced = $this->connectionGeneration !== $generation || $this->terminalCloses !== $closes;

        $this->chunksDispatched++;
        $this->queuedBeforeTheChunk = [];
        foreach ($frames as $position => $frame) {
            if ($replaced && !$this->handleStaleFrame($frame, $reports)) {
                continue;
            }

            try {
                $this->handleFrame($frame, $reports, $pongWrites, $replaced, $reportServerErrors, $position, $events);
            } catch (\Throwable $e) {
                $this->holdDispatchFailure($e, $position, $firstError, $firstErrorPosition, $reports, $reportOverflows, $ownSid);
            }
        }

        // Every frame of the chunk is handled and its messages are queued: only now does the dispatch wait, or run code of
        // the application's (#488). Another fiber's read, or one that code makes, then queues behind this chunk.
        $this->dispatchesHeldUp++;
        try {
            // A PONG the socket will not take ends the connection, and is held like a frame's failure, at the place of
            // its PING. A read with a wake-up stops waiting at its deadline or its wake-up, and the connection, or the
            // drain, then watches the write itself (review of #264). A read without one waits for all of it.
            if ($pongWrites !== []) {
                $pongWait = $pongWake === null ? null : ($pongDeadline === null ? $pongWake : new CompositeCancellation($pongDeadline, $pongWake));
                foreach ($pongWrites as $pongWrite) {
                    try {
                        if ($pongWait === null) {
                            $pongWrite['write']->await();
                        } else {
                            $this->awaitPongWrite($pongWrite, $pongWait);
                        }
                    } catch (\Throwable $e) {
                        $this->holdDispatchFailure($e, $pongWrite['position'], $firstError, $firstErrorPosition, $reports, $reportOverflows, $ownSid);
                    }
                }
            }

            // Not once the connection the INFO came on has been replaced or has ended, in the wait above or in the
            // listener of the event before.
            foreach ($events as $event) {
                if ($this->connectionGeneration === $generation && $this->terminalCloses === $closes) {
                    $this->emitEvent($event);
                }
            }

            // With what the frames reported themselves, such as a message a drop policy discarded or a recoverable -ERR.
            // Guarded against a throwing logger, which would otherwise fail the read, or keep a message a drop policy
            // had already made room for from its queue.
            if ($heldReports === null) {
                $this->makeReports($reports);
            } else {
                array_push($heldReports, ...$reports);
            }
        } finally {
            $this->dispatchesHeldUp--;
        }

        if ($firstError !== null) {
            throw $firstError;
        }
    }

    /**
     * How much a failure met while dispatching a chunk matters to the caller ({@see dispatchFrames()}): one
     * that ends the connection most, a full subscription queue least.
     */
    private function dispatchFailureRank(\Throwable $failure): int
    {
        if ($this->frameFailureEndsConnection($failure)) {
            return 2;
        }

        return $failure instanceof SlowConsumerException ? 0 : 1;
    }

    /**
     * Holds a failure met while dispatching a chunk, a frame's or its PONG's, to be thrown once the whole chunk is
     * dispatched, or reports it ({@see dispatchFrames()}). $position is where in the chunk it was met, a PONG's failure
     * at its PING: among failures that matter as much, the first in wire order is the one thrown, also when a PONG's
     * failure is only learnt once the frames behind its PING are handled (third review of #264). A PING followed by
     * a fatal -ERR whose PONG the socket would not take used to throw the -ERR and report the PONG's failure, where
     * the PONG written in place had thrown its own failure and reported the -ERR.
     *
     * @param list<array{\Throwable, string}> $reports
     * @param-out list<array{\Throwable, string}> $reports
     */
    private function holdDispatchFailure(\Throwable $failure, int $position, ?\Throwable &$firstError, int &$firstErrorPosition, array &$reports, bool $reportOverflows, ?int $ownSid): void
    {
        $reportable = $reportOverflows && $failure instanceof SlowConsumerException && $failure->sid !== $ownSid;
        if (!$reportable && ($firstError === null || $this->outranksTheHeldFailure($failure, $position, $firstError, $firstErrorPosition))) {
            // The first failure, or one that matters more than the one held: a fatal -ERR after a
            // non-closing one, which the server sends ahead of closing, say, when a rejected SUB's
            // answer sat unread; any failure after an overflow, which only says that a subscriber fell
            // behind; or a PONG's failure that matters as much, met at a PING ahead of the one held.
            // The one held is reported instead.
            if ($firstError !== null) {
                $reports[] = [$firstError, 'error'];
            }

            $firstError = $failure;
            $firstErrorPosition = $position;

            return;
        }

        // Only one failure is rethrown: the one that matters most, the first among equals.
        // Any other failure from the same chunk would otherwise vanish - neither thrown nor observable -
        // hiding the corresponding message loss from the error listener and from tests. Surface it
        // (contained so a throwing logger cannot mask the error being rethrown) (#158), like an
        // overflow this caller reports instead of throwing.
        $reports[] = [$failure, 'error'];
    }

    /**
     * Whether a failure met at $position of a chunk is to be thrown instead of the one held, met at $heldPosition
     * ({@see holdDispatchFailure()}): it matters more, or as much and came first in wire order.
     */
    private function outranksTheHeldFailure(\Throwable $failure, int $position, \Throwable $held, int $heldPosition): bool
    {
        $rank = $this->dispatchFailureRank($failure);
        $heldRank = $this->dispatchFailureRank($held);

        return $rank > $heldRank || ($rank === $heldRank && $position < $heldPosition);
    }

    /**
     * Writes the PONG that answers a server PING in a fiber of its own, and returns the write without waiting for it
     * ({@see handleFrame()}, review of #264, #488). The fiber is queued at the PING and the dispatch waits for it
     * before the chunk's events, reports and delivery, so the PONG is written ahead of anything those, or a fiber
     * queued since, write, and the PONGs of a chunk go out in the order of their PINGs. A PONG the socket will not take
     * fails the write with a ConnectionException ({@see pongFailure()}), marked as ending the connection (#171).
     *
     * @return Future<null>
     */
    private function writePong(): Future
    {
        $write = async(function (): null {
            try {
                $this->writeControlFrame($this->codec->encodePong())->await();
            } catch (\Throwable $writeError) {
                // A socket that will not take the PONG is gone (#171).
                $pongError = $this->pongFailure($writeError);
                $this->connectionEndingFailures[$pongError] = true;

                throw $pongError;
            }

            return null;
        });
        // Its failure reaches the read that waits for it, or the connection ({@see awaitPongWrite()}).
        $write->ignore();

        return $write;
    }

    /**
     * Writes the PONG that answers a server PING while the connection drains, bounded like every other write of
     * drain() (#149): a PONG stuck behind a stalled socket must not hold the drain past its budget, and past it
     * drain()'s teardown closes the socket. A socket that fails the write takes with it the PONG the drain's flush
     * waits for, and that flush ends now, whichever fiber's read met the PING, as when a read fails during a drain;
     * the failure is thrown as a ConnectionException ({@see pongFailure()}), not marked as ending the connection, which
     * the drain closes anyway.
     */
    private function writeDrainPong(float $drainDeadline): void
    {
        try {
            $this->writeBounded($this->codec->encodePong(), $this->remainingBudgetCancellation($drainDeadline));
        } catch (CancelledException) {
            // Wedged: see above.
        } catch (\Throwable $writeError) {
            $this->failPongWaiters(new ConnectionException('Connection lost before the server answered the PING'));

            throw $this->pongFailure($writeError);
        }
    }

    /**
     * What a PONG the socket would not take fails with (#470): a ConnectionException, as for every connection that
     * went, with the socket's own error - Amp's StreamException, say, which is not a NatsThrowable - as its previous
     * one. Recorded as a failed PONG, which tells it from a fatal -ERR ({@see $failedPongs}).
     */
    private function pongFailure(\Throwable $writeError): ConnectionException
    {
        $failure = new ConnectionException('Connection lost: the socket did not take the PONG', 0, $writeError);
        $this->failedPongs[$failure] = true;

        return $failure;
    }

    /**
     * {@see writeDrainPong()} in a fiber of its own, which the dispatch waits for once the chunk is queued
     * ({@see handleFrame()}, third review of #264, #488). The write stays bounded by the drain's budget whoever waits
     * for it, and a failure ends the drain's flush from the fiber, also once the read has stopped waiting.
     *
     * @return Future<null>
     */
    private function writeDrainPongInItsOwnFiber(float $drainDeadline): Future
    {
        $write = async(function () use ($drainDeadline): null {
            $this->writeDrainPong($drainDeadline);

            return null;
        });
        // Its failure reaches the read that waits for it; the drain's flush has ended with it already.
        $write->ignore();

        return $write;
    }

    /**
     * For a read with a wake-up: waits for the write of a PONG that answers a PING of its chunk ({@see writePong()}),
     * once the whole chunk is queued (review of #264), until it completes or $wait fires. $wait is the read's own
     * cancellation, its caller's deadline, and its wake-up (an operation's, a flush's): a pull whose refusal an -ERR
     * recorded, in this chunk or in another fiber's, is woken by it and settles at once, and an operation keeps to its
     * deadline, whatever happens to the write. The frames of the chunk are then delivered as usual, and the operation
     * looks again. A PONG the socket will not take while the read waits fails the dispatch, and the read recovers the
     * connection before it throws, as when the dispatch wrote the PONG itself (#171).
     *
     * Once the read stops waiting, the connection takes the write over: when it fails, the failure is reported and the
     * connection it was written on recovered, as for a write whose caller stopped waiting ({@see publishFrameWithin()}).
     * Not a connection since replaced or ended, or one the user is closing: its PONG went with it, and the close has
     * been announced already (third review of #264). Checked when the failure comes and again when the recovery it
     * queues starts. A late failure used to recover a connection that a read's EOF or a fatal -ERR had closed
     * meanwhile, with reconnect off, and announce the same close twice. Nor a PONG the connection answered while it
     * drains: its write stays bounded by the drain's budget, and the drain keeps what becomes of it, its flush ended
     * when the write fails ({@see writeDrainPong()}). The read used to wait for the write within the dispatch, so that
     * a PONG whose completion was held kept a refused pull pending past its deadline, also the drain's whole budget.
     *
     * @param array{write: Future<null>, generation: int, closes: int, position: int, drain: bool} $pongWrite The write,
     *        the {@see $connectionGeneration} and the {@see $terminalCloses} it is written on, its PING's place in the
     *        chunk, and whether the drain owns it.
     */
    private function awaitPongWrite(array $pongWrite, Cancellation $wait): void
    {
        try {
            // Also with $wait already fired: the PONG's fiber, queued at the PING, then writes before the read goes on.
            $pongWrite['write']->await($wait);
        } catch (CancelledException) {
            if ($pongWrite['drain']) {
                return;
            }

            // The read's deadline or its wake-up: the connection takes the write over.
            $generation = $pongWrite['generation'];
            $closes = $pongWrite['closes'];
            $pongWrite['write']->catch(function (\Throwable $pongError) use ($generation, $closes): void {
                if (!$this->stillTheConnectionOf($generation, $closes)) {
                    return;
                }

                $this->emitErrorSafely($pongError);
                async(function () use ($generation, $closes, $pongError): void {
                    // A listener the report called, or a fiber queued meanwhile, may have closed it.
                    if ($this->stillTheConnectionOf($generation, $closes)) {
                        $this->recoverConnection(failedGeneration: $generation, cause: $pongError);
                    }
                })->ignore();
            })->ignore();
        }
    }

    /**
     * Whether the connection is still the one of $generation, neither replaced nor ended since ($closes), nor being
     * closed by the user: what a PONG written on it and failed once its read stopped waiting still has to recover
     * ({@see awaitPongWrite()}).
     */
    private function stillTheConnectionOf(int $generation, int $closes): bool
    {
        return $this->connectionGeneration === $generation && $this->terminalCloses === $closes && !$this->closing;
    }

    /**
     * Decides what becomes of a frame read on a connection that is gone by the time the frame is handled
     * ({@see dispatchFrames()}, #182): the old server's, brought by a read that completed only once the connection had
     * been replaced or had ended (#205), or read by the recovery that leaves the connection, since nothing had read it
     * before the server closed ({@see queueTheServersLastFrames()}, #472). Returns whether {@see handleFrame()} is still
     * to handle the frame.
     *
     * - MSG and HMSG are, and so is +OK, which handleFrame() ignores. The messages are the old server's deliveries,
     *   which the reconnect does not replay, for subscriptions it replays, so they are queued as any message is,
     *   though past the bound of the queue ({@see enqueueMessage()}),
     *   and handed to handleFrame() as stale: a late reply on the reply inbox still reaches the request waiting for
     *   it, but does not confirm the replayed inbox, since a delivery of the server the connection left says nothing
     *   about whether the new server holds the replayed SUB, no more than that server's PONG does. One for an
     *   unknown sid is discarded, as always; after a close every sid is unknown, the close having released them, so
     *   the old server's last messages go with the connection, as the backlog a close discards does.
     * - PING is dropped: a PONG written for it would go to the new server, which asked for none, and the old
     *   server has no connection left to answer on.
     * - PONG is dropped: it answers a PING of the old connection, whose slot is gone, since the recovery fails every
     *   slot of the old connection at its first attempt ({@see connectOnce()} calls {@see failPongWaiters()} before
     *   it dials) and a terminal close does the same ({@see releaseRuntimeState()}). The slots queued since are the
     *   new connection's, the fence behind the replayed reply-inbox SUB among them, and the stale PONG would
     *   complete the oldest of those: the reply inbox would count as confirmed before the new server had answered
     *   anything. Nor does the old server's PONG say anything about the new server, so the heartbeat's count is
     *   left alone.
     * - INFO is dropped: it describes the old server, and would overwrite {@see $serverInfo} with that.
     * - -ERR is reported through the error listener, as a NatsException saying the server the connection left sent
     *   it, with the server's text, and nothing else: not applied to the new connection - a 'maximum subscriptions
     *   exceeded' would drop the replayed, still unconfirmed reply inbox, a permissions violation would fire the
     *   replayed subscription's rejection handler - not marked as ending the connection, and not thrown, so the
     *   read that brought the chunk does not fail for an -ERR of a server the connection has already left.
     *
     * @param list<array{\Throwable, string}> $reports Collects the report of an -ERR, with its log level, for
     *        dispatchFrames() to report once the whole chunk is queued.
     * @param-out list<array{\Throwable, string}> $reports
     */
    private function handleStaleFrame(ProtocolFrame $frame, array &$reports): bool
    {
        switch ($frame->type) {
            case ProtocolFrameType::Pong:
            case ProtocolFrameType::Ping:
            case ProtocolFrameType::Info:
                return false;
            case ProtocolFrameType::Err:
                $reports[] = [new NatsException('The server the connection left sent an error frame: ' . ($frame->error ?? 'unknown')), 'error'];

                return false;
            default:
                return true;
        }
    }

    /**
     * Wakes request waiters parked behind another fiber's socket read (#135): the current
     * broadcast future completes (all parked waiters resume, re-check their completion, and one
     * takes over the read slot) and a fresh one is armed for the next read cycle.
     */
    private function signalReadSlotFree(): void
    {
        $released = $this->readSlotReleased;
        $this->readSlotReleased = new DeferredFuture();
        $this->readSlotReleased->getFuture()->ignore();
        $released->complete();
    }

    /** Waits until no fiber reads the socket. Returns whether that came before $cancellation fired. */
    private function awaitFreeReadSlot(Cancellation $cancellation): bool
    {
        try {
            while ($this->readInProgress) {
                $this->readSlotReleased->getFuture()->await($cancellation);
            }
        } catch (CancelledException) {
            return false;
        }

        return true;
    }

    /**
     * Sends a request and awaits the first response on an auto-generated inbox subject.
     *
     * One timeout bounds the whole request. While a reconnect is in flight the request first waits for
     * it within that timeout ({@see NatsOptions::$waitForReconnect}).
     *
     * @param Cancellation|null $cancellation Optional external cancellation token.
     * @return Future<NatsMessage>
     */
    public function request(
        string $subject,
        string $payload,
        ?int $timeoutMs = null,
        ?Cancellation $cancellation = null,
    ): Future {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $payload, $timeoutMs, $cancellation, $issuedDuringRecovery): NatsMessage {
            // Cached: request targets repeat (unlike the per-request inbox, which is validated
            // uncached as publish()'s replyTo).
            $this->validateSubjectCached($subject);

            return $this->requestInternal($subject, $payload, null, $timeoutMs, $cancellation, $issuedDuringRecovery);
        });
    }

    /**
     * Sends a request with headers and awaits the first response. Same timeout and reconnect-wait
     * semantics as {@see request()}.
     *
     * @param array<string,string> $headers
     * @param Cancellation|null $cancellation Optional external cancellation token.
     * @return Future<NatsMessage>
     */
    public function requestWithHeaders(
        string $subject,
        string $payload,
        array $headers,
        ?int $timeoutMs = null,
        ?Cancellation $cancellation = null,
    ): Future {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $payload, $headers, $timeoutMs, $cancellation, $issuedDuringRecovery): NatsMessage {
            // Cached: request targets repeat (unlike the per-request inbox, which is validated
            // uncached as publish()'s replyTo).
            $this->validateSubjectCached($subject);

            return $this->requestInternal($subject, $payload, $headers, $timeoutMs, $cancellation, $issuedDuringRecovery);
        });
    }

    /**
     * @internal The request of a JetStream publish() that carries a Nats-Msg-Id, under
     *           {@see NatsOptions::$resendJetStreamPublishOnReconnect} (#249); not part of the supported API.
     *
     * Sends as {@see requestWithHeaders()} does, with the same single budget, and writes the frame once more when the
     * connection it went out on is replaced by a reconnect before the reply came: the same
     * subject, payload, headers and reply subject, on the new connection, once it is open, within that budget. The
     * reply inbox was replayed with the other subscriptions, so whichever reply comes first ends the request. At most
     * once per request: a second replacement after that write writes nothing more. Only a replacement triggers it,
     * never a slow reply. With {@see NatsOptions::$waitForReconnect} off, a request whose read notices the lost
     * connection fails at once, as {@see requestWithHeaders()} does, before it gets to write anything again. A read
     * that notices it by a PONG the socket would not take counts the same as one that meets the socket's end (#470):
     * the failure is reported instead of thrown, and the frame goes out once more.
     *
     * @param array<string,string> $headers Must carry the Nats-Msg-Id that makes a second copy of the frame harmless.
     * @param \Closure(NatsMessage):bool $isInterimReply Whether a reply that comes once the frame went out again is only
     *        the server's word that the first frame is still being processed, not the outcome: the request then waits on
     *        for the reply to the first frame, within its budget. Called from the delivery of the reply inbox, so it must
     *        not suspend or throw.
     * @param Cancellation|null $cancellation Optional external cancellation token.
     * @return Future<NatsMessage>
     */
    public function requestResendingOnReconnect(
        string $subject,
        string $payload,
        array $headers,
        \Closure $isInterimReply,
        ?int $timeoutMs = null,
        ?Cancellation $cancellation = null,
    ): Future {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $payload, $headers, $isInterimReply, $timeoutMs, $cancellation, $issuedDuringRecovery): NatsMessage {
            $this->validateSubjectCached($subject);

            return $this->requestInternal($subject, $payload, $headers, $timeoutMs, $cancellation, $issuedDuringRecovery, $isInterimReply);
        });
    }

    /**
     * Establishes the per-connection mux request inbox on first use: one wildcard subscription
     * "<base>.*" whose handler ({@see dispatchMuxReply()}) routes every reply to its per-token waiter.
     * Idempotent - a no-op once established, so it survives reconnect (muxSid/muxBase are retained until
     * a terminal close, or until the server rejects the SUB). Serialized via $muxInboxSetup so concurrent
     * first requests write exactly one SUB even though the subscribe suspends (#118).
     *
     * The mux is recorded before its SUB is written, so whichever fiber reads the server's answer to the
     * SUB knows it is the mux's (#167, {@see dropUnconfirmedMux()}). The same write unsubscribes the muxes
     * the client dropped before, and carries a PING right behind the SUB, whose PONG confirms the mux.
     * Nothing waits for that PONG here.
     *
     * The request that sets the inbox up does so within its own budget, $budget - its timeout, its caller's
     * cancellation and the connection's request lifetime - which bounds a SUB held up by backpressure and the
     * wait for a reconnect its failed write starts, as the budget of a guarded inbox does ({@see subscribeWithin()},
     * #194), and it may do so on a connection a drain() holds while that drain still delivers, for the first request
     * of a pull consumer handler that acks with ackSync() (#213). A request that joins another fiber's set-up waits
     * for it within its own budget too. When the request that sets it up stops waiting for it, its budget spent,
     * what its set-up registered is released, its SUB, if already written, followed by an UNSUB, and a request
     * that joined it sets the inbox up itself, within its own budget, rather than fail with that request's timeout;
     * a failure that fails every request alike, a rejection or a closed connection, fails them all, as before.
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     *
     * @throws CancelledException When $budget fires first.
     */
    private function ensureMuxInbox(Cancellation $budget, bool $issuedDuringRecovery): void
    {
        // Another fiber is mid-establishment; join it instead of writing a second SUB. Checked before muxSid, which is
        // set from just before that SUB is written, while the write may still be under way. Its end is looked at as
        // it is: an inbox in place, or none when its owner stopped waiting for it and released what it had registered,
        // when this request sets the inbox up itself - or joins the set-up another request that joined it began.
        while (($setup = $this->muxInboxSetup) !== null) {
            $setup->await($budget);
        }

        if ($this->muxSid === null) {
            $this->setUpMuxInbox($budget, $issuedDuringRecovery);
        }
    }

    /**
     * The set-up {@see ensureMuxInbox()} makes when no other fiber is making one: subscribes "<base>.*" within the
     * request's budget, $budget, and completes the shared set-up others join ({@see $muxInboxSetup}).
     *
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     *
     * @throws CancelledException When $budget fires first.
     */
    private function setUpMuxInbox(Cancellation $budget, bool $issuedDuringRecovery): void
    {
        $base = Inbox::generate($this->options->inboxPrefix);
        $generation = $this->muxGeneration;
        /** @var DeferredFuture<null> $deferred */
        $deferred = new DeferredFuture();
        $setup = $deferred->getFuture();
        $setup->ignore();
        $this->muxInboxSetup = $setup;

        try {
            // dispatchMuxReply is non-suspending, so it is safe to invoke inside drainPendingForSid()'s
            // dequeue loop. The handler lives in subscriptions[$muxSid] and persists across reconnect
            // (resubscribeAll replays only the SUB bytes; only releaseRuntimeState clears the handler).
            $this->subscribeWithin(
                $base . '.*',
                $this->dispatchMuxReply(...),
                null,
                $issuedDuringRecovery,
                function (int $sid) use ($base): void {
                    $this->muxBase = $base;
                    $this->muxSid = $sid;
                    $this->muxConfirmed = false;
                    // Slow-consumer exemption: the mux queue must never drop a reply (breaks a request).
                    $this->unboundedSids[$sid] = true;
                    // Queued in the step that hands its PING to the transport, as every PING's slot is, so that
                    // whatever PINGs other fibers write, this slot completes on the PONG answering that PING.
                    $this->muxFence = $this->enqueuePongSlot();
                },
                // The UNSUBs owed for the muxes dropped before, taken in the step that writes them: a set-up that never
                // writes leaves them owed, for the next set-up or the drain's release of the inbox.
                function (): string {
                    $release = '';
                    foreach ($this->muxSidsToRelease as $droppedSid) {
                        $release .= $this->codec->encodeUnsubscribe($droppedSid);
                    }
                    $this->muxSidsToRelease = [];

                    return $release;
                },
                $this->codec->encodePing(),
                $budget,
                duringDrainDelivery: true,
            );
            $deferred->complete();
        } catch (CancelledException $e) {
            // This request's own budget ran out, its caller cancelled it, or the application's close ended it: what the
            // set-up registered is released, its SUB, if already out, followed by an UNSUB ({@see subscribeWithin()}),
            // and a request that joined it sets the inbox up itself (#213).
            if ($this->muxBase === $base) {
                $this->forgetMux();
            }

            $deferred->complete();

            throw $e;
        } catch (\Throwable $e) {
            if ($this->muxBase === $base) {
                // The subscribe rolled its registration back: the connection did not come back in time.
                $this->forgetMux();
            }

            // The reconnect a failed write started can also remove the registration, when its replay of the SUB
            // is rejected; the subscribe then reports a closed connection. Say what happened instead.
            if ($this->muxGeneration !== $generation) {
                $e = $this->muxDroppedException($e);
            } elseif ($this->muxRejected) {
                $e = $this->muxRejectedException($e);
            }

            $deferred->error($e);

            throw $e;
        } finally {
            // Cleared so a failed establishment retries on the next request - unless a terminal close or a drop
            // of the mux already let another request start its own.
            if ($this->muxInboxSetup === $setup) {
                $this->muxInboxSetup = null;
            }
        }
    }

    /**
     * Forgets the mux subscription, so the next request that needs one subscribes a new one. Its registration
     * is the caller's to drop.
     */
    private function forgetMux(): void
    {
        $this->muxSid = null;
        $this->muxBase = null;
        $this->muxConfirmed = false;
        $this->muxFence = null;
    }

    /** Records that the server holds the mux subscription ({@see $muxConfirmed}). */
    private function confirmMux(): void
    {
        $this->muxConfirmed = true;
        $this->awaitMuxFence = false;
    }

    /**
     * Drops the mux subscription when a 'maximum subscriptions exceeded' -ERR arrives before the server is known
     * to hold it ({@see $muxConfirmed}). That -ERR names no subject, but the server answers a SUB it rejects
     * ahead of the PONG of the PING written behind it, and a rejected SUB delivers nothing, so until then the -ERR
     * may be the mux's. Like the #167 latch, except that nothing is latched, since the limit is transient: the
     * requests waiting on the mux fail fast, and the next request subscribes a new one, which it waits to see
     * confirmed before it is sent.
     *
     * The mux is recorded before its SUB is written, so an -ERR for an earlier SUB that arrives while that write
     * still waits behind earlier writes drops it as well: the window covers that wait plus one round trip.
     *
     * The requests waiting on the dropped mux are woken last ({@see wakeMuxWaiters()}, #180), once the generation
     * they check has moved on, so that each of them fails at its next look, whichever fiber's read met the -ERR.
     */
    private function dropUnconfirmedMux(int $sid): void
    {
        $this->dropSubscriptionState($sid);
        $this->muxSidsToRelease[] = $sid;
        $this->forgetMux();
        $this->muxGeneration++;
        $this->awaitMuxFence = true;
        // A set-up whose write is still under way no longer sets a mux up: a request that joined it now would wait
        // for a confirmation nothing is coming for. The next request subscribes a new mux instead, and its write
        // follows the dropped one's on the socket, so the UNSUB in it comes after the dropped SUB.
        $this->muxInboxSetup = null;
        $this->wakeMuxWaiters();
    }

    /**
     * Records that the server holds the guarded inbox whose fence PONG completed $slot, if $slot is one
     * ({@see $unconfirmedSids}): the server answered the PING written behind that inbox's SUB without rejecting the
     * SUB first. The slot completes as any slot does, by the caller.
     *
     * @param DeferredFuture<null> $slot The pong slot the PONG just read completes.
     */
    private function confirmSubscriptionFencedBy(DeferredFuture $slot): void
    {
        $sid = array_search($slot, $this->unconfirmedSids, true);
        if ($sid !== false) {
            unset($this->unconfirmedSids[$sid]);
        }
    }

    /**
     * Treats every guarded inbox the server is not yet known to hold as rejected by the 'maximum subscriptions
     * exceeded' -ERR just read ({@see subscribeGuarded()}, #175), the way {@see dropUnconfirmedMux()} treats the reply
     * inbox: its handler is called with the -ERR text first, so that the operation finds the rejection recorded when
     * it looks again, then the subscription is dropped, which ends the operation's read waiting for a delivery on it
     * ({@see dropSubscriptionState()}, the wake-up of #174) wherever it waits, and the UNSUB the rejection owes is
     * queued ({@see $guardedSidsToRelease}), for the operation's unsubscribe() or, in a reconnect's replay, for the
     * replay to write. When several inboxes are unconfirmed at once none can be told apart, so each is treated as
     * rejected, as documented.
     *
     * Called in the dispatch of the -ERR, before the read that met it fails or reports, whichever fiber's read it
     * is: the operation's own, which then fails with the server's error as it always did, or another's.
     */
    private function rejectUnconfirmedSubscriptions(string $error): void
    {
        foreach (array_keys($this->unconfirmedSids) as $sid) {
            $handler = $this->subscriptionRejectionHandlers[$sid] ?? null;
            if ($handler !== null) {
                try {
                    $handler($error);
                } catch (\Throwable) {
                    // A throwing handler must never break frame dispatch.
                }
            }

            $this->dropSubscriptionState($sid);
            $this->guardedSidsToRelease[] = $sid;
        }
    }

    /**
     * Writes the UNSUB owed by a guarded inbox the client treated as rejected ({@see rejectUnconfirmedSubscriptions()}),
     * when the operation that owned it unsubscribes it ({@see unsubscribe()}): the -ERR may have been another SUB's
     * after all, and the server then still holds the inbox, in a slot this frees. On a connection that is not open
     * the sid is forgotten instead: the connection the server held it on is gone, or closing, and a replayed inbox
     * the new server rejected got its UNSUB from the replay ({@see finishReplayWindow()}). A failed write is not
     * thrown, as in unsubscribe(): the server dropped the subscription with the connection.
     */
    private function releaseRejectedSubscription(int $sid): void
    {
        if (!$this->takeOwedRelease($sid) || $this->state !== ConnectionState::Open) {
            return;
        }

        try {
            $this->writeControlFrame($this->codec->encodeUnsubscribe($sid))->await();
        } catch (\Throwable) {
            // The socket is dead, and the server dropped the subscription with the connection.
        }
    }

    /**
     * Removes $sid from the UNSUBs owed by rejected guarded inboxes ({@see $guardedSidsToRelease}), for the caller
     * that writes its UNSUB; whether it was owed.
     */
    private function takeOwedRelease(int $sid): bool
    {
        if (!in_array($sid, $this->guardedSidsToRelease, true)) {
            return false;
        }

        $this->guardedSidsToRelease = array_values(array_filter(
            $this->guardedSidsToRelease,
            static fn(int $queued): bool => $queued !== $sid,
        ));

        return true;
    }

    /**
     * Mints a per-request suffix token unique within the connection epoch. Sequential (not random) so
     * uniqueness is guaranteed by construction, not probabilistically; the random $muxBase provides
     * unguessability - an attacker cannot address "<base>.<n>" without knowing the base (#118).
     */
    private function newMuxToken(): string
    {
        return dechex($this->muxTokenSeq++);
    }

    /**
     * Registers a request under its suffix token, before its PUB is written ({@see $muxRequests}): its reply-dispatch
     * callback, together with the wake-up of the request's read: the request fires it when its reply is in, and the
     * connection fires it when it drops or rejects the reply inbox ({@see wakeMuxWaiters()}, #180). A waiter that
     * rotates its wake-up at each reply registers the new one with {@see renewMuxWake()}. The request is listed under
     * its subject as one an -ERR for the subject can refuse ({@see $muxRequestsBySubject}).
     *
     * @param string $token A token {@see newMuxToken()} minted, which no other request of the epoch has.
     * @param \Closure(NatsMessage): void $handler
     * @param DeferredCancellation $wake What the request reads with next; fires once, like any wake-up.
     * @param string $subject The subject the request is sent to, which a refusal of its publish names
     *        ({@see refuseRequestsTo()}).
     * @return MuxRequest The request's record, whose refusal the request reads at each look.
     */
    private function registerMuxWaiter(string $token, \Closure $handler, DeferredCancellation $wake, string $subject): MuxRequest
    {
        $request = new MuxRequest($token, $handler, $wake, $subject);
        $this->muxRequests[$token] = $request;
        $this->muxRequestsBySubject[$subject][$token] = $request;

        return $request;
    }

    /**
     * Replaces the wake-up registered for $token ({@see registerMuxWaiter()}): requestMany()'s waiter fires the one
     * its read waits with at each reply and reads on with a new one, which is then the one a drop of the inbox has
     * to fire. Called from the waiter, so the token is still registered.
     */
    private function renewMuxWake(string $token, DeferredCancellation $wake): void
    {
        $this->muxRequests[$token]->wake = $wake;
    }

    /**
     * Takes the request registered for $token off the list of those an -ERR for its subject can refuse, and clears a
     * refusal it has: requestMany()'s waiter calls it at each message on the request's inbox, a 503 included, which is
     * proof that the request's one publish got through, so an -ERR for the subject answered another publish (#258). The
     * refusal it clears was set by an -ERR read ahead of the message in the same chunk. Called from the waiter, so the
     * token is still registered.
     */
    private function confirmMuxPublish(string $token): void
    {
        $request = $this->muxRequests[$token];
        $this->unlistMuxRequest($request);
        $request->refusal = null;
    }

    /**
     * Removes a request, with its wake-up. Runs in the finally of both request methods, on every exit
     * path - the removal that makes a later/duplicate reply for a terminated request undeliverable (#118), and
     * that leaves no wake-up behind for a request that is gone (#180).
     */
    private function removeMuxWaiter(string $token): void
    {
        $request = $this->muxRequests[$token] ?? null;
        if ($request === null) {
            // Never registered, or dropped by a terminal close (releaseRuntimeState()).
            return;
        }

        unset($this->muxRequests[$token]);
        $this->unlistMuxRequest($request);
    }

    /**
     * Takes $request off {@see $muxRequestsBySubject}, with its subject once no other request is listed under it.
     * Nothing when it is not listed: refused, or its publish confirmed.
     */
    private function unlistMuxRequest(MuxRequest $request): void
    {
        unset($this->muxRequestsBySubject[$request->subject][$request->token]);
        if (($this->muxRequestsBySubject[$request->subject] ?? null) === []) {
            unset($this->muxRequestsBySubject[$request->subject]);
        }
    }

    /**
     * Refuses every request in flight to $subject, the subject a permissions violation for a publish names: the server
     * answered a PUB to it with "-ERR 'Permissions Violation for Publish to "<subject>"'" and kept the connection open.
     * The request reached no responder, so no reply will come, and each request fails at its next look with
     * {@see requestRefusedException()}; its wake-up is fired, so that it looks at once, wherever it waits - in a read,
     * on the socket, behind another fiber's read, or for the read slot (as for a drop of the inbox, #180). It used to
     * wait out its timeout and fail with a TimeoutException.
     *
     * The -ERR names the subject and not the request, and the server sends one for each refused publish, in order. The
     * permissions are the user's, so a request to that subject is refused whichever publish the -ERR answers, a plain
     * publish() to it included: every request in flight to it is refused, and a later -ERR finds none to refuse. A
     * request to another subject is left alone. "In flight" leaves out a requestMany() that has already collected a
     * reply on its inbox (#258): that reply is proof its own publish got through, so it stops being listed here at
     * its first reply, and that reply's waiter drops a mark set here by an -ERR read ahead of it in the same chunk
     * ({@see confirmMuxPublish()}). The requests to $subject are one lookup ({@see $muxRequestsBySubject}, #291), and
     * each refused one leaves the list, so that a later -ERR does not refuse it again.
     * Called from the dispatch of the -ERR, so it must not suspend.
     */
    private function refuseRequestsTo(string $subject, string $error): void
    {
        $refused = $this->muxRequestsBySubject[$subject] ?? [];
        unset($this->muxRequestsBySubject[$subject]);
        foreach ($refused as $request) {
            $request->refusal = $error;
            $request->wake->cancel();
        }
    }

    /**
     * Watches the publish of an operation that publishes with a reply inbox of its own, such as a pull
     * ({@see \IDCT\NATS\JetStream\JetStreamContext::fetchBatch()}), for a refusal by the server for lack of permission: an -ERR
     * 'Permissions Violation for Publish to "<subject>"' that names $subject, read by whichever fiber's read, records
     * the server's text for $sid ({@see publishRefusalOf()}) and ends the reads of the operation waiting for a delivery
     * to $sid, wherever they wait ({@see nextDeliveryTo()}), so that the operation looks at once instead of at its
     * deadline (#260). Call before the publish, since the -ERR may be read before the publish returns, and end the watch
     * with {@see unwatchPublishRefusal()} when the operation ends.
     *
     * $onRefused is called once, from that dispatch, when the refusal is recorded: for an operation that waits for
     * something else than a delivery meanwhile, such as the completion of its own publish, whose bytes are on the wire
     * while its writer is not resumed yet. A fetch passes the cancellation of its wait there, so that it learns of the
     * refusal at once, wherever it waits (review of #264). It must not suspend; what it throws is dropped.
     *
     * The -ERR names the subject and not the publish, as for requests ({@see refuseRequestsTo()}): every watch on the
     * subject is marked by it, whichever publish to the subject it answers, and the first such -ERR is the one recorded.
     * The name is matched as the -ERR gives it: one the client cannot match to the subject it published to - an
     * account's subject mapping (#259) - marks nothing, and the operation ends as it
     * would without the refusal.
     *
     * A sid that is watched already is watched afresh: its earlier watch ends, with the refusal it recorded and its
     * callback.
     *
     * @internal For the library's own operations; not part of the supported API.
     *
     * @param int $sid The operation's own reply inbox, which keys the watch.
     * @param string $subject The subject the operation publishes to.
     * @param (\Closure(): void)|null $onRefused Called once the refusal is recorded; must not suspend.
     */
    public function watchPublishRefusal(int $sid, string $subject, ?\Closure $onRefused = null): void
    {
        $this->unwatchPublishRefusal($sid);
        $watch = new PublishRefusalWatch($sid, $subject, $onRefused);
        $this->publishRefusalWatches[$sid] = $watch;
        $this->publishRefusalWatchesBySubject[$subject][$sid] = $watch;
    }

    /**
     * The server's -ERR text when it refused the publish watched for $sid ({@see watchPublishRefusal()}), or null while
     * it has not. Set by the dispatch of an -ERR, which another fiber's read can make while the caller waits.
     *
     * @internal For the library's own operations; not part of the supported API.
     */
    public function publishRefusalOf(int $sid): ?string
    {
        return ($this->publishRefusalWatches[$sid] ?? null)?->refusal;
    }

    /**
     * Ends the watch of {@see watchPublishRefusal()} for $sid, with the refusal it recorded, if any, and its callback.
     * Leaves nothing behind for an operation that has ended.
     *
     * @internal For the library's own operations; not part of the supported API.
     */
    public function unwatchPublishRefusal(int $sid): void
    {
        $watch = $this->publishRefusalWatches[$sid] ?? null;
        if ($watch === null) {
            return;
        }

        unset($this->publishRefusalWatches[$sid], $this->publishRefusalWatchesBySubject[$watch->subject][$sid]);
        if (($this->publishRefusalWatchesBySubject[$watch->subject] ?? null) === []) {
            unset($this->publishRefusalWatchesBySubject[$watch->subject]);
        }
    }

    /**
     * Delivers what an earlier or a concurrent read has queued for $sid and not reached, without reading, with the
     * rules an operation's read delivers it with ({@see deliverQueuedForOwnSid()}): for an operation about to end on
     * news that came in the same chunk as frames for its own subscription, such as a pull whose publish the server
     * refused ({@see watchPublishRefusal()}). The read that queued the chunk can be held up in an earlier
     * subscription's handler, which awaits, and the operation would otherwise release its subscription, and the
     * queued frames with it, before they reached its handler: a message, or a terminal status, the server sent ahead
     * of the -ERR (review of #264). Nothing when nothing is queued for $sid, when a delivery to $sid is under way
     * further up some fiber's stack (that one delivers it), or when the queue is a disconnect()'s to discard
     * ({@see leftoversBelongToAClose()}). An overflow or a handler failure of $sid is thrown, as an operation's read
     * throws it. A service's drain() answers its requests with it while the client drains (#453).
     *
     * @internal For the library's own operations; not part of the supported API.
     */
    public function deliverWhatIsQueuedFor(int $sid): void
    {
        $this->deliverQueuedForOwnSid(
            $sid,
            reportOverflows: !$this->options->slowConsumerErrorsFailOperations,
            reportHandlerFailures: !$this->options->handlerErrorsFailOperations,
        );
    }

    /**
     * Marks every watched publish to $subject as refused ({@see watchPublishRefusal()}), calls its callback and wakes
     * the operations reading for them. A watch on another subject, or one already refused, is left alone: the watches
     * to $subject not refused yet are one lookup ({@see $publishRefusalWatchesBySubject}, #291), and each refused one
     * leaves that list. Called from the dispatch of the -ERR, so it must not suspend.
     */
    private function refuseWatchedPublishesTo(string $subject, string $error): void
    {
        $refused = $this->publishRefusalWatchesBySubject[$subject] ?? [];
        unset($this->publishRefusalWatchesBySubject[$subject]);
        foreach ($refused as $watch) {
            $watch->refusal = $error;
            if ($watch->onRefused !== null) {
                try {
                    ($watch->onRefused)();
                } catch (\Throwable) {
                    // A throwing callback must never break frame dispatch.
                }
            }
            $this->wakeReadsWaitingFor($watch->sid);
        }
    }

    /**
     * The subject a "Permissions Violation for Publish to" -ERR names, or null for any other error. nats-server writes
     * it with Go's %q, so it is in double quotes, and decoded here ({@see decodeGoQuotedSubject()}) as %q writes it:
     * - `\\` and `\"`;
     * - `\a \b \f \n \r \t \v`;
     * - `\x` plus 2 lowercase hex digits for a byte below 0x20, for 0x7f, and for each byte that is not valid UTF-8;
     * - `\u` plus 4, or `\U` plus 8, lowercase hex digits for any other character Go does not count as printable;
     * - every other character as it is, an apostrophe included, although the whole text is in single quotes:
     *   -ERR 'Permissions Violation for Publish to "svc.o'brien"'.
     * A subject without the quotes, as a server could write it, ends at a space or a quote.
     */
    private static function subjectOfAPublishViolation(string $error): ?string
    {
        if (preg_match('/permissions violation for publish to "((?:[^"\\\\]|\\\\.)*)"/i', $error, $quoted) === 1) {
            return self::decodeGoQuotedSubject($quoted[1]);
        }

        return preg_match('/permissions violation for publish to ([^\s"\']+)/i', $error, $bare) === 1 ? $bare[1] : null;
    }

    /**
     * Undoes Go's %q quoting of a subject nats-server names in a -ERR ({@see subjectOfAPublishViolation()}), left to
     * right, in one pass. Decodes what %q wrote; it does not re-encode the published subject and compare, which would
     * need Go's table of printable runes, and that table changes with each Unicode version (U+0378 is unassigned
     * today, and Go already writes it as `\u0378`). Uses no mb_* function, IntlChar or iconv: none of them is required
     * by this package (composer.json), and a missing one would throw from inside the -ERR dispatch.
     */
    private static function decodeGoQuotedSubject(string $quoted): string
    {
        $decoded = preg_replace_callback(
            '/\\\\(?:x(?<byte>[0-9a-fA-F]{2})|u(?<bmp>[0-9a-fA-F]{4})|U(?<full>[0-9a-fA-F]{8})|(?<letter>[abfnrtv\\\\"]))/',
            static function (array $match): string {
                if ($match['byte'] !== null) {
                    return pack('C', (int) hexdec($match['byte']));
                }

                if ($match['bmp'] !== null) {
                    return self::utf8BytesOfCodePoint((int) hexdec($match['bmp']));
                }

                if ($match['full'] !== null) {
                    return self::utf8BytesOfCodePoint((int) hexdec($match['full']));
                }

                $letter = $match['letter'];
                if ($letter === null) {
                    // Unreachable: the regex matches a backslash followed by byte, bmp, full or letter, no other way.
                    // @codeCoverageIgnoreStart
                    return '';
                    // @codeCoverageIgnoreEnd
                }

                return match ($letter) {
                    'a' => "\x07",
                    'b' => "\x08",
                    'f' => "\x0c",
                    'n' => "\n",
                    'r' => "\r",
                    't' => "\t",
                    'v' => "\x0b",
                    default => $letter,
                };
            },
            $quoted,
            flags: PREG_UNMATCHED_AS_NULL,
        );

        return $decoded ?? $quoted;
    }

    /** The UTF-8 bytes of a Unicode code point, built with pack('C*', ...) rather than chr() or a mb_* function. */
    private static function utf8BytesOfCodePoint(int $codePoint): string
    {
        if ($codePoint < 0x80) {
            return pack('C', $codePoint);
        }

        if ($codePoint < 0x800) {
            return pack('C*', 0xC0 | ($codePoint >> 6), 0x80 | ($codePoint & 0x3F));
        }

        if ($codePoint < 0x10000) {
            return pack(
                'C*',
                0xE0 | ($codePoint >> 12),
                0x80 | (($codePoint >> 6) & 0x3F),
                0x80 | ($codePoint & 0x3F),
            );
        }

        return pack(
            'C*',
            0xF0 | ($codePoint >> 18),
            0x80 | (($codePoint >> 12) & 0x3F),
            0x80 | (($codePoint >> 6) & 0x3F),
            0x80 | ($codePoint & 0x3F),
        );
    }

    /**
     * The error of a request whose publish the server refused for lack of permission ({@see refuseRequestsTo()}),
     * carrying the server's text and naming the permission needed.
     */
    private function requestRefusedException(string $subject, string $error): PermissionViolationException
    {
        return new PermissionViolationException(
            'The server refused the request to "' . $subject . '": ' . trim($error, "' ") . '. No responder received it.'
            . ' Grant this connection\'s user permission to publish to "' . $subject . '".',
            subject: $subject,
        );
    }

    /**
     * Ends the waits of the requests waiting on the reply inbox, once the client has dropped it
     * ({@see dropUnconfirmedMux()}) or latched its rejection by permissions (#167): each request's wait ends, wherever
     * it waits - in a read, on the socket, behind another fiber's read or for a reconnect, or at its own wait for the
     * read slot while another fiber's read holds it - and the request looks again, as it does when its wake-up fires
     * with its reply (#180). The top of its loop then decides as it always did: a reply delivered by then is returned,
     * otherwise the request fails with {@see muxRejectedException()} or {@see muxDroppedException()}, and a
     * requestMany() with replies collected returns them.
     *
     * Each request's own wake-up fires with its own reply alone, so a request whose read was parked on the socket while
     * ANOTHER fiber's read met the -ERR used to notice the drop only with the server's next bytes or at its deadline.
     * The shape arose when that fiber's dispatch was held up ahead of the -ERR, with the read slot already free, by the
     * write of the PONG for a server PING in the same chunk. Since #488 a dispatch handles every frame of its chunk
     * before it waits for anything, so none is held up there any more. Called once the state the loops check has
     * changed, so that a woken request never looks and waits on: a wake-up fires once and stays fired, so every wait
     * the request makes after it ends at once, and the look after each must exit. The one state change a close undoes,
     * the rejection latch, is covered by the loops' exit on the close count ({@see $terminalCloses}). One the reply
     * fired already stays as it is, and with no request waiting there is nothing to fire.
     *
     * Not called at a terminal close ({@see releaseRuntimeState()}), where the waiters are dropped instead: nothing
     * waits on past the close, and each loop exits on the close count.
     */
    private function wakeMuxWaiters(): void
    {
        foreach ($this->muxRequests as $request) {
            $request->wake->cancel();
        }
    }

    /**
     * Mux subscription handler: routes one reply to the request that owns it, keyed on the suffix token
     * in the reply subject "<muxBase>.<token>". A reply whose token has no live waiter (the owning
     * request already completed / timed out / was cancelled, or it is a duplicate) is discarded - the
     * no-late-leak guard that replaces the per-request unknown-sid discard (#118).
     *
     * MUST NOT suspend: it runs inside drainPendingForSid()'s dequeue loop over the single mux sid, so
     * suspending here would stall every other reply behind the same-sid dispatch guard.
     */
    private function dispatchMuxReply(NatsMessage $message): void
    {
        $base = $this->muxBase;
        if ($base === null) {
            // Torn down (terminal close) between enqueue and drain.
            return;
        }

        $prefix = $base . '.';
        $subject = $message->subject;
        if (strncmp($subject, $prefix, strlen($prefix)) !== 0) {
            // Not addressed to this epoch's base (defensive; the server only delivers "<base>.*").
            return;
        }

        $token = substr($subject, strlen($prefix));
        $request = $this->muxRequests[$token] ?? null;
        if ($request === null) {
            // Late / duplicate / stale reply for a terminated request -> drop.
            return;
        }

        ($request->handler)($message);
    }

    /**
     * The clear, catchable error raised by request()/requestMany() once the mux reply-inbox
     * subscription has been permission-rejected (#167), replacing the pre-fix silent timeout. Names the
     * reply-inbox wildcard the account must be allowed to subscribe to.
     */
    private function muxRejectedException(?\Throwable $previous = null): ConnectionException
    {
        $wildcard = $this->options->inboxPrefix . '.>';

        return new ConnectionException(
            'request/reply is unavailable on this connection: the shared reply-inbox subscription "'
            . $this->options->inboxPrefix . '.<inbox>.*" was rejected by the server (permissions violation). '
            . 'Grant the account subscribe permission for the reply-inbox wildcard "' . $wildcard
            . '" to use request()/requestMany().',
            0,
            $previous,
        );
    }

    /**
     * The error of a request whose mux reply-inbox subscription the client dropped because the server may have
     * rejected it for the subscription limit ({@see dropUnconfirmedMux()}): no reply can come on it. Unlike the
     * permissions rejection of {@see muxRejectedException()} this is not latched, since a slot can free up. Typed for
     * the limit (#242), like the -ERR itself.
     */
    private function muxDroppedException(?\Throwable $previous = null): SubscriptionLimitException
    {
        return new SubscriptionLimitException(
            'request/reply failed: the server may have rejected the shared reply-inbox subscription "'
            . $this->options->inboxPrefix . '.<inbox>.*" because the connection is at its subscription limit '
            . '(maximum subscriptions exceeded). The next request subscribes it again.',
            0,
            $previous,
        );
    }

    /**
     * Throws when the mux subscription a request is about to be sent on is gone: released by a terminal close
     * while it was being set up, latched as rejected by permissions (#167), or dropped because the server may
     * have rejected it ({@see dropUnconfirmedMux()}). Or when the request's lifetime is over: the application
     * closed the connection, or the drain's delivery phase ended (#213); the request then fails as one made then
     * does, whether or not the close has released the connection's state yet.
     *
     * @param int $closes The {@see $terminalCloses} when the request began setting the mux up.
     * @param int $generation The {@see $muxGeneration} then.
     * @param DeferredCancellation $lifetime The request lifetime the request was made with ({@see $requestLifetime}).
     *
     * @phpstan-impure Reads state that reads in other fibers change while the request is suspended.
     */
    private function throwUnlessMuxInstalled(int $closes, int $generation, DeferredCancellation $lifetime): void
    {
        if ($lifetime->isCancelled()) {
            throw new ConnectionException('Connection is not open');
        }

        if ($this->terminalCloses !== $closes) {
            throw new ConnectionException('Connection was closed while the reply inbox was being set up');
        }

        if ($this->muxRejected) {
            throw $this->muxRejectedException();
        }

        if ($this->muxGeneration !== $generation) {
            throw $this->muxDroppedException();
        }
    }

    /**
     * Waits until the server is known to hold the mux subscription ({@see $muxConfirmed}), as a request does
     * before it is sent on a mux subscribed after the client dropped one ({@see $awaitMuxFence}). It reads the
     * way the request reads for its reply, except that its read returns without reading once the PONG that confirms
     * the mux is in, whichever fiber's read took it. When the server rejects the SUB again, the mux is dropped and the
     * request fails without being sent; when this read brought that -ERR, it is the previous exception instead
     * of being thrown, so it fails the request once and is not reported on top. The mux is checked before each read
     * as well as after it: another fiber's read can drop it during the pause after a read that returned without
     * reading, and a read started then would hold no fence, so no wake-up, and could run a reconnect inline past the
     * budget (#204).
     *
     * @throws CancelledException When $budget fires first.
     */
    private function awaitMuxConfirmation(Cancellation $budget, int $closes, int $generation, DeferredCancellation $lifetime): void
    {
        while (!$this->muxConfirmed) {
            // Another fiber may have dropped the inbox during the idle-read pause (#204).
            $this->throwUnlessMuxInstalled($closes, $generation, $lifetime);

            try {
                $read = $this->readChunk(
                    $budget,
                    $this->operationIsIssuedDuringRecovery(),
                    reportOverflows: !$this->options->slowConsumerErrorsFailOperations,
                    reportHandlerFailures: !$this->options->handlerErrorsFailOperations,
                    pongSlot: $this->muxFence,
                )->await();
            } catch (ConnectionException $readError) {
                // The -ERR that dropped the mux becomes the previous exception of the dropped-inbox error, unless the
                // connection ended meanwhile: then the read's own error says best why.
                if ($this->terminalCloses === $closes && $this->muxGeneration !== $generation) {
                    throw $this->muxDroppedException($readError);
                }

                throw $readError;
            }

            $this->throwUnlessMuxInstalled($closes, $generation, $lifetime);

            if (!$read->consumedBytes) {
                delay(0.001, cancellation: $budget);
            }
        }
    }

    /**
     * The error a request reports when its budget ran out before the request could be sent: the
     * caller's own cancellation surfaces as CancelledException (as in the reply wait), the end of the request's
     * lifetime - the application closed the connection, or the drain's delivery phase is over (#213) - as the
     * connection's "Connection is not open", and anything else as a timeout naming the subject and what the request
     * was still $waitingFor.
     */
    private function requestNotSentFailure(string $subject, ?Cancellation $cancellation, DeferredCancellation $lifetime, string $waitingFor): \Throwable
    {
        if ($cancellation !== null && $cancellation->isRequested()) {
            return new CancelledException();
        }

        if ($lifetime->isCancelled()) {
            return new ConnectionException('Connection is not open');
        }

        return new TimeoutException('Request timed out for subject ' . $subject . ' while waiting for ' . $waitingFor);
    }

    /**
     * The part of {@see requestInternal()}/{@see requestManyInternal()} before the publish: wait for an
     * in-flight reconnect, then make sure the mux reply inbox exists - both within the request's budget.
     * After the client dropped a mux the server may have rejected, it also waits for the new one to be
     * confirmed, so that a request whose inbox the server rejects again is not sent.
     *
     * A drain() takes requests while it delivers (#213): a handler it runs may ack with ackSync(), publish to
     * JetStream or read Key/Value, the reply inbox kept subscribed for them and set up if the connection has none
     * yet. A request whose set-up a drain() overtook goes on while that drain still delivers, and fails without
     * being sent once its delivery phase is over, since the drain then releases the inbox.
     *
     * @param Cancellation $budget What the request waits with: its timeout, its caller's cancellation and $lifetime.
     * @param DeferredCancellation $lifetime The request lifetime of the connection the request was made on
     *        ({@see $requestLifetime}).
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @return int The {@see $muxGeneration} the request is sent on: when it changes, the mux was dropped.
     */
    private function prepareRequest(string $subject, Cancellation $budget, ?Cancellation $cancellation, DeferredCancellation $lifetime, bool $issuedDuringRecovery): int
    {
        if (!$this->isUsableForOperations(false, duringDrainDelivery: true)) {
            try {
                $this->awaitOpenConnection($budget, $issuedDuringRecovery, duringDrainDelivery: true);
            } catch (CancelledException) {
                throw $this->requestNotSentFailure($subject, $cancellation, $lifetime, 'the connection to be re-established');
            }
        }

        if ($this->muxRejected) {
            throw $this->muxRejectedException();
        }

        $closes = $this->terminalCloses;
        $generation = $this->muxGeneration;
        try {
            $this->ensureMuxInbox($budget, $issuedDuringRecovery);
            // The server can answer the SUB before this request resumes from writing it, or from joining the
            // fiber that writes it.
            $this->throwUnlessMuxInstalled($closes, $generation, $lifetime);

            if ($this->awaitMuxFence) {
                $this->awaitMuxConfirmation($budget, $closes, $generation, $lifetime);
            }
        } catch (CancelledException) {
            throw $this->requestNotSentFailure($subject, $cancellation, $lifetime, 'the reply inbox to be set up');
        }

        // A drain() that began while the request set the inbox up, or waited for the server to take it, has ended its
        // delivery phase meanwhile: it releases the inbox, and no reply can come. The request fails as one issued then
        // does, without being sent.
        if ($this->state === ConnectionState::Draining && !$this->drainStillDelivers()) {
            throw new ConnectionException('Connection is not open');
        }

        return $generation;
    }

    /**
     * Sends a request within its existing budget, with at most one recover-and-retry (#215).
     * Requests never enter the ordinary publish reconnect buffer: they wait for Open, then recheck
     * their deadline and reply inbox immediately before each transport write.
     *
     * A transport may suspend inline before write() returns its Future. Each attempt therefore runs
     * in its own fiber, and the request bounds its wait for that fiber. An already-started write is
     * uncancellable and may finish after expiry; no new write starts after expiry. A late failure can
     * still repair the connection independently, but cannot retry the abandoned request.
     *
     * A request goes out on a connection a drain() holds while that drain still delivers, checked in the step that
     * writes it, as the deadline and the reply inbox are (#213): a writer that first runs once the delivery phase is
     * over writes nothing.
     *
     * @param array<string,string>|null $headers
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @return int|null The {@see $connectionGeneration} of the connection the frame went out on.
     */
    private function publishRequestWithin(
        string $subject,
        string $payload,
        ?array $headers,
        string $replyTo,
        Cancellation $budget,
        ?Cancellation $cancellation,
        DeferredCancellation $lifetime,
        bool $issuedDuringRecovery,
        int $closes,
        int $muxGeneration,
    ): ?int {
        $frame = $this->encodePublishFrame($subject, $payload, $headers, $replyTo);
        try {
            return $this->publishFrameWithin(
                static fn(): array => [$frame, $payload],
                $budget,
                $issuedDuringRecovery,
                function () use ($closes, $muxGeneration, $lifetime): void {
                    $this->throwUnlessMuxInstalled($closes, $muxGeneration, $lifetime);
                },
                duringDrainDelivery: true,
            );
        } catch (CancelledException) {
            throw $this->requestNotSentFailure($subject, $cancellation, $lifetime, 'the request to be sent');
        }
    }

    /**
     * @internal Publishes a batch request without reconnect buffering. The callbacks must not suspend.
     * @param \Closure():?string $payload Null means replies already establish that no further send is needed.
     * @param \Closure():void $beforeWrite Checks the operation's recorded inbox rejection before every attempt.
     * @return Future<void>
     */
    public function publishWithin(string $subject, \Closure $payload, string $replyTo, int $replySid, Cancellation $budget, \Closure $beforeWrite): Future
    {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $payload, $replyTo, $replySid, $budget, $beforeWrite, $issuedDuringRecovery): void {
            try {
                $this->publishFrameWithin(
                    function () use ($subject, $payload, $replyTo): ?array {
                        $body = $payload();

                        return $body === null ? null : [$this->encodePublishFrame($subject, $body, null, $replyTo), $body];
                    },
                    $budget,
                    $issuedDuringRecovery,
                    function () use ($replySid, $beforeWrite): void {
                        $beforeWrite();
                        if (!isset($this->subscriptionMeta[$replySid])) {
                            throw new ConnectionException('Connection was closed while the reply inbox was being set up');
                        }
                    },
                );
            } catch (CancelledException $error) {
                throw new TimeoutException('Batch request timed out before publication completed', 0, $error);
            }
        });
    }

    /**
     * When the write on the connection that follows a failed one fails too, it fails with what
     * {@see secondWriteFailure()} returns (#471).
     *
     * @param \Closure():?array{string,string} $makeFrame
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param \Closure():void $guard
     * @param bool $duringDrainDelivery Whether the frame may go out on a connection a drain() holds while that drain
     *        still delivers (a request's, #213). A write that fails on such a connection is not retried: close-intent
     *        forbids the reconnect, and {@see recoverAfterFailedWrite()} fails it, the drain closing the connection.
     * @return int|null The {@see $connectionGeneration} of the connection the frame went out on, or null when
     *         $makeFrame had nothing to send.
     */
    private function publishFrameWithin(\Closure $makeFrame, Cancellation $budget, bool $issuedDuringRecovery, \Closure $guard, bool $duringDrainDelivery = false): ?int
    {
        /** @var int|null $sentOn Set by the write below once the frame is on the wire. */
        $sentOn = null;
        for ($attempt = 0; ; $attempt++) {
            $budget->throwIfRequested();
            $write = async(function () use ($makeFrame, $budget, $issuedDuringRecovery, $guard, $duringDrainDelivery, &$sentOn): ?array {
                $budget->throwIfRequested();
                $this->awaitOpenConnection($budget, $issuedDuringRecovery, duringDrainDelivery: $duringDrainDelivery);
                $budget->throwIfRequested();
                $guard();
                $encoded = $makeFrame();
                if ($encoded === null) {
                    return null;
                }
                [$frame, $payload] = $encoded;
                $budget->throwIfRequested();
                $generation = $this->connectionGeneration;

                try {
                    $this->failIfThePeerHasClosed();
                    $this->transport->write($frame)->await();
                } catch (\Throwable $writeError) {
                    if ($budget->isRequested()) {
                        async(function () use ($generation, $writeError): void {
                            $this->recoverConnection(failedGeneration: $generation, cause: $writeError);
                        })->ignore();
                    }

                    return [$generation, $writeError];
                }

                $this->recordOutbound($payload);
                $sentOn = $generation;

                return null;
            });
            $write->ignore();
            $failure = $write->await($budget);
            if ($failure === null) {
                return $sentOn;
            }

            [$generation, $writeError] = $failure;
            if ($attempt === 1) {
                throw $this->secondWriteFailure($generation, $writeError);
            }

            $this->recoverAfterFailedWrite($generation, $writeError, $budget, $issuedDuringRecovery, $duringDrainDelivery);
        }
    }

    /**
     * Executes request/reply flow using plain publish or header publish variants.
     *
     * One budget covers the whole request: the wait for an in-flight reconnect
     * ({@see NatsOptions::$waitForReconnect}), the mux inbox set-up, the publish and the wait for the
     * reply all draw on the deadline started here. The publish wait includes inline transport
     * backpressure and recovery from its own failed write; no retry starts after the budget expires.
     * Every one of those waits also ends with the request lifetime of the connection ({@see $requestLifetime},
     * #213): a disconnect(), or the end of a drain()'s delivery phase, ends the request with "Connection is not
     * open" wherever it waits, unless its reply is in already.
     *
     * @param array<string,string>|null $headers
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @param (\Closure(NatsMessage):bool)|null $isInterimReply Given for a request that writes its frame once more when
     *        the connection it went out on is replaced before its reply came ({@see requestResendingOnReconnect()},
     *        #249): whether a reply that comes once the frame went out again leaves the request waiting.
     */
    private function requestInternal(
        string $subject,
        string $payload,
        ?array $headers,
        ?int $timeoutMs,
        ?Cancellation $cancellation,
        bool $issuedDuringRecovery = false,
        ?\Closure $isInterimReply = null,
    ): NatsMessage {
        $deadlineMs = $timeoutMs ?? $this->options->requestTimeoutMs;
        if ($deadlineMs <= 0) {
            throw new TimeoutException('Request timeout must be greater than zero');
        }

        // Taken before the request's first wait, so that the close it belongs to ends every one of them.
        $lifetime = $this->requestLifetime;
        $timeoutCancellation = new TimeoutCancellation($deadlineMs / 1000);
        $waitCancellation = $cancellation === null
            ? new CompositeCancellation($timeoutCancellation, $lifetime->getCancellation())
            : new CompositeCancellation($cancellation, $timeoutCancellation, $lifetime->getCancellation());

        $muxGeneration = $this->prepareRequest($subject, $waitCancellation, $cancellation, $lifetime, $issuedDuringRecovery);
        // The connection the request is sent on: a terminal close while the reply is awaited ends the request at its
        // next look ({@see $terminalCloses}).
        $closes = $this->terminalCloses;
        $token = $this->newMuxToken();
        $replyTo = $this->muxBase . '.' . $token;

        /** @var DeferredFuture<NatsMessage> $deferred */
        $deferred = new DeferredFuture();
        // Set by the handler when the reply is delivered. The wait loop checks this rather than
        // $deferred->isComplete() so a reply delivered in the same tick the deadline fires is
        // returned instead of being discarded as a spurious timeout.
        $replyReceived = false;
        // Fired with the reply: this request's read ends without reading, wherever it waits then, since the reply is
        // all it waits for. The reply can come in another fiber's delivery still under way, or in a reconnect's
        // (#174). Not a delivery to the reply inbox, which every request shares: that would end every request's read
        // at each reply. The connection fires it as well when it drops or rejects the inbox, on which no reply can
        // come then (#180): the checks below find that out.
        $replyArrived = new DeferredCancellation();
        // What the request waits with while it is parked behind another fiber's read, below: its budget and its
        // wake-up, so that a drop of the inbox ends that wait as it ends a read (#180).
        $parkedWith = new CompositeCancellation($waitCancellation, $replyArrived->getCancellation());
        // A request that writes its frame once more when the connection it went out on is replaced before its reply came
        // (#249). With waiting for a reconnect disabled, a request whose read notices the lost connection still fails at
        // once, before it gets to look again; with reconnect off nothing replaces the connection.
        $resendable = $isInterimReply !== null;
        // Whether the frame is going out, or went out, a second time: once per request at most, and from then on a reply
        // that $isInterimReply recognises leaves the request waiting.
        /** @var bool $resent Shared with the waiter below, by reference; set by the loop. */
        $resent = false;

        // Registered by token on the shared mux inbox instead of a fresh per-request SUB (#118). The
        // handler body is unchanged and idempotent: a coalesced duplicate arriving in the same drain
        // batch (before the finally removes the waiter) is ignored by the isComplete() guard.
        $request = $this->registerMuxWaiter($token, static function (NatsMessage $message) use ($deferred, &$replyReceived, $replyArrived, &$resent, $isInterimReply): void {
            // The server's answer to the frame written again can be that the first frame is still being processed
            // (#249): not the outcome, which the reply to the first frame brings, to the same reply subject.
            if ($deferred->isComplete() || ($resent && $isInterimReply !== null && $isInterimReply($message))) {
                return;
            }

            $deferred->complete($message);
            $replyReceived = true;
            $replyArrived->cancel();
        }, $replyArrived, $subject);

        try {
            $sentOn = $this->publishRequestWithin($subject, $payload, $headers, $replyTo, $waitCancellation, $cancellation, $lifetime, $issuedDuringRecovery, $closes, $muxGeneration);

            while (true) {
                // Completion is checked BEFORE the deadline so a reply delivered in the same tick the
                // deadline fires (by this loop's read or a concurrent heartbeat read) is returned
                // rather than discarded as a spurious timeout.
                if ($replyReceived) {
                    break;
                }

                // The connection closed for good while the request waited - a disconnect() or a drain(), from an
                // error listener as well, or a recovery that gave up: nothing more comes on it. A read still waiting
                // fails the same way on its own; this is the exit of a request whose wake-up fired, since the close
                // also reset the rejection latch below: woken by a rejection the close followed at once, it would
                // otherwise look every millisecond until its deadline (#180). The application's close ends the request
                // as it begins, wherever it waits ({@see $requestLifetime}, #213): a disconnect() under way, or a
                // drain() whose delivery phase is over, its deadline report and the close of the transport still to
                // come, whose reply would come too late.
                if ($this->terminalCloses !== $closes || $lifetime->isCancelled()) {
                    throw new ConnectionException('Connection is not open');
                }

                // The server refused the request's publish for lack of permission: no responder got it, so no reply
                // can come ({@see refuseRequestsTo()}).
                if ($request->refusal !== null) {
                    throw $this->requestRefusedException($subject, $request->refusal);
                }

                // The mux reply inbox was permission-rejected mid-flight (the async -ERR was just read);
                // no reply can arrive on it, so fail fast with the clear error rather than waiting out
                // the deadline (#167).
                if ($this->muxRejected) {
                    throw $this->muxRejectedException();
                }

                // The client dropped the mux reply inbox the request was sent on, since the server may have
                // rejected it: no reply can arrive on it.
                if ($this->muxGeneration !== $muxGeneration) {
                    throw $this->muxDroppedException();
                }

                if ($waitCancellation->isRequested()) {
                    if ($cancellation !== null && $cancellation->isRequested()) {
                        throw new CancelledException();
                    }

                    throw new TimeoutException('Request timed out for subject ' . $subject);
                }

                // The connection the frame went out on was replaced before the reply came (#249): when the server that
                // took the frame went down with it, no reply can come any more. The frame goes out once more on the new
                // connection, within the request's budget, and whichever reply comes first ends the request; a second
                // replacement after that write writes nothing more. The request gets here as soon as the reconnect is
                // over: a read on the lost socket fails and frees the read slot, and an operation's read that waited
                // for a reconnect returns without reading ({@see readChunk()}). While the new connection is not open
                // yet, the read below waits for it.
                if ($resendable && !$resent && $sentOn !== null && $this->connectionGeneration !== $sentOn
                    && $this->isUsableForOperations(false, duringDrainDelivery: true)
                ) {
                    $resent = true;
                    $this->resendRequest(
                        $subject,
                        $payload,
                        $headers,
                        $replyTo,
                        $waitCancellation,
                        $cancellation,
                        $lifetime,
                        $issuedDuringRecovery,
                        $closes,
                        $muxGeneration,
                        $sentOn,
                    );

                    continue;
                }

                if ($this->readInProgress) {
                    // Another fiber owns the socket read. Park on our reply or the read slot
                    // freeing instead of re-polling on a 1ms timer: N concurrent requests used to
                    // burn O(N x 1000/s) wakeups, each allocating a Future (#135). The slot future
                    // is captured before the re-check inside awaitFirst, so a release between the
                    // flag check and the await completes it immediately - no lost wakeup. The wake-up
                    // ends this wait too (#180): the inbox can be dropped under a request parked here,
                    // by the dispatch of that other read, and the slot is released only when it ends.
                    try {
                        awaitFirst([$deferred->getFuture(), $this->readSlotReleased->getFuture()], $parkedWith);
                    } catch (CancelledException) {
                        // Deadline, external cancellation or the wake-up while parked; the top-of-loop
                        // checks return the reply delivered in the same tick or throw.
                    }

                    continue;
                }

                try {
                    $read = $this->operationRead($waitCancellation, null, false, $replyArrived->getCancellation())->await();
                } catch (CancelledException $e) {
                    if ($cancellation !== null && $cancellation->isRequested()) {
                        throw $e;
                    }

                    // The deadline fired during the read. Loop once more: the top-of-loop check
                    // returns the reply if it was delivered in the same tick, otherwise the deadline
                    // check there throws the timeout.
                    continue;
                } catch (ConnectionException $e) {
                    // A PONG the socket would not take says the connection is lost, not that the request failed
                    // (#470): the request looks again when its reply came in the same read, or when its frame can
                    // still go out once more. Not after a fatal -ERR, which can be the server's answer to that frame.
                    // And a drain's PONG does not end the connection: no reconnect follows to send the frame on.
                    $mayGoOutAgain = $resendable && !$resent && $this->options->waitForReconnect
                        && $this->frameFailureEndsConnection($e) && $this->terminalCloses === $closes;
                    if (!isset($this->failedPongs[$e]) || !($deferred->isComplete() || $mayGoOutAgain)) {
                        throw $e;
                    }

                    // Nothing throws it now: reported, as a connection lost at a read's EOF is.
                    $this->emitErrorSafely($e);

                    continue;
                }

                if (!$read->consumedBytes) {
                    // No data available from transport (genuinely idle read); yield to avoid a tight
                    // spin. A read that consumed bytes but did not complete the reply frame yet loops
                    // immediately - the rest is already buffered, so no 1 ms sleep per chunk (#119).
                    delay(0.001);
                }
            }

            $response = $deferred->getFuture()->await();

            if ($this->isNoRespondersStatus($response)) {
                throw new NatsException('No responders for subject ' . $subject);
            }

            return $response;
        } finally {
            $this->removeMuxWaiter($token);
        }
    }

    /**
     * Writes a request's frame once more, on the connection that replaced the one its first write went out on (#249),
     * with the checks of the first write ({@see publishRequestWithin()}) and within the request's budget, and logs it:
     * the subject and the generations of both connections, never the payload. A reply that came in the meantime makes
     * the second copy redundant, not harmful: the Nats-Msg-Id is what makes it safe, and the reply to it finds no
     * waiter once the request has returned.
     *
     * A write that does not happen does not end the request: it looks again, and ends as it would have without it - with
     * the reply to the first frame, at its deadline, with the close of the connection or the drop of the reply inbox.
     * A failure the budget does not explain, a write that failed again after its recovery say, is logged as a warning.
     *
     * @param array<string,string>|null $headers
     * @param int $sentOn The {@see $connectionGeneration} the first write went out on.
     */
    private function resendRequest(
        string $subject,
        string $payload,
        ?array $headers,
        string $replyTo,
        Cancellation $budget,
        ?Cancellation $cancellation,
        DeferredCancellation $lifetime,
        bool $issuedDuringRecovery,
        int $closes,
        int $muxGeneration,
        int $sentOn,
    ): void {
        try {
            $resentOn = $this->publishRequestWithin($subject, $payload, $headers, $replyTo, $budget, $cancellation, $lifetime, $issuedDuringRecovery, $closes, $muxGeneration);
        } catch (\Throwable $failure) {
            if (!$budget->isRequested()) {
                $this->logSafely('warning', 'NATS request could not be sent again on the new connection', [
                    'subject' => $subject,
                    'previousGeneration' => $sentOn,
                    'exception' => $failure,
                ]);
            }

            return;
        }

        if ($resentOn !== null) {
            $this->logSafely('info', 'NATS request sent again on the new connection', [
                'subject' => $subject,
                'generation' => $resentOn,
                'previousGeneration' => $sentOn,
            ]);
        }
    }

    /**
     * Logs through the configured logger, swallowing what a throwing logger throws: a log line must not change the
     * outcome of the operation it describes.
     *
     * @param array<string,mixed> $context
     */
    private function logSafely(string $level, string $message, array $context): void
    {
        try {
            $this->logger->log($level, $message, $context);
        } catch (\Throwable) {
            // Swallowed: see above.
        }
    }

    /**
     * Sends a single request and collects MULTIPLE replies (scatter-gather), terminating on the
     * first of: {@see $maxResponses} collected, a no-responders (503) sentinel, the per-message
     * stall interval elapsing, or the total timeout.
     *
     * While a reconnect is in flight it first waits for it within the total timeout
     * ({@see NatsOptions::$waitForReconnect}); a budget that runs out before the request could be
     * sent surfaces as TimeoutException rather than an empty collection.
     *
     * @param array<string,string>|null $headers Optional request headers (null = plain PUB).
     * @param int|null $maxResponses Stop after this many replies (null = unbounded, bounded only by time).
     * @param int|null $totalTimeoutMs Overall budget in ms (null = the configured request timeout).
     * @param int|null $stallMs If set, stop once this long passes after the most recent reply.
     * @param Cancellation|null $cancellation Optional external cancellation token.
     * @return Future<list<NatsMessage>>
     */
    public function requestMany(
        string $subject,
        string $payload,
        ?array $headers = null,
        ?int $maxResponses = null,
        ?int $totalTimeoutMs = null,
        ?int $stallMs = null,
        ?Cancellation $cancellation = null,
    ): Future {
        $issuedDuringRecovery = $this->operationIsIssuedDuringRecovery();

        return async(function () use ($subject, $payload, $headers, $maxResponses, $totalTimeoutMs, $stallMs, $cancellation, $issuedDuringRecovery): array {
            // Cached: request targets repeat (unlike the per-request inbox, which is validated
            // uncached as publish()'s replyTo).
            $this->validateSubjectCached($subject);

            if ($maxResponses !== null && $maxResponses < 1) {
                throw new \InvalidArgumentException('maxResponses must be at least 1 when provided');
            }
            if ($stallMs !== null && $stallMs <= 0) {
                throw new \InvalidArgumentException('stallMs must be greater than zero when provided');
            }

            return $this->requestManyInternal($subject, $payload, $headers, $maxResponses, $totalTimeoutMs, $stallMs, $cancellation, $issuedDuringRecovery);
        });
    }

    /**
     * Executes the scatter-gather collection loop.
     *
     * The total timeout is one budget started here, shared by the wait for an in-flight reconnect, the
     * mux inbox set-up, the publish and the collection. Every one of those waits also ends with the request lifetime
     * of the connection ({@see $requestLifetime}, #213), as a terminal close ends the collection: what was collected
     * is returned, and nothing collected fails with "Connection is not open".
     *
     * @param array<string,string>|null $headers
     * @param bool $issuedDuringRecovery Whether the operation was issued inside the active recovery fiber.
     * @return list<NatsMessage>
     */
    private function requestManyInternal(
        string $subject,
        string $payload,
        ?array $headers,
        ?int $maxResponses,
        ?int $totalTimeoutMs,
        ?int $stallMs,
        ?Cancellation $cancellation,
        bool $issuedDuringRecovery = false,
    ): array {
        $totalMs = $totalTimeoutMs ?? $this->options->requestTimeoutMs;
        if ($totalMs <= 0) {
            throw new TimeoutException('Request timeout must be greater than zero');
        }

        $deadline = $this->monotonicSeconds() + $totalMs / 1000;
        // As in requestInternal(): taken before the first wait.
        $lifetime = $this->requestLifetime;
        $totalCancellation = new TimeoutCancellation($totalMs / 1000);
        $waitCancellation = $cancellation === null
            ? new CompositeCancellation($totalCancellation, $lifetime->getCancellation())
            : new CompositeCancellation($cancellation, $totalCancellation, $lifetime->getCancellation());

        $muxGeneration = $this->prepareRequest($subject, $waitCancellation, $cancellation, $lifetime, $issuedDuringRecovery);
        // As in requestInternal(): a terminal close while replies are awaited ends the collection at its next look.
        $closes = $this->terminalCloses;
        $token = $this->newMuxToken();
        $replyTo = $this->muxBase . '.' . $token;

        /** @var list<NatsMessage> $messages */
        $messages = [];
        $lastAt = null;
        $noResponders = false;

        // Rotated on every delivery so a waiter parked behind another fiber's read wakes to
        // re-evaluate its termination conditions (count/stall/no-responders) (#135).
        /** @var DeferredFuture<null> $replyTick */
        $replyTick = new DeferredFuture();
        $replyTick->getFuture()->ignore();
        // Rotated with the tick, for the read: the read in flight ends without reading at each delivery, wherever it
        // waits then, as request()'s does on its reply (#174). The one registered with the waiter is the current one,
        // which the connection fires when it drops or rejects the inbox (#180): the checks below find that out.
        $replyWake = new DeferredCancellation();

        // Registered by token on the shared mux inbox instead of a fresh per-request SUB (#118); the
        // collector body (incl. the #160 cap and #135 tick rotation) is unchanged.
        $request = $this->registerMuxWaiter($token, function (NatsMessage $message) use (&$messages, &$lastAt, &$noResponders, &$replyTick, &$replyWake, $maxResponses, $token): void {
            // Any message on this request's inbox, a 503 included, is proof that its one publish got through: an
            // -ERR for the subject names a publish, and this one was not refused, so it answered another. Take the
            // request off the list refuseRequestsTo() looks up by subject, so a later -ERR for it cannot mark this
            // request any more, and drop any mark already set by an -ERR read ahead of this message in the same chunk
            // (#258).
            $this->confirmMuxPublish($token);

            if ($this->isNoRespondersStatus($message)) {
                // The server's 503 sentinel: no service is listening. Stop immediately with whatever
                // (typically nothing) was collected.
                $noResponders = true;
            } elseif ($maxResponses === null || count($messages) < $maxResponses) {
                // Cap the collection here, not only in the wait loop below: replies coalesced into a
                // single chunk are ALL dispatched to this collector before the loop regains control,
                // so an unconditional append could return more than maxResponses. Extra replies past
                // the cap are dropped here (the loop breaks on count >= maxResponses regardless) (#160).
                $messages[] = $message;
                $lastAt = $this->monotonicSeconds();
            }

            $tick = $replyTick;
            $replyTick = new DeferredFuture();
            $replyTick->getFuture()->ignore();
            $tick->complete();

            $wake = $replyWake;
            $replyWake = new DeferredCancellation();
            $this->renewMuxWake($token, $replyWake);
            $wake->cancel();
        }, $replyWake, $subject);

        try {
            $this->publishRequestWithin($subject, $payload, $headers, $replyTo, $waitCancellation, $cancellation, $lifetime, $issuedDuringRecovery, $closes, $muxGeneration);

            while (true) {
                // The connection closed for good while replies were awaited (see requestInternal()): what was
                // collected is returned, as below for a rejection, and nothing collected fails with the closed
                // connection. The exit of a collection whose wake-up fired right before a close that reset the
                // rejection latch (#180). So does the application's close as it begins (#213).
                if ($this->terminalCloses !== $closes || $lifetime->isCancelled()) {
                    if ($messages !== []) {
                        break;
                    }

                    throw new ConnectionException('Connection is not open');
                }

                // The server refused the request's publish for lack of permission ({@see refuseRequestsTo()}). The
                // waiter above takes this request off $muxRequestsBySubject at its first reply (#258), so this mark can
                // only be set while nothing has been collected yet; unlike the close/rejection checks around it, this
                // one never returns what was collected.
                if ($request->refusal !== null) {
                    throw $this->requestRefusedException($subject, $request->refusal);
                }

                // The mux reply inbox was permission-rejected (the async -ERR was just read); no further
                // reply can arrive. Return whatever this scatter-gather has already collected rather than
                // discarding it; the clear permission error surfaces only when nothing was collected -
                // e.g. a rejection at first use, or a reconnect re-SUB rejected mid-collection (#167/review).
                if ($this->muxRejected) {
                    if ($messages !== []) {
                        break;
                    }

                    throw $this->muxRejectedException();
                }

                // The client dropped the mux reply inbox, since the server may have rejected it (a reconnect's
                // replay of it, once replies were coming in): likewise no further reply can arrive.
                if ($this->muxGeneration !== $muxGeneration) {
                    if ($messages !== []) {
                        break;
                    }

                    throw $this->muxDroppedException();
                }

                if ($noResponders) {
                    break;
                }

                if ($maxResponses !== null && count($messages) >= $maxResponses) {
                    break;
                }

                $now = $this->monotonicSeconds();

                // Stall: stop once the gap since the last reply exceeds the configured interval.
                if ($stallMs !== null && $lastAt !== null && ($now - $lastAt) * 1000 >= $stallMs) {
                    break;
                }

                $remainingTotal = $deadline - $now;
                if ($remainingTotal <= 0 || $waitCancellation->isRequested()) {
                    if ($cancellation !== null && $cancellation->isRequested()) {
                        throw new CancelledException();
                    }

                    break;
                }

                // Wake at the earlier of the total deadline and the next stall checkpoint, so the
                // stall interval is honored even while the socket is idle.
                $slice = $remainingTotal;
                if ($stallMs !== null && $lastAt !== null) {
                    $slice = min($slice, $stallMs / 1000 - ($now - $lastAt));
                }
                $sliceCancellation = new CompositeCancellation(
                    $waitCancellation,
                    new TimeoutCancellation(max(0.001, $slice)),
                );

                if ($this->readInProgress) {
                    // Another fiber owns the socket read: park on the next delivery or the read
                    // slot freeing, bounded by the same slice so stall/total still fire (#135), and
                    // ended by the current wake-up as a read is, should the inbox be dropped under a
                    // collection parked here (#180).
                    try {
                        awaitFirst(
                            [$replyTick->getFuture(), $this->readSlotReleased->getFuture()],
                            new CompositeCancellation($sliceCancellation, $replyWake->getCancellation()),
                        );
                    } catch (CancelledException) {
                        // Slice/total deadline or the wake-up while parked; loop re-evaluates at the top.
                    }

                    continue;
                }

                try {
                    $read = $this->operationRead($sliceCancellation, null, false, $replyWake->getCancellation())->await();
                } catch (CancelledException $e) {
                    if ($cancellation !== null && $cancellation->isRequested()) {
                        throw $e;
                    }

                    // Slice or total deadline fired during the read; loop to re-evaluate the
                    // termination conditions (stall/total) at the top.
                    continue;
                } catch (ConnectionException $e) {
                    // The read failed with the connection going: lost, with waiting for a reconnect disabled (#178),
                    // closed with reconnect off, or ended by
                    // a reconnect that gave up or by a fatal -ERR. What was collected is returned, as for a close
                    // above; nothing collected fails with it. So is it after a fatal -ERR whose reconnect has reopened
                    // the connection by now (#196): the failure ended the connection, whatever the reconnect did since,
                    // and the replies came on it. A failure that leaves the connection open still fails the collection:
                    // a full queue, a handler's own, an -ERR the server keeps the connection open for.
                    if ($messages === [] || ($this->state === ConnectionState::Open && !$this->frameFailureEndsConnection($e))) {
                        throw $e;
                    }

                    break;
                }

                if (!$read->consumedBytes) {
                    // Genuinely idle read: yield to avoid a tight spin. A read that consumed bytes but
                    // completed no reply frame yet loops immediately - the rest of a chunked reply is
                    // already buffered, so no 1 ms sleep is paid per partial chunk (#119).
                    delay(0.001);
                }
            }

            return $messages;
        } finally {
            $this->removeMuxWaiter($token);
        }
    }

    /**
     * Checks whether a response message carries a 503 No Responders status.
     */
    private function isNoRespondersStatus(NatsMessage $message): bool
    {
        if ($message->rawHeaders === null) {
            return false;
        }

        $firstLine = explode("\r\n", $message->rawHeaders, 2)[0];
        if ($firstLine === '') {
            return false;
        }

        // Status line format: "NATS/1.0 503" or "NATS/1.0 503 No Responders".
        return (bool) preg_match('/^NATS\/1\.0\s+503\b/', $firstLine);
    }

    /**
     * Determines whether the connection must be upgraded to TLS, based on the configured options
     * (explicit {@see NatsOptions::$tlsRequired} or a supplied {@see NatsOptions::$tlsContext}), the
     * server URL scheme, and the server's advertised TLS requirement.
     *
     * A configured `tlsContext` implies TLS-required (per its documented contract): without this, a
     * `tlsContext`-only configuration over a `nats://` DSN to a server that does not advertise
     * `tls_required` would skip the upgrade and write CONNECT (credentials) in cleartext.
     */
    private function requiresTls(string $server, ServerInfo $serverInfo): bool
    {
        return $this->options->tlsRequired
            || $this->options->tlsContext !== null
            || str_starts_with($server, 'tls://')
            || $serverInfo->tlsRequired;
    }

    /**
     * Normalizes NATS DSN scheme to the transport-compatible scheme.
     */
    private function normalizeDsn(string $server): string
    {
        // Strip URL-embedded credentials (user:pass@ / token@): they are applied to the CONNECT
        // payload (see extractUrlCredentials()), not dialed by the socket transport.
        $stripped = preg_replace('#^([a-z][a-z0-9+.\-]*://)[^@/]*@#i', '$1', $server);
        $server = $stripped ?? $server;

        $normalized = preg_replace('#^nats://#', 'tcp://', $server);
        if ($normalized === null) {
            throw new ConnectionException('Invalid server DSN');
        }

        return $normalized;
    }

    /**
     * Extracts credentials embedded in a server URL's userinfo (#37): `user:pass@host` yields a
     * user/password pair, a single `token@host` component yields a token. Returns an empty array when
     * the URL carries no credentials.
     *
     * @return array{user?:string,pass?:string,token?:string}
     */
    private function extractUrlCredentials(string $server): array
    {
        $user = parse_url($server, PHP_URL_USER);
        if (!is_string($user) || $user === '') {
            return [];
        }

        $user = rawurldecode($user);
        $pass = parse_url($server, PHP_URL_PASS);
        if (is_string($pass) && $pass !== '') {
            return ['user' => $user, 'pass' => rawurldecode($pass)];
        }

        // A lone userinfo component (no password) is a token.
        return ['token' => $user];
    }

    /**
     * Dials $dsn so that a close stops the dial ({@see setCloseIntent()}), when the transport can stop it: a
     * close no longer leaves a reconnect or a connect() dialling after it returned - with Amp's retry pauses,
     * some 6 s against a refused port. A transport that cannot stop its dial is dialled as before, and the
     * close waits for the dial to end ({@see awaitStoppedDials()}).
     */
    private function dialTransport(string $dsn): void
    {
        $transport = $this->transport;
        if (!$transport instanceof CancellableDialTransportInterface) {
            $transport->connect($dsn, $this->options->connectTimeoutMs)->await();

            return;
        }

        $stop = new DeferredCancellation();
        $this->dialStop = $stop;
        try {
            $transport->connect($dsn, $this->options->connectTimeoutMs, $stop->getCancellation())->await();
        } finally {
            $this->dialStop = null;
        }
    }

    /**
     * Establishes a fresh connection against the next available server.
     *
     * Leaves state Connecting: the caller flips Open via {@see markConnectionOpen()}. The initial
     * connect paths flip immediately after the handshake; recovery flips only after the
     * subscription replay and reconnect-buffer flush complete, so nothing that keys off
     * state === Open (publish routing, user reads, the ping timer) treats the connection as live
     * while the replay is still in progress (#148, nats.go RECONNECTING parity).
     */
    private function connectOnce(): void
    {
        $this->state = ConnectionState::Connecting;
        $this->connectionGeneration++;
        // A fresh connection is not (yet) draining; allow a new lame-duck signal to be observed.
        $this->lameDuckAnnounced = false;
        // Framing state is per TCP connection: a previous connection that died mid-frame leaves the
        // parser expecting the rest of a payload, which would swallow this handshake's INFO/PONG as
        // phantom payload bytes and fail every reconnect attempt against a healthy server (#125).
        // The post-handshake reset below still re-couples the bound to the negotiated max_payload.
        $this->parser = new ProtocolParser();
        // Pong correlation is per TCP connection, like the parser: a slot parked by a previous
        // epoch's PING must never be completed by a PONG from this new connection, and its own
        // PONG died with the old socket - error the waiters (flush/rtt) out instead (#117).
        $this->failPongWaiters(new ConnectionException('Connection lost before the server answered the PING'));
        // The UNSUBs owed by mux and guarded inboxes treated as rejected on the connection this one replaces
        // (#193, #175) are moot: the server dropped whatever it held with that connection, and a replayed inbox
        // the new server rejects is released by the replay itself ({@see finishReplayWindow()}).
        $this->guardedSidsToRelease = [];
        $this->muxSidsToRelease = [];

        $server = $this->nextServer();
        $this->connectedServer = $server;
        $urlCredentials = $this->extractUrlCredentials($server);
        $dsn = $this->normalizeDsn($server);
        $this->dialTransport($dsn);

        $initialInfo = $this->awaitServerInfo();
        $this->serverInfo = $initialInfo;
        // A handshake-first or `wss://` connection has TLS up before its INFO arrives; the standard flow reads the
        // INFO in plaintext and upgrades below.
        $tlsActiveAtInfo = $this->transport instanceof TlsAwareTransportInterface && $this->transport->tlsActive();
        $infoReadBeforeTlsUpgrade = false;

        // Standard NATS TLS upgrade: after the plaintext INFO, upgrade the socket to TLS (unless the
        // handshake-first path already negotiated TLS during connect()).
        if (!$this->options->tlsHandshakeFirst && $this->requiresTls($server, $initialInfo)) {
            $this->transport->upgradeTls()->await();
            $infoReadBeforeTlsUpgrade = !$tlsActiveAtInfo;
        }

        // Never write CONNECT (which carries credentials) over a socket that is still plaintext when
        // TLS is required - regardless of which path was meant to establish it. This guard runs for the
        // handshake-first path too, so a misconfiguration (tlsHandshakeFirst=true but no TLS materials
        // or a nats:// DSN, while the server's INFO advertises tls_required) fails fast instead of
        // leaking credentials in cleartext.
        if ($this->requiresTls($server, $this->serverInfo)
            && $this->transport instanceof TlsAwareTransportInterface
            && !$this->transport->tlsActive()
        ) {
            throw new ConnectionException(
                'Server requires TLS but the TLS handshake was not established; '
                . 'configure TLS materials (NatsOptions tlsRequired / tlsCaFile / tlsCertFile) for this connection',
            );
        }

        $this->transport->write($this->codec->encodeConnect($this->options, $this->serverInfo->nonce, $urlCredentials))->await();
        $this->transport->write($this->codec->encodePing())->await();

        $trailingFrames = $this->awaitInitialPong();
        // Couple the inbound frame bound to the server's negotiated max_payload so a legitimately large
        // message (on a server with a raised max_payload) is receivable instead of being rejected as an
        // oversized frame - which would throw and force a reconnect (#94). Do it IN PLACE on the existing
        // parser rather than replacing it: replacing discarded any bytes the handshake segment buffered
        // behind a partial trailing frame, resuming the stream at an arbitrary offset and raising a
        // spurious ProtocolException on the next read (#157). The connect-start reset (#125) already
        // gave this epoch a fresh parser, so no cross-connection framing state can leak here.
        $this->parser->setMaxFrameSize($this->inboundFrameBound());
        // Seed the discovered-servers set from the initial INFO (without emitting a discovery event -
        // that is reserved for subsequent async INFO changes), so a reconnect can use the cluster peers.
        // serverInfo is non-null here: awaitServerInfo() set it above and awaitInitialPong() only ever
        // reassigns it to a non-null ServerInfo. The peers inherit this server's scheme and credentials (#306).
        // Not from an INFO read in plaintext before the TLS upgrade (#307, nats.go v1.56.0): nothing authenticates
        // it, so whoever can rewrite it would choose the servers a reconnect dials and sends the credentials to.
        // The pool keeps what it has, and the first INFO received inside TLS fills it instead (a 2.12+ server sends
        // one right after the first PONG); an INFO that awaitInitialPong() read inside TLS ahead of the PONG seeds.
        $seedFromPlaintextInfo = $infoReadBeforeTlsUpgrade && $this->serverInfo === $initialInfo;
        $this->discoveryAwaitsInfoInsideTls = $seedFromPlaintextInfo && self::sendsInfoAfterPong($this->serverInfo->version);
        if (!$seedFromPlaintextInfo && $this->serverInfo->connectUrls !== []) {
            $this->adoptConnectUrls($this->serverInfo->connectUrls, $server);
        }

        // Dispatch frames the server coalesced behind the handshake PONG in the same TCP segment (an
        // async INFO with connect_urls/lame-duck, an -ERR, or MSGs for a replayed subscription): their
        // bytes are already consumed, so dropping them would lose them permanently (#157). Routed through
        // the normal enqueue/dispatch+drain path so an INFO updates the discovered pool and a MSG reaches
        // its handler; an -ERR here surfaces as a connect failure the caller's policy then handles.
        if ($trailingFrames !== []) {
            // A full queue - a subscription's or a SubscriptionQueue's - or a handler that throws is reported,
            // not a failed attempt, as in the replay poll and the delivery after a reconnect (#144). Any other
            // failure still fails it, an -ERR the server keeps the connection open for included, which the
            // replay poll reports instead: a conforming server sends nothing it could reject ahead of the PONG.
            $dispatchError = null;
            try {
                $this->dispatchFrames($trailingFrames, reportOverflows: true);
            } catch (\Throwable $e) {
                $dispatchError = $e;
            }

            // A reconnect delivers once it is over ({@see recoverConnection()}): what the previous connection left
            // is queued as well, and a handler that waits for a reply, an ackSync() say, waits for this reconnect,
            // which waited for the handler. Every server from 2.12 on sends an INFO here. An attempt that fails
            // delivers all the same: it may be the last one (#157).
            if ($this->reconnecting === null || $dispatchError !== null) {
                $this->deliverReportingFailures();
            }

            if ($dispatchError !== null) {
                throw $dispatchError;
            }
        }
    }

    /**
     * Flips the connection live: publishes stop buffering and route to the socket, user reads are
     * admitted, and the heartbeat starts. Must run only once the socket is fully usable - after
     * the handshake on the initial connect paths, and after the subscription replay plus
     * reconnect-buffer flush on the recovery path (#148).
     */
    private function markConnectionOpen(): void
    {
        $this->state = ConnectionState::Open;
        // A Closed announced while this connection was being opened was not its own: a disconnect() made before the
        // connect(), and not waited for, announces its close then. This connection's end is still to be announced.
        $this->closedAnnounced = false;
        // Records the first-ever successful open so the recovery loop can emit Connected (not
        // Reconnected) for a failed initial connect that recovered here (#161).
        $this->everConnected = true;
        $this->startPingTimer();
    }

    /**
     * Whether a server of this version sends an INFO right after the PONG that answers the first PING (nats-server
     * 2.12 and later, as nats.go's sendsInfoAfterPong()). A version that does not parse counts as older.
     */
    private static function sendsInfoAfterPong(string $version): bool
    {
        if (preg_match('/^v?(\d+)\.(\d+)\.(\d+)/', $version, $m) !== 1) {
            return false;
        }

        return (int) $m[1] > 2 || ((int) $m[1] === 2 && (int) $m[2] >= 12);
    }

    /**
     * Returns the next server endpoint, round-robin over the configured servers plus any cluster peers
     * discovered from INFO `connect_urls`.
     */
    private function nextServer(): string
    {
        $pool = $this->serverPool();
        if ($pool === []) {
            return NatsOptions::DEFAULT_SERVER;
        }

        $index = $this->serverCursor % count($pool);
        $this->serverCursor++;

        return $pool[$index];
    }

    /**
     * The dial pool: configured servers followed by discovered cluster peers (#306). A discovered server is dialled at
     * its entry's address (host and port) only, with the scheme and userinfo of the server whose INFO listed it
     * ({@see adoptConnectUrls()}), never with the userinfo its entry carries. An address the pool already holds is not
     * added again, so a configured server is dialled as configured, with its own userinfo (#37). Addresses compare by
     * the host in lower case and the port, 4222 when none is given ({@see serverAddressKey()}).
     *
     * @return list<string>
     */
    private function serverPool(): array
    {
        $pool = $this->orderedServers;
        $addresses = [];
        foreach ($pool as $server) {
            $addresses[self::serverAddressKey($server)] = true;
        }

        foreach ($this->knownConnectUrls as $url) {
            $address = self::serverAddress($url);
            $key = self::serverAddressKey($address);
            if (!isset($addresses[$key])) {
                $addresses[$key] = true;
                $pool[] = $this->discoveredServerPrefix . $address;
            }
        }

        return $pool;
    }

    /**
     * Takes a list of INFO `connect_urls` into the discovery pool (#306): each entry without the userinfo it carries,
     * and, with the list, the scheme and userinfo of $reporter, the server whose INFO listed it, which every server
     * of the list is dialled with ({@see serverPool()}). As nats.go v1.56.0 does: whoever writes `connect_urls` must
     * not choose the identity the client logs in with, and a client that keeps its credentials in the server URL keeps
     * them when it fails over to a discovered server. The record is replaced only with the list: an INFO that repeats
     * the list the pool holds changes nothing, whichever server sent it.
     *
     * @param list<string> $connectUrls
     * @param string|null $reporter The pool entry the INFO came from.
     * @return bool Whether the list differs from the one the pool held.
     */
    private function adoptConnectUrls(array $connectUrls, ?string $reporter): bool
    {
        $advertised = array_map(self::withoutUserinfo(...), $connectUrls);
        if ($advertised === $this->knownConnectUrls) {
            return false;
        }

        $this->knownConnectUrls = $advertised;
        $this->discoveredServerPrefix = self::schemeAndUserinfoOf($reporter);

        return true;
    }

    /**
     * The scheme and userinfo of a server URL, as the prefix of a discovered server's address (#306):
     * `tls://alice:s3cret@`, `nats://token@`, or `nats://` for a URL without either. The userinfo is the one
     * {@see extractUrlCredentials()} reads from that URL, still percent-encoded.
     */
    private static function schemeAndUserinfoOf(?string $server): string
    {
        if ($server === null || preg_match(self::URL_SCHEME_PATTERN, $server, $scheme) !== 1) {
            return 'nats://';
        }

        $user = parse_url($server, PHP_URL_USER);
        if (!is_string($user) || $user === '') {
            return $scheme[0];
        }

        $pass = parse_url($server, PHP_URL_PASS);

        return $scheme[0] . $user . (is_string($pass) ? ':' . $pass : '') . '@';
    }

    /**
     * A `connect_urls` entry without the userinfo it carries (#306): `planted@host:4222` is `host:4222`, and
     * `nats://user:pass@host:4222` is `nats://host:4222`. Everything up to the entry's last `@` goes, as in nats.go.
     */
    private static function withoutUserinfo(string $url): string
    {
        $scheme = preg_match(self::URL_SCHEME_PATTERN, $url, $match) === 1 ? $match[0] : '';
        $at = strrpos($url, '@', strlen($scheme));

        return $at === false ? $url : $scheme . substr($url, $at + 1);
    }

    /**
     * The address of a server URL or a `connect_urls` entry, without its scheme and userinfo: `host:4222`.
     */
    private static function serverAddress(string $url): string
    {
        $withoutUserinfo = self::withoutUserinfo($url);

        return preg_replace(self::URL_SCHEME_PATTERN, '', $withoutUserinfo) ?? $withoutUserinfo;
    }

    /**
     * The address of a server URL or a `connect_urls` entry as the pool compares it (#306): the host in lower case and
     * the port, 4222 when none is given. `nats://alice@N1.example` and `n1.example:4222` are both `n1.example:4222`.
     */
    private static function serverAddressKey(string $url): string
    {
        $address = self::serverAddress($url);
        $parts = parse_url('nats://' . $address);
        if (!is_array($parts) || !isset($parts['host'])) {
            return strtolower($address);
        }

        return strtolower($parts['host']) . ':' . ($parts['port'] ?? 4222);
    }

    /**
     * Reconnects using retry policy and restores subscription state.
     *
     * Concurrent callers are coalesced: while one reconnect is running, others (e.g. a ping-timer
     * callback resuming after its write while the read path already began recovering) await the same
     * attempt and share its outcome, rather than racing on the parser, state, and socket.
     *
     * A reconnect this call runs announces the new connection once it is over ({@see announceOpen()}): it logs
     * the open and calls the listener before this returns, unless another Connected or Reconnected listener
     * call is running, when the listener is called from the event loop instead. The listener may close the
     * connection, or start another reconnect through what it calls, and a drain() that waited for the
     * reconnect may begin meanwhile, so a caller that goes on using the connection checks the state again
     * rather than assume it is Open, or Closed.
     *
     * @param bool $ownedByConnect True only for the hand-off from {@see performConnect()}, which
     *                             runs inside the connect fiber while {@see $connecting} is set and
     *                             must bypass the in-flight-connect guard below.
     * @param Cancellation|null $joinCancellation Bounds only a JOIN of a recovery another fiber already
     *                             runs: when it fires the joiner gets CancelledException while the
     *                             recovery carries on. A recovery this call starts runs inline in the
     *                             calling fiber and is not bounded by it: a caller that must keep to a
     *                             budget of its own starts the recovery in a fiber of its own instead and
     *                             waits for that ({@see recoverAfterFailedWrite()},
     *                             {@see recoverAfterFailedOperationRead()}).
     * @param int|null $failedGeneration The {@see $connectionGeneration} the failed read or write ran on;
     *                             a failure from a connection since replaced starts no recovery.
     * @param \Throwable|null $cause The error that ended the connection. With reconnect off it is chained to
     *                             the "Reconnect is disabled" error, so that the caller, and any operation
     *                             that joins the recovery, learns why the connection ended (#172).
     * @param DeferredFuture<void>|null $operationReady Completes with owned recovery before announcement/delivery.
     *                             The spawning wrapper settles guard/join/failure exits with their existing outcome.
     * @param (\Closure():void)|null $admitFailedPublish Decides whether a failed publish's frame enters the reconnect
     *                             buffer ({@see claimRecoveryForFailedPublish()}, #244). Called once this call owns
     *                             the recovery and the connection has left Open, before any listener, log or I/O
     *                             ({@see performRecovery()}); or, when another fiber runs the recovery, before
     *                             joining it. Must not suspend. The spawning wrapper settles the guard exits.
     */
    private function recoverConnection(
        bool $ownedByConnect = false,
        ?Cancellation $joinCancellation = null,
        ?int $failedGeneration = null,
        ?\Throwable $cause = null,
        ?DeferredFuture $operationReady = null,
        ?\Closure $admitFailedPublish = null,
    ): void {
        // The user asked to close (disconnect/drain): never start or join a reconnect that would
        // re-open the connection (#84).
        if ($this->closing) {
            return;
        }

        // A user-initiated connect() owns the dial while $connecting is set. A stale failure
        // continuation from the previous epoch (a write/read that suspended before a terminal
        // close and resumed failing after connect() started dialing) must not start a recovery
        // here: its first attempt would close the fresh dial's socket - the #145 race in reverse.
        // Only the connect fiber's own failure policy (performConnect()) may hand off to recovery.
        // The state !== Open clause keeps this from swallowing a GENUINE current-epoch failure: once
        // the connection is Open, a $connecting deferred still pending (a Connected listener parked
        // mid-emission) is stale bookkeeping, and a live publish/heartbeat/read failure there must
        // start a recovery rather than be dropped onto a dead socket (#145).
        if ($this->connecting !== null && !$ownedByConnect && $this->state !== ConnectionState::Open) {
            return;
        }

        $inProgress = $this->reconnecting;
        if ($inProgress !== null) {
            // A recover requested re-entrantly from WITHIN the active recovery fiber must not await its
            // own in-progress future - that would suspend this fiber on a deferred only this fiber can
            // complete (a deadlock). No known path reaches here since #265, which removed the failover
            // that asked for a reconnect from inside the recovery fiber - coalesced behind the reconnect
            // handshake PONG during connectOnce (#157), or read during the subscription-replay poll
            // drainImmediateServerFrames (#166). Kept all the same: a nested request from that fiber
            // would await a deferred that only that fiber can complete.
            if ($this->recoveryFiber !== null && $this->recoveryFiber === \Fiber::getCurrent()) {
                return;
            }

            // A failed publish's frame is taken into this recovery's buffer before the join, which its publisher does
            // not wait for: it waits only for the frame's admission (#244).
            $admitFailedPublish?->__invoke();

            $inProgress->getFuture()->await($joinCancellation);

            return;
        }

        // The failure came from a connection that has since been replaced - the application closed and
        // reopened it while this read or write was suspended, or while its error listener ran: the new
        // connection is healthy, and recovering it would tear it down for nothing.
        if ($failedGeneration !== null && $failedGeneration !== $this->connectionGeneration) {
            return;
        }

        $deferred = new DeferredFuture();
        // Suppress unhandled-error reporting for the no-waiter case; awaiting callers still receive
        // the error from await().
        $deferred->getFuture()->ignore();
        $this->reconnecting = $deferred;
        // Recorded so connect() can refuse a join issued from inside this fiber (a listener call),
        // which could never complete: this fiber is the one that resolves $reconnecting (#145).
        $this->recoveryFiber = \Fiber::getCurrent();

        try {
            $opened = $this->performRecovery($cause, $admitFailedPublish);
            $deferred->complete();
            $operationReady?->complete();
        } catch (\Throwable $e) {
            $deferred->error($e);

            throw $e;
        } finally {
            $this->recoveryFiber = null;
            $this->reconnecting = null;
            // After $deferred settled above, so that its waiters get the reconnect's outcome before they are woken.
            $wakes = $this->wakesAfterRecovery;
            $this->wakesAfterRecovery = [];
            foreach ($wakes as $wake) {
                $wake->cancel();
            }
            // Wake any publishers parked on a sealed flush (#165). The connection state is finalized
            // by now - Open on success, Closed on every failure/close/auth path - so on wake they route
            // by it: write directly if Open, or fail loudly via bufferFrame() if Closed. Completing
            // AFTER $reconnecting is cleared keeps a Closed-path wake from re-buffering onto a dead
            // epoch (bufferFrame() then sees no active reconnect and refuses, #146).
            $flushGate = $this->reconnectFlushGate;
            if ($flushGate !== null) {
                $this->reconnectFlushGate = null;
                $flushGate->complete();
            }
        }

        // Announced once the reconnect is over, as performConnect() announces a connect (#145) and as the
        // delivery below runs: what the listener calls then runs as it would anywhere else. Announced inside,
        // an operation that found the new connection gone already joined this reconnect, which was waiting for
        // the listener to return: the operation waited out its timeout, or for good, and the connection stayed
        // Open on the dead socket. Now that operation reconnects again.
        if ($opened !== null) {
            // A failed initial connect handed off here: settled before its Connected listener runs, as
            // performConnect() settles a direct one, so that a connect() which joined the dial, and which the
            // listener may wait for, is not waiting for the listener in turn.
            if ($ownedByConnect) {
                $this->settleConnecting(null);
            }

            $this->announceOpen($opened);
        }

        // A reconnect that a close stopped returns without reopening the connection, and the listener may have
        // closed it since - or still be closing it, a disconnect() whose socket close takes a while - or what it
        // called given up on it. What is queued is then the close's: drain() delivers it within its budget, and
        // disconnect() discards it. Delivered here as well, it reached handlers after disconnect(), or beside
        // drain()'s own delivery and past the rules that one keeps. When what the listener called started
        // another reconnect instead, what is queued waits for that one.
        if ($this->closing || $this->state !== ConnectionState::Open) {
            return;
        }

        // Deliver any messages buffered during subscription replay now that recovery has finished and
        // we are OUT of the critical section: `reconnecting` is cleared, so a callback that publishes
        // and hits a write failure starts a fresh recovery instead of deadlocking on the in-progress
        // one, and the per-sid dispatch guard keeps it non-reentrant. (Only reached when the recovery
        // reopened the connection; the catch above rethrows on failure.) A full SubscriptionQueue and a
        // handler that throws are reported without cutting the delivery short: the read of an operation
        // that ran this reconnect may wait for a message behind them, and it delivers nothing an earlier
        // delivery left queued, so a delivery that stopped there left that operation waiting for the server's
        // next bytes (#173).
        try {
            $this->deliverReportingFailures();
        } catch (\Throwable $handlerError) {
            // Recovery itself already succeeded; only a handler(-triggered) failure can escape this
            // drain. It must not reach the recovery callers, whose catch blocks treat anything thrown
            // here as a FAILED recovery - the heartbeat paths would flip a healthy connection to
            // Closed without a Closed event or state release, and publish()'s retry would surface an
            // unrelated exception for a frame that was never written (#144). Report it as an async
            // error instead (nats.go parity: handler errors during post-reconnect delivery are
            // reported, not fatal) - safely, so a throwing user logger cannot re-open that escape.
            $this->emitErrorSafely($handlerError);
        }
    }

    /**
     * Retries the initial connect (the first attempt has already failed) up to maxReconnectAttempts
     * with backoff, WITHOUT enabling ongoing reconnect (#56). Returns true on success. An auth failure
     * aborts immediately.
     */
    private function retryInitialConnect(): bool
    {
        // At least 1: performConnect() calls this only when maxReconnectAttempts is above 0.
        $maxAttempts = $this->options->maxReconnectAttempts;

        for ($attempt = 1; $attempt <= $maxAttempts; $attempt++) {
            // Cut short, like the reconnect backoff, by a disconnect() issued meanwhile - which then wins.
            $this->waitOutReconnectBackoff($this->backoffDelayMs($attempt));
            $this->abandonConnectIfClosed();

            try {
                $this->transport->close()->await();
            } catch (\Throwable) {
                // Ignore close failures between attempts.
            }

            try {
                $this->connectOnce();
            } catch (AuthenticationException $e) {
                $this->abandonConnectIfClosed($e);

                $this->markClosedForGood();
                $this->closeTransportBestEffort();
                $this->settleConnecting($e);
                $this->emitEvent(ConnectionEvent::Closed, $e);

                throw $e;
            } catch (\Throwable) {
                // Keep retrying until attempts are exhausted (a close is noticed after the backoff).
                continue;
            }

            $this->abandonConnectIfClosed();

            $this->markConnectionOpen();
            // Settle the in-flight connect() before the listener runs: this retry loop is still inside
            // performConnect() (the deferred is set), so a pending $connecting under the Connected/Closed
            // listener would re-open the join deadlock (#145).
            $this->settleConnecting(null);
            $this->emitEvent(ConnectionEvent::Connected);

            return true;
        }

        // Attempts exhausted: the last attempt's socket may still be open (connectOnce() dials
        // before the handshake can fail) - release it before reporting failure (#133).
        $this->closeTransportBestEffort();
        // A disconnect() issued during the last attempt, or during that close, wins like one issued
        // earlier: the retries did not fail, they were stopped, and performConnect() must not announce
        // a close disconnect() announces.
        $this->abandonConnectIfClosed();

        return false;
    }

    /**
     * Whether a lost connection is reconnected: reconnect is on and allows at least one attempt. With
     * {@see NatsOptions::$maxReconnectAttempts} at 0 it is not, as that option documents: the connection then ends
     * the way it does with reconnect off, on every path that notices the loss (a failed read or write, the
     * heartbeat, a connection-ending frame) (#268). The recovery used to
     * make one attempt at 0 all the same, while the initial connect already read 0 as none. The option counts the
     * attempts of the whole pool, not of each server: at 0 no server of the pool is dialled.
     */
    private function reconnectsAfterLoss(): bool
    {
        return $this->options->reconnectEnabled && $this->options->maxReconnectAttempts > 0;
    }

    /**
     * Performs the actual reconnect + subscription replay, serialized by {@see recoverConnection()}.
     *
     * @param \Throwable|null $cause The error that ended the connection, chained to "Reconnect is disabled".
     * @param (\Closure():void)|null $admitFailedPublish The admission of a failed publish's frame
     *        ({@see recoverConnection()}, #244), called as the connection leaves Open.
     * @return ConnectionEvent|null The event that announces the reopened connection, which
     *         {@see recoverConnection()} emits once the reconnect is over; null when a close stopped the
     *         reconnect.
     */
    private function performRecovery(?\Throwable $cause = null, ?\Closure $admitFailedPublish = null): ?ConnectionEvent
    {
        // User close-intent set before/while recovery began: do not re-open (#84).
        if ($this->closing) {
            $this->state = ConnectionState::Closed;

            return null;
        }

        // Reconnect off, or no attempt allowed (maxReconnectAttempts 0, #268): the connection ends here, the same way.
        if (!$this->reconnectsAfterLoss()) {
            // Ended and announced already: another call met the loss first, and this one only fails. It takes both to
            // know: a refused connect() can announce its Closed once another one has opened this connection, and a
            // disconnect() made before the connect() can close this connection without announcing it.
            if ($this->closedAnnounced && $this->state === ConnectionState::Closed) {
                throw new ConnectionException('Reconnect is disabled', 0, $cause);
            }

            $this->markClosedForGood();
            // Reported below, as a backlog a close discards: a handler could not ack any more (#472).
            $this->makeReports($this->queueTheServersLastFrames());
            // Terminal close: same invariant as the exhaustion/auth paths - release the socket and
            // runtime state so a later manual connect() starts clean (#127/#133, missed here: #146).
            $this->closeTransportBestEffort();
            // Name any parsed inbound backlog being discarded, mirroring the outbound path (#123/#158).
            $this->reportDiscardedInboundBacklog();
            // With the cause, so that the connection listener and the log learn why the connection ended even
            // when nobody waits for this recovery, as when the heartbeat started it (#172).
            $this->emitEvent(ConnectionEvent::Closed, $cause);
            // The message stays as it was, for code that matches it; the cause says why (#172).
            throw new ConnectionException('Reconnect is disabled', 0, $cause);
        }

        // A FAILED initial connect() hands off here (ownedByConnect) before the connection was ever
        // Open. That first-ever open must surface as Connected, never a spurious Disconnected (nothing
        // was up to disconnect) then Reconnected, and must not bump the reconnect count. everConnected
        // is captured before markConnectionOpen() sets it below (#161).
        $firstConnect = !$this->everConnected;

        // Leave Open before the first await: the state check is what routes concurrent publishes
        // into the reconnect buffer, so staying Open across the transport close would let them
        // race a socket that is about to disappear (#124).
        $this->state = ConnectionState::Connecting;
        // The frame of the publish whose failed write started this recovery takes its place in the buffer now,
        // ahead of anything a listener called below publishes, and before a close a listener makes can refuse it
        // (#244). Nothing between the state change and this call suspends or calls user code.
        $admitFailedPublish?->__invoke();

        $this->cancelPingTimer();
        $lastReports = [];
        if (!$firstConnect) {
            // Before the first attempt closes the socket (#472), and before anything that can await: a Disconnected
            // listener, or a logger, held the reading up, and whoever did not wait for it - a drainSubscription(), a
            // drain() whose budget ran out - gave the messages up unread and unreported (#494). What the reading has to
            // report is reported once the listener has heard of the loss.
            $lastReports = $this->queueTheServersLastFrames();
            // Reading suspends. Whoever closed the connection meanwhile announces that, and no Disconnected comes behind
            // that Closed.
            if ($this->closing) {
                $this->state = ConnectionState::Closed;
                $this->makeReports($lastReports);

                return null;
            }
        }

        // How the reopened connection will be announced: the first-ever open reached through the recovery loop
        // (a failed initial connect) as Connected, not Reconnected, so listeners keyed on Connected still fire
        // (#161).
        $opened = $firstConnect ? ConnectionEvent::Connected : ConnectionEvent::Reconnected;
        $unannounced = $this->unannouncedOpen;
        if ($unannounced !== null && $unannounced['generation'] === $this->connectionGeneration) {
            // The listener has not heard yet that the connection now lost was open (announceOpen() had yet to
            // call it), so for the listener the outage it last heard of goes on: it is not told of this loss
            // either, and hears of the next open as it would have heard of that one. The log records both.
            $this->unannouncedOpen = null;
            $this->logLifecycleEvent(ConnectionEvent::Disconnected, null);
            $opened = $unannounced['event'];
        } elseif (!$firstConnect) {
            $this->emitEvent(ConnectionEvent::Disconnected);
        }

        // Once the listener has heard of the loss: the -ERR of the server that closed the connection, say (#472).
        $this->makeReports($lastReports);

        // A drain() that waits for this reconnect would close the new connection at once (#477).
        if ($this->drainInProgress && $this->nothingIsLeftForADrain()) {
            $this->setCloseIntent();
            $this->state = ConnectionState::Closed;

            return null;
        }

        // At least 1: with 0 the connection ended above, as documented, where it used to make one attempt (#268).
        $maxAttempts = $this->options->maxReconnectAttempts;
        $lastError = null;

        for ($attempt = 1; $attempt <= $maxAttempts; $attempt++) {
            // disconnect()/drain() may have been called between attempts: stop reopening (#84).
            if ($this->closing) {
                $this->state = ConnectionState::Closed;

                return null;
            }

            $this->closeTransportBestEffort();

            // A close that came while the previous socket was closing: do not dial again.
            if ($this->closing) {
                $this->state = ConnectionState::Closed;

                return null;
            }

            try {
                $this->connectOnce();

                // The user closed while this attempt was connecting: tear the new socket back down
                // instead of flipping to Open/Reconnected (#84).
                if ($this->closing) {
                    try {
                        $this->transport->close()->await();
                    } catch (\Throwable) {
                        // Already gone; the Closed state below is what matters.
                    }
                    $this->state = ConnectionState::Closed;

                    return null;
                }

                // The replay window: state stays Connecting through the subscription replay and
                // the buffered-publish flush, so a concurrent publish keeps buffering (and flushes
                // in order below) instead of jumping the queue on the wire, and a failed leg falls
                // to the catch with no Open state / armed ping timer on a dead socket (#148).
                $replayed = $this->resubscribeAll();
                // A failed initial connect recovering here is not a reconnect - do not bump the
                // reconnect count for the first-ever open (#161).
                if (!$firstConnect) {
                    $this->reconnectCount++;
                }
                $this->finishReplayWindow($replayed);

                // Re-check close-intent after the replay's suspension points: flipping Open here
                // would resurrect a connection disconnect()/drain() just closed (#84).
                if ($this->closing) {
                    try {
                        $this->transport->close()->await();
                    } catch (\Throwable) {
                        // Already gone; the Closed state below is what matters.
                    }
                    $this->state = ConnectionState::Closed;

                    return null;
                }

                $this->markConnectionOpen();

                // recoverConnection() announces it once the reconnect is over.
                return $opened;
            } catch (AuthenticationException $e) {
                // disconnect()/drain() stopped this reconnect while it was authenticating: end like the
                // other stopped exits - the close is theirs to report and announce (#84).
                if ($this->closing) {
                    $this->state = ConnectionState::Closed;
                    $this->closeTransportBestEffort();

                    return null;
                }

                // Credentials will not become valid by retrying: stop the reconnect loop immediately
                // rather than hammering the server until attempts are exhausted (#46).
                $this->markClosedForGood();
                $this->closeTransportBestEffort();
                // Publishes buffered during the outage reported success: discarding them must be loud,
                // as when the attempts run out (#123).
                $this->reportDiscardedReconnectBuffer('Reconnect failed authentication');
                // Name any parsed inbound backlog being discarded, mirroring the outbound path (#123/#158).
                $this->reportDiscardedInboundBacklog();
                // emitErrorSafely: a throwing user logger must not replace the error the callers get,
                // nor skip the Closed event (#158).
                $this->emitErrorSafely($e);
                $this->emitEvent(ConnectionEvent::Closed, $e);

                throw $e;
            } catch (\Throwable $e) {
                $lastError = $e;
                // disconnect()/drain() closed the connection during this attempt: stop now (below)
                // instead of backing off first.
                if ($this->closing) {
                    break;
                }

                $delayMs = $this->backoffDelayMs($attempt);
                try {
                    $this->logger->warning(
                        sprintf('NATS reconnect attempt %d/%d failed; retrying in %dms', $attempt, $maxAttempts, $delayMs),
                        ['attempt' => $attempt, 'maxAttempts' => $maxAttempts, 'delayMs' => $delayMs, 'exception' => $e],
                    );
                } catch (\Throwable) {
                    // A throwing user logger must not end the reconnect: it left the connection
                    // Connecting for good, with every operation failing and nothing left to recover it.
                }
                $this->waitOutReconnectBackoff($delayMs);
            }
        }

        // Stopped by disconnect()/drain() - during the last attempt or its backoff too: the close is
        // theirs to report and announce, so this is not an exhaustion (#84).
        if ($this->closing) {
            $this->state = ConnectionState::Closed;

            return null;
        }

        $this->markClosedForGood();

        // Publishes buffered during the outage already reported success to their callers;
        // abandoning them must be loud, and the buffer must not survive into a later manual
        // connect() where a future recovery would replay frames from this dead epoch (#123).
        // Reported safely: a throwing user logger must not skip the cleanup below (#158).
        $this->reportDiscardedReconnectBuffer('Reconnect exhausted');
        $this->reconnectBuffer = '';

        // The last attempt's socket may still be open (each attempt closes only at its START, and
        // connectOnce() dials before the handshake can fail) - release it now (#133).
        $this->closeTransportBestEffort();

        // The connection is terminally closed: subscriptions do not survive it. Releasing here
        // keeps handler closures/payloads from outliving the connection and stops a later manual
        // connect() + recovery from resurrecting this epoch's sids as ghost subscriptions (#127).
        // Parsed-but-undelivered inbound messages are cleared with the runtime state. Name the
        // count in a loud error (mirror of the outbound discard above, #123) so an inbound
        // backlog dropped at terminal close is never silent, the same as #134's observable drops (#158).
        $this->reportDiscardedInboundBacklog();

        $this->emitEvent(ConnectionEvent::Closed, $lastError);
        throw new ConnectionException(
            'Reconnect attempts exhausted',
            0,
            $lastError,
        );
    }

    /**
     * Queues what the server sent before it closed the connection this recovery leaves, and nothing has read yet (#472):
     * the deliveries that came while a handler blocked PHP, the -ERR of a server that gave up on the client meanwhile.
     * They used to go with the socket, which the recovery closes. Whichever write or read noticed the loss, they are
     * read here, not by the check before a write ({@see failIfThePeerHasClosed()}): reading suspends, and of several
     * publishes made at once one would find the connection still Open and write into the closed socket.
     *
     * They are frames of a server the connection leaves, for {@see handleStaleFrame()}: the messages are queued, behind
     * those queued before them. A delivery under way, such as the one whose handler made the write that noticed the
     * loss, goes on and hands them over while the reconnect runs. The rest are handed over once it is done, or reported
     * with the rest of the backlog when the connection ends instead. An -ERR is reported, and PING, PONG and INFO are
     * dropped. The parser is the old connection's, which can hold the beginning of a message.
     *
     * Does nothing when the server has not closed the connection, or the transport cannot tell
     * ({@see PeerCloseAwareTransportInterface}): a read could then wait. Asking wakes another fiber's read that waits on
     * the socket. That read is waited for, since it returns what comes first, and the rest is read behind it (#489). A
     * chunk that cannot be parsed is reported, and the next one is still read. A disconnect() made meanwhile ends it,
     * since a transport without a socket reads ''.
     *
     * Calls no listener and no logger, which could await with the rest unread (#494): what there is to report, an -ERR, a
     * chunk that cannot be parsed or a read that failed, is returned, for the caller to report ({@see makeReports()})
     * once that can cost nothing.
     *
     * @param Cancellation|null $readWait Bounds the wait for that read; by default requestTimeoutMs. When it fires, the
     *        transport has not woken the read, and nothing is read beside it.
     * @return list<array{\Throwable, string}> What to report, with its log level, in the order it was met.
     */
    private function queueTheServersLastFrames(?Cancellation $readWait = null): array
    {
        if (!$this->transport instanceof PeerCloseAwareTransportInterface || !$this->transport->peerClosed()) {
            return [];
        }

        if (!$this->awaitFreeReadSlot($readWait ?? new TimeoutCancellation(max(0.1, $this->options->requestTimeoutMs / 1000)))) {
            return [];
        }

        $reports = [];
        $parser = $this->parser;
        while (true) {
            try {
                $chunk = $this->transport->readLine()->await();
            } catch (TransportClosedException) {
                break;
            } catch (\Throwable $readError) {
                $reports[] = [$readError, 'error'];

                break;
            }

            if ($chunk === '') {
                break;
            }

            try {
                $frames = $parser->push($chunk);
            } catch (ProtocolException $parseError) {
                $reports[] = [$parseError, 'error'];
                $frames = $parser->takeParsedFrames();
            }

            // Throws nothing: an -ERR of a lost connection is reported, and its messages have no queue bound.
            $this->dispatchFrames($frames, generation: self::NO_GENERATION, heldReports: $reports);
        }

        return $reports;
    }

    /**
     * The backoff between two connect attempts - a reconnect's, or retryInitialConnect()'s - cut short by
     * close-intent ({@see setCloseIntent()}).
     */
    private function waitOutReconnectBackoff(int $delayMs): void
    {
        $backoff = new DeferredCancellation();
        $this->reconnectBackoff = $backoff;

        try {
            // Close-intent that arrived before this backoff could be cut short (while the logger ran,
            // say) must not cost the whole delay either.
            if ($this->closing) {
                return;
            }

            delay($delayMs / 1000, cancellation: $backoff->getCancellation());
        } catch (CancelledException) {
            // disconnect()/drain(): the reconnect loop stops at its next close-intent check.
        } finally {
            $this->reconnectBackoff = null;
        }
    }

    /**
     * Ends a reconnect's replay window: flushes the publishes buffered during the outage, and tells the
     * new connection what the client changed about the replayed subscriptions meanwhile. unsubscribe() -
     * and a drainSubscription() that cannot wait for the reconnect - only removes a subscription locally
     * while the connection is not open, and unsubscribe() with a max only records it, while
     * resubscribeAll() had already re-subscribed the sid: left alone, the server would keep delivering
     * to a sid nothing handles any more, or past the max - for a queue group, taking a share of the
     * group's messages. Repeats until a pass writes nothing, so the connection flips Open with nothing
     * left unsent: a publish buffered while one of these writes was under way would otherwise stay in
     * the buffer - reported as sent, and sent one outage later, after newer frames, if ever.
     *
     * @param array<int, array{max: ?int, received: int}> $replayed The sids resubscribeAll() re-subscribed,
     *        with the auto-unsubscribe max each was replayed with and the messages received before that.
     */
    private function finishReplayWindow(array $replayed): void
    {
        while (true) {
            $this->flushReconnectBuffer();

            $frames = '';
            foreach ($replayed as $sid => $replay) {
                if (!isset($this->subscriptionMeta[$sid])) {
                    $frames .= $this->codec->encodeUnsubscribe($sid);
                    unset($replayed[$sid]);
                    // This UNSUB settles what a mux or guarded inbox rejected by the replay's drain owes
                    // (#193, #175): its next install or its operation's unsubscribe() has nothing left to write.
                    $this->takeOwedRelease($sid);
                    $this->muxSidsToRelease = array_values(array_filter(
                        $this->muxSidsToRelease,
                        static fn(int $queued): bool => $queued !== $sid,
                    ));

                    continue;
                }

                $max = $this->autoUnsubMax[$sid] ?? null;
                if ($max !== null && $max !== $replay['max']) {
                    // The replayed SUB counts from zero, like resubscribeAll()'s own re-arm.
                    $remaining = $max - $replay['received'];
                    $frames .= $this->codec->encodeUnsubscribe($sid, $remaining > 0 ? $remaining : null);
                    $replayed[$sid]['max'] = $max;
                }
            }

            if ($frames === '') {
                // Nothing written since the buffer was flushed, so nothing can have been buffered since.
                return;
            }

            $this->transport->write($frames)->await();
        }
    }

    /**
     * Writes any publishes buffered while the connection was down, then clears the buffer (#49).
     *
     * Drains in a loop: the flush runs while state is still Connecting (#148), so a concurrent
     * fiber's publish can append to the buffer while a write below is suspended - those frames
     * must also reach the wire, in publish order, before the connection flips Open.
     */
    private function flushReconnectBuffer(): void
    {
        $passes = 0;
        while ($this->reconnectBuffer !== '') {
            // Bound the drain (#165): a fiber publishing during each write's suspension re-fills the
            // buffer, so an uncapped loop can defer the Open flip indefinitely (connection stuck
            // Connecting). After RECONNECT_FLUSH_MAX_PASSES, SEAL the buffer - writePublishFrame()
            // then parks late publishers on the gate instead of appending - so with no further
            // appends the remaining bytes drain in one final pass and recovery reaches Open. The
            // already-buffered frames are still written before the flip, so buffered-before-direct
            // ordering (#148) holds. Sealed at most once per recovery; the gate is completed by
            // recoverConnection()'s finally.
            if ($passes >= self::RECONNECT_FLUSH_MAX_PASSES && $this->reconnectFlushGate === null) {
                $this->reconnectFlushGate = new DeferredFuture();
            }

            $pending = $this->reconnectBuffer;

            // Remove the transmitted prefix only after the write succeeds: publish() already
            // reported success for these frames when they were buffered, so a flush failure must
            // leave them in place for the next reconnect attempt to replay - clearing first
            // silently lost every publish accepted during the reconnect window (#123). A
            // partially transmitted flush can duplicate frames on the retry; duplication beats
            // loss (nats.go pending-buffer semantics). Frames appended while the write was
            // suspended survive as the remainder and go out on the next iteration.
            $this->transport->write($pending)->await();
            $this->reconnectBuffer = substr($this->reconnectBuffer, strlen($pending));
            $passes++;
        }
    }

    /**
     * Replays existing SUB registrations after a reconnect.
     *
     * The whole replay is coalesced into ONE transport write followed by ONE bounded drain:
     * a per-sid awaited write plus a ~5ms drain poll (the server sends nothing after a
     * successful SUB with verbose off) made reconnect latency scale at ~5ms x subscription
     * count inside the reconnect critical section, where publishes buffer and nothing
     * dispatches (#137). The byte stream is identical to the per-sid version - each SUB is
     * immediately followed by its UNSUB re-arm, in registration order - except that the mux
     * reply-inbox SUB and each guarded inbox's SUB ({@see subscribeGuarded()}, #175) are followed by a PING,
     * which confirms them: until its PONG a 'maximum subscriptions exceeded' -ERR the drain below reads drops
     * the mux and rejects the guarded inbox, its operation told, as on a first subscribe.
     *
     * @return array<int, array{max: ?int, received: int}> The sids re-subscribed, with the auto-unsubscribe
     *         max each was replayed with and the messages it had received by then.
     *
     * @phpstan-impure Writes the replay and reads the server's answers, suspending meanwhile: close-intent can
     *                 be set, and subscriptions dropped, while it runs.
     */
    private function resubscribeAll(): array
    {
        $buffer = '';
        $replayed = [];

        foreach ($this->subscriptionMeta as $sid => $meta) {
            $max = $this->autoUnsubMax[$sid] ?? null;
            $remaining = $max === null ? null : $max - ($this->receivedCounts[$sid] ?? 0);

            if ($remaining !== null && $remaining <= 0) {
                // The auto-unsubscribe max was already reached (all counted at receive, so slow-consumer
                // drops are included): re-SUBbing would over-deliver live messages past the intended max, so
                // the sid is not replayed (#112). Its last messages may still be queued, behind a handler that
                // waits for this reconnect or read by it from the lost connection: it stays until they are handed
                // over, and is dropped now only when there are none (#472).
                $this->completeAutoUnsubIfSatisfied($sid);

                continue;
            }

            $buffer .= $this->codec->encodeSubscribe($meta['subject'], $sid, $meta['queue']);
            $replayed[$sid] = ['max' => $max, 'received' => $this->receivedCounts[$sid] ?? 0];

            if ($remaining !== null) {
                // A fresh SUB resets the server's per-sid count, so re-arm auto-unsubscribe with the
                // REMAINING allowance; the cumulative local counter still ends delivery at the
                // original max (#112). Mirrors nats.go resendSubscriptions.
                $buffer .= $this->codec->encodeUnsubscribe($sid, $remaining);
            }

            if ($sid === $this->muxSid) {
                // The new server may reject the mux like any replayed SUB, so it is unconfirmed until the PONG of
                // this PING. A subscription limit rejects every SUB from the first one it refuses, so an -ERR for
                // the limit ahead of that PONG means the mux is refused too, while those of the SUBs replayed
                // after it come behind the PONG: a mux that keeps its slot is not dropped for them. The queue
                // holds only this replay's slots - connectOnce() cleared it, and nothing else writes a PING until
                // the connection is Open - in the order of their PINGs, so each PONG is its own PING's.
                $this->muxConfirmed = false;
                $this->muxFence = $this->enqueuePongSlot();
                $buffer .= $this->codec->encodePing();
            } elseif (isset($this->guardedSids[$sid])) {
                // A guarded inbox gets the same rule (#175): unconfirmed again until the PONG of the PING replayed
                // behind its SUB, and rejected, its operation told, by a limit -ERR ahead of that PONG, which the
                // drain below reads. The slot replaced here is the old connection's, failed by connectOnce().
                $this->unconfirmedSids[$sid] = $this->enqueuePongSlot();
                $buffer .= $this->codec->encodePing();
            }
        }

        // Nothing to replay (no subscriptions, or all have reached their max): no write, no drain.
        if ($buffer === '') {
            return [];
        }

        // A single large buffer is fine here: write() runs inline and suspends on backpressure
        // (#136) - the same path flushReconnectBuffer() takes.
        $this->transport->write($buffer)->await();

        // One bounded poll for the whole replay, so that the server's prompt answers to it are seen: an -ERR
        // that ends the connection aborts this reconnect attempt, and one the server keeps the connection open
        // for, such as a rejected SUB, is reported (#137 keeps the detection, drops the per-sid latency floor).
        $this->drainImmediateServerFrames();

        return $replayed;
    }

    /**
     * Polls for any immediate frames emitted by the server after a protocol write.
     *
     * This is primarily used during reconnect subscription replay, so that a prompt `-ERR` is seen: one
     * that ends the connection fails the attempt, and one the server keeps the connection open for, such as
     * a rejected SUB, is reported.
     *
     * It deliberately does NOT drain message deliveries to user callbacks: this runs inside the
     * reconnect critical section (state still Connecting, `reconnecting` set), and a callback that
     * publishes and hits a write failure would re-enter recoverConnection(), await the in-progress
     * reconnect deferred, and deadlock. Message frames captured here are buffered via handleFrame() and
     * delivered by the normal processIncoming()/heartbeat drain once recovery has completed.
     *
     * These reads run without taking the shared read slot, which is safe because state is not Open
     * for the whole replay window (#148): every reader that takes the slot is state-gated -
     * processIncoming() requires Open/Draining and consumeHeartbeatResponse() requires Open - so no
     * user or heartbeat read can start against the new socket until the recovery flips Open. (A read
     * whose failure starts the recovery releases the slot first, so a read issued from a listener or a
     * handler during the recovery is state-gated like any other.)
     */
    private function drainImmediateServerFrames(): void
    {
        $maxPolls = 16;
        $pollTimeoutMs = 5;

        for ($poll = 0; $poll < $maxPolls; $poll++) {
            try {
                $chunk = $this->transport->readLine(new TimeoutCancellation($pollTimeoutMs / 1000))->await();
            } catch (CancelledException) {
                return;
            }

            if ($chunk === '') {
                return;
            }

            // Per-frame containment (#128): a prompt -ERR that ends the connection still aborts this reconnect
            // attempt (rethrown after the loop), but sibling MSG frames from the same chunk
            // are enqueued first instead of being discarded. handleFrame() ignores +OK frames.
            // A message for a subscription whose queue is full (SlowConsumerPolicy::Error) is dropped
            // and reported instead of failing the attempt: nothing delivers while the reconnect runs,
            // so every attempt would fail the same way until the reconnect gave up and closed the
            // connection - for a subscriber that merely could not keep up.
            try {
                $this->dispatchFrames($this->parser->push($chunk), reportOverflows: true);
            } catch (ProtocolException $parseError) {
                // A mid-chunk parse failure fails this attempt, and the retry's connectOnce()
                // replaces the parser - which would drop the frames it retained (#147). Enqueue
                // them first (the post-recovery drainAllPending() delivers them), then rethrow so
                // attempt-failure semantics stay unchanged.
                try {
                    $this->dispatchFrames($this->parser->takeParsedFrames(), reportOverflows: true);
                } catch (\Throwable $recoveredFailure) {
                    // The rethrow below already fails this attempt; dispatchFrames() enqueued the
                    // recovered MSG frames per frame before rethrowing (#128). What they raised is reported,
                    // as below, so that the server's rejection of a replayed SUB is not lost with the attempt.
                    $this->emitErrorSafely($recoveredFailure);
                }

                throw $parseError;
            } catch (\Throwable $frameFailure) {
                // A failure that does not end the connection does not fail the attempt either: the server
                // rejecting a replayed SUB beyond the maximum subscriptions would otherwise fail every
                // attempt the same way, until the reconnect gave up and closed the connection. Reported
                // instead, as the overflow above is.
                if ($this->frameFailureEndsConnection($frameFailure)) {
                    throw $frameFailure;
                }

                $this->emitErrorSafely($frameFailure);
            }
        }
    }

    /**
     * Computes reconnect delay with exponential backoff, capped at reconnectMaxDelayMs.
     */
    private function backoffDelayMs(int $attempt): int
    {
        $base = max(1, $this->options->reconnectDelayMs);
        // Capped BEFORE the int cast: base * 2^(attempt - 1) leaves the int range after ~60 attempts
        // (PHP turns it into a float, INF eventually), and casting an out-of-range float yields a
        // garbage, possibly negative, delay that delay() rejects - a long reconnect loop crashed
        // instead of backing off at the cap.
        $capped = (int) min($base * (2 ** ($attempt - 1)), max($base, $this->options->reconnectMaxDelayMs));
        $jitter = $this->options->reconnectJitterMs > 0 ? random_int(0, $this->options->reconnectJitterMs) : 0;

        return $capped + $jitter;
    }

    /**
     * Waits for initial PONG while handling expected intermediary control lines. Returns any frames the
     * server coalesced BEHIND the PONG in the same TCP segment (an async INFO, a lame-duck notice, an
     * -ERR, or MSGs for a replayed subscription): they parsed in the same batch and their bytes are
     * already consumed, so returning them lets connectOnce() dispatch them instead of dropping them
     * when this loop returns at the PONG (#157).
     *
     * @return list<ProtocolFrame>
     */
    /**
     * Runs the bounded connect-handshake read loop shared by awaitInitialPong() and awaitServerInfo():
     * polls readHandshakeChunk() within the handshake deadline / poll budget, parses each chunk, and
     * feeds every frame to $onFrame - after auto-handling the two frames both callers treat identically,
     * PING (reply with PONG) and -ERR (throw the connect error). $onFrame returns a non-null value to end
     * the loop with that result, or null to keep polling. Throws a ConnectionException carrying
     * $timeoutMessage if the poll budget or deadline is exhausted first.
     *
     * @template T
     * @param callable(ProtocolFrame, int, list<ProtocolFrame>): (T|null) $onFrame
     * @return T
     */
    private function pollHandshake(string $timeoutMessage, callable $onFrame): mixed
    {
        $deadline = $this->handshakeDeadline();
        $remainingPolls = $this->handshakePollBudget();

        while ($remainingPolls-- > 0 && $this->monotonicSeconds() < $deadline) {
            $chunk = $this->readHandshakeChunk($deadline);
            if ($chunk === null || $chunk === '') {
                continue;
            }

            $frames = $this->parser->push($chunk);

            foreach ($frames as $index => $frame) {
                if ($frame->type === ProtocolFrameType::Ping) {
                    $this->transport->write($this->codec->encodePong())->await();

                    continue;
                }

                if ($frame->type === ProtocolFrameType::Err) {
                    throw $this->connectErrorFromFrame($frame->error);
                }

                $result = $onFrame($frame, $index, $frames);
                if ($result !== null) {
                    return $result;
                }
            }
        }

        throw new ConnectionException($timeoutMessage);
    }

    /**
     * @return list<ProtocolFrame>
     */
    private function awaitInitialPong(): array
    {
        return $this->pollHandshake('Expected PONG after CONNECT', function (ProtocolFrame $frame, int $index, array $frames): ?array {
            if ($frame->type === ProtocolFrameType::Ok) {
                return null;
            }

            if ($frame->type === ProtocolFrameType::Info && $frame->infoPayload !== null) {
                $this->serverInfo = $this->decodeServerInfoPayload($frame->infoPayload, isGreeting: false);

                return null;
            }

            if ($frame->type === ProtocolFrameType::Pong) {
                // Hand back the frames parsed after the PONG in this batch so they are not lost;
                // connectOnce() dispatches them once the parser bound is coupled to max_payload.
                // array_slice with default keys re-indexes, so the result is already a list.
                return array_slice($frames, $index + 1);
            }

            return null;
        });
    }

    /**
     * Waits for and parses the initial INFO frame sent by the server.
     */
    private function awaitServerInfo(): ServerInfo
    {
        return $this->pollHandshake('Expected INFO during connect', function (ProtocolFrame $frame): ?ServerInfo {
            if ($frame->type === ProtocolFrameType::Info && $frame->infoPayload !== null) {
                return $this->decodeServerInfoPayload($frame->infoPayload, isGreeting: true);
            }

            return null;
        });
    }

    /**
     * Returns the absolute handshake deadline based on connect timeout.
     */
    private function handshakeDeadline(): float
    {
        $timeoutSeconds = max(0.001, $this->options->connectTimeoutMs / 1000);

        return $this->monotonicSeconds() + $timeoutSeconds;
    }

    /**
     * Bounds handshake polling for transports that may return empty chunks immediately.
     */
    private function handshakePollBudget(): int
    {
        return max(16, (int) ceil(max(1, $this->options->connectTimeoutMs) / 10));
    }

    /**
     * Reads the next handshake chunk within the remaining timeout budget.
     */
    private function readHandshakeChunk(float $deadline): ?string
    {
        $remainingMs = (int) ceil(($deadline - $this->monotonicSeconds()) * 1000);
        if ($remainingMs <= 0) {
            return null;
        }

        $sliceMs = min($remainingMs, 50);

        try {
            return $this->transport->readLine(new TimeoutCancellation(max(1, $sliceMs) / 1000))->await();
        } catch (CancelledException) {
            return null;
        }
    }

    /**
     * Queues a pong-correlation slot for a PING that is about to be written (see {@see $pongWaiters}).
     * The slot is queued in the same synchronous step that hands its PING to the transport, which
     * takes writes in the order they are made, so queue order matches the order the PINGs reach the
     * wire even when several fibers send concurrently. A PING written from a fiber of its own has its
     * slot queued by that fiber ({@see writeBounded()}): queued before that fiber ran, a PING another
     * fiber wrote meanwhile - the one behind the reply inbox's SUB, say - reached the wire first, and
     * its PONG completed this slot.
     *
     * @return DeferredFuture<null>
     */
    private function enqueuePongSlot(): DeferredFuture
    {
        $slot = $this->newPongSlot();
        $this->pongWaiters[] = $slot;

        return $slot;
    }

    /**
     * A pong-correlation slot that is not queued yet, for a PING that {@see writeBounded()} writes and queues
     * the slot for.
     *
     * @return DeferredFuture<null>
     */
    private function newPongSlot(): DeferredFuture
    {
        /** @var DeferredFuture<null> $slot */
        $slot = new DeferredFuture();
        // Slots without a live waiter (heartbeat placeholders, timed-out flushes) are errored at
        // epoch teardown; suppress unhandled-error reporting - waiters still get the error from
        // their own await().
        $slot->getFuture()->ignore();

        return $slot;
    }

    /**
     * Removes a slot whose PING never reached the wire (the write failed). Only that case may
     * remove mid-queue: no PONG is owed for an unwritten PING, so removal REPAIRS alignment,
     * whereas removing a timed-out-but-written PING's slot would desynchronize it.
     *
     * @param DeferredFuture<null> $slot
     */
    private function discardPongSlot(DeferredFuture $slot): void
    {
        $remaining = [];
        foreach ($this->pongWaiters as $queued) {
            if ($queued !== $slot) {
                $remaining[] = $queued;
            }
        }

        $this->pongWaiters = $remaining;
    }

    /**
     * Errors out every parked pong slot and empties the queue. Must run whenever a connection
     * epoch ends - the reconnect handshake ({@see connectOnce()}) and every terminal close
     * ({@see releaseRuntimeState()}) - so no slot survives into a new TCP connection: a PONG from
     * the new socket must never complete a wait pinned to the old one, and the old PING's answer
     * can no longer arrive (#117, nats.go clearPendingFlushCalls parity).
     */
    private function failPongWaiters(\Throwable $error): void
    {
        $waiters = $this->pongWaiters;
        $this->pongWaiters = [];

        foreach ($waiters as $slot) {
            if (!$slot->isComplete()) {
                $slot->error($error);
            }
        }
    }

    /**
     * Handles non-message frames immediately and queues message frames for delivery. Must not suspend, nor call a listener:
     * the frames behind this one in the chunk are not queued yet, and during a wait another read could bring the next
     * chunk ({@see dispatchFrames()}, #488). What would wait, or calls a listener, is collected instead.
     *
     * @param list<array{\Throwable, string}> $reports Collects what the frame reports, with its log level,
     *        for {@see dispatchFrames()} to report once the whole chunk is queued.
     * @param bool $stale Whether the frame was read on a connection that is gone, replaced or ended before its read
     *        completed, or left by a recovery ({@see handleStaleFrame()}, #182, #205, #472). Only
     *        a MSG, HMSG or +OK still comes here then, and a delivery on the reply inbox is queued without confirming
     *        the replayed inbox.
     * @param bool $reportServerErrors Queue nonfatal server -ERR exceptions for reporting, after recording
     *        any inbox rejection. Other frame failures and fatal server errors still throw.
     * @param list<array{write: Future<null>, generation: int, closes: int, position: int, drain: bool}> $pongWrites
     *        Collects the write of the PONG that answers a PING, started and not waited for ({@see writePong()},
     *        {@see writeDrainPongInItsOwnFiber()}), with the {@see $connectionGeneration} and the {@see $terminalCloses} it
     *        is written on, the PING's $position and whether the drain owns the write, for {@see dispatchFrames()} to wait
     *        for once the whole chunk is queued.
     * @param int $position The frame's place in its chunk, which a PONG's failure is ranked at ({@see holdDispatchFailure()}).
     * @param list<ConnectionEvent> $events Collects the events of an INFO, for {@see dispatchFrames()} to announce once the
     *        whole chunk is queued.
     * @param-out list<array{\Throwable, string}> $reports
     * @param-out list<array{write: Future<null>, generation: int, closes: int, position: int, drain: bool}> $pongWrites
     * @param-out list<ConnectionEvent> $events
     */
    private function handleFrame(ProtocolFrame $frame, array &$reports, array &$pongWrites, bool $stale = false, bool $reportServerErrors = false, int $position = 0, array &$events = []): void
    {
        if ($frame->type === ProtocolFrameType::Ping) {
            // While the connection drains, bounded like every other write of drain() (#149), whichever fiber's read met
            // the PING. The drain keeps what becomes of that write once the read stops waiting (third review of #264). Its
            // failure is not marked as ending the connection, so the read treats it like any other failure: it reports it
            // when it reports failures (the drain's own read, a serving loop's), and throws it otherwise.
            $drainDeadline = $this->state === ConnectionState::Draining ? $this->drainDeadline : null;
            $pongWrites[] = [
                'write' => $drainDeadline === null ? $this->writePong() : $this->writeDrainPongInItsOwnFiber($drainDeadline),
                'generation' => $this->connectionGeneration,
                'closes' => $this->terminalCloses,
                'position' => $position,
                'drain' => $drainDeadline !== null,
            ];

            return;
        }

        if ($frame->type === ProtocolFrameType::Pong) {
            // ANY pong proves the server is alive, so the watchdog resets unconditionally; flush
            // completion is per-PING (#117): the oldest queued slot is the PING this PONG answers
            // (TCP preserves order), so a stale heartbeat PONG completes the heartbeat's
            // placeholder - never a later flush()/drain() waiter's slot.
            $this->outstandingPings = 0;

            $slot = array_shift($this->pongWaiters);
            if ($slot !== null && $slot === $this->muxFence) {
                // The server answered the PING written behind the mux SUB without rejecting the SUB first.
                $this->muxFence = null;
                $this->confirmMux();
            }

            if ($slot !== null) {
                // The same for the PING written behind a guarded inbox's SUB (#175): its PONG confirms that inbox.
                $this->confirmSubscriptionFencedBy($slot);
            }

            if ($slot !== null && !$slot->isComplete()) {
                $slot->complete();
            }

            return;
        }

        if ($frame->type === ProtocolFrameType::Info && $frame->infoPayload !== null) {
            try {
                $this->serverInfo = $this->decodeServerInfoPayload($frame->infoPayload, isGreeting: false);
            } catch (\JsonException $e) {
                // A malformed async INFO (corruption in flight, or a non-conformant server push) must not
                // throw out of the shared read loop and abort delivery of the MSG frames parsed from the
                // same chunk - mirrors the #97 dispatch-containment principle. Skip the bad update and keep
                // the last known serverInfo; surface it to the error listener. (Handshake INFO is decoded
                // separately in awaitServerInfo() and still fails the connect on bad JSON.)
                $reports[] = [new NatsException('Discarding malformed async INFO frame: ' . $e->getMessage()), 'error'];

                return;
            }
            array_push($events, ...$this->handleServerInfoUpdate());

            return;
        }

        if ($frame->type === ProtocolFrameType::Err) {
            $error = $frame->error ?? 'unknown';
            if ($this->isRecoverableServerError($error)) {
                // A permissions violation naming the mux inbox subscription "<muxBase>.*" means this
                // account cannot subscribe to the reply-inbox wildcard, so no request reply can ever be
                // delivered (#167). Drop the dead mux state (so a reconnect does not replay the rejected
                // SUB) and latch $muxRejected: request()/requestMany() then fail fast with a clear,
                // catchable error instead of a silent permanent timeout. The random muxBase makes the
                // substring match unambiguous. ensureMuxInbox() records the mux before it writes the SUB,
                // so this holds whichever read meets the -ERR, the replay of a reconnect included. The
                // requests waiting on the inbox are woken once the latch is set, so that each fails at its
                // next look, wherever its read waits (#180).
                if ($this->muxSid !== null && $this->muxBase !== null && str_contains($error, $this->muxBase)) {
                    // dropSubscriptionState() also clears the sid's slow-consumer exemption flag.
                    $this->dropSubscriptionState($this->muxSid);
                    $this->forgetMux();
                    $this->muxInboxSetup = null;
                    $this->muxRejected = true;
                    $this->wakeMuxWaiters();
                }

                // Generalized #167: a permissions violation naming a subscription subject starves
                // whichever layer routes replies through that sid. Notify the owning layer's
                // registered rejection handler (the pull-pipeline engine) so it fails fast with a
                // clear error instead of spinning on silent deadline retires forever. The subject
                // may appear quoted or bare in the server's -ERR text.
                if (preg_match('/subscription to "?([^\s"\']+)"?/i', $error, $subjectMatch) === 1) {
                    $rejectedSubject = $subjectMatch[1];
                    // A pull consumer inbox being retired has left subscriptionMeta, and keeps its observer (#211).
                    $subjects = array_map(static fn(array $meta): string => $meta['subject'], $this->subscriptionMeta) + $this->retiringInboxes;
                    foreach ($subjects as $rejectedSid => $subscribedSubject) {
                        if ($subscribedSubject === $rejectedSubject && isset($this->subscriptionRejectionHandlers[$rejectedSid])) {
                            // A guarded inbox the server has rejected by name has nothing left to confirm or to
                            // take for the limit's (#175); its owner fails and unsubscribes it.
                            unset($this->unconfirmedSids[$rejectedSid]);
                            try {
                                ($this->subscriptionRejectionHandlers[$rejectedSid])($error);
                            } catch (\Throwable) {
                                // A throwing handler must never break frame dispatch.
                            }
                        }
                    }
                }

                // A permissions violation for a publish names the subject: the requests in flight to it reach no
                // responder and fail at once, instead of at their deadlines ({@see refuseRequestsTo()}), and so do the
                // pulls in flight to it ({@see refuseWatchedPublishesTo()}, #260). "Publish with Reply of" names a reply
                // subject, never this connection's inbox, and is left alone.
                $refusedSubject = self::subjectOfAPublishViolation($error);
                if ($refusedSubject !== null) {
                    $this->refuseRequestsTo($refusedSubject, $error);
                    $this->refuseWatchedPublishesTo($refusedSubject, $error);
                }

                // Non-fatal server error (e.g. a per-subscription permissions violation): surface it
                // to the async error listener instead of tearing down the connection.
                $reports[] = [new NatsException('Server sent recoverable error frame: ' . $error), 'error'];

                return;
            }

            $subscriptionLimit = $this->isSubscriptionLimitError($error);
            if ($subscriptionLimit) {
                // The -ERR names no subject: it rejects the SUB whose answer the server owed next, which is any SUB
                // written with a PING behind it whose PONG has not arrived: the reply inbox's, and each guarded
                // inbox's (#175). Both are dropped before the read fails or reports, so that whichever fiber's read
                // met the -ERR, the operations waiting on them fail at their next look rather than at their deadlines.
                $muxSid = $this->muxSid;
                if ($muxSid !== null && !$this->muxConfirmed) {
                    $this->dropUnconfirmedMux($muxSid);
                }

                $this->rejectUnconfirmedSubscriptions($error);
            }

            // Typed by its reason only (#242): the server may still close the connection behind it.
            $serverError = $subscriptionLimit
                ? new SubscriptionLimitException('Server sent error frame: ' . $error)
                : new ConnectionException('Server sent error frame: ' . $error);
            // Classify before dispatch chooses a failure to throw (#209). Nonfatal server errors reported
            // here cannot hide a configured overflow or handler failure from the same chunk. Reports are
            // emitted after dispatch queues the whole chunk, as for recoverable errors above.
            if (!$this->isServerErrorKeepingTheConnectionOpen($error)) {
                $this->connectionEndingFailures[$serverError] = true;
            } elseif ($reportServerErrors) {
                $reports[] = [$serverError, 'error'];

                return;
            }

            throw $serverError;
        }

        if ($frame->type === ProtocolFrameType::Msg || $frame->type === ProtocolFrameType::HMsg) {
            $sid = $frame->sid;
            if ($sid === null || !isset($this->subscriptions[$sid])) {
                return;
            }

            if ($sid === $this->muxSid && !$stale) {
                // A delivery on the mux proves the server holds it, as its fence PONG does. Recorded here, so
                // that an -ERR later in the same chunk finds it. Not a delivery of the server the connection
                // left (#182): it says nothing about the replayed mux, which the new server's fence PONG confirms.
                $this->confirmMux();
            }

            if (!$stale && isset($this->unconfirmedSids[$sid])) {
                // The same for a guarded inbox (#175): a delivery on it proves the server holds it.
                unset($this->unconfirmedSids[$sid]);
            }

            [$rawHeaders, $payload] = $this->extractHeadersAndPayload($frame);
            $message = new NatsMessage(
                subject: $frame->subject ?? '',
                sid: $sid,
                replyTo: $frame->replyTo,
                payload: $payload,
                rawHeaders: $rawHeaders,
                responder: $this->messageResponder,
            );

            $this->inMsgs++;
            $this->inBytes += strlen($payload);
            $this->enqueueMessage($sid, $message, $reports, $stale);
        }
    }

    /**
     * Splits HMSG combined data into raw headers and payload body bytes.
     *
     * @return array{0: ?string, 1: string}
     */
    private function extractHeadersAndPayload(ProtocolFrame $frame): array
    {
        $payload = $frame->payload ?? '';

        if ($frame->type !== ProtocolFrameType::HMsg || $frame->headerBytes === null || $frame->headerBytes <= 0) {
            return [null, $payload];
        }

        if ($frame->headerBytes > strlen($payload)) {
            throw new ProtocolException('Malformed HMSG frame: header bytes exceed payload length');
        }

        // Header bytes include only the wire header block; remainder is message body.
        $headerBytes = $frame->headerBytes;
        $headers = substr($payload, 0, $headerBytes);
        $body = substr($payload, $headerBytes);

        return [$headers, $body];
    }

    /**
     * How many chunks the connection has dispatched. A SubscriptionQueue tells by it which messages came with the same
     * read, for the bound of its own buffer ({@see \IDCT\NATS\Core\SubscriptionQueue::enqueue()}, #490).
     *
     * @internal Not part of the supported public API.
     */
    public function chunksDispatched(): int
    {
        return $this->chunksDispatched;
    }

    /**
     * Adds a message to a subscription queue and applies slow-consumer policy when the queue was full already before
     * the read that brought the message (#490).
     *
     * The queue is bounded by message COUNT only ({@see NatsOptions::$maxPendingMessagesPerSubscription});
     * there is no byte-based bound, so N large payloads can pin proportional memory per slow
     * subscription (nats.go's pending limits are both count- and byte-based) (#159). What one read brings, up to
     * {@see NatsOptions::$readChunkSizeBytes}, comes on top of the count.
     *
     * Behind the deadline of a drain() nothing is queued any more: the message is counted for the drain's report (#500).
     *
     * @param list<array{\Throwable, string}> $reports Collects a drop policy's report ({@see handleFrame()}).
     * @param bool $stale Whether the server the connection left sent it ({@see handleStaleFrame()}).
     * @param-out list<array{\Throwable, string}> $reports
     */
    private function enqueueMessage(int $sid, NatsMessage $message, array &$reports, bool $stale = false): void
    {
        // Count the message toward auto-unsubscribe accounting at intake - before any slow-consumer
        // drop below - so a dropped message still advances toward the max exactly as it does on the
        // server (which counts messages it SENT, not messages the client managed to deliver). This
        // holds for EVERY policy, including Error: the server decremented its auto-unsub max when it
        // wrote the message, so a client-side slow-consumer drop must not roll this back - doing so
        // desynchronises the count and completeAutoUnsubIfSatisfied() would never fire, leaking the
        // subscription (the #112 invariant it relies on) (#112/#159).
        $this->receivedCounts[$sid] = ($this->receivedCounts[$sid] ?? 0) + 1;

        if ($this->drainDeliverySealed && $sid !== $this->muxSid) {
            // The drain's deadline has passed: no handler gets this message, and the drain's report counts it (#500).
            $this->drainDiscarded = ($this->drainDiscarded ?? 0) + 1;

            return;
        }

        if (!isset($this->pendingMessages[$sid])) {
            // Defensive only: subscribe() creates the queue and it persists (empty between drains,
            // #139) until dropSubscriptionState() removes it, so a routable sid always has one.
            $this->pendingMessages[$sid] = new SplQueue();
        }

        $queue = $this->pendingMessages[$sid];

        // While an earlier chunk is queued and its dispatch still waits (#488), this message stands behind messages nobody
        // could hand over yet: the handler has not fallen behind, and the bound does not count. The queue does not grow
        // from read to read then, since each read hands over all that is queued before it ends. It leaves a queue standing
        // only while a handler of the subscription is running, or after one failed: there the bound counts as ever.
        $behindAHeldUpDispatch = $this->dispatchesHeldUp > 0 && !isset($this->dispatchingSids[$sid]) && !isset($this->stoppedByAFailure[$sid]);
        if ($stale || $behindAHeldUpDispatch || isset($this->unboundedSids[$sid])) {
            // What a lost connection left unread (#472): the recovery reads it in one go, faster than a delivery under
            // way takes it, and nothing else is delivered before the reconnect is done, so the count bound would drop
            // most of a long backlog. It is bounded all the same, by the 4 MiB that the built-in transports read ahead.
            //
            // Mux request inbox (#118): every in-flight reply shares this single sid's queue, so the
            // per-subscription count bound must NOT apply - dropping here would silently break whichever
            // request owns the dropped reply, and there is no backpressure path (the server already sent
            // it). One read alone does not reach the bound (#490), replies that several reads leave queued
            // behind a handler that waits do. Memory is bounded by outstanding request concurrency; a pinned
            // reply is strictly better than a lost one (#159 caveat).
            // An ordered consumer's deliver inbox comes here too (#446). Its queue can grow across reads, while its
            // handler makes requests, up to the server's flow-control window ({@see markSubscriptionUnbounded()}).
            $queue->enqueue($message);
            $this->pendingDirty[$sid] = true;

            return;
        }

        $limit = max(1, $this->options->maxPendingMessagesPerSubscription);

        // Only what earlier reads left counts (#490). A read queues everything it brought before the first message is
        // handed over, and that can be more small messages than the bound: no handler could have taken one of them yet.
        // Counted once per chunk and subscription. Handling a chunk's frames never suspends, so nothing leaves the queue
        // meanwhile but what DropOldest takes out below, and a queue that was full before the chunk still is.
        $queuedBefore = $this->queuedBeforeTheChunk[$sid] ??= $queue->count();

        if ($queuedBefore >= $limit) {
            // A drop policy's report logs at debug level: a routine per-message condition that must not
            // flood error logs. It is made once the chunk is queued, like every report of a read.
            if ($this->options->slowConsumerPolicy === SlowConsumerPolicy::DropOldest) {
                $queue->dequeue();
                $reports[] = [new NatsException('Slow consumer on sid ' . $sid . ': dropped oldest message'), 'debug'];
            } elseif ($this->options->slowConsumerPolicy === SlowConsumerPolicy::DropNewest) {
                $reports[] = [new NatsException('Slow consumer on sid ' . $sid . ': dropped newest message'), 'debug'];

                return;
            } else {
                // Error policy: the overflowing message is dropped (core NATS will not resend it) and
                // the loss is surfaced loudly by THROWING - the single surfacing point. dispatchFrames()
                // decides where it goes: the application's own read is thrown the first one, unless another
                // failure in the chunk outranks it, and reports any later one (#158), and a read that must
                // not fail on it - an operation's read of another subscription's overflow, a reconnect,
                // the heartbeat, a drain - reports it. An extra emitError() here would report the SAME
                // exception twice. The intake count charged above is deliberately NOT rolled back: the
                // server already counted this message toward the auto-unsub max, so it must count here too
                // or completeAutoUnsubIfSatisfied() never fires and the subscription leaks (#159/#112).
                throw new SlowConsumerException($sid);
            }
        }

        $queue->enqueue($message);
        // The queue is now non-empty: record the sid in the dirty set so drainAllPending() scans it.
        // Setting an existing key is idempotent and does NOT change its position, so the set's contents
        // stay a subset of the sids; drainAllPending() re-imposes ascending (registration) order (#162).
        $this->pendingDirty[$sid] = true;
    }

    /**
     * Delivers the queued messages. A SubscriptionQueue whose own buffer is full does not end the delivery
     * ({@see drainPendingForSid()}): with $reportOverflows its overflow is reported at once (unless it is
     * an overflow of $ownSid), and an overflow to throw is held until everything else is delivered. Then
     * the first held one is thrown and the rest are reported, the #158 rule dispatchFrames() follows. With
     * NatsOptions::$slowConsumerErrorsFailOperations the thrown one is reported as well, as a
     * SubscriptionQueue's overflow always was before that option existed: code that swallows an
     * operation's failure must not make it vanish. A handler that fails otherwise does not end the delivery
     * either (#177): its subscription's delivery stops at the failing message, the rest of that subscription
     * left queued for the next pass, which your own next read makes before it reads
     * ({@see deliverStoppedSubscriptions()}, #186), and the other subscriptions' messages are still delivered, in
     * sid order, so that an operation waiting for one of them gets it now rather than with the server's next bytes.
     * The first such failure is held and thrown once the pass is over, ahead of any held overflow, which
     * are then all reported; a second subscription that fails in the same pass is stopped the same way and
     * its failure is reported, since there is one exception to throw. With $reportHandlerFailures (a drain,
     * a read nobody awaits, a serving loop's read, an operation's read) a failure is reported at once instead
     * and that subscription's delivery goes on. A handler of $ownSid that fails is held and thrown either
     * way: it fails the operation it belongs to. Reports are made as the delivery goes, so a drain's deadline,
     * checked before each delivery, counts the time they take, and nothing restarts the pass (#149).
     */
    private function deliverPending(bool $reportOverflows, ?int $ownSid = null, bool $reportHandlerFailures = false): void
    {
        $held = [];
        $heldFailures = [];
        $failure = null;
        try {
            $this->drainAllPending($held, $heldFailures, $reportOverflows, $ownSid, $reportHandlerFailures);
        } catch (\Throwable $e) {
            $failure = $e;
        }

        $this->throwWhatThePassHeld($failure, $heldFailures, $held);
    }

    /**
     * Delivers what is queued for an operation's own subscription ahead of the operation's read ({@see readChunk()},
     * #179), when there is something to deliver and nothing else will: the sid is dirty, no delivery to it is under
     * way further up some fiber's stack (that one resumes and delivers it, in order), and the queued messages are not
     * a disconnect()'s to discard ({@see leftoversBelongToAClose()}). The one subscription is delivered with the rules
     * an operation's read delivers it with ({@see drainPendingForSid()}): its handler is the library's and never
     * suspends, except in an error listener a dropped message is reported to; its overflow and its handler's failure
     * are the operation's own, held and thrown as {@see deliverPending()} throws them. The delivery fires the
     * subscription's wake-up as any delivery does, so other reads waiting for it look again as well - this read
     * among them, since it waits with that wake-up ({@see readChunk()}'s $waitCancellation): the wake-up firing
     * here already ends this read at its next check, and the read's explicit return on a true result below is the
     * same outcome made plain, not a second mechanism.
     *
     * @return bool Whether anything was delivered: the read then returns without reading, and the operation looks.
     */
    private function deliverQueuedForOwnSid(int $ownSid, bool $reportOverflows, bool $reportHandlerFailures): bool
    {
        if (!isset($this->pendingDirty[$ownSid]) || isset($this->dispatchingSids[$ownSid]) || $this->leftoversBelongToAClose()) {
            return false;
        }

        $held = [];
        $heldFailures = [];
        $failure = null;
        $delivered = 0;
        try {
            $delivered = $this->drainPendingForSid($ownSid, $held, $heldFailures, $reportOverflows, $ownSid, $reportHandlerFailures);
        } catch (\Throwable $e) {
            $failure = $e;
        }

        $this->throwWhatThePassHeld($failure, $heldFailures, $held);

        return $delivered > 0;
    }

    /**
     * Continues, ahead of your own read ({@see readChunk()}, #186), the subscriptions whose delivery an earlier pass
     * stopped at a handler failure it held to throw ({@see $stoppedByAFailure}): the rest of each was left queued, in
     * order, for the next pass, which otherwise only a read that receives anything, or a serving loop's read, makes.
     * In sid order, whatever order they stopped in, and with the rules {@see deliverPending()} has for your own read:
     * a handler that throws stops its subscription again, the first such failure is thrown once the pass is over
     * and any other is reported, and a SubscriptionQueue's overflow is held and thrown, or reported, as
     * $reportOverflows says. The pass then goes over the subscriptions stopped while it ran, by a nested read in a
     * handler it ran that the handler caught, or by another fiber's delivery while one of its handlers awaited: the
     * read would otherwise go to the socket with their rest queued and nothing else to continue it. Each
     * subscription at most once per pass, so that the rest of one whose handler throws again here waits for the
     * next read, which throws its next failure: one failure per read.
     *
     * Only these subscriptions: the later sids of a delivery held up in another fiber's handler that awaits stay
     * queued for that delivery, unless a handler failure had already stopped one of them, which is then continued
     * whole, in order, the messages the held-up delivery brought for it included. {@see drainPendingForSid()} keeps
     * its guards: a subscription whose delivery is under way further up some fiber's stack is left to it, still
     * marked, and one that is gone, or whose queue has emptied, loses its mark. A disconnect() that begins while a
     * handler the pass runs awaits does not end the pass: it goes on to the other stopped subscriptions, as any pass
     * under way does. Only a read that would start its pass during the close leaves them to it
     * ({@see leftoversBelongToAClose()}).
     */
    private function deliverStoppedSubscriptions(bool $reportOverflows): void
    {
        $visited = [];
        $held = [];
        $heldFailures = [];
        $failure = null;
        try {
            // The marked subscriptions, then again those stopped while the pass ran - by a nested read in a handler it
            // ran, which the handler caught, or by another fiber's delivery while one of its handlers awaited - each
            // once: the read would otherwise go to the socket with their rest queued and nothing else to continue it.
            while (($stopped = array_diff_key($this->stoppedByAFailure, $visited)) !== []) {
                $sids = array_keys($stopped);
                // The set is in the order the subscriptions were first marked, a sid marked again keeping its place,
                // and two reads can stop them in either order: sorted, like the delivery of a chunk.
                sort($sids);
                foreach ($sids as $sid) {
                    $visited[$sid] = true;
                    $this->drainPendingForSid($sid, $held, $heldFailures, $reportOverflows);
                }
            }
        } catch (\Throwable $e) {
            $failure = $e;
        }

        $this->throwWhatThePassHeld($failure, $heldFailures, $held);
    }

    /**
     * Throws what a delivery pass held, once the pass is over ({@see deliverPending()},
     * {@see deliverQueuedForOwnSid()}, {@see deliverStoppedSubscriptions()}). The first handler failure held by the
     * pass is thrown; the others are reported, as the frame failures behind the one dispatchFrames() rethrows are
     * (#128). One that ended the pass outright wins. Without a failure the first held overflow is thrown and the rest
     * are reported; with NatsOptions::$slowConsumerErrorsFailOperations the thrown one is reported as well, as a
     * SubscriptionQueue's overflow always was before that option existed.
     *
     * @param \Throwable|null $failure What ended the pass outright, if anything did.
     * @param list<\Throwable> $heldFailures The handler failures the pass held ({@see drainPendingForSid()}).
     * @param list<SlowConsumerException> $held The overflows the pass held.
     */
    private function throwWhatThePassHeld(?\Throwable $failure, array $heldFailures, array $held): void
    {
        foreach ($heldFailures as $heldFailure) {
            if ($failure === null) {
                $failure = $heldFailure;

                continue;
            }

            $this->emitErrorSafely($heldFailure);
        }

        $thrownOverflow = null;
        foreach ($held as $overflow) {
            if ($failure === null && $thrownOverflow === null) {
                $thrownOverflow = $overflow;

                continue;
            }

            $this->emitErrorSafely($overflow);
        }

        if ($failure !== null) {
            throw $failure;
        }

        if ($thrownOverflow !== null) {
            if ($this->options->slowConsumerErrorsFailOperations) {
                $this->emitErrorSafely($thrownOverflow);
            }

            throw $thrownOverflow;
        }
    }

    /**
     * {@see deliverPending()} for a delivery whose failures have nobody to be thrown to - a drain's, the
     * heartbeat's, a reconnect handshake's, the one after a reconnect: every overflow and every handler failure
     * is reported, and the rest is still delivered. Nothing is thrown: only a handler can fail during a delivery.
     */
    private function deliverReportingFailures(): void
    {
        $this->deliverPending(reportOverflows: true, reportHandlerFailures: true);
    }

    /**
     * Drains all queued subscription messages in SID order.
     *
     * @param list<SlowConsumerException>|null $heldOverflows Holds the SubscriptionQueue buffer overflows to
     *        throw instead of ending the delivery on them ({@see drainPendingForSid()}).
     * @param list<\Throwable>|null $heldFailures Holds the handler failures to throw instead of ending the
     *        delivery on them ({@see drainPendingForSid()}).
     * @param-out ($heldOverflows is null ? null : list<SlowConsumerException>) $heldOverflows
     * @param-out ($heldFailures is null ? null : list<\Throwable>) $heldFailures
     */
    private function drainAllPending(
        ?array &$heldOverflows = null,
        ?array &$heldFailures = null,
        bool $reportOverflows = false,
        ?int $ownSid = null,
        bool $reportHandlerFailures = false,
    ): void {
        if ($this->pendingDirty === []) {
            // No sid has a buffered message. Return before allocating so a message-free inbound chunk -
            // every heartbeat self-read, and any chunk that carried only control frames - costs O(1)
            // instead of the pre-#162 O(all live subscriptions) scan plus a fresh array_keys() copy.
            return;
        }

        // Iterate ONLY sids with a non-empty queue (the dirty set), so the per-chunk cost is
        // O(sids-with-backlog), independent of the idle-subscription count (#162).
        if (count($this->pendingDirty) === 1) {
            // The common single-active chunk: one sid has backlog. Deliver it directly - no array_keys()
            // copy and no sort() (a single sid is already ordered), so this path is cheaper than the old
            // array_keys(pendingMessages) scan even at one subscription, not just at many idle ones.
            $this->drainPendingForSid(array_key_first($this->pendingDirty), $heldOverflows, $heldFailures, $reportOverflows, $ownSid, $reportHandlerFailures);

            return;
        }

        // Two or more sids have backlog: sort ascending so cross-sid delivery keeps the registration-order
        // sequencing of the old array_keys(pendingMessages) scan (subscribe() inserts sids ascending).
        $sids = array_keys($this->pendingDirty);
        sort($sids);
        foreach ($sids as $sid) {
            $this->drainPendingForSid($sid, $heldOverflows, $heldFailures, $reportOverflows, $ownSid, $reportHandlerFailures);
        }
    }

    /**
     * Computes the maximum inbound MSG/HMSG frame size to accept, derived from the server's negotiated
     * `max_payload`. Inbound payloads never exceed `max_payload`; a margin is added for the HMSG header
     * block, and the bound never drops below {@see ProtocolParser::DEFAULT_MAX_FRAME_SIZE} so small-
     * `max_payload` servers keep the historical headroom. When `max_payload` is not advertised, a
     * generous bound is used rather than the conservative default. (#94)
     */
    private function inboundFrameBound(): int
    {
        $serverInfo = $this->serverInfo;
        if ($serverInfo === null || $serverInfo->maxPayload <= 0) {
            return 64 * 1024 * 1024; // 64 MiB
        }

        return max(ProtocolParser::DEFAULT_MAX_FRAME_SIZE, $serverInfo->maxPayload + 1024 * 1024);
    }

    /**
     * Validates that payload size does not exceed server max_payload.
     */
    private function enforceMaxPayload(int $totalBytes): void
    {
        if ($this->serverInfo === null) {
            return;
        }

        $max = $this->serverInfo->maxPayload;
        if ($max > 0 && $totalBytes > $max) {
            throw new ProtocolException(sprintf(
                'Payload size %d exceeds server max_payload of %d',
                $totalBytes,
                $max,
            ));
        }
    }

    /**
     * Parses an INFO payload JSON fragment into ServerInfo.
     *
     * Only an INFO read after CONNECT that answers it (`connect_info: true`) sets the account (`remote_account`,
     * `acc_is_sys`). Any other INFO read after CONNECT keeps the account of {@see $serverInfo}: only that answer
     * carries the account, and `acc_is_sys` is left out when false, so a missing field says nothing.
     *
     * @param bool $isGreeting Whether the INFO greets a new connection (a connect or a reconnect). The greeting starts
     *        the account over at null and false, whatever it carries: it is read before CONNECT, in plaintext before a
     *        TLS upgrade, and a server sends the account only in the answer to CONNECT.
     */
    private function decodeServerInfoPayload(string $infoPayload, bool $isGreeting): ServerInfo
    {
        $data = json_decode($infoPayload, true, 512, JSON_THROW_ON_ERROR);
        // Valid JSON that is not an object is as malformed as broken JSON. A number ("INFO 1") used to fail
        // the read with a TypeError in fromInfoPayload(), and an array ("INFO [1]"), which decodes to a PHP
        // array like an object does, replaced the server info with defaults. The parser has trimmed the payload.
        if (!str_starts_with($infoPayload, '{')) {
            throw new \JsonException('INFO payload is not a JSON object');
        }

        /** @var array<string,mixed> $data */
        $info = ServerInfo::fromInfoPayload($data);
        if ($isGreeting) {
            return $info->withAccountOf(null);
        }

        if (($data['connect_info'] ?? false) !== true) {
            return $info->withAccountOf($this->serverInfo);
        }

        return $info;
    }

    /**
     * Builds the exception for a server -ERR received during the connect handshake, classifying
     * authorization/authentication failures as {@see AuthenticationException} so the reconnect loop
     * does not retry them (#46).
     */
    private function connectErrorFromFrame(?string $error): ConnectionException
    {
        $error ??= 'unknown';
        $normalized = strtolower($error);

        if (str_contains($normalized, 'authorization') || str_contains($normalized, 'authentication')) {
            return new AuthenticationException('Server rejected authentication during connect: ' . $error);
        }

        return new ConnectionException('Server error during connect: ' . $error);
    }

    /**
     * Returns true when a server -ERR is documented as connection-nonfatal.
     */
    private function isRecoverableServerError(string $error): bool
    {
        $normalized = strtolower(trim($error, " '\t\r\n\0\x0B"));

        if ($normalized === 'invalid subject') {
            return true;
        }

        return str_starts_with($normalized, 'permissions violation for subscription to ')
            || str_starts_with($normalized, 'permissions violation for publish to ');
    }

    /**
     * Returns true for a server -ERR the server sends while keeping the connection open: any permissions
     * violation (for a publish, a publish with a reply subject, or a subscription), a SUB beyond the maximum
     * subscriptions, and an invalid publish subject. nats-server sends these without closing the connection,
     * where it closes it after every other -ERR (Stale Connection, Authorization Violation, Maximum Payload
     * Violation, ...). The recoverable ones ({@see isRecoverableServerError()}, which also takes an invalid
     * subject) never fail a read and do not get here. One exception: when an account's subscription limit is
     * lowered below what a client holds, the server sends 'maximum subscriptions exceeded' and then closes
     * the connection, which the EOF that follows ends.
     */
    private function isServerErrorKeepingTheConnectionOpen(string $error): bool
    {
        $normalized = strtolower(trim($error, " '\t\r\n\0\x0B"));

        return str_starts_with($normalized, 'permissions violation')
            || $this->isSubscriptionLimitError($error)
            || $normalized === 'invalid publish subject';
    }

    /**
     * Returns true for the -ERR rejecting a SUB beyond the connection's subscription limit. It names neither the
     * subject nor the sid, so only the order of the server's answers can tie it to a SUB ({@see $muxConfirmed}).
     * The one classifier of that -ERR: the JetStream operations whose guarded inbox's rejection handler got its
     * text ({@see subscribeGuarded()}) ask it, through NatsClient, rather than match the text themselves.
     *
     * @internal Low-level mechanism for the JetStream reply inboxes; not general API.
     */
    public function isSubscriptionLimitError(string $error): bool
    {
        return strtolower(trim($error, " '\t\r\n\0\x0B")) === 'maximum subscriptions exceeded';
    }

    /**
     * Starts the periodic ping timer based on configured interval.
     */
    private function startPingTimer(): void
    {
        $this->cancelPingTimer();
        $this->outstandingPings = 0;

        $intervalSeconds = $this->options->pingIntervalSeconds;
        if ($intervalSeconds <= 0) {
            return;
        }

        // The repeat closure must not bind $this strongly: Revolt's driver holds it until cancel,
        // and none of the cancel paths fire for a healthy connection the application simply stops
        // referencing - the timer would root the whole connection graph (open socket, handler
        // closures, buffers) in the event loop forever, PINGing and even delivering messages to
        // abandoned handlers (#126).
        $weakSelf = \WeakReference::create($this);
        $this->pingTimerId = EventLoop::repeat($intervalSeconds, static function (string $timerId) use ($weakSelf): void {
            $self = $weakSelf->get();
            if ($self === null) {
                EventLoop::cancel($timerId);

                return;
            }

            $self->pingTimerTick();
        });
    }

    /**
     * One heartbeat tick: verify the liveness budget, send PING, and consume the PONG.
     */
    /**
     * From the heartbeat timer: cancel the ping timer and attempt recovery, forcing the connection
     * Closed if recovery itself throws. Shared by the missed-PONG (maxPingsOut) and PING-write-failure
     * paths of pingTimerTick().
     *
     * @param \Throwable $cause Why the heartbeat gave up on the connection (#172).
     * @param int $closes The {@see $terminalCloses} when the tick began.
     */
    private function recoverFromHeartbeatFailure(int $generation, int $closes, \Throwable $cause): void
    {
        // The failure came from a connection since replaced (the application closed and reopened it while
        // this tick's PING write was suspended): the new connection, and its own heartbeat, are healthy. Or
        // from one that ended while the write was suspended, its end announced already: with reconnect off or
        // no reconnect attempt allowed (#268), recovering closed it a second time and announced a second Closed.
        if ($generation !== $this->connectionGeneration || $closes !== $this->terminalCloses) {
            return;
        }

        $this->cancelPingTimer();

        try {
            $this->recoverConnection(cause: $cause);
        } catch (\Throwable) {
            $this->state = ConnectionState::Closed;
        }
    }

    private function pingTimerTick(): void
    {
        if ($this->state !== ConnectionState::Open) {
            $this->cancelPingTimer();

            return;
        }

        // The connection this tick checks: its PING write and PONG read suspend, and the application may
        // close and reopen the connection meanwhile, or another fiber end it.
        $generation = $this->connectionGeneration;
        $closes = $this->terminalCloses;
        $this->outstandingPings++;

        if ($this->outstandingPings > $this->options->maxPingsOut) {
            $this->recoverFromHeartbeatFailure($generation, $closes, new ConnectionException(
                match ($this->options->maxPingsOut) {
                    0 => 'The heartbeat allows no unanswered PING (maxPingsOut is 0)',
                    1 => 'The server did not answer the last PING',
                    default => sprintf('The server did not answer the last %d PINGs', $this->options->maxPingsOut),
                },
            ));

            return;
        }

        // The heartbeat PING occupies a pong-correlation slot even though nothing awaits it
        // (#117): its PONG must consume ITS queue position - otherwise a heartbeat PONG left
        // unconsumed by the bounded self-read below would complete the next flush()/drain()
        // waiter's slot one PING early.
        $slot = $this->enqueuePongSlot();

        try {
            $this->writeControlFrame($this->codec->encodePing())->await();
        } catch (\Throwable $pingError) {
            // The PING never hit the wire: drop its slot so correlation stays aligned (the
            // recovery below clears the rest on the epoch change anyway).
            $this->discardPongSlot($slot);
            $this->recoverFromHeartbeatFailure($generation, $closes, $pingError);

            return;
        }

        // Consume the server PONG ourselves so liveness detection does not depend on the
        // application actively calling processIncoming(). If a user read is already running,
        // it will consume the PONG instead and reset the counter.
        $this->consumeHeartbeatResponse($generation);
    }

    /**
     * Safety net for clients abandoned without disconnect()/drain(): stop the heartbeat and close
     * the socket best-effort. Only reachable because the ping timer holds $this weakly (#126);
     * transport teardown is deferred via EventLoop::queue because spawning fibers inside a
     * destructor (possibly during GC) is unsafe.
     */
    public function __destruct()
    {
        $this->cancelPingTimer();

        if ($this->state !== ConnectionState::Open) {
            return;
        }

        $transport = $this->transport;
        EventLoop::queue(static function () use ($transport): void {
            try {
                $transport->close()->await();
            } catch (\Throwable) {
                // Best-effort teardown of an abandoned connection.
            }
        });
    }

    /**
     * Performs a short, bounded read to consume the heartbeat PONG (and any other control frames)
     * without colliding with an in-flight user read. Any message frames captured during this read
     * are delivered immediately via drainAllPending(); control frames (PONG/PING/INFO) are handled
     * inline.
     *
     * @param int|null $generation The {@see $connectionGeneration} of the tick's PING, handed to
     *                             recoverConnection() when the read fails; null for the current connection.
     */
    private function consumeHeartbeatResponse(?int $generation = null): void
    {
        // The tick's entry guard checked Open, but the PING write above is a suspension point: a
        // recovery entered meanwhile owns the socket (possibly mid-handshake/replay on a fresh
        // one), and a heartbeat read here would collide with its reads (#148).
        if ($this->state !== ConnectionState::Open) {
            return;
        }

        if ($this->readInProgress) {
            return;
        }

        // The tick's PING can finish after another fiber replaced its connection. Its read is obsolete.
        if ($generation !== null && $generation !== $this->connectionGeneration) {
            return;
        }

        $generation ??= $this->connectionGeneration;
        $closes = $this->terminalCloses;
        $parser = $this->parser;

        $timeoutSeconds = min(2.0, max(0.05, (float) $this->options->pingIntervalSeconds));

        $this->readInProgress = true;

        $closedError = null;
        $protocolViolation = null;
        try {
            $chunk = $this->transport->readLine(new TimeoutCancellation($timeoutSeconds))->await();
        } catch (TransportClosedException $peerClosed) {
            // The peer closed the socket during the heartbeat read. Recover, but only after the
            // finally clears readInProgress (recoverConnection -> connectOnce reads the socket).
            $closedError = $peerClosed;
            $chunk = '';
        } catch (ProtocolException $violation) {
            // A transport-level protocol violation surfaced on the TIMER's read. Some of these are
            // ONE-SHOT (the WebSocket transport's deferred processFrames terminals - inflate
            // failure, RSV1 gate, fragment bound - whose offending bytes are already consumed):
            // swallowing here would drop the violation forever and leave a corrupt stream running
            // silently. Surface + recover after the finally, mirroring the user-read path.
            $protocolViolation = $violation;
            $chunk = '';
        } catch (\Throwable) {
            // No PONG within the window (or a transient read error); leave escalation to the next
            // tick or to the application's own processIncoming() loop.
            return;
        } finally {
            $this->readInProgress = false;
            $this->signalReadSlotFree();
        }

        if ($protocolViolation !== null) {
            // emitErrorSafely, not emitError: emitError() logs BEFORE its listener-throw guard, so a
            // throwing user logger would skip the recovery below and escape into the event-loop
            // timer - and the violation is ONE-SHOT (the WS transport nulls it before throwing), so
            // the skipped recovery would never be retried from a re-raised violation, leaving the
            // corrupt stream running as Open (#150 containment).
            $this->emitErrorSafely($protocolViolation);
            try {
                $this->recoverConnection(failedGeneration: $generation, cause: $protocolViolation);
            } catch (\Throwable) {
                $this->state = ConnectionState::Closed;
            }

            return;
        }

        if ($closedError !== null) {
            // The connection this read was on ended while it waited, and its end was announced: typically the next
            // tick gave up on an unanswered PING and closed the socket under this read, whose EOF is that close's own.
            // Recovering here closed the connection a second time, with reconnect off or no reconnect attempt allowed
            // (#268), and announced a second Closed carrying that EOF. A connection opened since is not this read's:
            // its own reads report its loss.
            if ($this->terminalCloses !== $closes) {
                return;
            }

            try {
                $this->recoverConnection(failedGeneration: $generation, cause: $closedError);
            } catch (\Throwable) {
                $this->state = ConnectionState::Closed;
            }

            return;
        }

        if ($chunk === '') {
            return;
        }

        $dispatchError = null;
        try {
            $frames = $parser->push($chunk);

            try {
                $this->dispatchFrames($frames, generation: $generation, closes: $closes);
            } catch (\Throwable $e) {
                // Contained per frame (#128): the sibling MSG frames are already enqueued below.
                $dispatchError = $e;
            }

            // The PONG handled above (dispatchFrames) resets the outstanding-ping counter; do not
            // reset on any other frame, so an unresponsive server still trips maxPingsOut.

            // Deliver any message frames captured during the heartbeat read instead of leaving
            // them buffered until the next processIncoming(), mirroring processIncoming(). A handler
            // that throws, or a full SubscriptionQueue, is reported and the rest is still delivered:
            // there is nobody to throw either to on this path.
            $this->deliverReportingFailures();
        } catch (ProtocolException $parseError) {
            // A mid-chunk parse failure: frames parsed before it are already consumed from the
            // wire and would otherwise vanish (#147). Deliver them through the normal
            // enqueue/dispatch path and surface the failure; escalation (recovery) stays with the
            // ping watchdog / next user read, not with the event-loop timer.
            // Contained like the clean-path dispatch above: surfaced below, never thrown out of the timer -
            // and a delivery failure does not hide a dispatch failure, nor the other way round.
            try {
                $this->dispatchFrames($parser->takeParsedFrames(), generation: $generation, closes: $closes);
            } catch (\Throwable $e) {
                $dispatchError = $e;
            }

            $this->deliverReportingFailures();

            // Safely: an exception thrown from this catch block would escape the timer (the catch
            // below does not cover its sibling), and a throwing user logger must not do that.
            $this->emitErrorSafely($parseError);
        } catch (\Throwable $unexpected) {
            // The dispatch and the delivery are contained above, so nothing else is expected here. Should
            // anything throw, it is reported: never thrown out of the event-loop timer.
            $this->emitErrorSafely($unexpected);
        }

        if ($dispatchError !== null) {
            // Previously a fatal frame (e.g. a server -ERR) observed during the heartbeat read was
            // swallowed whole. Surface it through the error listener (#128) - safely, since a throwing
            // user logger must not reach the event-loop timer.
            $this->emitErrorSafely($dispatchError);

            // A frame that ends the connection recovers it here as well, like a socket the peer closed
            // (#171): left Open until the next tick, the connection failed whichever operation came first.
            if ($this->frameFailureEndsConnection($dispatchError)) {
                try {
                    $this->recoverConnection(failedGeneration: $generation, cause: $dispatchError);
                } catch (\Throwable) {
                    $this->state = ConnectionState::Closed;
                }
            }
        }
    }

    /**
     * Cancels the active ping timer if running.
     */
    private function cancelPingTimer(): void
    {
        if ($this->pingTimerId !== null) {
            EventLoop::cancel($this->pingTimerId);
            $this->pingTimerId = null;
        }
    }

    /**
     * Invokes the configured connection lifecycle listener, swallowing any exception it raises so a
     * faulty handler cannot wedge the connection runtime.
     */
    private function emitEvent(ConnectionEvent $event, ?\Throwable $error = null): void
    {
        if ($event === ConnectionEvent::Closed) {
            // A drain() under way must not announce this close again when it ends.
            $this->closedAnnounced = true;
        }

        $this->logLifecycleEvent($event, $error);
        $this->notifyConnectionListener($event, $error);
    }

    /**
     * Logs a lifecycle transition, whether or not a connection listener is configured (#69). Guarded like the
     * listener: a throwing user logger must neither keep the transition from the listener nor break the caller -
     * a drain() or disconnect() that is closing the connection.
     */
    private function logLifecycleEvent(ConnectionEvent $event, ?\Throwable $error): void
    {
        try {
            if ($error !== null) {
                $this->logger->warning('NATS connection ' . $event->name, ['event' => $event->name, 'exception' => $error]);
            } else {
                $this->logger->info('NATS connection ' . $event->name, ['event' => $event->name]);
            }
        } catch (\Throwable) {
            // Swallowed: see above.
        }
    }

    /**
     * Calls the configured connection listener, if any, counting the Connected and Reconnected calls while they
     * run ({@see $openListenerCalls}).
     */
    private function notifyConnectionListener(ConnectionEvent $event, ?\Throwable $error): void
    {
        $listener = $this->options->connectionListener;
        if ($listener === null) {
            return;
        }

        $announcesOpen = $event === ConnectionEvent::Connected || $event === ConnectionEvent::Reconnected;
        if ($announcesOpen) {
            $this->openListenerCalls++;
        }

        try {
            $listener($event, $error);
        } catch (\Throwable) {
            // A throwing listener must never break connection handling.
        } finally {
            if ($announcesOpen) {
                $this->openListenerCalls--;
            }
        }
    }

    /**
     * Announces a connection that a reconnect has just opened, once the reconnect is over
     * ({@see recoverConnection()}): $event is Reconnected, or Connected for the first-ever open.
     *
     * The open is logged at once, and the listener is called at once as well - unless a Connected or Reconnected
     * listener call is already running. The reconnect was then most likely run by an operation that call waits
     * for, which found the connection the call announced gone already. Called from that operation, the listener
     * would run nested inside the call that waits for it, and under a server that drops every new connection the
     * calls would nest one level deeper with every connection - a suspended fiber each, with the operation that
     * ran the first reconnect blocked until the server settles. The listener is called from the event loop
     * instead, and the operation goes on at once. So does the reconnect's delivery of what it read during its
     * replay: the subscription handlers can then get messages from the new connection before the listener hears
     * of it.
     *
     * Either way the listener hears of the connection only while it is still the open one: not once it is closed
     * or being closed, nor once it was replaced, and not once it was lost - then the listener hears of neither
     * the open nor the loss ({@see performRecovery()}). A Reconnected listener call therefore always finds the
     * connection Open, and never comes after the Closed that ended it.
     */
    private function announceOpen(ConnectionEvent $event): void
    {
        $generation = $this->connectionGeneration;
        $this->unannouncedOpen = ['event' => $event, 'generation' => $generation];
        $this->logLifecycleEvent($event, null);

        if ($this->openListenerCalls > 0) {
            EventLoop::queue(function () use ($generation): void {
                $this->notifyOpen($generation);
            });

            return;
        }

        $this->notifyOpen($generation);
    }

    /**
     * Calls the connection listener for the open of the connection of $generation, if it is still the open one
     * and the listener has not heard of it yet ({@see announceOpen()}).
     */
    private function notifyOpen(int $generation): void
    {
        $unannounced = $this->unannouncedOpen;
        // Lost first: performRecovery() dropped the announcement.
        if ($unannounced === null || $unannounced['generation'] !== $generation) {
            return;
        }

        $this->unannouncedOpen = null;
        // Closed or being closed, or replaced since by a connect() after a close. A loss would have dropped the
        // announcement (see above), so the state is Open unless the user closed the connection; it is checked all
        // the same, as the one thing a Reconnected listener may count on.
        if ($this->closing || $this->connectionGeneration !== $generation || $this->state !== ConnectionState::Open) {
            return;
        }

        $this->notifyConnectionListener($unannounced['event'], null);
    }

    /**
     * Logs an asynchronous error and invokes the configured error listener, swallowing any exception
     * either raises ({@see emitErrorSafely()}).
     *
     * @internal Public only so client-side buffers (SubscriptionQueue slow-consumer drops, #134)
     *           can report through the same listener/logger; not part of the supported API.
     */
    public function emitError(\Throwable $error, string $logLevel = 'error'): void
    {
        // Routine, high-frequency conditions (slow-consumer drops) log at debug so they cannot flood
        // error logs on a per-message hot path; genuine errors stay at error level. The error listener
        // is always notified regardless of level (callers opted in and can throttle themselves), also
        // when the logger throws: a SubscriptionQueue's drop report used to fail the read that delivered
        // it, and under DropOldest lose the message it had just made room for.
        $this->emitErrorSafely($error, $logLevel);
    }

    private function logError(\Throwable $error, string $logLevel): void
    {
        $this->logger->log($logLevel, 'NATS connection error: ' . $error->getMessage(), ['exception' => $error]);
    }

    private function notifyErrorListener(\Throwable $error): void
    {
        $listener = $this->options->errorListener;
        if ($listener === null) {
            return;
        }

        try {
            $listener($error);
        } catch (\Throwable) {
            // A throwing listener must never break connection handling.
        }
    }

    /**
     * Reacts to an async INFO update: takes over the servers it names, and returns the discovery / lame-duck lifecycle
     * events to announce when the advertised cluster topology or shutdown state changes. {@see dispatchFrames()}
     * announces them once the whole chunk is queued (#488).
     *
     * A lame-duck notice (`ldm`) means a LameDuck once per connection, after DiscoveredServers when the same INFO
     * names new peers, and starts nothing else (#265). The server keeps the connection after the notice for its
     * grace period (10 s by default) and then closes its clients one at a time over its lame-duck duration, so
     * the replies already on their way still arrive on this connection; the reconnect runs once the server has
     * closed it, as for any lost connection, and dials the peers the INFO advertised. Failing over at the notice
     * (#47) closed the socket a reply was coming on: the operation whose read brought the notice lost its reply
     * whenever the reply came in a later read than the INFO. nats.go, nats.java, nats.js and nats.py do not
     * reconnect on the notice either. {@see ServerInfo::$lameDuckMode} stays set for the connection, which
     * {@see \IDCT\NATS\JetStream\JetStreamContext::diagnoseNoResponders()} reads.
     *
     * @return list<ConnectionEvent>
     */
    private function handleServerInfoUpdate(): array
    {
        $info = $this->serverInfo;
        if ($info === null) {
            return [];
        }

        $events = [];

        // On a 2.12+ server ({@see sendsInfoAfterPong()}), the first INFO after a seed left out for a plaintext INFO
        // (#307) stands in for that seed: its list fills the pool without a DiscoveredServers event, as the seed's
        // does. The INFOs after it announce theirs, as does every INFO of a server before 2.12.
        $standsInForTheSeed = $this->discoveryAwaitsInfoInsideTls;
        $this->discoveryAwaitsInfoInsideTls = false;

        if ($info->connectUrls !== [] && $this->adoptConnectUrls($info->connectUrls, $this->connectedServer)) {
            // The discovery pool is updated first, so that the reconnect that follows the server's close can dial a
            // freshly-advertised peer, with the scheme and credentials of this connection's server (#306).
            if (!$standsInForTheSeed) {
                $events[] = ConnectionEvent::DiscoveredServers;
            }
        }

        if ($info->lameDuckMode && !$this->lameDuckAnnounced) {
            $this->lameDuckAnnounced = true;
            $events[] = ConnectionEvent::LameDuck;
        }

        return $events;
    }

    /**
     * Validates a NATS subject string against protocol rules.
     *
     * @param bool $allowWildcards Whether * and > tokens are permitted (subscribe only).
     */
    private function validateSubject(string $subject, bool $allowWildcards = false): void
    {
        $problem = Subject::problem($subject, $allowWildcards);
        if ($problem !== null) {
            throw new ProtocolException($problem);
        }
    }

    /**
     * Validates a publish-path subject, memoizing subjects that already passed (#136).
     *
     * Validation is pure (protocol rules on the string only), so a subject that passed once never
     * needs re-scanning - repeat publishes and request targets skip the regex + token walk. Must
     * NOT be used for per-request reply inboxes (unique per request - pure cache pollution) nor
     * for subscribe subjects (those validate with allowWildcards, a laxer rule set that must not
     * leak into publish validation). Unique $JS.ACK reply subjects do flow through here as ack
     * publish subjects and churn the memo; the full reset at the cap bounds that churn.
     */
    private function validateSubjectCached(string $subject): void
    {
        if (isset($this->validatedSubjects[$subject])) {
            return;
        }

        $this->validateSubject($subject);

        if (count($this->validatedSubjects) >= self::VALIDATED_SUBJECTS_MAX) {
            $this->validatedSubjects = [];
        }

        $this->validatedSubjects[$subject] = true;
    }

    /**
     * Validates a NATS queue group name against protocol rules.
     *
     * Queue groups are interpolated into the SUB control line, so they must not
     * be empty or contain whitespace/CR/LF that could break or inject wire frames.
     */
    private function validateQueueGroup(string $queue): void
    {
        if ($queue === '') {
            throw new ProtocolException('Queue group must not be empty');
        }

        if (preg_match('/[\s\r\n]/', $queue)) {
            throw new ProtocolException('Queue group must not contain whitespace');
        }
    }

    /**
     * Delivers buffered messages to a single subscription callback in FIFO order.
     *
     * @param list<SlowConsumerException>|null $heldOverflows When an array, an overflow of this
     *        subscription's own SubscriptionQueue buffer - thrown by its handler once the queue dropped and
     *        counted the message - does not end the delivery: with $reportOverflows it is reported at once
     *        (unless $sid is $ownSid), otherwise it is held here, to be thrown. When null such an overflow
     *        ends the delivery.
     * @param list<\Throwable>|null $heldFailures When an array, anything else the handler throws that is not
     *        reported (see $reportHandlerFailures) does not end the delivery either (#177): it is held here, to
     *        be thrown once the pass is over, and this subscription's delivery stops at the failing message for
     *        this pass, the rest of it left queued, in order, and the sid dirty and marked as stopped
     *        ({@see $stoppedByAFailure}), so that the next pass continues it: your own next read makes one before
     *        it reads (#186). The other subscriptions' messages queued behind it are then still delivered. When
     *        null such a failure ends the delivery and propagates, and the sid is not marked: that caller,
     *        drainSubscription(), reports it and delivers the rest itself.
     * @param bool $reportHandlerFailures Report anything else the handler throws at once and go on, unless
     *        $sid is $ownSid: the handler of an operation's own subscription that fails still fails the
     *        operation.
     * @param-out ($heldOverflows is null ? null : list<SlowConsumerException>) $heldOverflows
     * @param-out ($heldFailures is null ? null : list<\Throwable>) $heldFailures
     * @return int How many messages this pass handed to the handler, a message its handler threw on included:
     *         zero when the sid had nothing to deliver, is already being delivered further up the stack, or was
     *         dropped at its auto-unsubscribe cap before a delivery ({@see deliverQueuedForOwnSid()}).
     */
    private function drainPendingForSid(
        int $sid,
        ?array &$heldOverflows = null,
        ?array &$heldFailures = null,
        bool $reportOverflows = false,
        ?int $ownSid = null,
        bool $reportHandlerFailures = false,
    ): int {
        $queue = $this->pendingMessages[$sid] ?? null;
        if ($queue === null) {
            return 0;
        }

        if (!isset($this->subscriptions[$sid])) {
            // The subscription is gone; its backlog is undeliverable. Drop it (and its dirty-set entry and
            // stopped mark) instead of retaining state that drainAllPending() would re-scan.
            unset($this->pendingMessages[$sid], $this->pendingDirty[$sid], $this->stoppedByAFailure[$sid]);

            return 0;
        }

        if ($queue->isEmpty()) {
            // Nothing buffered. The queue persists empty until the subscription is dropped (#139) - the
            // previous unset-on-empty meant one SplQueue alloc/free per delivered message in the
            // promptly-drained common case. Clear any dirty-set entry so the invariant (dirty IFF
            // non-empty) holds even when a reentrant drain emptied this sid earlier in the same pass, and
            // the stopped mark with it: nothing is left to continue (#186).
            unset($this->pendingDirty[$sid], $this->stoppedByAFailure[$sid]);

            return 0;
        }

        if (isset($this->dispatchingSids[$sid])) {
            // Already delivering this sid further up the stack (a handler awaited and suspended). Do
            // not re-enter: the suspended loop resumes and drains whatever we enqueued meanwhile, so
            // ordering holds and a handler is never invoked on top of itself.
            return 0;
        }

        $this->dispatchingSids[$sid] = $this->currentFiberId();

        // Deliveries made by THIS pass, for the mid-drain budget check below: the head delivery of a
        // pass is always permitted (drain()'s dedicated final pass keeps its pinned deliver-what-the-
        // flush-could-not contract), so only iteration 2+ consults the deadline.
        $deliveredThisPass = 0;

        try {
            while (!$queue->isEmpty()) {
                if ($this->drainDeadline !== null && $this->monotonicSeconds() >= $this->drainDeadline) {
                    // The drain budget ran out mid-pass: stop before the NEXT delivery, so a handler
                    // that consumes budget per message (e.g. a bounded ack publish timing out per
                    // delivery) cannot serially extend drain() a whole pass (~K x the per-publish
                    // bound) past its deadline. The remainder stays queued (the sid stays dirty via
                    // the finally below) and drain()'s own deadline check then reports the discard
                    // loudly, exactly as it does for a backlog that never got a pass (#149). Keyed on
                    // the deadline alone, not the Draining state: a drain that winds down without a
                    // connection (the reconnect outlasted its budget) is bounded the same way. A drain
                    // with a connection seals its delivery phase here, if its timer has yet to (#213),
                    // and the check below then stops the pass before its first delivery as well.
                    $this->sealDrainDelivery(expired: true);
                    if ($deliveredThisPass > 0) {
                        break;
                    }
                }

                // The delivery phase of the drain is over (#213): no handler gets another message, the first
                // of a new pass included, since its request-based ack would be refused, and what is still
                // queued is what the drain counted as discarded.
                if ($this->drainDeliverySealed) {
                    break;
                }

                if (!array_key_exists($sid, $this->subscriptions)) {
                    break;
                }

                $max = $this->autoUnsubMax[$sid] ?? null;
                if ($max !== null && ($this->deliveredCounts[$sid] ?? 0) >= $max) {
                    // Gate DELIVERY at the cap, not just the aftermath: an auto-unsub armed with
                    // max <= already-delivered while a backlog was still queued (completeAutoUnsub
                    // deferred on the non-empty backlog) would otherwise dequeue and deliver exactly
                    // one message past the max before the post-delivery check below fired. Drop the
                    // sid here without invoking the handler once more (#156). The post-delivery check
                    // still handles the #112 flush case where max > delivered on entry.
                    $this->dropSubscriptionState($sid);

                    break;
                }

                /** @var NatsMessage $message */
                $message = $queue->dequeue();
                $this->deliveredCounts[$sid] = ($this->deliveredCounts[$sid] ?? 0) + 1;
                $deliveredThisPass++;
                try {
                    $this->subscriptions[$sid]($message);
                } catch (SlowConsumerException $overflow) {
                    if ($heldOverflows !== null && $overflow->sid === $sid) {
                        // This subscription's SubscriptionQueue buffer is full: the queue dropped the message
                        // and counted it. The subscriber fell behind - no reason to stop delivering. The
                        // message counts toward this pass like any other, and a report is made here, at
                        // once, so drain()'s deadline check above also counts the time a slow listener takes.
                        // (An overflow of another sid is the handler's own failure: one its own read threw.)
                        if ($reportOverflows && $sid !== $ownSid) {
                            $this->emitErrorSafely($overflow);
                        } else {
                            $heldOverflows[] = $overflow;
                        }
                    } elseif ($reportHandlerFailures && $sid !== $ownSid) {
                        $this->emitErrorSafely($overflow);
                    } elseif ($heldFailures !== null) {
                        // Held like any other failure of the handler, below: this subscription's delivery
                        // stops here for this pass, marked for your next read, and the other subscriptions'
                        // messages are still delivered.
                        $heldFailures[] = $overflow;
                        $this->stoppedByAFailure[$sid] = true;
                        $this->wakeReadsContinuingStoppedSubscriptions();

                        break;
                    } else {
                        throw $overflow;
                    }
                } catch (\Throwable $handlerFailure) {
                    if ($reportHandlerFailures && $sid !== $ownSid) {
                        $this->emitErrorSafely($handlerFailure);
                    } elseif ($heldFailures !== null) {
                        // The failure is the read's to throw, once the pass has delivered the other
                        // subscriptions' messages (#177). This subscription's delivery stops at the failing
                        // message: the rest of it stays queued, in order, and the finally below keeps the sid
                        // dirty, so the next pass continues it, and throws again if the next handler throws.
                        // Marked, so that your own next read makes that pass before it reads (#186), rather
                        // than once a read receives anything; the finally below clears the mark when nothing
                        // is left.
                        $heldFailures[] = $handlerFailure;
                        $this->stoppedByAFailure[$sid] = true;
                        $this->wakeReadsContinuingStoppedSubscriptions();

                        break;
                    } else {
                        throw $handlerFailure;
                    }
                }

                $max = $this->autoUnsubMax[$sid] ?? null;
                if ($max !== null && $this->deliveredCounts[$sid] >= $max) {
                    // Cap handler delivery at the auto-unsubscribe max: stop and drop now rather than
                    // deliver a batched-in frame past the max (the server-side UNSUB may not have taken
                    // effect yet, and a replayed read after reconnect can carry an extra frame) (#112).
                    $this->dropSubscriptionState($sid);

                    break;
                }
            }
        } finally {
            unset($this->dispatchingSids[$sid]);

            // An operation reading for this subscription looks again ({@see nextDeliveryTo()}): its result may be in,
            // whichever read made this delivery, the operation's own, another fiber's or a reconnect's. Once per pass:
            // on an operation's own subscription the handler is the library's, and a pass there suspends only in an
            // error listener that a dropped message is reported to, when this fires once the pass is over.
            if ($deliveredThisPass > 0) {
                $this->wakeReadsWaitingFor($sid);
            }

            // drainSubscription() left this subscription's removal to this delivery: remove it once
            // everything queued has been handed over. A delivery cut short - a handler that threw, whose
            // failure the pass holds or throws, or drain()'s budget - leaves the rest to the next pass, or to
            // drain()'s report and teardown.
            if (isset($this->removeAfterDelivery[$sid]) && (!isset($this->pendingMessages[$sid]) || $this->pendingMessages[$sid]->isEmpty())) {
                $this->dropSubscriptionState($sid);
            }

            // Run in finally so a handler that throws mid-drain still triggers the terminal cleanup
            // rather than stranding the subscription (#112). completeAutoUnsub handles the
            // slow-consumer case where delivered stays below max (dropped messages) but the
            // server-side max was still reached: it drops on received>=max once the backlog is
            // drained. The drained queue itself is deliberately kept (empty) for reuse - see the
            // early return above (#139); dropSubscriptionState() removes it with the subscription.
            $this->completeAutoUnsubIfSatisfied($sid);

            // Keep the dirty set = sids with a non-empty queue: once this sid's queue has fully drained
            // (or the subscription was dropped by an auto-unsub cap / completeAutoUnsub above), remove it
            // so drainAllPending() no longer scans it, and the stopped mark with it (#186). A handler that
            // threw mid-drain leaves this subscription's later messages queued with the subscription still
            // alive - only its own: the pass goes on to the other sids (#177) - and the sid stays dirty,
            // re-drained next pass (#162), and marked as stopped until nothing is left.
            if (!isset($this->pendingMessages[$sid]) || $this->pendingMessages[$sid]->isEmpty()) {
                unset($this->pendingDirty[$sid], $this->stoppedByAFailure[$sid]);
            }
        }

        return $deliveredThisPass;
    }

    /**
     * Completes an armed auto-unsubscribe once the server-side max has been received and the local
     * backlog is fully drained: drops the subscription so no reconnect re-arms it and no further frame
     * is dispatched. Counting at receive (see {@see $receivedCounts}) means this fires even when the
     * slow-consumer policy dropped some of the counted messages, so the subscription cannot leak (#112).
     */
    private function completeAutoUnsubIfSatisfied(int $sid): void
    {
        $max = $this->autoUnsubMax[$sid] ?? null;
        if ($max === null || ($this->receivedCounts[$sid] ?? 0) < $max) {
            return;
        }

        // Wait for the backlog to drain before dropping, so queued-but-undelivered messages that the
        // server already counted toward the max still reach the handler.
        if (isset($this->pendingMessages[$sid]) && !$this->pendingMessages[$sid]->isEmpty()) {
            return;
        }

        $this->dropSubscriptionState($sid);
    }

    private function dropSubscriptionState(int $sid): void
    {
        unset($this->subscriptions[$sid]);
        unset($this->subscriptionMeta[$sid]);
        unset($this->pendingMessages[$sid]);
        unset($this->pendingDirty[$sid]);
        unset($this->receivedCounts[$sid]);
        unset($this->deliveredCounts[$sid]);
        unset($this->autoUnsubMax[$sid]);
        // Hygiene: the slow-consumer exemption flag must never outlive its sid (#118).
        unset($this->unboundedSids[$sid]);
        // A pull consumer inbox being retired keeps its rejection observer until its run's final unsubscribe() (#211).
        if (!isset($this->retiringInboxes[$sid])) {
            unset($this->subscriptionRejectionHandlers[$sid]);
        }
        // Nor the guard of a guarded inbox (#175): nothing is left to confirm or reject once the sid is gone. The
        // pong slot of the PING behind its SUB stays queued, since that PING's PONG is still owed.
        unset($this->guardedSids[$sid]);
        unset($this->unconfirmedSids[$sid]);
        unset($this->removeAfterDelivery[$sid]);
        // Nor a stopped mark (#186): its queue went with it, and your next read has nothing to continue.
        unset($this->stoppedByAFailure[$sid]);
        // Nothing more will be delivered to it: an operation's read still waiting for a delivery looks again.
        $this->wakeReadsWaitingFor($sid);
    }
}
