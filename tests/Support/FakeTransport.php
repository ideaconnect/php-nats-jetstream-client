<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use Amp\Cancellation;
use Amp\DeferredFuture;
use Amp\Future;
use IDCT\NATS\Transport\TlsAwareTransportInterface;
use IDCT\NATS\Transport\TransportClosedException;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

final class FakeTransport implements TlsAwareTransportInterface
{
    /** Queue sentinel: a readLine() that dequeues this value throws TransportClosedException (EOF). */
    public const EOF = '__EOF__';

    /** When true, upgradeTls() marks TLS active (models a transport with TLS materials configured). */
    public bool $canUpgrade = false;

    /** Whether a TLS handshake has "completed" (set by upgradeTls() when $canUpgrade). */
    public bool $tlsActive = false;

    /** When true, connect() marks TLS active - models a handshake-first transport with TLS materials. */
    public bool $tlsActiveOnConnect = false;

    /** @var list<string> */
    public array $connectCalls = [];

    /** @var list<string> */
    public array $writes = [];

    /** When set, write() throws a TransportClosedException for bytes containing this substring. */
    public ?string $throwOnWriteContaining = null;

    /**
     * When set, write() of bytes containing this substring PARKS the calling fiber until close()
     * fails it out with a TransportClosedException - modelling a peer stalling with a full send
     * buffer (backpressure), where a real Amp socket write suspends until the socket is torn down.
     * The bytes are still recorded in $writes (they entered the kernel buffer); no read chunks are
     * enqueued for them (the peer never processed the frame).
     */
    public ?string $wedgeOnWriteContaining = null;

    /**
     * When set, the NEXT readLine() throws this (once - the mode self-clears before throwing).
     * Models transport-level violations surfacing on a read: a ProtocolException reproduces the
     * WebSocket codec's one-shot deferred terminals (inflate failure, RSV1 gate, fragment bound)
     * whose offending bytes are already consumed, so ONLY the exception surfaces, never EOF.
     */
    public ?\Throwable $throwOnNextRead = null;

    /**
     * When set, close() still performs its teardown bookkeeping (fails wedged writes, marks
     * $closed) but then throws this - modelling an already-broken socket whose close() errors.
     * Persistent: every close() call throws until the test clears the mode.
     */
    public ?\Throwable $throwOnClose = null;

    /** @var list<DeferredFuture<never>> Writes parked by $wedgeOnWriteContaining, failed by close(). */
    private array $wedgedWrites = [];

    /**
     * Bounded referenced keep-alive while writes are parked, so unreferenced timers (every
     * TimeoutCancellation) still fire; self-expires so a failing test cannot wedge the PHPUnit
     * process at exit (mirrors WedgedWriteTransport).
     */
    private ?string $wedgeKeepAliveId = null;

    /**
     * Chunks appended to the read queue when write() sees bytes containing the key (each key fires
     * at most once). Lets a test hold a reply back until the request that consumes it is actually
     * written - e.g. so an earlier request's timeout wait cannot drain it from a static queue.
     *
     * @var array<string, list<string>>
     */
    public array $enqueueOnWriteContaining = [];

    /** When > 0, close() suspends this many seconds before completing (see close()). */
    public float $closeDelay = 0.0;

    /**
     * Dynamic write responder: called with each written frame; returns a list of read chunks to append
     * to the read queue. Lets a test respond to a request whose content is only known at write time
     * (e.g. a client-chosen consumer name to echo).
     *
     * @var (\Closure(string): list<string>)|null
     */
    public ?\Closure $onWrite = null;

    public bool $closed = false;

    public int $upgradeTlsCalls = 0;

    // Diagnostics for blocking-mode reads (see $blockWhenEmpty).
    public int $startedReads = 0;
    public int $resolvedReads = 0;
    public ?bool $lastReadHadCancellation = null;

    /**
     * Creates an in-memory fake transport with pre-seeded read chunks.
     *
     * @param list<string> $readQueue
     * @param bool $blockWhenEmpty When true, readLine() on an exhausted queue mirrors a real socket:
     *                             it suspends until the supplied cancellation fires (or forever when
     *                             the cancellation is null) instead of returning '' immediately.
     * @param string|null $holdChunkContaining When set, readLine() delays $holdSeconds (ignoring the
     *                             cancellation) before returning a chunk containing this substring -
     *                             used to reproduce "reply delivered as the deadline fires" races.
     */
    public function __construct(
        private array $readQueue = [],
        private bool $blockWhenEmpty = false,
        private ?string $holdChunkContaining = null,
        private float $holdSeconds = 0.0,
    ) {}

    /**
     * Appends a chunk to the read queue at runtime, so a test can feed frames spaced over time (e.g. a
     * periodic idle heartbeat) instead of pre-seeding them all at once.
     */
    public function pushReadChunk(string $chunk): void
    {
        $this->readQueue[] = $chunk;
    }

    /**
     * Records connect calls for assertions.
     */
    public function connect(string $dsn, int $timeoutMs): Future
    {
        return async(function () use ($dsn, $timeoutMs): void {
            $this->connectCalls[] = $dsn . '|' . $timeoutMs;

            // Every dial starts a new socket without TLS, as the real transports' connect() does.
            $this->tlsActive = false;
            if ($this->tlsActiveOnConnect) {
                // Handshake-first transports negotiate TLS during connect(), before INFO is read.
                $this->tlsActive = true;
            }
        });
    }

    /**
     * Records TLS upgrade requests for assertions.
     */
    public function upgradeTls(): Future
    {
        return async(function (): void {
            $this->upgradeTlsCalls++;
            $this->tlsActive = $this->canUpgrade;
        });
    }

    public function tlsActive(): bool
    {
        return $this->tlsActive;
    }

    /**
     * Records writes for assertions.
     */
    public function write(string $bytes): Future
    {
        return async(function () use ($bytes): void {
            if ($this->throwOnWriteContaining !== null && str_contains($bytes, $this->throwOnWriteContaining)) {
                throw new TransportClosedException('Simulated write failure');
            }

            if ($this->wedgeOnWriteContaining !== null && str_contains($bytes, $this->wedgeOnWriteContaining)) {
                // Backpressure wedge: record the bytes, then park the caller until close() fails the
                // write out - exactly like a real Amp socket write against a zero-window peer.
                $this->writes[] = $bytes;
                $this->wedgeKeepAliveId ??= EventLoop::delay(10.0, static function (): void {});

                /** @var DeferredFuture<never> $pending */
                $pending = new DeferredFuture();
                $this->wedgedWrites[] = $pending;
                $pending->getFuture()->await();
            }

            $this->writes[] = $bytes;

            foreach ($this->enqueueOnWriteContaining as $needle => $chunks) {
                if (str_contains($bytes, $needle)) {
                    array_push($this->readQueue, ...$chunks);
                    unset($this->enqueueOnWriteContaining[$needle]);
                }
            }

            // Dynamic responder: unlike enqueueOnWriteContaining (static chunks), this closure sees the
            // written bytes and RETURNS read chunks derived from them (e.g. echo a client-chosen
            // consumer name), letting a test model a server whose reply depends on the request.
            if ($this->onWrite !== null) {
                $extra = ($this->onWrite)($bytes);
                if ($extra !== []) {
                    array_push($this->readQueue, ...$extra);
                }
            }
        });
    }

    /**
     * Returns the next queued read chunk.
     */
    public function readLine(?Cancellation $cancellation = null): Future
    {
        return async(function () use ($cancellation): string {
            if ($this->throwOnNextRead !== null) {
                // One-shot: clear before throwing so the connection's recovery path reads normally.
                $failure = $this->throwOnNextRead;
                $this->throwOnNextRead = null;

                throw $failure;
            }

            if ($this->readQueue !== []) {
                $chunk = (string) array_shift($this->readQueue);
                if ($chunk === self::EOF) {
                    throw new TransportClosedException('Socket closed by peer (EOF)');
                }

                if ($this->holdChunkContaining !== null && $this->holdSeconds > 0.0 && str_contains($chunk, $this->holdChunkContaining)) {
                    // Hold this chunk past a request deadline (ignoring the cancellation) so the
                    // caller observes the reply arriving in the same tick the deadline expires.
                    delay($this->holdSeconds);
                }

                return $chunk;
            }

            if (!$this->blockWhenEmpty) {
                return '';
            }

            // Faithfully model a live but idle socket: suspend until cancelled (or forever if no
            // cancellation was supplied, mirroring AmpSocketTransport::readLine(null)).
            $this->startedReads++;
            $this->lastReadHadCancellation = $cancellation !== null;

            try {
                if ($cancellation === null) {
                    (new DeferredFuture())->getFuture()->await();
                }

                delay(PHP_INT_MAX, cancellation: $cancellation);
            } finally {
                $this->resolvedReads++;
            }

            return '';
        });
    }

    /**
     * Marks fake transport as closed.
     */
    public function close(): Future
    {
        return async(function (): void {
            if ($this->closeDelay > 0) {
                // Models a slow socket teardown so tests can interleave fibers inside a terminal
                // path's close await (the window probed by #146's publish-race regression test).
                delay($this->closeDelay);
            }

            if ($this->wedgeKeepAliveId !== null) {
                EventLoop::cancel($this->wedgeKeepAliveId);
                $this->wedgeKeepAliveId = null;
            }

            // Fail parked (wedged) writes out, exactly like a real socket teardown.
            $wedged = $this->wedgedWrites;
            $this->wedgedWrites = [];
            foreach ($wedged as $pending) {
                $pending->error(new TransportClosedException('The transport was closed before writing completed'));
            }

            $this->closed = true;

            if ($this->throwOnClose !== null) {
                throw $this->throwOnClose;
            }
        });
    }
}
