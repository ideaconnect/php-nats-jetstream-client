<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\ByteStream\PendingReadError;
use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\Socket\BindContext;
use Amp\Socket\Certificate;
use Amp\Socket\ClientTlsContext;
use Amp\Socket\ConnectContext;
use Amp\Socket\ResourceSocket;
use Amp\Socket\ServerTlsContext;
use Amp\Socket\Socket;
use Amp\Socket\TlsState;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Tests\Support\CountingCancellation;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PeerClosingTransport;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\WedgedWriteSocket;
use IDCT\NATS\Transport\AmpSocketTransport;
use IDCT\NATS\Transport\TransportClosedException;
use IDCT\NATS\Transport\WebSocketFrameCodec;
use IDCT\NATS\Transport\WebSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;
use function Amp\Socket\connect;
use function Amp\Socket\listen;

/**
 * A write into a socket the server has already closed, the close not read yet (ideaconnect/symfony-nats-messenger#98).
 *
 * The connection reads the socket only while an operation waits for a reply. A server that stops while nothing reads
 * leaves its close unread, and a frame that waits for no reply, a JetStream ACK or NAK say, used to be taken by the
 * socket and reach no server: the message came back after its ack_wait and was handled again. A request's frame was
 * lost the same way, and the request waited for its reply on the recovered connection until its timeout. The
 * connection now asks the transport before such a write ({@see \IDCT\NATS\Transport\PeerCloseAwareTransportInterface})
 * and handles a closed socket as a write that failed there: the frame goes out on the recovered connection. What the
 * server left unread in front of its close, its first PING, a delivery or an -ERR, does not hide the close (#469, #472).
 * What becomes of it is in {@see LostConnectionLastFramesTest}.
 *
 * The scripted tests use `tests/Support/PeerClosingTransport.php`, whose server closes a session without the client
 * reading it; the others use real loopback sockets. A timeout given to an await only ends a broken test
 * ({@see self::WATCHDOG}).
 */
final class PeerClosedBeforeWriteTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    /** @var list<\Closure(): void> Run after each test, before the owned connections close. */
    private array $teardowns = [];

    protected function tearDown(): void
    {
        foreach ($this->teardowns as $teardown) {
            try {
                $teardown();
            } catch (\Throwable) {
                // Already closed.
            }
        }

        $this->teardowns = [];
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{string, bool}> */
    public static function publishes(): iterable
    {
        foreach (['waiting for a reconnect' => true, 'not waiting for a reconnect' => false] as $policy => $wait) {
            yield 'publish(), ' . $policy => ['publish', $wait];
            yield 'publishWithHeaders(), ' . $policy => ['publishWithHeaders', $wait];
            yield 'a JetStream ack(), ' . $policy => ['ack', $wait];
            yield 'a JetStream nak(), ' . $policy => ['nak', $wait];
            yield 'a header block segment, ' . $policy => ['header block', $wait];
        }
    }

    /**
     * A publish whose socket the server has closed, unread, resolves while the recovery's dial is held, with nothing
     * written into the closed socket; once the dial is let through, its frame goes out on the new connection, after the
     * CONNECT and the subscription replay, once. Without the check the publish resolved as well, but its frame went
     * into the closed socket, nothing recovered the connection, and nothing sent the frame again.
     */
    #[DataProvider('publishes')]
    public function testAPublishIntoASocketTheServerClosedGoesOutOnTheNewConnection(string $kind, bool $wait): void
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $client = $this->client($transport, wait: $wait);
        $client->subscribe('updates', static function (): void {})->await();
        [$publish, $expected] = self::publish($kind);
        $transport->inner->holdNextDial();
        $this->resources()->onRelease($transport->inner->releaseDial(...), 'the held reconnect dial');
        $transport->closeUnread();

        $publish($client)->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame([], $transport->lost, 'nothing went into the closed socket');
        self::assertSame(ConnectionState::Connecting, $client->state());
        $this->waitUntil(static fn(): bool => count($transport->inner->connectCalls) === 2);

        $transport->inner->releaseDial();
        $this->waitUntilOpen($client);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        $lines = $transport->inner->controlLines(1);
        self::assertStringStartsWith('CONNECT ', $lines[0]);
        self::assertSame($expected, self::publishLines($transport, 1));
        self::assertSame([], self::publishLines($transport, 0));
        self::assertLessThan(array_search($expected[0], $lines, true), array_search('SUB updates 1', $lines, true), 'the replay comes first');
        self::assertSame(count($expected), $client->statistics()->outMsgs);
    }

    /**
     * A request whose socket the server has closed, unread, is written on the recovered connection and gets its reply
     * at once. It used to write into the closed socket, recover the connection from its read, and wait there for a
     * reply to a frame no server received, until its timeout.
     */
    public function testARequestIntoASocketTheServerClosedIsSentOnTheNewConnection(): void
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $inner = $transport->inner;
        $inner->responder = static fn(string $subject, ?string $replyTo, string $payload): array => $replyTo !== null
            ? $inner->replyFrame($replyTo, 'reply:' . $payload)
            : [];
        $client = $this->client($transport);
        // The request inbox is set up on the first connection, so the request after the close only writes its frame.
        self::assertSame('reply:a', $client->request('svc', 'a', 2_000)->await(new TimeoutCancellation(self::WATCHDOG))->payload);
        $transport->closeUnread();

        $start = hrtime(true);
        $reply = $client->request('svc', 'b', 2_000)->await(new TimeoutCancellation(self::WATCHDOG));
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertSame('reply:b', $reply->payload);
        self::assertLessThan(1.0, $elapsed, sprintf('the reply came after %.3f s, the request timeout being 2 s', $elapsed));
        self::assertSame([], $transport->lost, 'nothing went into the closed socket');
        self::assertCount(1, array_filter(self::publishLines($transport, 1), static fn(string $line): bool => str_starts_with($line, 'PUB svc ')));
        self::assertCount(2, $inner->connectCalls);
    }

    /**
     * With reconnect off, a publish into the closed socket fails, the connection closed, instead of resolving with its
     * frame lost: nothing will send it, and the caller hears so, with "Reconnect is disabled" as for a write that fails
     * (#172). A request fails the same way, at once, instead of waiting for its timeout.
     */
    public function testWithReconnectOffAWriteIntoTheClosedSocketFailsInsteadOfVanishing(): void
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $client = $this->client($transport, reconnect: false);
        $transport->closeUnread();

        try {
            $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the publish into the closed socket resolved');
        } catch (ConnectionException $failed) {
            // As for a write that fails with reconnect off (#172), the found close its previous.
            self::assertSame('Reconnect is disabled', $failed->getMessage());
            $closed = $failed->getPrevious();
            self::assertInstanceOf(TransportClosedException::class, $closed);
            self::assertSame('Socket closed by peer (EOF), found before a write', $closed->getMessage());
        }

        self::assertSame([], $transport->lost);
        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertCount(1, $transport->inner->connectCalls, 'no reconnect');

        $requestTransport = new PeerClosingTransport(new ReconnectingTransport());
        $inner = $requestTransport->inner;
        $inner->responder = static fn(string $subject, ?string $replyTo, string $payload): array => $replyTo !== null
            ? $inner->replyFrame($replyTo, 'ok')
            : [];
        $requester = $this->client($requestTransport, reconnect: false);
        // The request inbox is set up on the open connection, so the request after the close only writes its frame.
        $requester->request('svc', 'warm-up', 2_000)->await(new TimeoutCancellation(self::WATCHDOG));
        $requestTransport->closeUnread();
        $start = hrtime(true);
        try {
            $requester->request('svc', 'x', 2_000)->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the request into the closed socket returned');
        } catch (TimeoutException $timeout) {
            self::fail('the request waited for its timeout: ' . $timeout->getMessage());
        } catch (\Throwable) {
            // Failed at once: nothing will send the frame.
        }

        self::assertLessThan(1.0, (hrtime(true) - $start) / 1e9);
        self::assertSame([], $requestTransport->lost);
    }

    /**
     * On an open socket the transport is asked once before each publish and each request write, and once before the
     * SUB of the first request's reply inbox (#482), and the frames go out as before; a transport without the
     * capability is not asked at all, which the rest of the suite covers.
     */
    public function testAnOpenSocketIsAskedOncePerWriteAndWrittenAsBefore(): void
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $inner = $transport->inner;
        $inner->responder = static fn(string $subject, ?string $replyTo, string $payload): array => $replyTo !== null
            ? $inner->replyFrame($replyTo, 'ok')
            : [];
        $client = $this->client($transport);
        $client->subscribe('updates', static function (): void {})->await();
        $before = $transport->peerChecks;

        $client->publish('orders.a', 'a')->await();
        $client->jetStream()->ack(new NatsMessage('orders', 1, '$JS.ACK.ORDERS.worker.1.1.1.0.0', 'x'))->await();
        $client->request('svc', 'q', 2_000)->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(4, $transport->peerChecks - $before);
        self::assertSame(['PUB orders.a 1', 'PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4'], array_slice(self::publishLines($transport, 0), 0, 2));
        self::assertSame([], $transport->lost);
        self::assertCount(1, $inner->connectCalls);
    }

    /**
     * The socket transport's check on a real loopback socket: false with no socket, on an idle one and while the peer's
     * bytes wait unread, which the next read still gets; true once the peer has closed, also when a read has met the end;
     * false again after close().
     */
    public function testTheSocketTransportSeesAPeerCloseWithNothingLeftUnread(): void
    {
        $transport = new AmpSocketTransport(new NatsOptions());
        self::assertFalse($transport->peerClosed(), 'no socket yet');
        [$transport, $peer] = $this->connectedSocketTransport();
        self::assertFalse($transport->peerClosed(), 'an idle socket');

        $peer->write("PING\r\n");
        $this->waitUntilReadable($transport);
        self::assertFalse($transport->peerClosed(), 'bytes wait unread');
        self::assertSame("PING\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await(), 'the check lost nothing');

        $peer->close();
        $this->waitUntil(static fn(): bool => $transport->peerClosed());
        self::assertTrue($transport->peerClosed(), 'asking again changes nothing');

        self::assertSame('', self::readToTheEnd($transport));
        self::assertTrue($transport->peerClosed(), 'a read has met the end, and the socket would still take a write');

        $transport->close()->await();
        self::assertFalse($transport->peerClosed(), 'closed on our side: no socket');
    }

    /**
     * What stays in front of the close of a server nobody reads means nothing once that server is gone: the first PING,
     * sent 2 s after the connect, a heartbeat's PONG behind it, the INFO of a server in lame duck mode (#469). An ACK and
     * a publish behind it reach the server on the next connection, once each. Up to 2.52.20 any byte in front of the
     * close hid it, and the ACK was lost without an error.
     */
    #[DataProvider('linesOfNoUseWithoutTheServer')]
    public function testAWriteBehindAProtocolLineAndACloseArrivesOnTheNextConnection(string $front): void
    {
        [$server, $client] = $this->connectedToLoopbackServer();
        $server->send($front);
        $server->closeClient();
        delay(0.05);
        self::assertSame(ConnectionState::Open, $client->state(), 'the client has not read the close');

        $client->jetStream()->ack(new NatsMessage('orders', 1, '$JS.ACK.ORDERS.worker.1.1.1.0.0', 'x'))->await(new TimeoutCancellation(self::WATCHDOG));
        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => count($server->published()) >= 2);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([[1, 'PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4'], [1, 'PUB orders 1']], $server->published());
        self::assertSame(2, $server->connections());
    }

    /** @return iterable<string, array{string}> */
    public static function linesOfNoUseWithoutTheServer(): iterable
    {
        yield 'PING' => ["PING\r\n"];
        yield 'PONG' => ["PONG\r\n"];
        yield 'INFO' => ["INFO {\"server_id\":\"L1\",\"ldm\":true}\r\n"];
        yield 'PING and INFO' => ["PING\r\nINFO {\"server_id\":\"L1\",\"ldm\":true}\r\n"];
        yield 'an INFO of 20 KB' => [self::infoLine(20_000)];
    }

    /** With reconnect off, a publish behind a PING and a close fails instead of resolving with its frame lost. */
    public function testWithReconnectOffAPublishBehindAPingAndACloseFails(): void
    {
        [$server, $client] = $this->connectedToLoopbackServer(reconnect: false);
        $server->send("PING\r\n");
        $server->closeClient();
        delay(0.05);

        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessage('Reconnect is disabled');
        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * A PING on a connection that is still open costs nothing: the publish that finds it goes out on that connection,
     * and the next read answers the PING.
     */
    public function testAPingWithNoCloseBehindItIsAnsweredByTheNextRead(): void
    {
        [$server, $client] = $this->connectedToLoopbackServer();
        $server->send("PING\r\n");
        delay(0.02);

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
        $this->waitUntil(static fn(): bool => $server->pongs() !== []);

        self::assertSame([0], $server->pongs());
        self::assertSame([[0, 'PUB orders 1']], $server->published());
        self::assertSame(1, $server->connections());
    }

    /** @return iterable<string, array{bool}> */
    public static function socketKinds(): iterable
    {
        yield 'plain TCP' => [false];
        yield 'TLS' => [true];
    }

    /** On an open connection the check answers false however often it is asked, and what it took is read first. */
    #[DataProvider('socketKinds')]
    public function testWhatTheCheckTookComesFirstAtTheNextRead(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $peer->write("PING\r\n");
        delay(0.02);
        self::assertFalse($transport->peerClosed());
        self::assertFalse($transport->peerClosed());

        $peer->write("MSG a 1 2\r\nhi\r\n");
        delay(0.02);
        self::assertSame("PING\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
        self::assertSame("MSG a 1 2\r\nhi\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
    }

    /** The check sees a close behind a PING, and leaves both to the reads that follow: the PING, then the close. */
    #[DataProvider('socketKinds')]
    public function testTheCheckSeesACloseBehindAPing(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $peer->write("PING\r\n");
        self::stop($peer);
        delay(0.05);

        self::assertTrue($transport->peerClosed());
        self::assertTrue($transport->peerClosed(), 'asking again changes nothing');
        self::assertSame("PING\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
        $this->expectException(TransportClosedException::class);
        $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
    }

    /** Over TLS a server that stops sends a close_notify ahead of its close, which used to hide every clean stop. */
    public function testTheCheckSeesACloseOverTls(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport(true);
        self::assertFalse($transport->peerClosed());
        self::stop($peer);
        delay(0.05);

        self::assertTrue($transport->peerClosed());
    }

    /**
     * Whatever stands in front of the close, the check sees it, and leaves every byte to the reads that follow, and then
     * the close. Up to 2.52.21 it answered false behind anything but a PING, PONG or INFO, and the write that asked was
     * lost (#472).
     */
    #[DataProvider('whatAServerLeavesUnread')]
    public function testTheCheckSeesACloseBehindAnything(string $front, bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $peer->write($front);
        self::stop($peer);
        delay(0.05);

        self::assertTrue($transport->peerClosed());
        self::assertTrue($transport->peerClosed(), 'asking again changes nothing');
        self::assertSame($front, self::readToTheEnd($transport));
    }

    /** @return iterable<string, array{string, bool}> */
    public static function whatAServerLeavesUnread(): iterable
    {
        $fronts = [
            'MSG' => "MSG a 1 2\r\nhi\r\n",
            'HMSG' => "HMSG a 1 12 14\r\nNATS/1.0\r\n\r\nhi\r\n",
            'PING and MSG' => "PING\r\nMSG a 1 2\r\nhi\r\n",
            '-ERR' => "-ERR 'Stale Connection'\r\n",
            '+OK' => "+OK\r\n",
            'the end of a message, and PING' => "hi\r\nPING\r\n",
            'a hundred messages of 1 KB' => str_repeat("MSG a 1 1000\r\n" . str_repeat('x', 1_000) . "\r\n", 100),
        ];
        foreach ($fronts as $name => $front) {
            yield $name => [$front, false];
            yield $name . ', TLS' => [$front, true];
        }
    }

    /**
     * Checks hold less than 4 MiB in front of a close: one byte more, and they cannot tell, until a read has made room.
     * The reads give every byte either way, then the close.
     */
    #[DataProvider('backlogsAtTheBound')]
    public function testTheCheckSeesACloseBehindLessThan4MiB(int $length, bool $seen): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $backlog = substr(str_repeat('0123456789abcde', 280_000), 0, $length);
        $sent = async(static function () use ($peer, $backlog): void {
            $peer->write($backlog);
            $peer->close();
        });
        $sent->ignore(); // A test that fails before the end must not fail the next one as well.
        $this->waitUntil(static function () use ($transport, $sent): bool {
            $transport->peerClosed();

            return $sent->isComplete();
        });
        delay(0.05);

        self::assertSame($seen, $transport->peerClosed());
        $read = $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        self::assertTrue($transport->peerClosed(), 'the read has made room');
        self::assertTrue($backlog === $read . self::readToTheEnd($transport), 'the reads give every byte, in order');
    }

    /** @return iterable<string, array{int, bool}> */
    public static function backlogsAtTheBound(): iterable
    {
        yield 'one byte less' => [4_194_303, true];
        yield 'as much' => [4_194_304, false];
    }

    /** A line that comes in two parts, with a check in between, is one line for the check and for the reads. */
    public function testALineThatComesInTwoPartsIsJudgedAsOne(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $peer->write('PI');
        delay(0.02);
        self::assertFalse($transport->peerClosed());

        $peer->write("NG\r\n");
        $peer->close();
        delay(0.02);
        self::assertTrue($transport->peerClosed());
        self::assertSame("PING\r\n", self::readToTheEnd($transport));
    }

    /**
     * Bytes that come while a read waits for them are that read's, also after Amp has refused a second read: the check
     * runs before the event loop has woken the read, takes them, and wakes it. The end of the stream it reports as well.
     */
    #[DataProvider('refusedReads')]
    public function testAWaitingReadGetsItsBytes(int $refusedReads): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $read = self::waitingRead($transport);
        for ($refused = 0; $refused < $refusedReads; $refused++) {
            try {
                $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
                self::fail('Amp took a second read');
            } catch (PendingReadError) {
                // The first read goes on waiting.
            }
        }

        $peer->write("PING\r\n");
        usleep(20_000);
        self::assertFalse($transport->peerClosed());
        self::assertSame("PING\r\n", $read->await());

        $last = self::waitingRead($transport);
        $peer->close();
        usleep(20_000);
        self::assertTrue($transport->peerClosed());
        $this->expectException(TransportClosedException::class);
        $last->await();
    }

    /** @return iterable<string, array{int}> */
    public static function refusedReads(): iterable
    {
        yield 'one read' => [0];
        yield 'one read, a second one refused' => [1];
    }

    /** The close behind bytes another fiber's read waits for: the check sees it, and the read gets the bytes (#489). */
    #[DataProvider('socketKinds')]
    public function testTheCheckSeesACloseBehindBytesAReadWaitsFor(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $read = self::waitingRead($transport);
        $peer->write("PING\r\n");
        $peer->close();
        usleep(20_000);

        self::assertTrue($transport->peerClosed());
        self::assertSame("PING\r\n", $read->await());
        self::assertSame('', self::readToTheEnd($transport));
    }

    /**
     * The same with one WebSocket frame of a hundred messages, which takes a hundred reads: the read waits until the frame
     * is whole, and returns it.
     */
    #[DataProvider('socketKinds')]
    public function testTheCheckSeesACloseBehindAWebSocketFrameAReadWaitsFor(bool $tls): void
    {
        [$transport, $peer] = $this->connectedWebSocketTransport(options: new NatsOptions(readChunkSizeBytes: 1_024), tls: $tls);
        $read = self::waitingRead($transport);
        $text = str_repeat("MSG a 1 1000\r\n" . str_repeat('x', 1_000) . "\r\n", 100);
        foreach (str_split(self::frame($text), 1_024) as $piece) {
            // In pieces: of one large write a part would wait for the event loop, and the close behind it.
            $peer->write($piece);
        }

        $peer->close();
        usleep(20_000);

        self::assertTrue($transport->peerClosed());
        self::assertTrue($text === $read->await(), 'the read returns the whole frame');
        self::assertSame('', self::readToTheEnd($transport));
    }

    /**
     * What comes once a check has taken bytes stays behind them, also when the event loop has already found the socket
     * readable and is about to hand the read what stands there: the check wakes the read before that. The check runs in the
     * callback of another socket that is readable in the same turn. There are two of those, one readable before the
     * transport's socket and one behind it, since the drivers do not agree on the order of the callbacks.
     */
    #[DataProvider('socketKinds')]
    public function testBytesThatComeAfterACheckDoNotOvertakeWhatItTook(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        /** @var Future<string>|null $read */
        $read = null;
        $checks = [];
        $signals = [];
        for ($other = 0; $other < 2; $other++) {
            $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
            self::assertIsArray($pair);
            [$near, $signals[]] = $pair;
            $callback = EventLoop::onReadable($near, static function (string $callback) use ($transport, $peer, &$read, &$checks): void {
                EventLoop::cancel($callback);
                if ($checks === []) {
                    $checks[] = [$read?->isComplete(), $transport->peerClosed()];
                    $peer->write("second\r\n");
                    usleep(20_000);
                }
            });
            $this->teardowns[] = static function () use ($callback): void {
                EventLoop::cancel($callback);
            };
        }

        $read = self::waitingRead($transport);
        fwrite($signals[0], 'x');
        $peer->write("first\r\n");
        usleep(20_000);
        fwrite($signals[1], 'x');

        $got = $read->await();
        self::assertSame([[false, false]], $checks, 'the check runs while the read still waits');
        if (!str_contains($got, 'second')) {
            $got .= $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        }

        self::assertSame("first\r\nsecond\r\n", $got);
    }

    /**
     * Five messages, a check behind each, before the event loop has had its turn, as with five publishes awaited one after
     * the other: the waiting read returns all five. One read for each message would put a connection that publishes a lot
     * behind, as in {@see testAReadReturnsWhatManyChecksTook()}.
     */
    #[DataProvider('socketKinds')]
    public function testAWaitingReadReturnsWhatAllChecksOfATurnTook(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $read = self::waitingRead($transport);
        $sent = async(static function () use ($transport, $peer): string {
            $sent = '';
            foreach (range(1, 5) as $number) {
                $message = "MSG a 1 1\r\n{$number}\r\n";
                $peer->write($message);
                $sent .= $message;
                usleep(5_000);
                self::assertFalse($transport->peerClosed());
                for ($step = 0; $step < 20; $step++) {
                    // Lets every fiber that can go on do so, without a turn of the event loop.
                    Future::complete()->await();
                }
            }

            return $sent;
        });

        $expected = $sent->await();
        for ($turn = 0; $turn < 5; $turn++) {
            delay(0);
        }
        self::assertTrue($read->isComplete(), 'the woken read goes on in the next turn or so, not after a pause');
        self::assertSame($expected, $read->await());
    }

    /**
     * A read behind one that a check has woken waits on the socket again, rather than look at it over and over, and a
     * check wakes it as well. Each wait subscribes to the caller's cancellation once.
     */
    #[DataProvider('socketKinds')]
    public function testAReadBehindAWokenOneWaitsAndIsWokenAgain(bool $tls): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        foreach (['first', 'second', 'third'] as $text) {
            $cancellation = new CountingCancellation();
            $read = self::waitingRead($transport, $cancellation);
            delay(0.02);
            self::assertSame(1, $cancellation->subscriptions);

            $peer->write($text);
            usleep(20_000);
            self::assertFalse($transport->peerClosed());
            self::assertSame($text, $read->await(new TimeoutCancellation(self::WATCHDOG)));
        }
    }

    /**
     * The caller's own cancellation ends a read as before. When it comes together with a check that takes bytes, before or
     * after it, this read or the next one returns them.
     */
    #[DataProvider('cancelledReads')]
    public function testTheCallersCancellationEndsTheReadAndLosesNothing(bool $tls, bool $cancelFirst): void
    {
        [$transport, $peer] = $this->connectedSocketTransport($tls);
        $cancellation = new DeferredCancellation();
        $read = self::waitingRead($transport, $cancellation->getCancellation());
        $reason = new \RuntimeException('the caller gave up');
        $cancellation->cancel($reason);
        try {
            $read->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the read was not cancelled');
        } catch (CancelledException $cancelled) {
            self::assertSame($reason, $cancelled->getPrevious());
        }

        $cancellation = new DeferredCancellation();
        $read = self::waitingRead($transport, $cancellation->getCancellation());
        $peer->write("PING\r\n");
        usleep(20_000);
        if ($cancelFirst) {
            $cancellation->cancel();
        }

        self::assertFalse($transport->peerClosed());
        $cancellation->cancel();
        try {
            $got = $read->await(new TimeoutCancellation(self::WATCHDOG));
        } catch (CancelledException) {
            $got = $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        }

        self::assertSame("PING\r\n", $got);
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function cancelledReads(): iterable
    {
        foreach (self::socketKinds() as $kind => [$tls]) {
            yield $kind . ', cancelled before the check' => [$tls, true];
            yield $kind . ', cancelled behind the check' => [$tls, false];
        }
    }

    /** What the check took ends with its connection: the next one starts empty, and its own close is seen. */
    #[DataProvider('transports')]
    public function testNothingReadAheadOutlivesItsConnection(bool $webSocket): void
    {
        $transport = $webSocket ? new WebSocketTransport(new NatsOptions()) : new AmpSocketTransport(new NatsOptions());
        $message = "MSG a 1 2\r\nhi\r\n";
        $info = "INFO {}\r\n";
        if ($webSocket) {
            $message = self::frame($message);
            $info = self::frame($info);
        }

        $first = $this->dial($transport, $webSocket);
        $first->write($message);
        delay(0.02);
        self::assertFalse($transport->peerClosed());
        $transport->close()->await();
        self::assertSame('', $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());

        $second = $this->dial($transport, $webSocket);
        $second->write($info);
        $second->close();
        delay(0.05);
        self::assertTrue($transport->peerClosed());
        self::assertSame("INFO {}\r\n", self::readToTheEnd($transport));
    }

    /** @return iterable<string, array{bool}> */
    public static function transports(): iterable
    {
        yield 'AmpSocketTransport' => [false];
        yield 'WebSocketTransport' => [true];
    }

    /**
     * A flood nobody reads stays in the socket beyond 4 MiB, however often the check is asked. What the check holds
     * already counts.
     */
    public function testChecksHoldABoundedPartOfAFlood(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $peer->write("PING\r\n");
        self::assertFalse($transport->peerClosed());
        $message = "MSG a 1 1000\r\n" . str_repeat('x', 1_000) . "\r\n";
        $flood = async(static function () use ($peer, $message): void {
            $peer->write(str_repeat($message, 6_000));
            $peer->close();
        });
        $flood->ignore(); // A test that fails before the end must not fail the next one as well.
        $held = static fn(): int => strlen((string) (new \ReflectionProperty(AmpSocketTransport::class, 'readAhead'))->getValue($transport));
        $this->waitUntil(static function () use ($transport, $held): bool {
            self::assertFalse($transport->peerClosed());

            return $held() >= 4_194_304;
        });
        for ($check = 0; $check < 50; $check++) {
            self::assertFalse($transport->peerClosed());
            delay(0.0001);
        }

        self::assertSame(4_194_304, $held());
        self::assertTrue("PING\r\n" . str_repeat($message, 6_000) === self::readToTheEnd($transport), 'the reads give every byte, in order');
        $flood->await();
    }

    /**
     * Two hundred messages, a check behind each: one read returns them all, as it would have without the checks. Handed
     * out one by one, as the checks took them, they kept a connection that publishes a lot so far behind that it read the
     * heartbeat's PONG too late, and gave the connection up.
     */
    public function testAReadReturnsWhatManyChecksTook(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $sent = '';
        for ($number = 1; $number <= 200; $number++) {
            $message = "MSG a 1 3\r\n" . sprintf('%03d', $number) . "\r\n";
            $peer->write($message);
            $sent .= $message;
            self::assertFalse($transport->peerClosed());
            delay(0);
        }

        self::assertFalse($transport->peerClosed());
        self::assertSame($sent, $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
    }

    /** A read returns no more of what checks took than a read of the socket would: readChunkSizeBytes. */
    public function testAReadReturnsNoMoreThanItsChunkOfWhatChecksTook(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport(options: new NatsOptions(readChunkSizeBytes: 10));
        $peer->write('0123456789abcdefghijKLMNO');
        delay(0.02);
        self::assertFalse($transport->peerClosed());

        $reads = [];
        for ($read = 0; $read < 3; $read++) {
            $reads[] = $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        }

        self::assertSame(['0123456789', 'abcdefghij', 'KLMNO'], $reads);
        $peer->write('next');
        self::assertSame('next', $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
    }

    /** What checks took, up to 4 MiB, goes with the socket, rather than stay with a client that is kept for later. */
    #[DataProvider('transports')]
    public function testACloseLetsGoOfWhatChecksTook(bool $webSocket): void
    {
        $transport = $webSocket ? new WebSocketTransport(new NatsOptions()) : new AmpSocketTransport(new NatsOptions());
        $peer = $this->dial($transport, $webSocket);
        $peer->write(str_repeat('x', 100_000));
        delay(0.02);
        self::assertFalse($transport->peerClosed());
        $readAhead = new \ReflectionProperty($transport, 'readAhead');
        self::assertNotSame('', $readAhead->getValue($transport));

        $transport->close()->await();
        self::assertSame('', $readAhead->getValue($transport));
    }

    /**
     * Before the event loop has had a turn, checks take bytes ten times and no more: Amp's read gives the loop its turn,
     * and a read that only returns what a check took would keep the timers of a busy connection waiting. After the turn
     * they take again. A check that finds nothing does not count, and nor does what was taken in an earlier turn.
     */
    #[DataProvider('takesInOneTurn')]
    public function testChecksLeaveTheEventLoopItsTurn(int $takes, bool $seen): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $peer->write("PING\r\n");
        self::assertFalse($transport->peerClosed());
        delay(0.01);
        for ($idle = 0; $idle < 20; $idle++) {
            self::assertFalse($transport->peerClosed());
        }

        for ($take = 1; $take < $takes; $take++) {
            $peer->write("PING\r\n");
            self::assertFalse($transport->peerClosed());
        }

        $peer->write("PING\r\n");
        $peer->close();
        self::assertSame($seen, $transport->peerClosed());

        delay(0.01);
        self::assertTrue($transport->peerClosed());
        self::assertSame(str_repeat("PING\r\n", 1 + $takes), self::readToTheEnd($transport));
    }

    /** @return iterable<string, array{int, bool}> */
    public static function takesInOneTurn(): iterable
    {
        yield 'the tenth' => [10, true];
        yield 'the eleventh' => [11, false];
    }

    /** A timer runs although every read finds bytes a check has taken: a handler that publishes, a server that floods. */
    public function testATimerRunsWhileEveryReadFindsWhatACheckTook(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport();
        $ran = false;
        $timer = EventLoop::delay(0, static function () use (&$ran): void {
            $ran = true;
        });
        for ($read = 0; $read < 100 && !$ran; $read++) {
            $peer->write("MSG a 1 2\r\nhi\r\n");
            $transport->peerClosed();
            $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        }

        EventLoop::cancel($timer);
        self::assertTrue($ran);
    }

    /**
     * Over TLS a read can leave the rest of a record with OpenSSL, where a peek at the socket sees nothing. The check
     * takes it as well before it says that a server that went without a close_notify is gone, and the reads return it.
     */
    public function testTheRestOfAMessageInTheTlsLayerIsLeftForTheNextRead(): void
    {
        [$transport, $peer] = $this->connectedSocketTransport(true, new NatsOptions(tlsRequired: true, tlsVerifyPeer: false, readChunkSizeBytes: 1_024));
        $message = "MSG a 1 4000\r\n" . str_repeat('x', 4_000) . "\r\n";
        $peer->write($message);
        self::assertInstanceOf(ResourceSocket::class, $peer);
        $resource = $peer->getResource();
        self::assertIsResource($resource);
        stream_socket_shutdown($resource, STREAM_SHUT_WR);
        delay(0.05);

        $read = $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
        self::assertSame(1_024, strlen($read));
        self::assertTrue($transport->peerClosed());
        self::assertSame($message, $read . self::readToTheEnd($transport));
    }

    /**
     * The WebSocket transport sees the close behind frames of any kind: control frames, a Close frame among them, and
     * data frames, whose text the reads then give. Before the close it answers false whatever waits.
     */
    #[DataProvider('webSocketFronts')]
    public function testTheWebSocketTransportSeesACloseBehindAnyFrames(string $front, string $text): void
    {
        [$transport, $peer] = $this->connectedWebSocketTransport(compression: true);
        if ($front !== '') {
            $peer->write($front);
        }
        delay(0.02);
        self::assertFalse($transport->peerClosed());
        $peer->close();
        delay(0.05);

        self::assertTrue($transport->peerClosed());
        self::assertSame($text, self::readToTheEnd($transport));
    }

    /** @return iterable<string, array{string, string}> */
    public static function webSocketFronts(): iterable
    {
        $close = self::frame("\x03\xe9Server Shutdown", WebSocketFrameCodec::OP_CLOSE);
        $message = "MSG a 1 2\r\nhi\r\n";
        yield 'nothing' => ['', ''];
        yield 'a Close frame' => [$close, ''];
        yield 'PING' => [self::frame("PING\r\n"), "PING\r\n"];
        yield 'PING and a Close frame' => [self::frame("PING\r\n") . $close, "PING\r\n"];
        yield 'PING over two frames, a ping and a pong frame between them' => [
            self::frame('PI') . self::frame('MSG', WebSocketFrameCodec::OP_PING) . self::frame('MSG', WebSocketFrameCodec::OP_PONG) . self::frame("NG\r\n") . $close,
            "PING\r\n",
        ];
        yield 'MSG and a Close frame' => [self::frame($message) . $close, $message];
        yield 'a compressed MSG and a Close frame' => [self::compressedFrame($message) . $close, $message];
        yield 'MSG in two fragments and a Close frame' => [self::fragmented($message) . $close, $message];
    }

    /** The check does not look at the frames: one that breaks the protocol fails the next read. */
    #[DataProvider('brokenFrames')]
    public function testABrokenFrameInFrontOfTheCloseFailsTheNextRead(string $front, string $message): void
    {
        [$transport, $peer] = $this->connectedWebSocketTransport(compression: true);
        $peer->write($front);
        $peer->close();
        delay(0.05);

        self::assertTrue($transport->peerClosed());
        $this->expectException(ProtocolException::class);
        $this->expectExceptionMessage($message);
        $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
    }

    /** @return iterable<string, array{string, string}> */
    public static function brokenFrames(): iterable
    {
        yield 'a masked frame' => [WebSocketFrameCodec::encode(WebSocketFrameCodec::OP_BINARY, "PING\r\n"), 'masked'];
        yield 'a compressed frame that does not inflate' => [
            WebSocketFrameCodec::encode(WebSocketFrameCodec::OP_BINARY, "\xff\xff\xff", mask: false, rsv1: true),
            'inflate',
        ];
    }

    /**
     * A read can leave something open: a Close frame that came with a message and is reported after it, a message whose
     * other fragments or bytes have not come. At the end of the stream nothing more will come of it, so the check sees
     * the close, as before: the ACK of the message that came with the Close frame goes out on the next connection.
     */
    #[DataProvider('whatAReadLeavesOpen')]
    public function testTheCheckSeesTheCloseBehindWhatAReadLeftOpen(string $open): void
    {
        [$transport, $peer] = $this->connectedWebSocketTransport();
        $peer->write(self::frame("MSG a 1 2\r\nhi\r\n") . $open);
        delay(0.02);
        self::assertSame("MSG a 1 2\r\nhi\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());
        self::assertFalse($transport->peerClosed());

        $peer->close();
        delay(0.05);
        self::assertTrue($transport->peerClosed());
    }

    /** @return iterable<string, array{string}> */
    public static function whatAReadLeavesOpen(): iterable
    {
        yield 'a Close frame' => [self::frame("\x03\xe9", WebSocketFrameCodec::OP_CLOSE)];
        yield 'the first fragment of a message' => [substr(self::fragmented("MSG a 1 2\r\nho\r\n"), 0, 7)];
        yield 'a part of a large frame' => [substr(self::frame(str_repeat('x', 200_000)), 0, 60_000)];
    }

    /**
     * The check sees the close behind the rest of a message that earlier reads have begun, and the reads put the message
     * together: the second fragment here looks like a PING, and the second read has queued a part of the large frame.
     */
    #[DataProvider('messagesReadInPart')]
    public function testTheCheckSeesACloseBehindTheRestOfAMessageAReadHasBegun(string $wire, int $begun, string $text): void
    {
        [$transport, $peer] = $this->connectedWebSocketTransport();
        $peer->write(self::frame("PING\r\n") . substr($wire, 0, $begun));
        delay(0.02);
        self::assertSame("PING\r\n", $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await());

        $more = intdiv(strlen($wire) - $begun, 2);
        if ($more > 1_000) {
            $peer->write(substr($wire, $begun, $more));
            $begun += $more;
            try {
                $transport->readLine(new TimeoutCancellation(0.02))->await();
                self::fail('the message is not complete');
            } catch (CancelledException) {
                // The read has queued what came.
            }
        }

        $peer->write(substr($wire, $begun));
        $peer->close();
        delay(0.05);
        self::assertTrue($transport->peerClosed());
        self::assertSame($text, self::readToTheEnd($transport));
    }

    /** @return iterable<string, array{string, int, string}> */
    public static function messagesReadInPart(): iterable
    {
        yield 'a fragmented message' => [self::fragmented("MSG a 1 4\r\nPING\r\n", 11), 13, "MSG a 1 4\r\nPING\r\n"];
        $large = "MSG a 1 80000\r\n" . str_repeat('x', 80_000) . "\r\n";
        yield 'a large frame' => [self::frame($large), 30_000, $large];
        yield 'a small frame' => [self::frame("MSG a 1 2\r\nhi\r\n"), 5, "MSG a 1 2\r\nhi\r\n"];
    }

    /**
     * The WebSocket transport's check on a real loopback socket, the HTTP upgrade skipped: false on an idle socket and
     * with a socket that has no stream resource, true once the peer has closed it.
     */
    public function testTheWebSocketTransportSeesAPeerCloseOfItsSocket(): void
    {
        $server = listen('tcp://127.0.0.1:0');
        $accept = async(static fn(): ?Socket => $server->accept());
        $clientSocket = connect('tcp://' . $server->getAddress()->toString());
        $peer = $accept->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertNotNull($peer);
        $transport = new WebSocketTransport(new NatsOptions());
        $socket = new \ReflectionProperty(WebSocketTransport::class, 'socket');
        $this->teardowns[] = static function () use ($transport, $server): void {
            $transport->close()->await();
            $server->close();
        };

        self::assertFalse($transport->peerClosed(), 'no socket yet');
        $socket->setValue($transport, $clientSocket);
        self::assertFalse($transport->peerClosed(), 'an idle socket');
        $peer->close();
        $this->waitUntil(static fn(): bool => $transport->peerClosed());
        self::assertSame('', self::readToTheEnd($transport));
        self::assertTrue($transport->peerClosed(), 'a read has met the end, and the socket would still take a write');

        $socket->setValue($transport, new WedgedWriteSocket());
        self::assertFalse($transport->peerClosed(), 'a socket without a stream resource cannot tell');
    }

    /**
     * End to end on a real socket: the loopback server closes the client's connection while nothing reads it, and an
     * ACK published then reaches the server on the client's next connection. Without the check it was taken by the
     * closed socket and the server never saw it.
     */
    public function testOnARealSocketAnAckAfterTheServerClosedReachesTheServerOnTheNextConnection(): void
    {
        [$server, $client] = $this->connectedToLoopbackServer();
        $server->closeClient();
        delay(0.05);
        self::assertSame(ConnectionState::Open, $client->state(), 'the client has not read the close');
        $client->jetStream()->ack(new NatsMessage('orders', 1, '$JS.ACK.ORDERS.worker.1.1.1.0.0', 'x'))->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => $server->published() !== []);

        self::assertSame([[1, 'PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4']], $server->published());
        self::assertSame(2, $server->connections());
    }

    /**
     * A read has met the close, and the error listener that hears of it suspends: the connection is still Open, on a
     * socket that takes a write and loses it. A publish made then goes out on the next connection. It used to resolve with
     * its message lost.
     */
    public function testAPublishMadeWhileTheErrorListenerHearsOfTheCloseGoesOutOnTheNextConnection(): void
    {
        /** @var list<string> $heard */
        $heard = [];
        $listener = new DeferredFuture();
        $this->resources()->onRelease(static function () use ($listener): void {
            if (!$listener->isComplete()) {
                $listener->complete();
            }
        }, 'the error listener');
        [$server, $client] = $this->connectedToLoopbackServer(errorListener: static function (\Throwable $error) use (&$heard, $listener): void {
            $heard[] = $error->getMessage();
            $listener->getFuture()->await();
        });
        $read = async(static fn(): int => $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await());
        $read->ignore();
        delay(0.02);
        $server->closeClient();
        $this->waitUntil(static function () use (&$heard): bool {
            return $heard !== [];
        });
        self::assertSame(ConnectionState::Open, $client->state());

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => $server->published() !== []);
        $listener->complete();
        $read->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([[1, 'PUB orders 1']], $server->published());
        self::assertSame(2, $server->connections());
        self::assertSame(['Socket closed by peer (EOF)'], $heard);
    }

    /**
     * @return array{\Closure(NatsClient): Future<void>, list<string>}
     */
    private static function publish(string $kind): array
    {
        $message = new NatsMessage('orders', 1, '$JS.ACK.ORDERS.worker.1.1.1.0.0', 'x');

        return match ($kind) {
            'publish' => [static fn(NatsClient $client): Future => $client->publish('orders', 'x'), ['PUB orders 1']],
            'publishWithHeaders' => [static fn(NatsClient $client): Future => $client->publishWithHeaders('orders', 'x', ['K' => 'v']), ['HPUB orders 17 18']],
            'ack' => [static fn(NatsClient $client): Future => $client->jetStream()->ack($message), ['PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4']],
            'nak' => [static fn(NatsClient $client): Future => $client->jetStream()->nak($message), ['PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4']],
            default => [
                static fn(NatsClient $client): Future => $client->publishHeaderBlock([
                    ['subject' => 'orders.1', 'payload' => 'a', 'headers' => ['K' => 'v']],
                    ['subject' => 'orders.2', 'payload' => 'b', 'headers' => ['K' => 'v']],
                ]),
                ['HPUB orders.1 17 18', 'HPUB orders.2 17 18'],
            ],
        };
    }

    /** @return list<string> */
    private static function publishLines(PeerClosingTransport $transport, int $epoch): array
    {
        return array_values(array_filter(
            $transport->inner->controlLines($epoch),
            static fn(string $line): bool => str_starts_with($line, 'PUB ') || str_starts_with($line, 'HPUB '),
        ));
    }

    private function client(PeerClosingTransport $transport, bool $wait = true, bool $reconnect = true): NatsClient
    {
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: 2_000,
            reconnectEnabled: $reconnect,
            maxReconnectAttempts: 1_000,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            waitForReconnect: $wait,
        ), $transport));
        $client->connect()->await();

        return $client;
    }

    /**
     * A client connected over AmpSocketTransport to a loopback server, with nothing left unread.
     *
     * @param (\Closure(\Throwable): void)|null $errorListener
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connectedToLoopbackServer(bool $reconnect = true, ?\Closure $errorListener = null): array
    {
        $server = LoopbackNatsServer::start();
        $this->teardowns[] = $server->close(...);
        $options = new NatsOptions(
            servers: [$server->url()],
            connectTimeoutMs: 2_000,
            reconnectEnabled: $reconnect,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            errorListener: $errorListener,
        );
        $client = $this->own(new NatsClient($options, new AmpSocketTransport($options)));
        $client->connect()->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        return [$server, $client];
    }

    /** An INFO line of $length bytes. */
    private static function infoLine(int $length): string
    {
        return str_pad('INFO {"server_id":"', $length - 4, 'x') . "\"}\r\n";
    }

    /** A frame as a server sends it: whole and not masked. */
    private static function frame(string $payload, int $opcode = WebSocketFrameCodec::OP_BINARY): string
    {
        return WebSocketFrameCodec::encode($opcode, $payload, mask: false);
    }

    private static function compressedFrame(string $payload): string
    {
        return WebSocketFrameCodec::encode(WebSocketFrameCodec::OP_BINARY, WebSocketFrameCodec::deflate($payload), mask: false, rsv1: true);
    }

    /** $message in two fragments, the first one $first bytes long. */
    private static function fragmented(string $message, int $first = 5): string
    {
        $start = self::frame(substr($message, 0, $first));
        $start[0] = chr(WebSocketFrameCodec::OP_BINARY); // no FIN

        return $start . self::frame(substr($message, $first), WebSocketFrameCodec::OP_CONTINUATION);
    }

    /** Closes the server's end as nats-server does when it stops: over TLS a close_notify goes ahead of the close. */
    private static function stop(Socket $peer): void
    {
        if ($peer->getTlsState() === TlsState::Enabled) {
            $peer->shutdownTls();
        }

        $peer->close();
    }

    /**
     * A read of $transport in a fiber of its own, which waits on the socket when this returns.
     *
     * @return Future<string>
     */
    private static function waitingRead(AmpSocketTransport|WebSocketTransport $transport, ?Cancellation $cancellation = null): Future
    {
        $read = async(static fn(): string => $transport->readLine($cancellation ?? new TimeoutCancellation(self::WATCHDOG))->await());
        $read->ignore();
        delay(0.01);

        return $read;
    }

    /** Everything the transport still reads, up to the close. */
    private static function readToTheEnd(AmpSocketTransport|WebSocketTransport $transport): string
    {
        $read = '';
        try {
            for ($reads = 0; $reads < 1_000; $reads++) {
                $read .= $transport->readLine(new TimeoutCancellation(self::WATCHDOG))->await();
            }
        } catch (TransportClosedException) {
            return $read;
        }

        self::fail('a thousand reads and no close');
    }

    /** Connects $transport to a new loopback server, and answers the HTTP upgrade of a WebSocket one. */
    private function dial(AmpSocketTransport|WebSocketTransport $transport, bool $webSocket): Socket
    {
        $server = listen('tcp://127.0.0.1:0');
        $this->teardowns[] = $server->close(...);
        $accepted = async(static function () use ($server, $webSocket): ?Socket {
            $peer = $server->accept();
            if ($peer !== null && $webSocket) {
                $request = '';
                while (!str_contains($request, "\r\n\r\n")) {
                    $request .= $peer->read(new TimeoutCancellation(self::WATCHDOG));
                }

                preg_match('/Sec-WebSocket-Key: (\S+)/', $request, $key);
                $peer->write(
                    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    . 'Sec-WebSocket-Accept: ' . WebSocketFrameCodec::acceptKey($key[1] ?? '') . "\r\n\r\n",
                );
            }

            return $peer;
        });
        $transport->connect(($webSocket ? 'ws://' : 'nats://') . $server->getAddress()->toString(), 2_000)->await();
        $peer = $accepted->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertNotNull($peer);
        $this->teardowns[] = static function () use ($transport, $peer): void {
            $transport->close()->await();
            $peer->close();
        };

        return $peer;
    }

    /**
     * A WebSocketTransport over a loopback socket, the HTTP upgrade skipped, and the server's end of it.
     *
     * @return array{WebSocketTransport, Socket}
     */
    private function connectedWebSocketTransport(bool $compression = false, NatsOptions $options = new NatsOptions(), bool $tls = false): array
    {
        $server = listen('tcp://127.0.0.1:0', $this->bindContext($tls));
        $accept = async(static function () use ($server, $tls): ?Socket {
            $peer = $server->accept();
            if ($tls) {
                $peer?->setupTls();
            }

            return $peer;
        });
        $context = (new ConnectContext())->withTlsContext((new ClientTlsContext())->withoutPeerVerification());
        $socket = connect('tcp://' . $server->getAddress()->toString(), $context);
        self::assertInstanceOf(ResourceSocket::class, $socket);
        if ($tls) {
            $socket->setupTls(new TimeoutCancellation(self::WATCHDOG));
        }

        $socket->setChunkSize(max(1, $options->readChunkSizeBytes));
        $peer = $accept->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertNotNull($peer);
        $transport = new WebSocketTransport($options);
        (new \ReflectionProperty(WebSocketTransport::class, 'socket'))->setValue($transport, $socket);
        (new \ReflectionProperty(WebSocketTransport::class, 'compressionActive'))->setValue($transport, $compression);
        $this->teardowns[] = static function () use ($transport, $peer, $server): void {
            $transport->close()->await();
            $peer->close();
            $server->close();
        };

        return [$transport, $peer];
    }

    /**
     * An AmpSocketTransport connected to a loopback socket, with no NATS handshake, and the server's end of it.
     *
     * @return array{AmpSocketTransport, Socket}
     */
    private function connectedSocketTransport(bool $tls = false, ?NatsOptions $options = null): array
    {
        $server = listen('tcp://127.0.0.1:0', $this->bindContext($tls));
        $accepted = async(static function () use ($server, $tls): ?Socket {
            $peer = $server->accept();
            if ($peer !== null && $tls) {
                $peer->setupTls();
            }

            return $peer;
        });
        $transport = new AmpSocketTransport($options ?? new NatsOptions(tlsRequired: $tls, tlsVerifyPeer: false));
        $transport->connect(($tls ? 'tls://' : 'nats://') . $server->getAddress()->toString(), 2_000)->await();
        if ($tls) {
            $transport->upgradeTls()->await();
        }

        $peer = $accepted->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertNotNull($peer);
        $this->teardowns[] = static function () use ($transport, $peer, $server): void {
            $transport->close()->await();
            $peer->close();
            $server->close();
        };

        return [$transport, $peer];
    }

    /** The loopback server's side of a connection, with a self-signed certificate for TLS. */
    private function bindContext(bool $tls): BindContext
    {
        // As nats-server: without it a TLS server's second small record waits for the client's delayed ACK.
        $bind = (new BindContext())->withTcpNoDelay();
        if (!$tls) {
            return $bind;
        }

        $certFile = self::selfSignedCertificateFile();
        $this->teardowns[] = static function () use ($certFile): void {
            @unlink($certFile);
        };

        return $bind->withTlsContext((new ServerTlsContext())->withDefaultCertificate(new Certificate($certFile)));
    }

    /** Waits until the transport's socket has bytes to read, looking with a peek that reads nothing. */
    private function waitUntilReadable(AmpSocketTransport $transport): void
    {
        $socket = (new \ReflectionProperty(AmpSocketTransport::class, 'socket'))->getValue($transport);
        self::assertInstanceOf(\Amp\Socket\ResourceSocket::class, $socket);
        $resource = $socket->getResource();
        self::assertIsResource($resource);
        $this->waitUntil(static fn(): bool => \is_string($peek = @stream_socket_recvfrom($resource, 1, STREAM_PEEK)) && $peek !== '');
    }

    private function waitUntilOpen(NatsClient $client): void
    {
        $this->waitUntil(static fn(): bool => $client->state() === ConnectionState::Open);
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail('condition not reached within ' . self::WATCHDOG . ' s');
            }

            delay(0.001);
        }
    }

    private static function selfSignedCertificateFile(): string
    {
        if (!\extension_loaded('openssl')) {
            self::markTestSkipped('ext-openssl is required to generate the self-signed test certificate');
        }

        $key = openssl_pkey_new(['private_key_bits' => 2048, 'private_key_type' => OPENSSL_KEYTYPE_RSA]);
        if ($key === false) {
            throw new \RuntimeException('openssl_pkey_new() failed');
        }

        $csr = openssl_csr_new(['commonName' => '127.0.0.1'], $key, ['digest_alg' => 'sha256']);
        if (!$csr instanceof \OpenSSLCertificateSigningRequest) {
            throw new \RuntimeException('openssl_csr_new() failed');
        }

        $x509 = openssl_csr_sign($csr, null, $key, 2, ['digest_alg' => 'sha256']);
        if ($x509 === false) {
            throw new \RuntimeException('openssl_csr_sign() failed');
        }

        $certPem = '';
        $keyPem = '';
        if (!openssl_x509_export($x509, $certPem) || !openssl_pkey_export($key, $keyPem)) {
            throw new \RuntimeException('exporting the self-signed certificate failed');
        }

        $file = tempnam(sys_get_temp_dir(), 'nats-peer-close-cert-');
        if ($file === false) {
            throw new \RuntimeException('tempnam() failed');
        }

        file_put_contents($file, $certPem . $keyPem);

        return $file;
    }
}
