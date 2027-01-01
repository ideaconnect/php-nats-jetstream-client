<?php

declare(strict_types=1);

namespace IDCT\NATS\Transport;

/**
 * Optional capability a transport may implement so that the connection can tell, before a write, that the server
 * has already closed the connection.
 *
 * The connection reads the socket only while an operation waits for a reply. A close the server sends while nothing
 * reads - a restart, a rolling upgrade, a failover, `docker stop` - stays unread, and a write that waits for no
 * reply (a publish, an ACK, a NAK) is still taken by the socket and reaches no server. The connection asks this
 * before such a write, and before the write of a request, and handles a yes as a write that failed: the frame goes
 * to the reconnect buffer, or is sent again once the connection has recovered. It asks before a SUB, an UNSUB, a PING
 * or a PONG as well (#482), and there a yes is no failure: nothing is written, since the frame could cost what stands
 * unread in front of the close, and the next read, publish or request finds the close. The recovery of a lost
 * connection asks it too, and after a yes reads what the server sent before it closed, so that no delivery goes with
 * the socket (#472).
 *
 * Kept separate from {@see TransportInterface} so adding it does not break third-party transports; the connection
 * checks with instanceof and writes to a transport without it as before. Both built-in transports implement it.
 */
interface PeerCloseAwareTransportInterface extends TransportInterface
{
    /**
     * Whether the peer has closed the current connection, so that a write now would reach no one, whatever stands
     * unread in front of the close: deliveries, an -ERR, a PING, or what TLS and WebSocket put there themselves (a
     * close_notify, a Close frame).
     *
     * Must return at once, and answer false when it cannot tell, with no connection say. An implementation may take
     * bytes from the socket to find out. The next {@see readLine()} calls then return them first.
     *
     * Another fiber's readLine() can already wait for those bytes. An implementation that takes them has to wake it, so
     * that it returns them, before anything that comes later (#489). It has to wake it on a true in any case: a recovery
     * waits for that readLine(), for requestTimeoutMs at most, before it reads the rest.
     *
     * After a true, readLine() returns what is left and then fails with a {@see TransportClosedException}, without
     * waiting: a recovery reads until then. An implementation may still answer false when something a read has to
     * deliver stands in front of the close, as this interface asked up to 2.52.21, or while a readLine() waits for it,
     * as the built-in transports did up to 2.52.27; the write that asked is then lost, and messages can be.
     *
     * Stays true once a readLine() has met that end, until close(): the connection does not close the socket in the same
     * moment - an error listener can suspend in between - and a write made then is as lost as one made before (#477).
     * After close() there is no connection, and the answer is false.
     *
     * The connection asks while it is open or draining, and once more as it recovers, or as a drain() gives it up, before
     * it closes the socket. It also asks before the PONG to a PING that it reads on a new connection behind the
     * handshake, before that connection is open. Never during a handshake.
     */
    public function peerClosed(): bool;
}
