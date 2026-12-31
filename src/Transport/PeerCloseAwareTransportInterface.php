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
 * to the reconnect buffer, or is sent again once the connection has recovered.
 *
 * Kept separate from {@see TransportInterface} so adding it does not break third-party transports; the connection
 * checks with instanceof and writes to a transport without it as before. Both built-in transports implement it.
 */
interface PeerCloseAwareTransportInterface extends TransportInterface
{
    /**
     * Whether the peer has closed the current connection with nothing in front of the close that a read has to
     * deliver, so that a write now would reach no one. A PING, a PONG or an INFO may stand there, since they mean
     * nothing once the server is gone, and so may what TLS and WebSocket put there themselves (a close_notify, a
     * Close frame).
     *
     * Must return at once, and answer false when it cannot tell: with no connection, or with anything else in front
     * of the close, a delivery or an -ERR say. An implementation may take bytes from the socket to find out. The next
     * {@see readLine()} then returns them first, and a readLine() that already waits must not be left without them.
     * The connection asks only while it is open, never during a handshake.
     */
    public function peerClosed(): bool;
}
