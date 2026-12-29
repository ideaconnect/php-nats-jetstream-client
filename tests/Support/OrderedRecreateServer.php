<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

/**
 * A scripted server for one ordered consumer on stream "EVENTS" that goes silent and is made again (#462), on a
 * {@see ReconnectingTransport}. A read parked there wakes when a frame arrives, so a reading loop the test runs, and
 * not the recreate itself, takes what the server sends while the recreate waits for its reply.
 *
 * The stream holds "msg1" to "msg$lastSequence" at the stream sequences 1 to $lastSequence. The first consumer is
 * named ORD1 and delivers what the test has it {@see deliver()}. A consumer made again delivers, right behind the
 * reply to its CONSUMER.CREATE, what its policy asks for: from `opt_start_seq` for `by_start_sequence`, everything
 * for `all` or no policy, nothing for any other policy. No consumer sends a heartbeat, so each one is made again
 * after two silent intervals.
 */
final class OrderedRecreateServer
{
    public readonly ReconnectingTransport $transport;

    /** @var list<array<string, mixed>> The config of each CONSUMER.CREATE, in order. */
    public array $creates = [];

    /** @var list<string> The consumers made, in order. */
    public array $consumers = [];

    /** @var list<string> The consumers deleted, in order. */
    public array $deleted = [];

    /** `delivered.stream_seq` of the first CREATE reply; null leaves `delivered` out. */
    public ?int $firstDelivered = 0;

    /**
     * Stream sequences the first consumer delivers in front of the answer to the first CONSUMER.DELETE, in the same
     * read.
     *
     * @var list<int>
     */
    public array $inFrontOfTheDeleteReply = [];

    /** The CONSUMER.CREATE (2 is the first one made again) whose reply is lost, while its replay is not. */
    public ?int $lostReply = null;

    /**
     * A subject the handler sends a request on. A consumer made again before that request has its replay held back,
     * and the replay goes out in the same read as the answer to the request.
     */
    public ?string $askSubject = null;

    private bool $asked = false;

    private string $heldReplay = '';

    private string $firstDeliver = '';

    /** @var array<string, int> The consumer sequence each consumer reached. */
    private array $consumerSequences = [];

    public function __construct(private readonly int $lastSequence)
    {
        $this->transport = new ReconnectingTransport();
        $this->transport->responder = $this->respond(...);
    }

    /** The first consumer delivers the message at $sequence now, as a read of its own. */
    public function deliver(int $sequence): void
    {
        $this->transport->pushFrame($this->delivery($this->firstDeliver, 'ORD1', $sequence));
    }

    /** @return list<string> */
    private function respond(string $subject, ?string $replyTo, string $payload): array
    {
        if ($replyTo === null) {
            return [];
        }

        if ($subject === $this->askSubject) {
            $this->asked = true;
            $replay = $this->heldReplay;
            $this->heldReplay = '';

            return [$replay . $this->reply($replyTo, 'ok')];
        }

        if (str_starts_with($subject, '$JS.API.CONSUMER.DELETE.EVENTS.')) {
            $this->deleted[] = substr($subject, strlen('$JS.API.CONSUMER.DELETE.EVENTS.'));
            $frames = '';
            foreach ($this->inFrontOfTheDeleteReply as $sequence) {
                $frames .= $this->delivery($this->firstDeliver, 'ORD1', $sequence);
            }
            $this->inFrontOfTheDeleteReply = [];

            return [$frames . $this->reply($replyTo, '{"success":true}')];
        }

        if (!str_starts_with($subject, '$JS.API.CONSUMER.CREATE.EVENTS')) {
            return [];
        }

        $request = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
        /** @var array<string, mixed> $config */
        $config = is_array($request) && is_array($request['config'] ?? null) ? $request['config'] : [];
        $this->creates[] = $config;
        $number = count($this->creates);
        $name = is_string($config['name'] ?? null) ? $config['name'] : 'ORD1';
        $this->consumers[] = $name;
        $deliver = is_string($config['deliver_subject'] ?? null) ? $config['deliver_subject'] : '';

        $info = ['stream_name' => 'EVENTS', 'name' => $name, 'config' => $config];
        $delivered = $number === 1 ? $this->firstDelivered : $this->lastSequence;
        if ($delivered !== null) {
            $info['delivered'] = ['consumer_seq' => 0, 'stream_seq' => $delivered];
        }
        $reply = $this->reply($replyTo, json_encode($info, JSON_THROW_ON_ERROR));

        if ($number === 1) {
            $this->firstDeliver = $deliver;

            return [$reply];
        }

        $from = match ($config['deliver_policy'] ?? 'all') {
            'by_start_sequence' => is_int($config['opt_start_seq'] ?? null) ? $config['opt_start_seq'] : 1,
            'all' => 1,
            default => $this->lastSequence + 1,
        };
        $replay = '';
        for ($sequence = $from; $sequence <= $this->lastSequence; $sequence++) {
            $replay .= $this->delivery($deliver, $name, $sequence);
        }

        if ($number === $this->lostReply) {
            return [$replay];
        }

        if ($this->askSubject !== null && !$this->asked) {
            $this->heldReplay = $replay;

            return [$reply];
        }

        return [$reply . $replay];
    }

    /** A delivery of the message at $sequence on $deliver, or nothing when the client does not subscribe it. */
    private function delivery(string $deliver, string $consumer, int $sequence): string
    {
        $sid = $this->transport->sidFor($deliver);
        if ($sid === null) {
            return '';
        }

        $consumerSequence = $this->consumerSequences[$consumer] = ($this->consumerSequences[$consumer] ?? 0) + 1;
        $ack = sprintf('$JS.ACK.EVENTS.%s.1.%d.%d.0.0', $consumer, $sequence, $consumerSequence);

        return ReconnectingTransport::msgFrame($deliver, $sid, 'msg' . $sequence, $ack);
    }

    private function reply(string $replyTo, string $payload): string
    {
        return ReconnectingTransport::msgFrame($replyTo, (int) $this->transport->sidFor($replyTo), $payload);
    }
}
