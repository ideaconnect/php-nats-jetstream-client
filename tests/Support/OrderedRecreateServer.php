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
 * for `all`, no policy or `by_start_time` (a start time is only asked of a stream made again, where all is newer),
 * nothing for any other policy. No consumer sends a heartbeat, so each one is made again after two silent intervals.
 *
 * Times (#464): consumer number N was created 10 * N seconds into 2026 (see {@see time()}), the message at stream
 * sequence S was stored 100 + S seconds into it, and 5 ns. The stream was created at second 5, before every
 * consumer, until {@see makeStreamAgain()}.
 */
final class OrderedRecreateServer
{
    /** 2026-01-01T00:00:00Z. */
    private const EPOCH = 1_767_225_600;

    public readonly ReconnectingTransport $transport;

    /** @var list<array<string, mixed>> The config of each CONSUMER.CREATE, in order. */
    public array $creates = [];

    /** @var list<string> The consumers made, in order. */
    public array $consumers = [];

    /** @var list<string> The consumers deleted, in order. */
    public array $deleted = [];

    /** Whether CREATE replies leave `created` out. */
    public bool $consumersWithoutCreated = false;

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

    /** The CONSUMER.CREATE that is answered with "stream not found". */
    public ?int $refusedCreate = null;

    /**
     * A subject the handler sends a request on. A consumer made again before that request has its replay held back,
     * and the replay goes out in the same read as the answer to the request.
     */
    public ?string $askSubject = null;

    /** `created` of the stream, as STREAM.INFO says it. */
    public string $streamCreated;

    /** Whether STREAM.INFO says that the stream is a mirror. */
    public bool $mirror = false;

    /** How many STREAM.INFO requests arrived. */
    public int $streamInfoRequests = 0;

    /**
     * What the next STREAM.INFO requests get instead of the stream, in order: an API reply, or null for no answer.
     *
     * @var list<string|null>
     */
    public array $streamInfoAnswers = [];

    /** Whether the server refuses the publish of STREAM.INFO for lack of permission. */
    public bool $refuseStreamInfo = false;

    /**
     * Stream sequences the first consumer delivers in front of the answer to the first STREAM.INFO, in the same read.
     *
     * @var list<int>
     */
    public array $inFrontOfTheStreamInfoReply = [];

    private bool $asked = false;

    private string $heldReplay = '';

    private string $firstDeliver = '';

    /** @var array<string, int> The consumer sequence each consumer reached. */
    private array $consumerSequences = [];

    public function __construct(public int $lastSequence)
    {
        $this->streamCreated = self::time(5);
        $this->transport = new ReconnectingTransport();
        $this->transport->responder = $this->respond(...);
    }

    /** The time $seconds into 2026, as the server writes one. */
    public static function time(int $seconds): string
    {
        return gmdate('Y-m-d\TH:i:s', self::EPOCH + $seconds) . 'Z';
    }

    /** The stream is deleted and made again now, after every consumer made so far, and holds $lastSequence messages. */
    public function makeStreamAgain(int $lastSequence): void
    {
        $this->lastSequence = $lastSequence;
        $this->streamCreated = self::time(10 * count($this->creates) + 5);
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

        if ($subject === '$JS.API.STREAM.INFO.EVENTS') {
            return $this->streamInfo($replyTo);
        }

        if (!str_starts_with($subject, '$JS.API.CONSUMER.CREATE.EVENTS')) {
            return [];
        }

        $request = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
        /** @var array<string, mixed> $config */
        $config = is_array($request) && is_array($request['config'] ?? null) ? $request['config'] : [];
        $this->creates[] = $config;
        $number = count($this->creates);
        if ($number === $this->refusedCreate) {
            return [$this->reply($replyTo, '{"error":{"code":404,"err_code":10059,"description":"stream not found"}}')];
        }

        $name = is_string($config['name'] ?? null) ? $config['name'] : 'ORD1';
        $this->consumers[] = $name;
        $deliver = is_string($config['deliver_subject'] ?? null) ? $config['deliver_subject'] : '';

        $info = ['stream_name' => 'EVENTS', 'name' => $name, 'config' => $config];
        if (!$this->consumersWithoutCreated) {
            $info['created'] = self::time(10 * $number);
        }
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
            'all', 'by_start_time' => 1,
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

    /** @return list<string> */
    private function streamInfo(string $replyTo): array
    {
        $this->streamInfoRequests++;
        if ($this->refuseStreamInfo) {
            return ["-ERR 'Permissions Violation for Publish to \"\$JS.API.STREAM.INFO.EVENTS\"'\r\n"];
        }

        $frames = '';
        foreach ($this->inFrontOfTheStreamInfoReply as $sequence) {
            $frames .= $this->delivery($this->firstDeliver, 'ORD1', $sequence);
        }
        $this->inFrontOfTheStreamInfoReply = [];

        if ($this->streamInfoAnswers !== []) {
            $answer = array_shift($this->streamInfoAnswers);

            return [$frames . ($answer === null ? '' : $this->reply($replyTo, $answer))];
        }

        $config = ['name' => 'EVENTS'] + ($this->mirror ? ['mirror' => ['name' => 'ORIGIN']] : []);
        $info = ['created' => $this->streamCreated, 'config' => $config, 'state' => ['last_seq' => $this->lastSequence]];

        return [$frames . $this->reply($replyTo, json_encode($info, JSON_THROW_ON_ERROR))];
    }

    /** A delivery of the message at $sequence on $deliver, or nothing when the client does not subscribe it. */
    private function delivery(string $deliver, string $consumer, int $sequence): string
    {
        $sid = $this->transport->sidFor($deliver);
        if ($sid === null) {
            return '';
        }

        $consumerSequence = $this->consumerSequences[$consumer] = ($this->consumerSequences[$consumer] ?? 0) + 1;
        $storedNanos = (self::EPOCH + 100 + $sequence) * 1_000_000_000 + 5;
        $ack = sprintf('$JS.ACK.EVENTS.%s.1.%d.%d.%d.0', $consumer, $sequence, $consumerSequence, $storedNanos);

        return ReconnectingTransport::msgFrame($deliver, $sid, 'msg' . $sequence, $ack);
    }

    private function reply(string $replyTo, string $payload): string
    {
        return ReconnectingTransport::msgFrame($replyTo, (int) $this->transport->sidFor($replyTo), $payload);
    }
}
