<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;

/**
 * Sends through a producer connection and reconnects when the connection is lost.
 *
 * Same strategy as the Symfony AMQP transport: on a connection error (socket closed by the broker, EOF, broker
 * restarting...) it drops the producer connection and sends again with a new one, up to the given number of times
 * (`max_reconnects` of the `producer` or `consumer.retry.producer` section). The send callable creates the
 * connection lazily, so a failed first connection is reconnected too.
 *
 * A send can fail after the broker has stored the message, so sending again may publish it twice. The broker drops
 * the copy only when the message has a sequence id (`MessageSequenceIdStamp`) and deduplication is enabled. Messages
 * sent to a retry topic never have one (`PulsarRetrySender::send()` removes it), so such a copy is handled twice
 * (at-least-once).
 */
final class ProducerReconnector
{
    /**
     * The longest wait between two reconnects, so a high `max_reconnects` doesn't make the backoff grow without limit.
     */
    public const MAX_RECONNECT_DELAY_MS = 5000;

    public function __construct(
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * @template T
     *
     * @param callable(): T        $send           sends through the producer connection, creating it if needed
     * @param callable(): void     $dropConnection closes the producer connection, so the next send creates a new one
     * @param array<string, mixed> $logContext     added to the warning logged on each reconnect
     * @param int                  $maxReconnects  how many times to reconnect before letting the error through
     *
     * @return T
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     */
    public function send(callable $send, callable $dropConnection, array $logContext, int $maxReconnects): mixed
    {
        $reconnects = 0;

        while (true) {
            try {
                return $send();
            } catch (ConnectException|IOException $exception) {
                // IOException: the existing socket is stale (e.g. closed by the broker while idle).
                // ConnectException: opening the socket failed, including the reconnect done by the
                // next attempt, so a broker that is briefly unavailable is reconnected with backoff.
                if (++$reconnects > $maxReconnects) {
                    throw $exception;
                }

                $delayMs = $this->getReconnectDelayMs($reconnects);

                $this->logger->warning('Pulsar producer connection lost, reconnecting.', [
                    ...$logContext,
                    'reconnection_attempt' => $reconnects,
                    'reconnection_delay_ms' => $delayMs,
                    'exception' => $exception,
                ]);

                $dropConnection();

                if ($delayMs > 0) {
                    usleep($delayMs * 1000);
                }
            }
        }
    }

    /**
     * The first reconnect is immediate: the common case is the broker having closed an idle connection, and
     * reconnecting fixes it right away. The following ones use exponential backoff with jitter (~500ms, ~1s, ~2s...,
     * up to `MAX_RECONNECT_DELAY_MS`), giving the broker time to release the old producer (fixed name) or finish
     * restarting.
     */
    private function getReconnectDelayMs(int $reconnect): int
    {
        if ($reconnect <= 1) {
            return 0;
        }

        $baseMs = min(500 * (2 ** min($reconnect - 2, 10)), self::MAX_RECONNECT_DELAY_MS);

        return $baseMs + random_int(0, intdiv($baseMs, 5));
    }
}
