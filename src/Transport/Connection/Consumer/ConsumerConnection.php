<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use Psr\Log\LoggerInterface;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;

/**
 * One connection to the broker: wraps a consumer that is already connected, and lives until `close()`.
 * `PulsarReceiver` creates it on first use, and creates a new one after an error.
 */
final class ConsumerConnection
{
    // how long search() goes without a message before it considers the queue empty
    private const SEARCH_IDLE_SECONDS = 2;

    /** @var array<string, Message> by message ID */
    private array $messages = [];

    private bool $isEveryMessageFound = false;

    /**
     * @param array<string, mixed> $logContext identifies the connection in the logs
     */
    public function __construct(
        private readonly LoggerInterface $logger,
        private readonly Consumer $consumer,
        private readonly array $logContext = [],
    ) {
    }

    public function close(): void
    {
        try {
            $this->consumer->close();

            $this->logger->debug('Consumer connection closed.', $this->logContext);
        } catch (\Throwable) {
            // socket already closed by the broker; nothing to do
        }

        // cached messages belong to the old consumer; after a reconnect the broker redelivers them
        $this->messages = [];
        $this->isEveryMessageFound = false;
    }

    /**
     * @throws RuntimeException
     * @throws IOException
     * @throws MessageNotFound
     */
    public function get(): ?Message
    {
        return $this->receiveOrNull();
    }

    /**
     * @throws RuntimeException
     * @throws IOException
     */
    public function ack(Message $message): void
    {
        $this->consumer->ack($message);

        unset($this->messages[$message->getMessageId()]);
    }

    /**
     * @return list<Message>
     *
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function all(?int $limit = null): array
    {
        if (null !== $limit && $limit <= 0) {
            throw new OptionsException('Limit must be a positive integer.');
        }

        return array_values($this->search(limit: $limit));
    }

    /**
     * @throws IOException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function find(mixed $id): ?Message
    {
        return is_string($id) ? $this->search(id: $id)[$id] ?? null : null;
    }

    /**
     * Receives the waiting messages without acknowledging them, until there are `$limit` of them or the one with `$id`
     * is found. Without either, it receives all of them.
     *
     * @return array<string, Message> by message ID
     *
     * @throws RuntimeException
     * @throws IOException
     * @throws MessageNotFound
     */
    private function search(?int $limit = null, ?string $id = null): array
    {
        // This method is used by several commands that operate on the failed queue.
        //
        // The only way to retrieve all messages is to repeatedly call receive()
        // until the queue becomes empty. However, once a message is received, it
        // remains pending acknowledgment (ack) or rejection, so subsequent calls
        // to receive() within the same process will not return those messages again.
        //
        // To ensure that subsequent calls to search() have access to the same
        // messages retrieved by the first call, the messages are cached in an
        // entity property and reused on subsequent calls. A call that needs more
        // messages than the cache has receives the missing ones.
        if ([] === $this->messages) {
            $this->isEveryMessageFound = false;
        }

        // A null doesn't mean that the queue is empty: the client also returns it at once when it
        // reads something that isn't a message (for example after each batch of receive_queue_size
        // messages). So the queue is empty only when no message has come for a while.
        $lastMessageAt = microtime(true);

        while (
            !$this->isEveryMessageFound
            && (null === $limit || count($this->messages) < $limit)
            && (null === $id || !isset($this->messages[$id]))
        ) {
            if (null !== $message = $this->receiveOrNull()) {
                $this->messages[$message->getMessageId()] = $message;
                $lastMessageAt = microtime(true);
            } elseif (microtime(true) - $lastMessageAt >= self::SEARCH_IDLE_SECONDS) {
                $this->isEveryMessageFound = true;
            }
        }

        return array_slice($this->messages, 0, $limit);
    }

    /**
     * Returns the next message, or null when none has come yet. The client waits up to one second for it: a worker
     * gets a message as soon as it arrives, and a longer wait would delay its lower-priority transports. The client
     * reports an empty queue as a `MessageNotFound` with the `Ignore` code; any other code is a real error and is
     * rethrown.
     *
     * @throws RuntimeException
     * @throws IOException
     * @throws MessageNotFound
     */
    private function receiveOrNull(): ?Message
    {
        try {
            return $this->consumer->receive(false);
        } catch (MessageNotFound $exception) {
            if (MessageNotFound::Ignore === $exception->getCode()) {
                return null;
            }

            throw $exception;
        }
    }
}
