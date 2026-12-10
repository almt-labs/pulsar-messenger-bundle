<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use Psr\Log\LoggerInterface;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;

/**
 * Receives a consumer that is already connected. `PulsarReceiver` creates it on first use.
 */
final class ConsumerConnection
{
    /** @var Message[] */
    private array $messages = [];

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

        $this->removeFromCache($message);
    }

    /**
     * @return Message[]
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

        $allMessages = $this->findAll();

        if (null === $limit) {
            return $allMessages;
        }

        return array_slice($allMessages, 0, $limit);
    }

    /**
     * @throws IOException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function find(mixed $id): ?Message
    {
        foreach ($this->findAll() as $message) {
            if ($message->getMessageId() === $id) {
                return $message;
            }
        }

        return null;
    }

    /**
     * @throws IOException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function getMessageCount(): int
    {
        return count($this->findAll());
    }

    /**
     * @return Message[]
     *
     * @throws RuntimeException
     * @throws IOException
     * @throws MessageNotFound
     */
    private function findAll(): array
    {
        // This method is used by several commands that operate on the failed queue.
        //
        // The only way to retrieve all messages is to repeatedly call receive()
        // until the queue becomes empty. However, once a message is received, it
        // remains pending acknowledgment (ack) or rejection, so subsequent calls
        // to receive() within the same process will not return those messages again.
        //
        // To ensure that subsequent calls to findAll() have access to the same
        // messages retrieved by the first call, the messages are cached in an
        // entity property and reused on subsequent calls.
        if (!empty($this->messages)) {
            return $this->messages;
        }

        while (null !== $message = $this->receiveOrNull()) {
            $this->messages[] = $message;
        }

        return $this->messages;
    }

    /**
     * Returns the next message, or null when the queue is empty. It never waits for a message, because Messenger's
     * worker expects `get()` to return at once. The client reports an empty queue as a `MessageNotFound` with the
     * `Ignore` code; any other code is a real error and is rethrown.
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

    private function removeFromCache(Message $message): void
    {
        foreach ($this->messages as $key => $cachedMessage) {
            if ($cachedMessage->getMessageId() === $message->getMessageId()) {
                unset($this->messages[$key]);

                break;
            }
        }
    }
}
