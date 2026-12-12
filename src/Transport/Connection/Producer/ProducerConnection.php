<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\Util\Helper;

/**
 * One connection to the broker: wraps a producer that is already connected, and lives until `close()`.
 * `PulsarSender` creates it on first use, and creates a new one after an error.
 */
class ProducerConnection
{
    /** @var string */
    protected const CLOSED_MESSAGE = 'Producer connection closed.';

    /**
     * @param array<string, mixed> $logContext identifies the connection in the logs
     */
    public function __construct(
        private readonly LoggerInterface $logger,
        private readonly Producer $producer,
        private readonly array $logContext = [],
    ) {
    }

    public function close(): void
    {
        try {
            $this->producer->close();

            $this->logger->debug(static::CLOSED_MESSAGE, $this->logContext);
        } catch (\Throwable) {
            // socket already closed by the broker; nothing to do
        }
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    public function send(OutgoingMessage $message): string
    {
        $id = $this->producer->send($message->getPayload(), $message->getOptions());

        $this->verifyId($id);

        return $id;
    }

    /**
     * @throws RuntimeException
     */
    private function verifyId(string $id): void
    {
        $messageIdData = Helper::unserializeID($id);

        // Pulsar returned an invalid message ID. One known cause is deduplication being
        // enabled while the message's sequence ID is lower than one already published.
        // Other conditions may also cause Pulsar to return a negative message ID.
        if ($messageIdData->getLedgerId() < 0 || $messageIdData->getEntryId() < 0) {
            throw new RuntimeException(sprintf('Invalid message ID returned from Pulsar producer: %s', $id));
        }
    }
}
