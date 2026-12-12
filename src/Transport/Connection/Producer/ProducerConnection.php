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
     * @return string|null the ID of the published message, or null when the broker discarded it as a duplicate
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException if the broker returned any other invalid message ID
     */
    public function send(OutgoingMessage $message): ?string
    {
        $id = $this->producer->send($message->getPayload(), $message->getOptions());

        return $this->isDuplicate($id) ? null : $id;
    }

    /**
     * With deduplication on, the broker answers a message whose sequence ID isn't higher than the last one of this
     * producer name with the ID -1:-1: it stored nothing, since it already has the message. Any other negative ID is
     * an error.
     *
     * @throws RuntimeException
     */
    private function isDuplicate(string $id): bool
    {
        $messageIdData = Helper::unserializeID($id);
        $ledgerId = (int) $messageIdData->getLedgerId();
        $entryId = (int) $messageIdData->getEntryId();

        if (-1 === $ledgerId && -1 === $entryId) {
            return true;
        }

        if ($ledgerId < 0 || $entryId < 0) {
            throw new RuntimeException(sprintf('Invalid message ID returned from Pulsar producer: %s', $id));
        }

        return false;
    }
}
