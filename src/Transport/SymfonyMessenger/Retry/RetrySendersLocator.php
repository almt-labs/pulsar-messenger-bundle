<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\Retry;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use Psr\Container\ContainerInterface;

/**
 * Wraps the senders locator of Symfony's `SendFailedMessageForRetryListener` (see
 * `RetrySendersLocatorPass`). The listener re-sends a failed message to the sender named like the
 * transport it was received from. For a `PulsarTransport`, this locator returns a `PulsarRetrySender`
 * instead, so the message goes to the retry topic. Every other sender is returned unchanged.
 */
final class RetrySendersLocator implements ContainerInterface
{
    public function __construct(
        private readonly ContainerInterface $sendersLocator,
    ) {
    }

    public function get(string $id): mixed
    {
        $sender = $this->sendersLocator->get($id);

        return $sender instanceof PulsarTransport ? new PulsarRetrySender($sender) : $sender;
    }

    public function has(string $id): bool
    {
        return $this->sendersLocator->has($id);
    }
}
