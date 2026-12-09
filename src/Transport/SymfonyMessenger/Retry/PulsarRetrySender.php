<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\Retry;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Sender\SenderInterface;

/**
 * The sender Symfony's `SendFailedMessageForRetryListener` gets for a `PulsarTransport` (see
 * `RetrySendersLocator`): it sends the failed message to the transport's retry topic instead of its
 * original topic.
 */
final class PulsarRetrySender implements SenderInterface
{
    public function __construct(
        private readonly PulsarTransport $transport,
    ) {
    }

    public function send(Envelope $envelope): Envelope
    {
        return $this->transport->sendToRetry($envelope);
    }
}
