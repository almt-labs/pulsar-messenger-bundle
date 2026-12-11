<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Receiver\ListableReceiverInterface;
use Symfony\Component\Messenger\Transport\Receiver\QueueReceiverInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * Receives the producer side (sender), the consumer side (receiver) and the sender of the consumer's retries (retry
 * sender) from `PulsarTransportFactory`. Each one connects only on the first call of one of its methods, so a transport
 * can be used only to produce or only to consume.
 *
 * It deliberately doesn't implement `MessageCountAwareInterface`, so `messenger:stats` doesn't count its messages: the
 * only way would be to receive them all, which takes them from the workers (see "Message count" in the README).
 */
final class PulsarTransport implements
    TransportInterface,
    ListableReceiverInterface,
    QueueReceiverInterface
{
    public function __construct(
        private readonly PulsarSender $sender,
        private readonly PulsarReceiver $receiver,
        private readonly PulsarRetrySender $retrySender,
    ) {
    }

    public function close(): void
    {
        $this->sender->close();
        $this->receiver->close();
        $this->retrySender->close();
    }

    public function send(Envelope $envelope): Envelope
    {
        return $this->sender->send($envelope);
    }

    public function get(): iterable
    {
        return $this->receiver->get();
    }

    public function getFromQueues(array $queueNames): iterable
    {
        return $this->receiver->getFromQueues($queueNames);
    }

    public function ack(Envelope $envelope): void
    {
        $this->receiver->ack($envelope);
    }

    public function reject(Envelope $envelope): void
    {
        $this->receiver->reject($envelope);
    }

    public function all(?int $limit = null): iterable
    {
        return $this->receiver->all($limit);
    }

    public function find(mixed $id): ?Envelope
    {
        return $this->receiver->find($id);
    }

    /**
     * The sender Messenger's retry listener uses for this transport (see `RetrySendersLocator`).
     */
    public function getRetrySender(): PulsarRetrySender
    {
        return $this->retrySender;
    }
}
