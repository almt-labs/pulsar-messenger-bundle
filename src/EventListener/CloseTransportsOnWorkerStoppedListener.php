<?php

namespace AlmtLabs\MessengerPulsarBundle\EventListener;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use Psr\Container\ContainerInterface;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

/**
 * When a worker stops, waits for its last acknowledgements to reach the broker, then closes its Pulsar transports.
 *
 * Temporary: the Pulsar client sends an acknowledgement without waiting for the broker's confirmation. A worker that
 * exits right after one, with prefetched messages still unread in its socket, resets the connection (TCP RST) and the
 * broker can lose the acknowledgement, so it delivers the handled message again. Closing the transport isn't enough,
 * since the client takes any frame it reads, such as a prefetched message, as the answer to its close command.
 *
 * Remove the wait once the client waits for the confirmation of each acknowledgement. A process that is killed
 * (SIGKILL) doesn't dispatch the event, so it can still lose its last acknowledgements.
 */
final class CloseTransportsOnWorkerStoppedListener
{
    public const WAIT_MS = 300;

    /**
     * @param ContainerInterface|null $receiverLocator Messenger's receivers by transport name; null without Messenger
     */
    public function __construct(
        private readonly ?ContainerInterface $receiverLocator,
        private readonly int $waitMs = self::WAIT_MS,
    ) {
    }

    public function __invoke(WorkerStoppedEvent $event): void
    {
        /** @var list<string> $transportNames */
        $transportNames = $event->getWorker()->getMetadata()->getTransportNames();
        $transports = $this->getPulsarTransports($transportNames);

        if ([] === $transports) {
            return;
        }

        // before closing: the acknowledgements must arrive while the connections are still open
        usleep($this->waitMs * 1000);

        foreach ($transports as $transport) {
            $transport->close();
        }
    }

    /**
     * @param list<string> $transportNames
     *
     * @return list<PulsarTransport>
     */
    private function getPulsarTransports(array $transportNames): array
    {
        $transports = [];

        foreach ($transportNames as $transportName) {
            if (!$this->receiverLocator?->has($transportName)) {
                continue;
            }

            $receiver = $this->receiverLocator->get($transportName);

            if ($receiver instanceof PulsarTransport) {
                $transports[] = $receiver;
            }
        }

        return $transports;
    }
}
