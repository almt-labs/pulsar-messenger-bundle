<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\EventListener;

use AlmtLabs\MessengerPulsarBundle\EventListener\CloseTransportsOnWorkerStoppedListener;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarRetrySender;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarSender;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\MessageNotFound;
use Symfony\Component\DependencyInjection\ServiceLocator;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\MessageBusInterface;
use Symfony\Component\Messenger\Transport\Receiver\ReceiverInterface;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Worker;

#[CoversClass(CloseTransportsOnWorkerStoppedListener::class)]
final class CloseTransportsOnWorkerStoppedListenerTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const WAIT_MS = 50;

    public function testItWaitsAndThenClosesThePulsarTransportsOfTheWorker(): void
    {
        $closedAt = null;
        $consumer = $this->createMock(Consumer::class);
        $consumer->method('receive')->willThrowException(new MessageNotFound('', MessageNotFound::Ignore));
        $consumer->expects($this->once())->method('close')->willReturnCallback(
            static function () use (&$closedAt): void {
                $closedAt = microtime(true);
            },
        );

        $otherConsumer = $this->createMock(Consumer::class);
        $otherConsumer->method('receive')->willThrowException(new MessageNotFound('', MessageNotFound::Ignore));
        $otherConsumer->expects($this->never())->method('close');

        $receivers = [
            'pulsar' => $this->createConnectedTransport($consumer),
            'not_consumed' => $this->createConnectedTransport($otherConsumer),
        ];

        $stoppedAt = microtime(true);
        $this->stopWorker($receivers, ['pulsar']);

        self::assertIsFloat($closedAt);
        self::assertGreaterThanOrEqual(self::WAIT_MS / 1000, $closedAt - $stoppedAt);
    }

    public function testItDoesNotWaitForAWorkerWithoutPulsarTransports(): void
    {
        $stoppedAt = microtime(true);
        // a receiver missing from the locator is ignored
        $this->stopWorker(['other' => $this->createStub(ReceiverInterface::class)], ['other', 'missing']);

        self::assertLessThan(self::WAIT_MS / 1000, microtime(true) - $stoppedAt);
    }

    /**
     * @param array<string, ReceiverInterface> $receivers      the receivers of the app
     * @param list<string>                     $transportNames the transports the worker consumes
     */
    private function stopWorker(array $receivers, array $transportNames): void
    {
        $locator = new ServiceLocator(array_map(
            static fn (ReceiverInterface $receiver): \Closure => static fn (): ReceiverInterface => $receiver,
            $receivers,
        ));
        $worker = new Worker(
            array_fill_keys($transportNames, $this->createStub(ReceiverInterface::class)),
            $this->createStub(MessageBusInterface::class),
        );

        (new CloseTransportsOnWorkerStoppedListener($locator, self::WAIT_MS))(new WorkerStoppedEvent($worker));
    }

    /**
     * Creates a transport whose consumer is already connected, since a transport closes only what it has opened.
     */
    private function createConnectedTransport(Consumer $consumer): PulsarTransport
    {
        $config = [
            'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => ['name' => 'sub']],
        ];
        $retryProducerFactory = new RetryProducerFactory(self::DSN, $config);
        $consumerFactory = $this->getMockBuilder(ConsumerFactory::class)
            ->setConstructorArgs([self::DSN, $config, $retryProducerFactory])
            ->onlyMethods(['create'])
            ->getMock();
        $consumerFactory->method('create')->willReturn($consumer);

        $logger = new NullLogger();
        $serializer = new PhpSerializer();

        $transport = new PulsarTransport(
            new PulsarSender(new ProducerFactory(self::DSN, $config), $logger, $serializer),
            new PulsarReceiver($consumerFactory, $logger, $serializer),
            new PulsarRetrySender($retryProducerFactory, $logger, $serializer),
        );
        $transport->get();

        return $transport;
    }
}
