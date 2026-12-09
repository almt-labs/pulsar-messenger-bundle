<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Functional\SymfonyMessenger;

use AlmtLabs\MessengerPulsarBundle\DependencyInjection\Compiler\RetrySendersLocatorPass;
use AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture\TestMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\Retry\PulsarRetrySender;
use AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\Retry\RetrySendersLocator;
use PHPUnit\Framework\Attributes\CoversClass;
use Pulsar\Producer;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;
use Symfony\Component\EventDispatcher\EventDispatcherInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerMessageReceivedEvent;
use Symfony\Component\Messenger\Event\WorkerMessageRetriedEvent;
use Symfony\Component\Messenger\Stamp\SentToFailureTransportStamp;

/**
 * Publishes with the raw client (encoded by the configured serializer) and runs `messenger:consume` on the `consumer`
 * transport in the test's process, so the message goes through the worker, the handler, Messenger's retry listener
 * (which sends Pulsar retries through the bundle's `RetrySendersLocator`) and the failure transport as it would in
 * production. The worker's events tell the test what was received, handled and retried, and the raw client reads
 * what reached the failure transport's topic.
 */
#[CoversClass(PulsarTransport::class)]
#[CoversClass(RetrySendersLocatorPass::class)]
#[CoversClass(RetrySendersLocator::class)]
#[CoversClass(PulsarRetrySender::class)]
final class ConsumeMessagesCommandTest extends MessengerFunctionalTestCase
{
    private const RECEIVER = 'consumer';

    // the subscription of the `consumer` transport in `config/packages/messenger.yaml`
    private const RECEIVER_SUBSCRIPTION = 'messenger-pulsar';

    private const FAILED_SUBSCRIPTION = 'functional-test';

    // the receiver waits up to 3 seconds for each receive, so this allows a few attempts
    private const IDLE_TIME_LIMIT_SECONDS = 8;

    /**
     * @var list<Envelope>
     */
    private array $receivedEnvelopes = [];

    /**
     * @var list<Envelope>
     */
    private array $handledEnvelopes = [];

    /**
     * @var list<Envelope>
     */
    private array $retriedEnvelopes = [];

    private Producer $pulsarProducer;

    protected function setUp(): void
    {
        parent::setUp();

        // creates the worker's subscription with the producer, so the message is kept until `messenger:consume`
        // subscribes
        $this->pulsarProducer = $this->pulsarClient->createProducer($this->getTopic(), self::RECEIVER_SUBSCRIPTION);

        $this->listenToWorkerEvents();
    }

    public function testConsumeHandlesAndAcknowledgesTheMessage(): void
    {
        $message = new TestMessage('handled');
        $this->publish($message);

        $this->consume(limit: 1, timeLimit: self::RECEIVE_TIMEOUT_SECONDS);

        self::assertCount(1, $this->receivedEnvelopes);
        self::assertSame([$this->getTopic()], $this->getReceivedTopics());
        self::assertCount(1, $this->handledEnvelopes);
        self::assertEquals($message, $this->handledEnvelopes[0]->getMessage());
        self::assertSame([], $this->retriedEnvelopes);

        // checks the ack: once the first consumer is closed, the broker redelivers an unacknowledged message to the
        // next consumer of the subscription, so the worker of a new kernel receives nothing only if it was acked
        $this->rebootKernel();

        $this->consume(limit: 1, timeLimit: self::IDLE_TIME_LIMIT_SECONDS);

        self::assertSame([], $this->receivedEnvelopes);
    }

    public function testFailedMessageIsRetriedOnTheDerivedRetryTopic(): void
    {
        $failingMessage = new TestMessage('retried', failures: 1);
        $this->publish($failingMessage);

        $this->consume(limit: 2, timeLimit: self::RECEIVE_TIMEOUT_SECONDS);

        self::assertSame(
            [$this->getTopic(), $this->getRetryTopic(self::RECEIVER_SUBSCRIPTION)],
            $this->getReceivedTopics(),
        );
        self::assertCount(1, $this->retriedEnvelopes);
        self::assertCount(1, $this->handledEnvelopes);
        self::assertEquals($failingMessage, $this->handledEnvelopes[0]->getMessage());
    }

    /**
     * `--queues` makes the worker call `getFromQueues()`, which reads the named topic and its retry topic.
     */
    public function testConsumeWithQueuesHandlesTheMessageAndItsRetry(): void
    {
        $failingMessage = new TestMessage('queues', failures: 1);
        $this->publish($failingMessage);

        $this->consume(limit: 2, timeLimit: self::RECEIVE_TIMEOUT_SECONDS, queues: [$this->getTopic()]);

        self::assertSame(
            [$this->getTopic(), $this->getRetryTopic(self::RECEIVER_SUBSCRIPTION)],
            $this->getReceivedTopics(),
        );
        self::assertCount(1, $this->retriedEnvelopes);
        self::assertCount(1, $this->handledEnvelopes);
        self::assertEquals($failingMessage, $this->handledEnvelopes[0]->getMessage());
    }

    public function testExhaustedMessageGoesToTheFailureTransport(): void
    {
        // published with the raw client, not dispatched on the bus: the retry and failure listeners send it to the
        // receiving transport and to `failure_transport`, not by routing
        $failingMessage = new TestMessage('exhausted', failures: 99);
        $this->publish($failingMessage);

        // subscribes before the worker runs, so the subscription keeps what the worker sends to the failure transport
        $failedConsumer = $this->pulsarClient->createConsumer($this->getFailedTopic(), self::FAILED_SUBSCRIPTION);

        $this->consume(limit: 2, timeLimit: self::RECEIVE_TIMEOUT_SECONDS);

        // in `config/packages/messenger.yaml` the max_retries is 1
        self::assertCount(2, $this->receivedEnvelopes);
        self::assertCount(1, $this->retriedEnvelopes);
        self::assertSame([], $this->handledEnvelopes);

        // Use raw pulsar client to verify if the message arive in the failed topic
        $failedPulsarMessage = $this->pulsarClient->receive($failedConsumer);

        $failedEnvelope = $this->getSerializer()->decode([
            'body' => $failedPulsarMessage->getPayload(),
            'headers' => $failedPulsarMessage->getProperties(),
        ]);

        self::assertEquals($failingMessage, $failedEnvelope->getMessage());
        self::assertSame(
            self::RECEIVER,
            $failedEnvelope->last(SentToFailureTransportStamp::class)?->getOriginalReceiverName(),
        );
    }

    private function publish(object $message): void
    {
        $this->pulsarClient->publish($this->pulsarProducer, new Envelope($message), $this->getSerializer());
    }

    /**
     * The time limit stops the worker if the expected messages never arrive, so a broken test fails instead of hanging.
     *
     * @param list<string> $queues passed as `--queues` when not empty
     */
    private function consume(int $limit, int $timeLimit, array $queues = []): void
    {
        $commandTester = new CommandTester((new Application(self::$kernel))->find('messenger:consume'));

        $commandTester->execute(
            [
                'receivers' => [self::RECEIVER],
                '--limit' => (string) $limit,
                '--time-limit' => (string) $timeLimit,
                ...([] === $queues ? [] : ['--queues' => $queues]),
            ],
            ['interactive' => false],
        );

        self::assertSame(Command::SUCCESS, $commandTester->getStatusCode(), $commandTester->getDisplay());
    }

    /**
     * Boots a new kernel on the same topics, after making sure the transports of the old one are destroyed, which
     * closes their Pulsar clients.
     */
    private function rebootKernel(): void
    {
        // the recorded envelopes carry the worker's `AckStamp`, whose closure is bound to the `Worker`, which holds
        // the transports: they must go before the old kernel, or its consumer stays connected
        $this->receivedEnvelopes = [];
        $this->handledEnvelopes = [];
        $this->retriedEnvelopes = [];

        self::ensureKernelShutdown();
        // the old container's services reference each other, so only the cycle collector destroys them
        gc_collect_cycles();

        self::bootKernel();
        $this->listenToWorkerEvents();
    }

    /**
     * Must be called again after booting a new kernel, because the listeners belong to the kernel's container.
     */
    private function listenToWorkerEvents(): void
    {
        $eventDispatcher = self::getContainer()->get('event_dispatcher');
        self::assertInstanceOf(EventDispatcherInterface::class, $eventDispatcher);

        $eventDispatcher->addListener(
            WorkerMessageReceivedEvent::class,
            function (WorkerMessageReceivedEvent $event): void {
                $this->receivedEnvelopes[] = $event->getEnvelope();
            },
        );
        $eventDispatcher->addListener(
            WorkerMessageHandledEvent::class,
            function (WorkerMessageHandledEvent $event): void {
                $this->handledEnvelopes[] = $event->getEnvelope();
            },
        );
        $eventDispatcher->addListener(
            WorkerMessageRetriedEvent::class,
            function (WorkerMessageRetriedEvent $event): void {
                $this->retriedEnvelopes[] = $event->getEnvelope();
            },
        );
    }

    /**
     * @return list<string>
     */
    private function getReceivedTopics(): array
    {
        return array_map(
            static fn (Envelope $envelope): string => $envelope->last(PulsarReceivedStamp::class)
                ?->getMessage()
                ->getTopic() ?? '',
            $this->receivedEnvelopes,
        );
    }
}
