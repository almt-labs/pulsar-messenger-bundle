<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture\TestMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarRetrySender;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Message;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Receives the failed message with the raw client (`PulsarTestClient`), sends it to retry with `PulsarRetrySender`,
 * and checks what reached the retry topic with the raw client, not through `PulsarReceiver`.
 */
#[CoversClass(PulsarRetrySender::class)]
final class PulsarRetrySenderTest extends PulsarIntegrationTestCase
{
    private Producer $pulsarProducer;

    private Consumer $pulsarConsumer;

    protected function setUp(): void
    {
        parent::setUp();

        $this->pulsarProducer = $this->pulsarClient->createProducer($this->topic);
        $this->pulsarConsumer = $this->pulsarClient->createConsumer($this->topic, self::SUBSCRIPTION);
    }

    public function testSendPublishesTheEncodedMessageOnTheDerivedRetryTopic(): void
    {
        $retryConsumer = $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);

        $message = new TestMessage('user');
        $publishedMessageId = $this->publish($message);
        $failedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $message);

        $retriedEnvelope = $this->createRetrySender()->send($failedEnvelope);
        $retryMessage = $this->pulsarClient->receive($retryConsumer);
        $decodedEnvelope = $this->decode($retryMessage);

        self::assertSame(
            $retryMessage->getMessageId(),
            $retriedEnvelope->last(TransportMessageIdStamp::class)?->getId(),
        );
        self::assertSame($this->getDerivedRetryTopic(), $retryMessage->getTopic());
        self::assertSame($publishedMessageId, $retryMessage->getProperties()['original-message-id'] ?? null);
        self::assertSame(1, $decodedEnvelope->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals($message, $decodedEnvelope->getMessage());
    }

    public function testMessageFailingAgainStaysOnTheSameRetryTopicAndKeepsTheOriginalMessageId(): void
    {
        $retryConsumer = $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);
        $retrySender = $this->createRetrySender();

        $message = new TestMessage('user');
        $originalMessageId = $this->publish($message);
        $retrySender->send($this->receiveFailedEnvelope($this->pulsarConsumer, $message));
        $retrySender->send($this->receiveFailedEnvelope($retryConsumer, $message, 2));
        $retryMessage = $this->pulsarClient->receive($retryConsumer);

        self::assertSame($this->getDerivedRetryTopic(), $retryMessage->getTopic());
        self::assertSame($originalMessageId, $retryMessage->getProperties()['original-message-id'] ?? null);
        self::assertSame(2, $this->decode($retryMessage)->last(RedeliveryStamp::class)?->getRetryCount());
    }

    public function testSendWithSameRetryTopicPublishesOnTheOriginalTopic(): void
    {
        $message = new TestMessage('user');
        $publishedMessageId = $this->publish($message);
        $failedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $message);

        $this->createRetrySender(['topic_mode' => 'same'])->send($failedEnvelope);
        $retryMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        self::assertSame($this->topic, $retryMessage->getTopic());
        self::assertNotSame($publishedMessageId, $retryMessage->getMessageId());
        self::assertSame($publishedMessageId, $retryMessage->getProperties()['original-message-id'] ?? null);
    }

    public function testSendWithDelayStampDelaysTheRetry(): void
    {
        $retryConsumer = $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);

        $message = new TestMessage('user');
        $this->publish($message);
        $failedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $message);

        $sentToRetryAt = microtime(true);
        $this->createRetrySender()->send($failedEnvelope->with(new DelayStamp(self::DELAY_SECONDS * 1000)));
        $this->pulsarClient->receive($retryConsumer);
        $elapsedSeconds = microtime(true) - $sentToRetryAt;

        self::assertDelayed($elapsedSeconds);
    }

    public function testSendKeepsTheMessageKey(): void
    {
        $retryConsumer = $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);

        $message = new TestMessage('user');
        $this->publish($message);
        $failedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $message);

        $this->createRetrySender()->send($failedEnvelope->with(new MessageKeyStamp('user-1')));

        self::assertSame('user-1', $this->pulsarClient->receive($retryConsumer)->getPartitionKey());
    }

    public function testSendReconnectsWhenTheBrokerClosedTheIdleRetryProducerConnection(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects(self::once())
            ->method('warning')
            ->with('Pulsar producer connection lost, reconnecting.');

        // creates the retry topic's subscription, so it keeps the retries sent while no consumer is connected
        $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION)->close();

        $retrySender = $this->createRetrySender(['max_reconnects' => 1], $logger);

        $firstMessage = new TestMessage('first');
        $secondMessage = new TestMessage('second');
        $this->publish($firstMessage);
        $this->publish($secondMessage);
        $firstFailedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $firstMessage);
        $secondFailedEnvelope = $this->receiveFailedEnvelope($this->pulsarConsumer, $secondMessage);

        // creates the retry producer connection
        $retrySender->send($firstFailedEnvelope);

        // the PHP client answers the broker's pings only while it reads the socket, so the broker closes the idle
        // connections, the retry producer's included
        sleep(self::IDLE_SECONDS);

        $secondRetriedEnvelope = $retrySender->send($secondFailedEnvelope);
        $secondRetryMessageId = $secondRetriedEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($secondRetryMessageId);

        $retryConsumer = $this->pulsarClient->createConsumer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);
        $receivedMessageIds = array_map(
            static fn (Message $pulsarMessage): string => $pulsarMessage->getMessageId(),
            $this->pulsarClient->receiveAll($retryConsumer),
        );

        self::assertContains($secondRetryMessageId, $receivedMessageIds);
    }

    /**
     * Only the consumer and retry producer sections are set, as in a consumer-only transport: the retry sender reads
     * the consuming side.
     *
     * @param array<string, mixed> $retryProducerConfig the retry_producer section
     */
    private function createRetrySender(
        array $retryProducerConfig = [],
        LoggerInterface $logger = new NullLogger(),
    ): PulsarRetrySender {
        $options = [
            'topic' => $this->topic,
            'connection' => $this->getConnectionConfig(),
            'consumer' => [
                'subscription' => ['name' => self::SUBSCRIPTION],
            ],
            'retry_producer' => $retryProducerConfig,
        ];

        return new PulsarRetrySender(
            new RetryProducerFactory($this->getDsn(), $options),
            $logger,
            Serializer::create(),
        );
    }

    private function publish(TestMessage $message): string
    {
        return $this->pulsarClient->publish($this->pulsarProducer, new Envelope($message), Serializer::create());
    }

    /**
     * Receives the next message with the raw client and builds the envelope Messenger's retry listener gives the
     * retry sender: the message, the `PulsarReceivedStamp` the receiver adds, and the retry count.
     */
    private function receiveFailedEnvelope(Consumer $consumer, TestMessage $message, int $retryCount = 1): Envelope
    {
        return new Envelope($message, [
            new PulsarReceivedStamp($this->pulsarClient->receive($consumer)),
            new RedeliveryStamp($retryCount),
        ]);
    }

    private function decode(Message $pulsarMessage): Envelope
    {
        return Serializer::create()->decode([
            'body' => $pulsarMessage->getPayload(),
            'headers' => $pulsarMessage->getProperties(),
        ]);
    }

    private function getDerivedRetryTopic(): string
    {
        return sprintf('%s-%s-retry', $this->topic, self::SUBSCRIPTION);
    }
}
