<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture\TestMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarSender;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;

/**
 * Sends with `PulsarSender` and checks what reached the broker with the raw client (`PulsarTestClient`), not through
 * `PulsarReceiver`.
 */
#[CoversClass(PulsarSender::class)]
final class PulsarSenderTest extends PulsarIntegrationTestCase
{
    private Consumer $pulsarConsumer;

    protected function setUp(): void
    {
        parent::setUp();

        $this->pulsarConsumer = $this->pulsarClient->createConsumer($this->topic, self::SUBSCRIPTION);
    }

    public function testSendPublishesTheEncodedMessage(): void
    {
        $sender = $this->createSender();

        $message = new TestMessage('user');
        $envelope = new Envelope($message);

        $sentEnvelope = $sender->send($envelope);
        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        /** @var array{body: string, headers: array<string, string>} $encodedEnvelope */
        $encodedEnvelope = Serializer::create()->encode($envelope);
        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        self::assertSame($this->topic, $pulsarMessage->getTopic());
        self::assertSame($encodedEnvelope['body'], $pulsarMessage->getPayload());
        self::assertEquals(
            $encodedEnvelope['headers'],
            array_intersect_key($pulsarMessage->getProperties(), $encodedEnvelope['headers']),
        );
    }

    public function testMessageKeyStampSetsTheKeyOfTheMessage(): void
    {
        $sender = $this->createSender();

        $message = new TestMessage('user');

        $sentEnvelope = $sender->send(new Envelope($message, [new MessageKeyStamp('user-1')]));
        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        // the broker routes by this key (partitions, Key_Shared subscriptions), so the key reaching it is what the
        // sender is responsible for
        self::assertSame('user-1', $pulsarMessage->getPartitionKey());
    }

    public function testMessageSequenceIdStampDeduplicatesTheMessage(): void
    {
        $sender = $this->createSender();

        $message = new TestMessage('user');
        $envelope = new Envelope($message, [new MessageSequenceIdStamp(42)]);

        $sentEnvelope = $sender->send($envelope);

        try {
            // the namespace has deduplication enabled, so the broker discards a second message with the same
            // sequence ID from the same producer and returns an invalid message ID
            $sender->send($envelope);
            self::fail('A TransportException was expected for the duplicated sequence ID.');
        } catch (TransportException) {
        }

        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($sentMessageId);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        self::assertSame([], $this->pulsarClient->receiveAll($this->pulsarConsumer));
    }

    public function testAReceivedMessageIsSentWithoutItsSequenceId(): void
    {
        $sender = $this->createSender();

        $sender->send(new Envelope(new TestMessage('first'), [new MessageSequenceIdStamp(42)]));

        // a failed message sent to the failure transport, received with the sequence id of its first send: with it,
        // the namespace's deduplication would drop it, since this producer already sent a higher id
        $sender->send(new Envelope(
            new TestMessage('failed'),
            [new MessageSequenceIdStamp(10), new ReceivedStamp('consumer')],
        ));

        $pulsarMessages = $this->pulsarClient->receiveAll($this->pulsarConsumer);

        self::assertCount(2, $pulsarMessages);
    }

    public function testDelayStampDelaysTheDelivery(): void
    {
        $sender = $this->createSender();

        $sentAt = microtime(true);
        $delayedSentEnvelope = $sender->send(new Envelope(
            new TestMessage('delayed'),
            [new DelayStamp(self::DELAY_SECONDS * 1000)],
        ));
        $sentEnvelope = $sender->send(new Envelope(
            new TestMessage('user')
        ));

        $firstPulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);
        $secondPulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);
        $elapsedSeconds = microtime(true) - $sentAt;

        $delayedSentMessageId = $delayedSentEnvelope->last(TransportMessageIdStamp::class)?->getId();
        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($delayedSentMessageId);
        self::assertNotNull($sentMessageId);

        // the message sent after the delayed one is received first, so the delayed one was held back
        self::assertSame($sentMessageId, $firstPulsarMessage->getMessageId());
        self::assertSame($delayedSentMessageId, $secondPulsarMessage->getMessageId());
        self::assertDelayed($elapsedSeconds);
    }

    public function testSendReconnectsWhenTheBrokerClosedTheIdleConnection(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects(self::once())
            ->method('warning')
            ->with('Pulsar producer connection lost, reconnecting.');

        $sender = $this->createSender(maxAttempts: 1, logger: $logger);

        $firstSentEnvelope = $sender->send(new Envelope(new TestMessage('first')));
        $firstPulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        self::assertSame(
            $firstSentEnvelope->last(TransportMessageIdStamp::class)?->getId(),
            $firstPulsarMessage->getMessageId(),
        );

        // the PHP client answers the broker's pings only while it reads the socket, so the broker closes both idle
        // connections, the sender's and the raw consumer's
        sleep(self::IDLE_SECONDS);

        $secondSentEnvelope = $sender->send(new Envelope(new TestMessage('second')));
        $secondSentMessageId = $secondSentEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($secondSentMessageId);

        // the raw consumer of setUp() lost its connection too, so a new one reads the subscription; the broker may
        // also redeliver the first message to it, since it was never acknowledged
        $pulsarConsumer = $this->pulsarClient->createConsumer($this->topic, self::SUBSCRIPTION);
        $receivedMessageIds = array_map(
            static fn ($pulsarMessage): string => $pulsarMessage->getMessageId(),
            $this->pulsarClient->receiveAll($pulsarConsumer),
        );

        self::assertContains($secondSentMessageId, $receivedMessageIds);
    }

    /**
     * Only the producer section is set, as in a producer-only transport.
     */
    private function createSender(
        ?string $dsn = null,
        int $maxAttempts = 0,
        LoggerInterface $logger = new NullLogger(),
    ): PulsarSender {
        $options = [
            'topic' => $this->topic,
            'connection' => $this->getConnectionConfig(),
            'producer' => [
                'send_reconnect' => ['max_attempts' => $maxAttempts],
                // creates the subscription with the producer, so messages sent before the first receive are kept
                'initial_subscription_name' => self::SUBSCRIPTION,
            ],
        ];

        return new PulsarSender(
            new ProducerFactory($dsn ?? $this->getDsn(), $options),
            $logger,
            Serializer::create(),
        );
    }
}
