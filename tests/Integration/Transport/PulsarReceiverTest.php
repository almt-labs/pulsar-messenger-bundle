<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture\TestMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use Psr\Log\NullLogger;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Publishes with the raw client (`PulsarTestClient`) and receives with `PulsarReceiver`.
 */
#[CoversClass(PulsarReceiver::class)]
final class PulsarReceiverTest extends PulsarIntegrationTestCase
{
    private Producer $pulsarProducer;

    protected function setUp(): void
    {
        parent::setUp();

        // creates the subscription with the producer, so messages sent before the first receive are kept
        $this->pulsarProducer = $this->pulsarClient->createProducer($this->topic, self::SUBSCRIPTION);
    }

    public function testGetReturnsTheDecodedEnvelope(): void
    {
        $receiver = $this->createReceiver();

        $message = new TestMessage('user');

        $publishedMessageId = $this->publish($message);
        $receivedEnvelope = $this->receive($receiver);

        $receivedMessageId = $receivedEnvelope->last(TransportMessageIdStamp::class)?->getId();
        $pulsarMessage = $receivedEnvelope->last(PulsarReceivedStamp::class)?->getMessage();

        self::assertNotNull($receivedMessageId);
        self::assertNotNull($pulsarMessage);

        self::assertSame($publishedMessageId, $receivedMessageId);
        self::assertSame($publishedMessageId, $pulsarMessage->getMessageId());
        self::assertSame($this->topic, $pulsarMessage->getTopic());
        self::assertEquals($message, $receivedEnvelope->getMessage());
    }

    public function testGetDecodesAMessageOfMessengersDefaultSerializer(): void
    {
        $receiver = $this->createReceiver(serializer: new PhpSerializer());

        $message = new TestMessage('user');

        // PhpSerializer sets no headers, so the message has no properties
        $this->pulsarClient->publish($this->pulsarProducer, new Envelope($message), new PhpSerializer());
        $receivedEnvelope = $this->receive($receiver);

        self::assertEquals($message, $receivedEnvelope->getMessage());
    }

    /**
     * Messenger's worker calls get() in a loop and expects it to return at once when there is nothing to handle.
     */
    public function testGetReturnsNothingWithoutWaitingWhenTheTopicIsEmpty(): void
    {
        $receiver = $this->createReceiver();

        $start = microtime(true);
        $envelopes = [...$receiver->get()];
        $elapsedSeconds = microtime(true) - $start;

        self::assertSame([], $envelopes);
        self::assertLessThan(self::RECEIVE_TIMEOUT_SECONDS, $elapsedSeconds);
    }

    public function testAckedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $message = new TestMessage('user');

        $this->publish($message);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->ack($receivedEnvelope);

        $receiver->close();

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testRejectedMessageIsNotDeliveredAgain(): void
    {
        $receiver = $this->createReceiver();

        $message = new TestMessage('user');

        $this->publish($message);
        $receivedEnvelope = $this->receive($receiver);
        $receiver->reject($receivedEnvelope);

        $receiver->close();

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testUnacknowledgedMessageIsDeliveredAgainToTheNextConsumer(): void
    {
        $receiver = $this->createReceiver();

        $message = new TestMessage('user');

        $publishedMessageId = $this->publish($message);
        $this->receive($receiver);

        $receiver->close(); // closes the consumer without acknowledging the message

        $redeliveredEnvelope = $this->receive($this->createReceiver());

        $redeliveredMessageId = $redeliveredEnvelope->last(TransportMessageIdStamp::class)?->getId();

        self::assertNotNull($redeliveredMessageId);

        self::assertSame($publishedMessageId, $redeliveredMessageId);
        self::assertEquals($message, $redeliveredEnvelope->getMessage());
    }

    public function testUndecodableMessageIsRejected(): void
    {
        $receiver = $this->createReceiver();

        // no "type" property, so the serializer can't decode it
        $this->pulsarProducer->send('not a message');

        try {
            $this->receive($receiver);
            self::fail('A MessageDecodingFailedException was expected.');
        } catch (MessageDecodingFailedException) {
        }
        $receiver->close();

        $this->assertNoEnvelope($this->createReceiver());
    }

    public function testGetReceivesFromTheDerivedRetryTopic(): void
    {
        $receiver = $this->createReceiver();

        $message = new TestMessage('user');

        $retryMessageId = $this->publishToRetryTopic($message);
        $retriedEnvelope = $this->receive($receiver);

        self::assertSame($retryMessageId, $retriedEnvelope->last(TransportMessageIdStamp::class)?->getId());
        self::assertSame(
            $this->getDerivedRetryTopic(),
            $retriedEnvelope->last(PulsarReceivedStamp::class)?->getMessage()->getTopic(),
        );
        self::assertSame(1, $retriedEnvelope->last(RedeliveryStamp::class)?->getRetryCount());
        self::assertEquals($message, $retriedEnvelope->getMessage());
    }

    public function testGetFromQueuesReceivesOnlyFromTheGivenTopics(): void
    {
        $otherTopic = $this->topic.'-other';
        $otherProducer = $this->pulsarClient->createProducer($otherTopic, self::SUBSCRIPTION);

        $receiver = $this->createReceiver(['topics' => [$this->topic, $otherTopic]]);

        $message = new TestMessage('user');

        $otherMessageId = $this->pulsarClient->publish(
            $otherProducer,
            new Envelope(new TestMessage('other')),
            Serializer::create(),
        );
        $publishedMessageId = $this->publish($message);

        $receivedEnvelope = $this->receive($receiver, [$this->topic]);
        $receiver->ack($receivedEnvelope);

        self::assertSame($publishedMessageId, $receivedEnvelope->last(TransportMessageIdStamp::class)?->getId());
        self::assertEquals($message, $receivedEnvelope->getMessage());
        $this->assertNoEnvelope($receiver, queueNames: [$this->topic]);

        $receiver->close();

        // the other topic's message is still there for a consumer of every topic
        $otherEnvelope = $this->receive($this->createReceiver(['topics' => [$this->topic, $otherTopic]]));

        self::assertSame($otherMessageId, $otherEnvelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testGetFromQueuesReceivesTheRetriesOfTheGivenTopics(): void
    {
        $otherTopic = $this->topic.'-other';
        $receiver = $this->createReceiver(['topics' => [$this->topic, $otherTopic]]);

        $message = new TestMessage('user');

        $retryMessageId = $this->publishToRetryTopic($message);
        $retriedEnvelope = $this->receive($receiver, [$this->topic]);

        self::assertSame($retryMessageId, $retriedEnvelope->last(TransportMessageIdStamp::class)?->getId());
        self::assertEquals($message, $retriedEnvelope->getMessage());
    }

    public function testFindReturnsTheUnackedMessageWithTheGivenId(): void
    {
        $receiver = $this->createReceiver();

        $messages = $this->getMessages();

        $publishedMessageIds['first'] = $this->publish($messages['first']);
        $publishedMessageIds['second'] = $this->publish($messages['second']);
        $publishedMessageIds['third'] = $this->publish($messages['third']);

        $foundEnvelope = $receiver->find($publishedMessageIds['second']);

        self::assertNotNull($foundEnvelope);

        self::assertSame(
            $publishedMessageIds['second'],
            $foundEnvelope->last(TransportMessageIdStamp::class)?->getId()
        );
        self::assertEquals($messages['second'], $foundEnvelope->getMessage());

        $receiver->ack($foundEnvelope);

        self::assertNull($receiver->find($publishedMessageIds['second']));
    }

    public function testAllReturnsTheUnackedMessagesInOrder(): void
    {
        $receiver = $this->createReceiver();

        $messages = $this->getMessages();

        $publishedMessageIds['first'] = $this->publish($messages['first']);
        $publishedMessageIds['second'] = $this->publish($messages['second']);
        $publishedMessageIds['third'] = $this->publish($messages['third']);

        self::assertSame(
            array_values($publishedMessageIds),
            $this->getMessageIds($receiver->all())
        );

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['second']],
            $this->getMessageIds($receiver->all(2))
        );

        self::assertSame(
            [$publishedMessageIds['first']],
            $this->getMessageIds($receiver->all(1))
        );
    }

    public function testAllDoesNotReturnAckedMessages(): void
    {
        $receiver = $this->createReceiver();

        $messages = $this->getMessages();

        $publishedMessageIds['first'] = $this->publish($messages['first']);
        $publishedMessageIds['second'] = $this->publish($messages['second']);
        $publishedMessageIds['third'] = $this->publish($messages['third']);

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['second']));

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['first']));

        self::assertSame(
            [$publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->ack($this->findEnvelope($receiver, $publishedMessageIds['third']));

        self::assertEmpty($this->getMessageIds($receiver->all()));
    }

    public function testAllDoesNotReturnRejectedMessages(): void
    {
        $receiver = $this->createReceiver();

        $messages = $this->getMessages();

        $publishedMessageIds['first'] = $this->publish($messages['first']);
        $publishedMessageIds['second'] = $this->publish($messages['second']);
        $publishedMessageIds['third'] = $this->publish($messages['third']);

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['second']));

        self::assertSame(
            [$publishedMessageIds['first'], $publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['first']));

        self::assertSame(
            [$publishedMessageIds['third']],
            $this->getMessageIds($receiver->all())
        );

        $receiver->reject($this->findEnvelope($receiver, $publishedMessageIds['third']));

        self::assertEmpty($this->getMessageIds($receiver->all()));
    }

    public function testAllReturnsMoreMessagesThanTheReceiveQueueSize(): void
    {
        $receiver = $this->createReceiver(['receive_queue_size' => 10]);

        $publishedMessageIds = [];
        for ($i = 0; $i < 60; ++$i) {
            $publishedMessageIds[] = $this->publish(new TestMessage((string) $i));
        }

        self::assertEqualsCanonicalizing($publishedMessageIds, $this->getMessageIds($receiver->all()));
    }

    /**
     * Only the consumer section is set, as in a consumer-only transport. The topic is set at the root, unless the
     * consumer config has "topics".
     *
     * @param array<string, mixed> $consumerConfig merged into the consumer section
     */
    private function createReceiver(
        array $consumerConfig = [],
        ?SerializerInterface $serializer = null,
    ): PulsarReceiver {
        $options = [
            ...(isset($consumerConfig['topics']) ? [] : ['topic' => $this->topic]),
            'connection' => $this->getConnectionConfig(),
            'consumer' => [
                'subscription' => [
                    'name' => self::SUBSCRIPTION,
                    'type' => 'Shared',
                    'initial_position' => 'Earliest',
                ],
                ...$consumerConfig,
            ],
        ];

        return new PulsarReceiver(
            new ConsumerFactory($this->getDsn(), $options, new RetryProducerFactory($this->getDsn(), $options)),
            new NullLogger(),
            $serializer ?? Serializer::create(),
        );
    }

    /**
     * Publishes with the raw client, encoded by the same serializer `PulsarReceiver` decodes with.
     */
    private function publish(TestMessage $message): string
    {
        return $this->pulsarClient->publish(
            $this->pulsarProducer,
            new Envelope($message),
            Serializer::create(),
        );
    }

    /**
     * Publishes with the raw client to the derived retry topic, as `PulsarRetrySender` does after a first failure.
     */
    private function publishToRetryTopic(TestMessage $message): string
    {
        $retryProducer = $this->pulsarClient->createProducer($this->getDerivedRetryTopic(), self::SUBSCRIPTION);

        return $this->pulsarClient->publish(
            $retryProducer,
            new Envelope($message, [new RedeliveryStamp(1)]),
            Serializer::create(),
        );
    }

    /**
     * @param list<string>|null $queueNames receives with `getFromQueues()` when given, else with `get()`
     */
    private function receive(PulsarReceiver $receiver, ?array $queueNames = null): Envelope
    {
        $deadline = microtime(true) + self::RECEIVE_TIMEOUT_SECONDS;

        do {
            foreach ($this->get($receiver, $queueNames) as $envelope) {
                return $envelope;
            }
        } while (microtime(true) < $deadline);

        $this->failReceiveTimeout();
    }

    /**
     * @param list<string>|null $queueNames receives with `getFromQueues()` when given, else with `get()`
     */
    private function assertNoEnvelope(PulsarReceiver $receiver, int $seconds = 3, ?array $queueNames = null): void
    {
        $deadline = microtime(true) + $seconds;

        do {
            foreach ($this->get($receiver, $queueNames) as $envelope) {
                self::fail(sprintf(
                    'Unexpected message %s received.',
                    var_export($envelope->last(TransportMessageIdStamp::class)?->getId(), true),
                ));
            }
        } while (microtime(true) < $deadline);

        $this->addToAssertionCount(1);
    }

    /**
     * @param list<string>|null $queueNames
     *
     * @return iterable<Envelope>
     */
    private function get(PulsarReceiver $receiver, ?array $queueNames): iterable
    {
        return null === $queueNames ? $receiver->get() : $receiver->getFromQueues($queueNames);
    }

    /**
     * @return array{first: TestMessage, second: TestMessage, third: TestMessage}
     */
    private function getMessages(): array
    {
        return [
            'first' => new TestMessage('first'),
            'second' => new TestMessage('second'),
            'third' => new TestMessage('third'),
        ];
    }

    private function findEnvelope(PulsarReceiver $receiver, string $messageId): Envelope
    {
        $envelope = $receiver->find($messageId);

        self::assertNotNull($envelope, sprintf('No message "%s" found.', $messageId));

        return $envelope;
    }

    /**
     * @param iterable<Envelope> $envelopes
     *
     * @return list<mixed>
     */
    private function getMessageIds(iterable $envelopes): array
    {
        $messageIds = [];
        foreach ($envelopes as $envelope) {
            $messageIds[] = $envelope->last(TransportMessageIdStamp::class)?->getId();
        }

        return $messageIds;
    }

    private function getDerivedRetryTopic(): string
    {
        return sprintf('%s-%s-retry', $this->topic, self::SUBSCRIPTION);
    }
}
