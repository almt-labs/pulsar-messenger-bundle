<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarRetrySender;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(PulsarRetrySender::class)]
final class PulsarRetrySenderTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';
    private const OTHER_TOPIC = 'persistent://public/default/other';

    private RetryProducerFactory&MockObject $retryProducerFactory;

    protected function setUp(): void
    {
        $this->createFactories([
            'consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']],
        ]);
    }

    public function testSendTurnsAMissingReceivedStampIntoATransportException(): void
    {
        $this->retryProducerFactory->expects($this->never())->method('createForTopic');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No "PulsarReceivedStamp" stamp found on the Envelope.');

        $this->createRetrySender()->send(new Envelope(new \stdClass()));
    }

    public function testSendTurnsAMissingConsumerConfigIntoATransportExceptionAndLogsIt(): void
    {
        $this->createFactories([]);
        $this->retryProducerFactory->expects($this->never())->method('createForTopic');

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to send message to retry.');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No consumer configured for Pulsar transport.');

        $this->createRetrySender(logger: $logger)->send($this->createReceivedEnvelope($this->createMessage()));
    }

    public function testSendCreatesOneRetryProducerPerRetryTopic(): void
    {
        $retryProducer = $this->createMock(Producer::class);
        $retryProducer->expects($this->exactly(2))->method('send')->willReturn('1:2:0');
        $otherRetryProducer = $this->createMock(Producer::class);
        $otherRetryProducer->expects($this->once())->method('send')->willReturn('1:3:0');

        $otherTopic = self::OTHER_TOPIC;

        $this->retryProducerFactory
            ->expects($this->exactly(2))
            ->method('createForTopic')
            ->willReturnMap([
                [self::TOPIC.'-sub-retry', $retryProducer],
                [$otherTopic.'-sub-retry', $otherRetryProducer],
            ]);

        $retrySender = $this->createRetrySender();

        $retrySender->send($this->createReceivedEnvelope($this->createMessage('1:0:0')));
        $retrySender->send($this->createReceivedEnvelope($this->createMessage('1:1:0')));
        $envelope = $retrySender->send($this->createReceivedEnvelope($this->createMessage('1:1:0', $otherTopic)));

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testConnectionLogsIdentifyTheConnection(): void
    {
        $retryProducer = $this->createStub(Producer::class);
        $retryProducer->method('send')->willReturn('1:2:0');
        $this->retryProducerFactory->method('createForTopic')->willReturn($retryProducer);

        $logs = [];
        $logger = $this->createStub(LoggerInterface::class);
        $logger->method('debug')->willReturnCallback(
            static function (string|\Stringable $message, array $context = []) use (&$logs): void {
                $logs[] = [(string) $message, $context];
            }
        );

        $retrySender = $this->createRetrySender(logger: $logger);
        $retrySender->send($this->createReceivedEnvelope($this->createMessage()));
        $retrySender->close();

        $expected = ['dsn' => self::DSN, 'retry_topic' => self::TOPIC.'-sub-retry'];

        self::assertSame([
            ['Retry producer connection established.', $expected],
            ['Retry producer connection closed.', $expected],
        ], $logs);
    }

    public function testSendReconnectsAfterAConnectionError(): void
    {
        $brokenRetryProducer = $this->createMock(Producer::class);
        $brokenRetryProducer
            ->expects($this->once())
            ->method('send')
            ->willThrowException(new IOException('Broken pipe'));
        $brokenRetryProducer->expects($this->once())->method('close');

        $newRetryProducer = $this->createMock(Producer::class);
        $newRetryProducer->method('send')->willReturn('1:3:0');

        $this->retryProducerFactory
            ->expects($this->exactly(2))
            ->method('createForTopic')
            ->with(self::TOPIC.'-sub-retry')
            ->willReturnOnConsecutiveCalls($brokenRetryProducer, $newRetryProducer);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('warning')->with('Pulsar producer connection lost, reconnecting.');
        $logger->expects($this->never())->method('error');

        $envelope = $this->createRetrySender(logger: $logger)
            ->send($this->createReceivedEnvelope($this->createMessage()));

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testSendDoesNotReconnectWhenRetryProducerMaxAttemptsIsZero(): void
    {
        $this->createFactories([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => ['name' => 'sub'],
                'retry' => ['producer' => ['send_reconnect' => ['max_attempts' => 0]]],
            ],
        ]);

        $previous = new IOException('Broken pipe');
        $retryProducer = $this->createMock(Producer::class);
        $retryProducer->method('send')->willThrowException($previous);

        $this->retryProducerFactory->expects($this->once())->method('createForTopic')->willReturn($retryProducer);

        try {
            $this->createRetrySender()->send($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    /**
     * Unlike `PulsarSender`, a retry the broker discards is an error: the failed message, acknowledged after the
     * retry is sent, would otherwise be lost.
     */
    public function testSendTurnsARetryDiscardedAsADuplicateIntoATransportException(): void
    {
        $this->createFactories(['consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']]]);

        $retryProducer = $this->createStub(Producer::class);
        $retryProducer->method('send')->willReturn('-1:-1:0');

        $this->retryProducerFactory->method('createForTopic')->willReturn($retryProducer);

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('The broker discarded the retry as a duplicate.');

        $this->createRetrySender()->send($this->createReceivedEnvelope($this->createMessage()));
    }

    /**
     * Fails with a RuntimeException (e.g. no handshake), which is not a lost connection, so it isn't reconnected.
     */
    public function testSendClosesOnlyTheFailedRetryTopicProducerAfterAFailedSend(): void
    {
        $otherTopic = self::OTHER_TOPIC;

        $otherRetryProducer = $this->createMock(Producer::class);
        $otherRetryProducer->method('send')->willReturn('1:4:0');
        $otherRetryProducer->expects($this->never())->method('close');

        $brokenRetryProducer = $this->createMock(Producer::class);
        $brokenRetryProducer
            ->method('send')
            ->willThrowException(new RuntimeException('not connect to pulsar server'));
        $brokenRetryProducer->expects($this->once())->method('close');

        $newRetryProducer = $this->createMock(Producer::class);
        $newRetryProducer->method('send')->willReturn('1:3:0');

        $retryProducers = [
            $otherTopic.'-sub-retry' => [$otherRetryProducer],
            self::TOPIC.'-sub-retry' => [$brokenRetryProducer, $newRetryProducer],
        ];

        $this->retryProducerFactory
            ->expects($this->exactly(3))
            ->method('createForTopic')
            ->willReturnCallback(static function (string $retryTopic) use (&$retryProducers): Producer {
                return array_shift($retryProducers[$retryTopic])
                    ?? throw new \LogicException(sprintf('No retry producer left for "%s".', $retryTopic));
            });

        $retrySender = $this->createRetrySender();
        $otherEnvelope = $this->createReceivedEnvelope($this->createMessage('1:0:0', $otherTopic));
        $failedEnvelope = $this->createReceivedEnvelope($this->createMessage('1:1:0'));

        $retrySender->send($otherEnvelope);

        try {
            $retrySender->send($failedEnvelope);
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        $envelope = $retrySender->send($failedEnvelope);
        $otherEnvelopeAgain = $retrySender->send($otherEnvelope);

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
        self::assertSame('1:4:0', $otherEnvelopeAgain->last(TransportMessageIdStamp::class)?->getId());
    }

    /**
     * Only `createForTopic()` is mocked, so `getRetryTopic()` and `getSendReconnect()` read the given config.
     *
     * @param array<mixed> $config
     */
    private function createFactories(array $config): void
    {
        $this->retryProducerFactory = $this->getMockBuilder(RetryProducerFactory::class)
            ->setConstructorArgs([self::DSN, $config])
            ->onlyMethods(['createForTopic'])
            ->getMock();
    }

    private function createMessage(string $id = '1:2:0', string $topic = self::TOPIC): Message
    {
        $message = $this->createStub(Message::class);
        $message->method('getMessageId')->willReturn($id);
        $message->method('getTopic')->willReturn($topic);
        $message->method('getPayload')->willReturn('payload');
        $message->method('getProperties')->willReturn(['type' => \stdClass::class]);

        return $message;
    }

    private function createReceivedEnvelope(Message $message): Envelope
    {
        return new Envelope(new \stdClass(), [new PulsarReceivedStamp($message)]);
    }

    private function createRetrySender(LoggerInterface $logger = new NullLogger()): PulsarRetrySender
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);

        return new PulsarRetrySender($this->retryProducerFactory, $logger, $serializer);
    }
}
