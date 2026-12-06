<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(PulsarReceiver::class)]
final class PulsarReceiverTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';
    private const OTHER_TOPIC = 'persistent://public/default/other';

    private Consumer&MockObject $consumer;

    private ConsumerFactory&MockObject $consumerFactory;

    private RetryProducerFactory&MockObject $retryProducerFactory;

    protected function setUp(): void
    {
        $this->consumer = $this->createMock(Consumer::class);

        $this->createFactories([
            'consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']],
        ]);
    }

    public function testGetTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to receive message.');

        try {
            $this->createReceiver(logger: $logger)->get();
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testGetTurnsAMissingConsumerConfigIntoATransportException(): void
    {
        $this->createFactories(['producer' => ['topic' => self::TOPIC]]);
        $this->consumerFactory->expects($this->never())->method('create');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No consumer configured for Pulsar transport.');

        $this->createReceiver()->get();
    }

    public function testGetCreatesANewConnectionAfterAFailedReceive(): void
    {
        $this->consumer->method('receive')->willThrowException(new IOException('Reconnection Fail'));
        $this->consumer->expects($this->once())->method('close');

        $newConsumer = $this->createMock(Consumer::class);
        $newConsumer->method('receive')->willReturn($this->createMessage());

        $this->consumerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnOnConsecutiveCalls($this->consumer, $newConsumer);

        $receiver = $this->createReceiver();

        try {
            $receiver->get();
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        $envelopes = [...$receiver->get()];

        self::assertCount(1, $envelopes);
    }

    public function testGetFromQueuesKeepsTheConnectionForTheSameQueues(): void
    {
        $this->createFactories([
            'consumer' => ['topics' => [self::TOPIC, self::OTHER_TOPIC], 'subscription' => ['name' => 'sub']],
        ]);

        $this->consumer->expects($this->exactly(2))->method('receive')->willReturn($this->createMessage());
        $this->consumer->expects($this->never())->method('close');

        $this->consumerFactory
            ->expects($this->once())
            ->method('create')
            ->with([self::TOPIC, self::OTHER_TOPIC])
            ->willReturn($this->consumer);

        $receiver = $this->createReceiver();

        $receiver->getFromQueues([self::TOPIC, self::OTHER_TOPIC]);
        $receiver->getFromQueues([self::TOPIC, self::OTHER_TOPIC]);
    }

    public function testGetFromQueuesTurnsAnUnknownQueueIntoATransportExceptionAndLogsIt(): void
    {
        $this->consumerFactory = $this->getMockBuilder(ConsumerFactory::class)
            ->setConstructorArgs([
                self::DSN,
                ['consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']]],
            ])
            ->onlyMethods([])
            ->getMock();

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to receive message.');

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('Queue "'.self::OTHER_TOPIC.'" is not a topic of this Pulsar transport.');

        $this->createReceiver(logger: $logger)->getFromQueues([self::OTHER_TOPIC]);
    }

    public function testGetFromQueuesCreatesANewConnectionAfterAFailedReceive(): void
    {
        $this->consumer->method('receive')->willThrowException(new IOException('Reconnection Fail'));
        $this->consumer->expects($this->once())->method('close');

        $newConsumer = $this->createMock(Consumer::class);
        $newConsumer->method('receive')->willReturn($this->createMessage());

        $this->consumerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->with([self::TOPIC])
            ->willReturnOnConsecutiveCalls($this->consumer, $newConsumer);

        $receiver = $this->createReceiver();

        try {
            $receiver->getFromQueues([self::TOPIC]);
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        self::assertCount(1, [...$receiver->getFromQueues([self::TOPIC])]);
    }

    public function testAckTurnsAnAckErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new IOException('Broken pipe');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('ack')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to acknowledge message.');

        try {
            $this->createReceiver(logger: $logger)->ack($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testAckClosesTheConnectionAfterAFailedAck(): void
    {
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('ack')->willThrowException(new RuntimeException('not connect to pulsar server'));
        $this->consumer->expects($this->once())->method('close');

        $this->expectException(TransportException::class);

        $this->createReceiver()->ack($this->createReceivedEnvelope($this->createMessage()));
    }

    public function testRejectTurnsAnAckErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new IOException('Broken pipe');

        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('ack')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to reject message.');

        try {
            $this->createReceiver(logger: $logger)->reject($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testSendToRetryCreatesOneRetryProducerPerRetryTopicWithoutConnectingTheConsumer(): void
    {
        $this->consumerFactory->expects($this->never())->method('create');

        $retryProducer = $this->createMock(Producer::class);
        $retryProducer->expects($this->exactly(2))->method('send')->willReturn('1:2:0');
        $otherRetryProducer = $this->createMock(Producer::class);
        $otherRetryProducer->expects($this->once())->method('send')->willReturn('1:3:0');

        $otherTopic = 'persistent://public/default/other';

        $this->retryProducerFactory
            ->expects($this->exactly(2))
            ->method('createForTopic')
            ->willReturnMap([
                [self::TOPIC.'-sub-retry', $retryProducer],
                [$otherTopic.'-sub-retry', $otherRetryProducer],
            ]);

        $receiver = $this->createReceiver();

        $receiver->sendToRetry($this->createReceivedEnvelope($this->createMessage('1:0:0')));
        $receiver->sendToRetry($this->createReceivedEnvelope($this->createMessage('1:1:0')));
        $envelope = $receiver->sendToRetry($this->createReceivedEnvelope($this->createMessage('1:1:0', $otherTopic)));

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testSendToRetryReconnectsAfterAConnectionError(): void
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

        $envelope = $this->createReceiver(logger: $logger)
            ->sendToRetry($this->createReceivedEnvelope($this->createMessage()));

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testSendToRetryDoesNotReconnectWhenRetryProducerMaxReconnectsIsZero(): void
    {
        $this->createFactories([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => ['name' => 'sub'],
                'retry_producer' => ['max_reconnects' => 0],
            ],
        ]);

        $previous = new IOException('Broken pipe');
        $retryProducer = $this->createMock(Producer::class);
        $retryProducer->method('send')->willThrowException($previous);

        $this->retryProducerFactory->expects($this->once())->method('createForTopic')->willReturn($retryProducer);

        try {
            $this->createReceiver()->sendToRetry($this->createReceivedEnvelope($this->createMessage()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    /**
     * Fails with a RuntimeException (e.g. no handshake), which is not a lost connection, so it isn't reconnected.
     */
    public function testSendToRetryClosesOnlyTheFailedRetryTopicProducerAfterAFailedSend(): void
    {
        $otherTopic = 'persistent://public/default/other';

        $this->consumerFactory->expects($this->never())->method('create');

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

        $receiver = $this->createReceiver();
        $otherEnvelope = $this->createReceivedEnvelope($this->createMessage('1:0:0', $otherTopic));
        $failedEnvelope = $this->createReceivedEnvelope($this->createMessage('1:1:0'));

        $receiver->sendToRetry($otherEnvelope);

        try {
            $receiver->sendToRetry($failedEnvelope);
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        $envelope = $receiver->sendToRetry($failedEnvelope);
        $otherEnvelopeAgain = $receiver->sendToRetry($otherEnvelope);

        self::assertSame('1:3:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
        self::assertSame('1:4:0', $otherEnvelopeAgain->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testAllTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            [...$this->createReceiver()->all()];
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testFindTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            $this->createReceiver()->find('1:2:0');
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testGetMessageCountTurnsAConnectionErrorIntoATransportException(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        try {
            $this->createReceiver()->getMessageCount();
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    /**
     * Only `create()`/`createForTopic()` are mocked, so `getName()` and `getRetryTopic()` read the given config.
     *
     * @param array<mixed> $config
     */
    private function createFactories(array $config): void
    {
        $this->consumerFactory = $this->getMockBuilder(ConsumerFactory::class)
            ->setConstructorArgs([self::DSN, $config])
            ->onlyMethods(['create'])
            ->getMock();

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

    private function createReceiver(LoggerInterface $logger = new NullLogger()): PulsarReceiver
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);
        $serializer->method('decode')->willReturn(new Envelope(new \stdClass()));

        return new PulsarReceiver($this->consumerFactory, $this->retryProducerFactory, $logger, $serializer);
    }
}
