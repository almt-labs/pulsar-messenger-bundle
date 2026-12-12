<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarReceiver;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(PulsarReceiver::class)]
final class PulsarReceiverTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';
    private const OTHER_TOPIC = 'persistent://public/default/other';

    private Consumer&MockObject $consumer;

    private ConsumerFactory&MockObject $consumerFactory;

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

    #[DataProvider('logPayloadProvider')]
    public function testGetLogsThePayloadOnlyWhenLogPayloadAllowsIt(?string $logPayload, bool $expected): void
    {
        $config = ['consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']]];
        $this->createFactories(null === $logPayload ? $config : [...$config, 'log_payload' => $logPayload]);
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('receive')->willReturn($this->createMessage());

        $contexts = [];
        $logger = $this->createStub(LoggerInterface::class);
        $logger->method('info')->willReturnCallback(
            static function (string $message, array $context) use (&$contexts): void {
                $contexts[$message] = $context;
            },
        );

        [...$this->createReceiver(logger: $logger)->get()];

        self::assertSame($expected ? 'payload' : null, $contexts['Message received.']['payload'] ?? null);
    }

    /**
     * @return iterable<string, array{?string, bool}>
     */
    public static function logPayloadProvider(): iterable
    {
        yield 'default' => [null, false];
        yield 'on_error' => ['on_error', false];
        yield 'always' => ['always', true];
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
            ->setConstructorArgs(self::factoryArgs([
                'consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub']],
            ]))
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

    public function testAllTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to list messages.');

        try {
            [...$this->createReceiver(logger: $logger)->all()];
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testFindTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->consumerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('error')->with('Failed to find message.');

        try {
            $this->createReceiver(logger: $logger)->find('1:2:0');
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    /**
     * @param array<string, mixed> $consumerConfig
     * @param array<string, mixed> $expected
     */
    #[DataProvider('connectionLogContextProvider')]
    public function testConnectionLogsIdentifyTheConnection(array $consumerConfig, array $expected): void
    {
        $this->createFactories([
            'consumer' => ['topic' => self::TOPIC, 'subscription' => ['name' => 'sub'], ...$consumerConfig],
        ]);
        $this->consumerFactory->method('create')->willReturn($this->consumer);
        $this->consumer->method('receive')->willReturn($this->createMessage());

        $logs = [];
        $logger = $this->createStub(LoggerInterface::class);
        $logger->method('debug')->willReturnCallback(
            static function (string|\Stringable $message, array $context = []) use (&$logs): void {
                $logs[] = [(string) $message, $context];
            }
        );

        $receiver = $this->createReceiver(logger: $logger);
        $receiver->get();
        $receiver->close();

        self::assertSame([
            ['Consumer connection established.', $expected],
            ['Consumer connection closed.', $expected],
        ], $logs);
    }

    /**
     * @return iterable<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function connectionLogContextProvider(): iterable
    {
        $context = [
            'dsn' => self::DSN,
            'topics' => [self::TOPIC, self::TOPIC.'-sub-retry'],
            'subscription' => 'sub',
        ];

        yield 'without a name' => [[], $context];
        yield 'with a name' => [['name' => 'my-name'], [...$context, 'consumer' => 'my-name']];
    }

    /**
     * Only `create()` is mocked, so `getName()` reads the given config.
     *
     * @param array<mixed> $config
     */
    private function createFactories(array $config): void
    {
        $this->consumerFactory = $this->getMockBuilder(ConsumerFactory::class)
            ->setConstructorArgs(self::factoryArgs($config))
            ->onlyMethods(['create'])
            ->getMock();
    }

    /**
     * @param array<mixed> $config
     *
     * @return array{string, array<mixed>, RetryProducerFactory}
     */
    private static function factoryArgs(array $config): array
    {
        return [self::DSN, $config, new RetryProducerFactory(self::DSN, $config)];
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

        return new PulsarReceiver($this->consumerFactory, $logger, $serializer);
    }
}
