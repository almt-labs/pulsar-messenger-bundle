<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarSender;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(PulsarSender::class)]
final class PulsarSenderTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/test';

    private Producer&MockObject $producer;

    private ProducerFactory&MockObject $producerFactory;

    protected function setUp(): void
    {
        $this->producer = $this->createMock(Producer::class);

        $this->producerFactory = $this->createProducerFactory(['producer' => ['topic' => self::TOPIC]]);
    }

    public function testSendTurnsAConnectionErrorIntoATransportExceptionAndLogsIt(): void
    {
        $previous = new ConnectException('Connection refused');
        $this->producerFactory->method('create')->willThrowException($previous);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('alert')->with('Failed to publish message.');

        try {
            $this->createSender(logger: $logger)->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testSendTurnsAMissingProducerConfigIntoATransportExceptionAndLogsIt(): void
    {
        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('No producer configured for Pulsar transport.');

        $this->producerFactory = $this->createProducerFactory([]);
        $this->producerFactory->expects($this->never())->method('create');

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('alert')->with('Failed to publish message.');

        $this->createSender(logger: $logger)->send(new Envelope(new \stdClass()));
    }

    #[DataProvider('logPayloadProvider')]
    public function testSendLogsThePayloadOnlyWhenLogPayloadAllowsIt(
        ?string $logPayload,
        bool $sendFails,
        bool $expected,
    ): void {
        $config = ['producer' => ['topic' => self::TOPIC]];
        $this->producerFactory = $this->createProducerFactory(
            null === $logPayload ? $config : [...$config, 'log_payload' => $logPayload],
        );
        $this->producerFactory->method('create')->willReturn($this->producer);

        if ($sendFails) {
            $this->producer->method('send')->willThrowException(new RuntimeException('Send failed'));
        } else {
            $this->producer->method('send')->willReturn('1:2:0');
        }

        $contexts = [];
        $logger = $this->createStub(LoggerInterface::class);
        foreach (['info', 'alert'] as $level) {
            $logger->method($level)->willReturnCallback(
                static function (string $message, array $context) use (&$contexts): void {
                    $contexts[$message] = $context;
                },
            );
        }

        try {
            $this->createSender(logger: $logger)->send(new Envelope(new \stdClass()));
        } catch (TransportException) {
        }

        $context = $contexts[$sendFails ? 'Failed to publish message.' : 'Message published.'] ?? [];

        self::assertSame($expected ? 'payload' : null, $context['payload'] ?? null);
    }

    /**
     * @return iterable<string, array{?string, bool, bool}>
     */
    public static function logPayloadProvider(): iterable
    {
        yield 'default, published' => [null, false, false];
        yield 'default, failed' => [null, true, false];
        yield 'on_error, published' => ['on_error', false, false];
        yield 'on_error, failed' => ['on_error', true, true];
        yield 'always, published' => ['always', false, true];
        yield 'always, failed' => ['always', true, true];
    }

    public function testSendReconnectsAfterAConnectionErrorAndLogsAWarning(): void
    {
        $this->producer->expects($this->once())->method('send')->willThrowException(new IOException('Broken pipe'));
        $this->producer->expects($this->once())->method('close');

        $newProducer = $this->createMock(Producer::class);
        $newProducer->method('send')->willReturn('1:2:0');

        $this->producerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnOnConsecutiveCalls($this->producer, $newProducer);

        $logger = $this->createMock(LoggerInterface::class);
        $logger->expects($this->once())->method('warning')->with('Pulsar producer connection lost, reconnecting.');
        $logger->expects($this->never())->method('alert');

        $envelope = $this->createSender(logger: $logger)->send(new Envelope(new \stdClass()));

        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    public function testSendReconnectsAfterAFailedFirstConnection(): void
    {
        $this->producer->method('send')->willReturn('1:2:0');

        $calls = 0;
        $this->producerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnCallback(function () use (&$calls): Producer {
                if (1 === ++$calls) {
                    throw new ConnectException('Connection refused');
                }

                return $this->producer;
            });

        $envelope = $this->createSender()->send(new Envelope(new \stdClass()));

        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    /**
     * Sleeps about 2 seconds: the second and third reconnects wait before connecting again.
     */
    public function testSendGivesUpAfterThreeReconnects(): void
    {
        $previous = new IOException('Broken pipe');
        $this->producer->method('send')->willThrowException($previous);
        // 3 before the reconnects, 1 after the last failure
        $this->producer->expects($this->exactly(4))->method('close');

        $this->producerFactory
            ->expects($this->exactly(4))
            ->method('create')
            ->willReturn($this->producer);

        try {
            $this->createSender()->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testSendDoesNotReconnectWhenMaxAttemptsIsZero(): void
    {
        $this->producerFactory = $this->createProducerFactory([
            'producer' => ['topic' => self::TOPIC, 'send_reconnect' => ['max_attempts' => 0]],
        ]);

        $previous = new IOException('Broken pipe');
        $this->producer->method('send')->willThrowException($previous);
        $this->producerFactory->expects($this->once())->method('create')->willReturn($this->producer);

        try {
            $this->createSender()->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException $ex) {
            self::assertSame($previous, $ex->getPrevious());
        }
    }

    public function testSendCreatesANewConnectionAfterAFailedSend(): void
    {
        $this->producer
            ->method('send')
            ->willThrowException(new RuntimeException('not connect to pulsar server'));

        $newProducer = $this->createMock(Producer::class);
        $newProducer->method('send')->willReturn('1:2:0');

        $this->producerFactory
            ->expects($this->exactly(2))
            ->method('create')
            ->willReturnOnConsecutiveCalls($this->producer, $newProducer);

        $sender = $this->createSender();

        try {
            $sender->send(new Envelope(new \stdClass()));
            self::fail('A TransportException was expected.');
        } catch (TransportException) {
        }

        $envelope = $sender->send(new Envelope(new \stdClass()));

        self::assertSame('1:2:0', $envelope->last(TransportMessageIdStamp::class)?->getId());
    }

    /**
     * @param array<string, mixed> $producerConfig
     * @param array<string, mixed> $expected
     */
    #[DataProvider('connectionLogContextProvider')]
    public function testConnectionLogsIdentifyTheConnection(array $producerConfig, array $expected): void
    {
        $this->producerFactory = $this->createProducerFactory([
            'producer' => ['topic' => self::TOPIC, ...$producerConfig],
        ]);
        $this->producerFactory->method('create')->willReturn($this->producer);
        $this->producer->method('send')->willReturn('1:2:0');

        $logs = [];
        $logger = $this->createStub(LoggerInterface::class);
        $logger->method('debug')->willReturnCallback(
            static function (string|\Stringable $message, array $context = []) use (&$logs): void {
                $logs[] = [(string) $message, $context];
            }
        );

        $sender = $this->createSender(logger: $logger);
        $sender->send(new Envelope(new \stdClass()));
        $sender->close();

        self::assertSame([
            ['Producer connection established.', $expected],
            ['Producer connection closed.', $expected],
        ], $logs);
    }

    /**
     * @return iterable<string, array{array<string, mixed>, array<string, mixed>}>
     */
    public static function connectionLogContextProvider(): iterable
    {
        $context = ['dsn' => self::DSN, 'topic' => self::TOPIC];

        yield 'without a name' => [[], $context];
        yield 'with a name' => [['name' => 'my-name'], [...$context, 'producer' => 'my-name']];
    }

    /**
     * Only `create()` is mocked, so `getTopic()` and `getName()` read the given config.
     *
     * @param array<mixed> $config
     */
    private function createProducerFactory(array $config): ProducerFactory&MockObject
    {
        return $this->getMockBuilder(ProducerFactory::class)
            ->setConstructorArgs([self::DSN, $config])
            ->onlyMethods(['create'])
            ->getMock();
    }

    private function createSender(LoggerInterface $logger = new NullLogger()): PulsarSender
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn(['body' => 'payload', 'headers' => ['type' => \stdClass::class]]);

        return new PulsarSender($this->producerFactory, $logger, $serializer);
    }
}
