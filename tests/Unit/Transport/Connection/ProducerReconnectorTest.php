<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerReconnector;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\RuntimeException;

#[CoversClass(ProducerReconnector::class)]
final class ProducerReconnectorTest extends TestCase
{
    public function testSendReturnsTheResultOfTheSend(): void
    {
        $drops = 0;

        $result = $this->createReconnector()->send(
            static fn (): string => '1:2:0',
            static function () use (&$drops): void {
                ++$drops;
            },
            [],
            ['max_attempts' => 3, 'interval' => 1],
        );

        self::assertSame('1:2:0', $result);
        self::assertSame(0, $drops);
    }

    public function testSendReconnectsAfterAnIOExceptionAndLogsAWarning(): void
    {
        $logger = $this->createMock(LoggerInterface::class);
        $logger
            ->expects($this->once())
            ->method('warning')
            ->with(
                'Pulsar producer connection lost, reconnecting.'
            );

        $calls = 0;
        $drops = 0;

        $result = $this->createReconnector($logger)->send(
            static function () use (&$calls): string {
                if (1 === ++$calls) {
                    throw new IOException('Broken pipe');
                }

                return '1:2:0';
            },
            static function () use (&$drops): void {
                ++$drops;
            },
            [],
            ['max_attempts' => 3, 'interval' => 1],
        );

        self::assertSame('1:2:0', $result);
        self::assertSame(2, $calls);
        self::assertSame(1, $drops);
    }

    public function testSendReconnectsAfterAConnectException(): void
    {
        $calls = 0;

        $result = $this->createReconnector()->send(
            static function () use (&$calls): string {
                if (1 === ++$calls) {
                    throw new ConnectException('Connection refused');
                }

                return '1:2:0';
            },
            static function (): void {
            },
            [],
            ['max_attempts' => 3, 'interval' => 1],
        );

        self::assertSame('1:2:0', $result);
    }

    /**
     * @return iterable<string, array{int}>
     */
    public static function maxAttemptsProvider(): iterable
    {
        yield 'no reconnect' => [0];
        // a single reconnect is immediate, so the test doesn't sleep
        yield 'one reconnect' => [1];
    }

    #[DataProvider('maxAttemptsProvider')]
    public function testSendGivesUpAfterTheMaxAttempts(int $maxAttempts): void
    {
        $previous = new IOException('Broken pipe');
        $calls = 0;
        $drops = 0;

        try {
            $this->createReconnector()->send(
                static function () use (&$calls, $previous): never {
                    ++$calls;

                    throw $previous;
                },
                static function () use (&$drops): void {
                    ++$drops;
                },
                [],
                ['max_attempts' => $maxAttempts, 'interval' => 1],
            );
        } catch (IOException $exception) {
            self::assertSame($previous, $exception);
        }

        self::assertSame($maxAttempts + 1, $calls);
        self::assertSame($maxAttempts, $drops);
    }

    public function testSendReconnectsAtOnceThenWaitsTheIntervalBetweenAttempts(): void
    {
        $intervals = [];
        $logger = $this->createStub(LoggerInterface::class);
        $logger->method('warning')->willReturnCallback(
            static function (string|\Stringable $message, array $context = []) use (&$intervals): void {
                $intervals[] = $context['reconnection_interval'];
            }
        );

        $start = microtime(true);

        try {
            $this->createReconnector($logger)->send(
                static fn (): never => throw new IOException('Broken pipe'),
                static function (): void {
                },
                [],
                ['max_attempts' => 2, 'interval' => 1],
            );
        } catch (IOException) {
            // expected once the attempts are used up
        }

        self::assertSame([0, 1], $intervals);
        self::assertEqualsWithDelta(1.0, microtime(true) - $start, 0.5);
    }

    public function testSendDoesNotReconnectAfterAnErrorThatIsNotALostConnection(): void
    {
        $previous = new RuntimeException('not connect to pulsar server');
        $calls = 0;
        $drops = 0;

        try {
            $this->createReconnector()->send(
                static function () use (&$calls, $previous): never {
                    ++$calls;

                    throw $previous;
                },
                static function () use (&$drops): void {
                    ++$drops;
                },
                [],
                ['max_attempts' => 3, 'interval' => 1],
            );
        } catch (RuntimeException $exception) {
            self::assertSame($previous, $exception);
        }

        self::assertSame(1, $calls);
        self::assertSame(0, $drops);
    }

    private function createReconnector(LoggerInterface $logger = new NullLogger()): ProducerReconnector
    {
        return new ProducerReconnector($logger);
    }
}
