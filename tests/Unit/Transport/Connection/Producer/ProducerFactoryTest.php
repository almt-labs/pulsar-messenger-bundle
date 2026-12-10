<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CompressionType;

#[CoversClass(ProducerFactory::class)]
final class ProducerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC_RULE = 'Set the topic in exactly one place: at the root or in "producer".';

    public function testCreateUsesTheProducerConfig(): void
    {
        $options = $this->createFactory([
            'producer' => [
                'name' => 'producer-1',
                'topic' => 'persistent://public/default/a',
                'initial_subscription_name' => 'sub',
            ],
        ])->createOptions();

        self::assertSame(['persistent://public/default/a'], $options->getTopics());
        self::assertSame('producer-1', $options->getProducerName());
        self::assertSame('sub', $options->getInitialSubscriptionName());
    }

    /**
     * @return iterable<string, array{?string, int}>
     */
    public static function compressionTypeProvider(): iterable
    {
        yield 'not set' => [null, CompressionType::NONE_VALUE];
        yield 'NONE' => ['NONE', CompressionType::NONE_VALUE];
        yield 'ZLIB' => ['ZLIB', CompressionType::ZLIB_VALUE];
        yield 'ZSTD' => ['ZSTD', CompressionType::ZSTD_VALUE];
    }

    #[DataProvider('compressionTypeProvider')]
    public function testGetCompressionTypeMapsTheConfig(?string $compressionType, int $expected): void
    {
        $producerConfig = ['topic' => 'persistent://public/default/a'];

        if (null !== $compressionType) {
            $producerConfig['compression_type'] = $compressionType;
        }

        self::assertSame($expected, $this->createFactory(['producer' => $producerConfig])->getCompressionType());
    }

    public function testGetSendReconnectHasDefaults(): void
    {
        $factory = $this->createFactory(['producer' => ['topic' => 'persistent://public/default/a']]);

        self::assertSame(['max_attempts' => 3, 'interval' => 1], $factory->getSendReconnect());
    }

    public function testGetSendReconnectUsesTheProducerConfig(): void
    {
        $factory = $this->createFactory([
            'producer' => [
                'topic' => 'persistent://public/default/a',
                'send_reconnect' => ['max_attempts' => 0, 'interval' => 5],
            ],
        ]);

        self::assertSame(['max_attempts' => 0, 'interval' => 5], $factory->getSendReconnect());
    }

    public function testGetTopicFallsBackToTheRootTopic(): void
    {
        $factory = $this->createFactory(['topic' => 'persistent://public/default/a', 'producer' => []]);

        self::assertSame('persistent://public/default/a', $factory->getTopic());
    }

    public function testCreateOptionsNeedsOnlyTheRootTopic(): void
    {
        $factory = $this->createFactory(['topic' => 'persistent://public/default/a']);

        self::assertSame(['persistent://public/default/a'], $factory->createOptions()->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
        self::assertSame(['max_attempts' => 3, 'interval' => 1], $factory->getSendReconnect());
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidConfigProvider(): iterable
    {
        yield 'no producer and no root topic' => [
            [],
            'No producer configured for Pulsar transport.',
        ];
        yield 'root and producer topic' => [
            ['topic' => 'persistent://public/default/a', 'producer' => ['topic' => 'persistent://public/default/a']],
            self::TOPIC_RULE,
        ];
        yield 'no topic' => [
            ['producer' => []],
            self::TOPIC_RULE,
        ];
        yield 'invalid option, reported by PulsarTransportConfiguration' => [
            ['producer' => ['topic' => 'persistent://public/default/a', 'compression_type' => 'LZ4']],
            'The value "LZ4" is not allowed for path "options.producer.compression_type"',
        ];
        // the whole transport is validated, so an error in the consumer section fails the producer too
        yield 'invalid consumer section' => [
            [
                'topic' => 'persistent://public/default/a',
                'producer' => [],
                'consumer' => ['subscription' => ['name' => 'sub'], 'receive_queue_size' => 0],
            ],
            'The value 0 is too small for path "options.consumer.receive_queue_size"',
        ];
    }

    /**
     * @param array<mixed> $config
     */
    #[DataProvider('invalidConfigProvider')]
    public function testCreateRejectsAnInvalidConfig(array $config, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        $this->createFactory($config)->createOptions();
    }

    /**
     * @param array<mixed> $config
     */
    private function createFactory(array $config): ProducerFactory
    {
        return new ProducerFactory(self::DSN, $config);
    }
}
