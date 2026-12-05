<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CompressionType;

#[CoversClass(RetryProducerFactory::class)]
final class RetryProducerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/a';
    private const RETRY_TOPIC = 'persistent://public/default/a-sub-retry';
    private const SUBSCRIPTION = ['name' => 'sub'];

    public function testCreateOptionsForTopicUsesTheRetryProducerConfigWithTheRetryTopic(): void
    {
        $factory = $this->createFactory([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => self::SUBSCRIPTION,
                'retry_producer' => [
                    'compression_type' => 'ZLIB',
                    'initial_subscription_name' => 'sub',
                    'max_reconnects' => 1,
                ],
            ],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame('sub', $options->getInitialSubscriptionName());
        self::assertSame(CompressionType::ZLIB_VALUE, $factory->getCompressionType());
        self::assertSame(1, $factory->getMaxReconnects());
    }

    public function testCreateOptionsForTopicIgnoresTheProducerSectionAndTheConfiguredTopics(): void
    {
        $factory = $this->createFactory([
            'producer' => [
                'name' => 'producer-1',
                'topic' => 'persistent://public/default/b',
                'compression_type' => 'ZSTD',
                'max_reconnects' => 0,
            ],
            'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => self::SUBSCRIPTION],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
        self::assertSame(3, $factory->getMaxReconnects());
    }

    public function testCreateOptionsForTopicUsesTheClientDefaultsWithoutRetryProducerConfig(): void
    {
        $factory = $this->createFactory(['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
    }

    public function testCreateOptionsForTopicIgnoresAnInvalidProducerSection(): void
    {
        $factory = $this->createFactory([
            'producer' => ['compression_type' => 'LZ4'],
            'consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ]);

        self::assertSame([self::RETRY_TOPIC], $factory->createOptionsForTopic(self::RETRY_TOPIC)->getTopics());
    }

    public function testCreateOptionsForTopicRejectsAnInvalidRetryProducerConfig(): void
    {
        $config = [
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => self::SUBSCRIPTION,
                'retry_producer' => ['compression_type' => 'LZ4'],
            ],
        ];

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage(
            'The value "LZ4" is not allowed for path "options.consumer.retry_producer.compression_type"',
        );

        $this->createFactory($config)->createOptionsForTopic(self::RETRY_TOPIC);
    }

    public function testCreateOptionsForTopicRejectsATransportWithoutConsumerSection(): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('No consumer configured for Pulsar transport.');

        $this->createFactory(['topic' => 'persistent://public/default/a'])->createOptionsForTopic(self::RETRY_TOPIC);
    }

    /**
     * @param array<mixed> $config
     */
    private function createFactory(array $config): RetryProducerFactory
    {
        return new RetryProducerFactory(self::DSN, $config);
    }
}
