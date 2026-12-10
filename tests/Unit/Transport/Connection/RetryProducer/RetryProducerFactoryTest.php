<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\RetryProducer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CompressionType;

#[CoversClass(RetryProducerFactory::class)]
final class RetryProducerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC = 'persistent://public/default/a';
    private const RETRY_TOPIC = 'persistent://public/default/a-sub-retry';
    public const SUBSCRIPTION_NAME = 'sub';
    private const SUBSCRIPTION = ['name' => self::SUBSCRIPTION_NAME];

    public function testCreateOptionsForTopicUsesTheRetryProducerConfigWithTheRetryTopic(): void
    {
        $factory = $this->createFactory([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => self::SUBSCRIPTION,
                'retry' => [
                    'producer' => [
                        'compression_type' => 'ZLIB',
                        'initial_subscription_name' => 'sub',
                        'send_reconnect' => ['max_attempts' => 1, 'interval' => 5],
                    ],
                ],
            ],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame('sub', $options->getInitialSubscriptionName());
        self::assertSame(CompressionType::ZLIB_VALUE, $factory->getCompressionType());
        self::assertSame(['max_attempts' => 1, 'interval' => 5], $factory->getSendReconnect());
    }

    public function testCreateOptionsForTopicIgnoresTheProducerSectionAndTheConfiguredTopics(): void
    {
        $factory = $this->createFactory([
            'producer' => [
                'name' => 'producer-1',
                'topic' => 'persistent://public/default/b',
                'compression_type' => 'ZSTD',
                'send_reconnect' => ['max_attempts' => 0],
            ],
            'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => self::SUBSCRIPTION],
        ]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
        self::assertSame(['max_attempts' => 3, 'interval' => 1], $factory->getSendReconnect());
    }

    public function testCreateOptionsForTopicUsesTheClientDefaultsWithoutRetryProducerConfig(): void
    {
        $factory = $this->createFactory(['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]]);

        $options = $factory->createOptionsForTopic(self::RETRY_TOPIC);

        self::assertSame([self::RETRY_TOPIC], $options->getTopics());
        self::assertNull($factory->getName());
        self::assertSame(CompressionType::NONE_VALUE, $factory->getCompressionType());
    }

    /**
     * The whole transport is validated, so an error in the producer section fails the retry producers too.
     */
    public function testCreateOptionsForTopicRejectsAnInvalidProducerSection(): void
    {
        $factory = $this->createFactory([
            'producer' => ['topic' => 'persistent://public/default/b', 'compression_type' => 'LZ4'],
            'consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ]);

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('The value "LZ4" is not allowed for path "options.producer.compression_type"');

        $factory->createOptionsForTopic(self::RETRY_TOPIC);
    }

    public function testCreateOptionsForTopicRejectsAnInvalidRetryProducerConfig(): void
    {
        $config = [
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => self::SUBSCRIPTION,
                'retry' => ['producer' => ['compression_type' => 'LZ4']],
            ],
        ];

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage(
            'The value "LZ4" is not allowed for path "options.consumer.retry.producer.compression_type"',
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
     * The retry topic of each case with `topic_mode: derived`. Also used by `ConsumerFactoryTest`, since the consumer
     * subscribes to these retry topics.
     *
     * @return iterable<string, array{string, string, string}>
     */
    public static function retryTopicCases(): iterable
    {
        yield 'plain topic' => [
            self::SUBSCRIPTION_NAME,
            'persistent://public/default/a',
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry',
        ];
        yield 'partitioned topic' => [
            self::SUBSCRIPTION_NAME,
            'persistent://public/default/a-partition-3',
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry',
        ];
        yield 'already a retry topic' => [
            self::SUBSCRIPTION_NAME,
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry',
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry',
        ];
        yield 'partitioned retry topic' => [
            self::SUBSCRIPTION_NAME,
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry-partition-0',
            'persistent://public/default/a-'.self::SUBSCRIPTION_NAME.'-retry',
        ];
        yield 'topic ending in -retry' => [
            self::SUBSCRIPTION_NAME,
            'persistent://public/default/payment-retry',
            'persistent://public/default/payment-retry-'.self::SUBSCRIPTION_NAME.'-retry',
        ];
    }

    /**
     * @return iterable<string, array{string, string, string, string}>
     */
    public static function retryTopicProvider(): iterable
    {
        foreach (self::retryTopicCases() as $name => [$subscriptionName, $topic]) {
            yield "{$name} (same)" => [
                $subscriptionName,
                PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME,
                $topic,
                $topic,
            ];
        }

        foreach (self::retryTopicCases() as $name => [$subscriptionName, $topic, $retryTopic]) {
            yield "{$name} (derived)" => [
                $subscriptionName,
                PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED,
                $topic,
                $retryTopic,
            ];
        }
    }

    #[DataProvider('retryTopicProvider')]
    public function testGetRetryTopic(
        string $subscriptionName,
        string $retryTopicMode,
        string $topic,
        string $expected,
    ): void {
        $factory = $this->createFactory([
            'consumer' => [
                'topic' => 'persistent://public/default/a',
                'subscription' => ['name' => $subscriptionName],
                'retry' => ['topic_mode' => $retryTopicMode],
            ],
        ]);

        self::assertSame($expected, $factory->getRetryTopic($topic));
    }

    public function testGetRetryTopicIsDerivedByDefault(): void
    {
        $factory = $this->createFactory(['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]]);

        self::assertSame(self::RETRY_TOPIC, $factory->getRetryTopic(self::TOPIC));
    }

    /**
     * @param array<mixed> $config
     */
    private function createFactory(array $config): RetryProducerFactory
    {
        return new RetryProducerFactory(self::DSN, $config);
    }
}
