<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\RetryProducer\RetryProducerFactoryTest;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;

#[CoversClass(ConsumerFactory::class)]
final class ConsumerFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const TOPIC_RULE
        = 'Set the topic in exactly one place: at the root or in "consumer" ("topic" or "topics").';
    private const SUBSCRIPTION_NAME = RetryProducerFactoryTest::SUBSCRIPTION_NAME;

    /**
     * Every value differs from its default, so a value that is ignored can't pass by matching the default.
     */
    public function testCreateUsesTheConsumerConfig(): void
    {
        $options = $this->createFactory([
            'consumer' => [
                'name' => 'consumer-1',
                'topic' => 'persistent://public/default/a',
                'subscription' => [
                    'name' => self::SUBSCRIPTION_NAME,
                    'type' => 'Failover',
                    'initial_position' => 'Earliest',
                ],
                'receive_queue_size' => 500,
                'reconnect_policy' => ['status' => true, 'interval' => 10, 'limit' => 0],
            ],
        ])->createOptions();

        self::assertSame('consumer-1', $options->getConsumerName());
        self::assertSame(self::SUBSCRIPTION_NAME, $options->getSubscriptionName());
        // the client returns the subscription type as a string
        self::assertSame((string) SubscriptionType::Failover, $options->getSubscriptionType());
        self::assertSame(InitialPosition::Earliest(), $options->getSubscriptionInitialPosition());
        self::assertSame(500, $options->getReceiveQueueSize());
        self::assertSame(['status' => true, 'interval' => 10, 'limit' => 0], $options->getReconnectPolicy());
    }

    public function testCreateUsesTheDefaultsForTheOptionalConsumerConfig(): void
    {
        $options = $this->createFactory([
            'consumer' => [
                'topic' => 'persistent://public/default/a',
                'subscription' => ['name' => self::SUBSCRIPTION_NAME],
            ],
        ])->createOptions();

        self::assertSame((string) SubscriptionType::Shared, $options->getSubscriptionType());
        self::assertSame(InitialPosition::Latest(), $options->getSubscriptionInitialPosition());
        self::assertSame(1000, $options->getReceiveQueueSize());
        self::assertSame(['status' => false, 'interval' => 3, 'limit' => 5], $options->getReconnectPolicy());
    }

    /**
     * @return iterable<string, array{string, string, string, list<string>}>
     */
    public static function topicProvider(): iterable
    {
        $retryTopicCases = RetryProducerFactoryTest::retryTopicProvider();

        foreach ($retryTopicCases as $name => [$subscriptionName, $retryTopicMode, $topic, $retryTopic]) {
            yield $name => [
                $subscriptionName,
                $retryTopicMode,
                $topic,
                // with the same retry topic, the retry topic is the topic itself
                array_values(array_unique([$topic, $retryTopic])),
            ];
        }
    }

    /**
     * @return iterable<string, array{string, string, list<string>, list<string>}>
     */
    public static function topicsProvider(): iterable
    {
        $topics = [];
        $topicsWithRetryTopics = [];

        foreach (RetryProducerFactoryTest::retryTopicCases() as [, $topic, $retryTopic]) {
            $topics[] = $topic;
            $topicsWithRetryTopics[] = $topic;
            $topicsWithRetryTopics[] = $retryTopic;
        }

        yield 'same' => [
            self::SUBSCRIPTION_NAME,
            PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME,
            $topics,
            $topics,
        ];
        // each topic followed by its retry topic, listed once: several topics derive to the same retry topic
        yield 'derived' => [
            self::SUBSCRIPTION_NAME,
            PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED,
            $topics,
            array_values(array_unique($topicsWithRetryTopics)),
        ];
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('topicProvider')]
    public function testCreateSubscribesToTheRootTopicAndItsRetryTopic(
        string $subscriptionName,
        string $retryTopicMode,
        string $rootTopic,
        array $expected,
    ): void {
        $options = $this->createFactory([
            'topic' => $rootTopic,
            'consumer' => [
                'subscription' => ['name' => $subscriptionName],
            ],
            'retry_producer' => ['topic_mode' => $retryTopicMode],
        ])->createOptions();

        self::assertSame($expected, $options->getTopics());
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('topicProvider')]
    public function testCreateSubscribesToTheConsumerTopicAndItsRetryTopic(
        string $subscriptionName,
        string $retryTopicMode,
        string $topic,
        array $expected,
    ): void {
        $options = $this->createFactory([
            'consumer' => [
                'topic' => $topic,
                'subscription' => ['name' => $subscriptionName],
            ],
            'retry_producer' => ['topic_mode' => $retryTopicMode],
        ])->createOptions();

        self::assertSame($expected, $options->getTopics());
    }

    /**
     * @param list<string> $topics
     * @param list<string> $expected
     */
    #[DataProvider('topicsProvider')]
    public function testCreateSubscribesToTheConsumerTopicsAndTheirRetryTopics(
        string $subscriptionName,
        string $retryTopicMode,
        array $topics,
        array $expected,
    ): void {
        $options = $this->createFactory([
            'consumer' => [
                'topics' => $topics,
                'subscription' => ['name' => $subscriptionName],
            ],
            'retry_producer' => ['topic_mode' => $retryTopicMode],
        ])->createOptions();

        self::assertSame($expected, $options->getTopics());
    }

    /**
     * @return iterable<string, array{string, list<string>, list<string>}>
     */
    public static function queuesProvider(): iterable
    {
        $a = 'persistent://public/default/a';
        $b = 'persistent://public/default/b';
        $c = 'persistent://public/default/c';
        $derived = PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED;
        $same = PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME;

        yield 'one queue, with its retry topic' => [$derived, [$b], [$b, $b.'-sub-retry']];
        yield 'configured order, duplicates ignored' => [
            $derived,
            [$c, $a, $c],
            [$a, $a.'-sub-retry', $c, $c.'-sub-retry'],
        ];
        yield 'same mode, no retry topic' => [$same, [$b], [$b]];
    }

    /**
     * @param list<string> $queueNames
     * @param list<string> $expected
     */
    #[DataProvider('queuesProvider')]
    public function testCreateSubscribesOnlyToTheQueues(
        string $retryTopicMode,
        array $queueNames,
        array $expected,
    ): void {
        $options = $this->createFactory([
            'consumer' => [
                'topics' => [
                    'persistent://public/default/a',
                    'persistent://public/default/b',
                    'persistent://public/default/c',
                ],
                'subscription' => ['name' => self::SUBSCRIPTION_NAME],
            ],
            'retry_producer' => ['topic_mode' => $retryTopicMode],
        ])->createOptions($queueNames);

        self::assertSame($expected, $options->getTopics());
    }

    public function testCreateAcceptsTheRootTopicAsAQueue(): void
    {
        $options = $this->createFactory([
            'topic' => 'persistent://public/default/a',
            'consumer' => ['subscription' => ['name' => self::SUBSCRIPTION_NAME]],
        ])->createOptions(['persistent://public/default/a']);

        self::assertSame(
            ['persistent://public/default/a', 'persistent://public/default/a-sub-retry'],
            $options->getTopics(),
        );
    }

    /**
     * @return iterable<string, array{list<string>}>
     */
    public static function invalidQueuesProvider(): iterable
    {
        yield 'unknown queue' => [['persistent://public/default/a', 'persistent://public/default/other']];
        yield 'derived retry topic' => [['persistent://public/default/a-sub-retry']];
        yield 'no queue' => [[]];
    }

    /**
     * @param list<string> $queueNames
     */
    #[DataProvider('invalidQueuesProvider')]
    public function testCreateRejectsInvalidQueues(array $queueNames): void
    {
        $this->expectException(OptionsException::class);

        $this->createFactory([
            'consumer' => [
                'topics' => ['persistent://public/default/a', 'persistent://public/default/b'],
                'subscription' => ['name' => self::SUBSCRIPTION_NAME],
            ],
        ])->createOptions($queueNames);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidConfigProvider(): iterable
    {
        yield 'no consumer' => [
            ['topic' => 'persistent://public/default/a'],
            'No consumer configured for Pulsar transport.',
        ];
        yield 'root and consumer topic' => [
            [
                'topic' => 'persistent://public/default/a',
                'consumer' => ['topic' => 'persistent://public/default/a', 'subscription' => ['name' => 'sub']],
            ],
            self::TOPIC_RULE,
        ];
        yield 'no topic' => [
            ['consumer' => ['subscription' => ['name' => 'sub']]],
            self::TOPIC_RULE,
        ];
        yield 'invalid option, reported by PulsarTransportConfiguration' => [
            [
                'consumer' => [
                    'topic' => 'persistent://public/default/a',
                    'receive_queue_size' => 0,
                    'subscription' => ['name' => 'sub'],
                ],
            ],
            'The value 0 is too small for path "options.consumer.receive_queue_size"',
        ];
        // the whole transport is validated, so an error in the producer section fails the consumer too
        yield 'invalid producer section' => [
            [
                'topic' => 'persistent://public/default/a',
                'producer' => ['compression_type' => 'LZ4'],
                'consumer' => ['subscription' => ['name' => 'sub']],
            ],
            'The value "LZ4" is not allowed for path "options.producer.compression_type"',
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
    private function createFactory(array $config): ConsumerFactory
    {
        return new ConsumerFactory(self::DSN, $config, new RetryProducerFactory(self::DSN, $config));
    }
}
