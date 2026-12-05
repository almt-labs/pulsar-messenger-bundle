<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Exception\OptionsException;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;

#[CoversClass(PulsarTransportConfiguration::class)]
final class PulsarTransportConfigurationTest extends TestCase
{
    private const TOPIC = 'persistent://public/default/a';
    private const SUBSCRIPTION = ['name' => 'sub'];
    private const PRODUCER_TOPIC_RULE
        = 'Invalid configuration for path "options": Set the topic in exactly one place: at the root or in "producer".';
    private const CONSUMER_TOPIC_RULE
        = 'Invalid configuration for path "options": Set the topic in exactly one place: at the root or in "consumer"';

    public function testProcessFillsInTheDefaultsOfTheProducerSide(): void
    {
        $config = PulsarTransportConfiguration::process(
            ['connection' => ['tls' => []], 'producer' => ['topic' => self::TOPIC]],
            PulsarTransportConfiguration::SIDE_PRODUCER,
        );

        self::assertSame([
            'connection' => [
                'tls' => ['verify_peer' => true, 'verify_host' => true],
                'connect_timeout' => 10,
            ],
            'producer' => ['topic' => self::TOPIC, 'compression_type' => 'NONE', 'max_reconnects' => 3],
        ], $config);
    }

    public function testProcessFillsInTheDefaultsOfTheConsumerSide(): void
    {
        $config = PulsarTransportConfiguration::process(
            ['topic' => self::TOPIC, 'consumer' => ['subscription' => self::SUBSCRIPTION]],
            PulsarTransportConfiguration::SIDE_CONSUMER,
        );

        self::assertSame([
            'topic' => self::TOPIC,
            'consumer' => [
                'subscription' => ['name' => 'sub', 'type' => 'Shared', 'initial_position' => 'Latest'],
                'topics' => [],
                'retry_topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED,
                'retry_producer' => ['compression_type' => 'NONE', 'max_reconnects' => 3],
                'receive_queue_size' => 1000,
                'reconnect_policy' => ['status' => false, 'interval' => 3, 'limit' => 5],
            ],
        ], $config);
    }

    public function testProcessLeavesOutTheSectionsThatAreNotSet(): void
    {
        self::assertSame(
            ['topic' => self::TOPIC],
            PulsarTransportConfiguration::process(
                ['topic' => self::TOPIC],
                PulsarTransportConfiguration::SIDE_PRODUCER,
            ),
        );
    }

    public function testProcessKeepsTheConfiguredValues(): void
    {
        $consumer = [
            'name' => 'consumer-1',
            'topics' => [self::TOPIC, 'persistent://public/default/b'],
            'retry_topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME,
            'retry_producer' => [
                'compression_type' => 'ZSTD',
                'initial_subscription_name' => 's',
                'max_reconnects' => 0,
            ],
            'receive_queue_size' => 1,
            'subscription' => ['name' => 'sub', 'type' => 'Key_Shared', 'initial_position' => 'Earliest'],
            'reconnect_policy' => ['status' => true, 'interval' => 0, 'limit' => 0],
        ];

        $config = PulsarTransportConfiguration::process(
            ['consumer' => $consumer],
            PulsarTransportConfiguration::SIDE_CONSUMER,
        );

        self::assertEquals(['consumer' => $consumer], $config);
    }

    public function testProcessAcceptsNullForAnOptionalString(): void
    {
        $config = PulsarTransportConfiguration::process(
            ['connection' => ['jwt_token' => null], 'producer' => ['name' => null, 'topic' => self::TOPIC]],
            PulsarTransportConfiguration::SIDE_PRODUCER,
        );

        self::assertNull($config['connection']['jwt_token'] ?? null);
        self::assertNull($config['producer']['name'] ?? null);
    }

    /**
     * @return iterable<string, array{PulsarTransportConfiguration::SIDE_*, array<mixed>}>
     */
    public static function otherSideProvider(): iterable
    {
        yield 'producer side' => [
            PulsarTransportConfiguration::SIDE_PRODUCER,
            ['producer' => ['topic' => self::TOPIC], 'consumer' => ['unknown' => true]],
        ];
        yield 'consumer side' => [
            PulsarTransportConfiguration::SIDE_CONSUMER,
            [
                'producer' => ['unknown' => true],
                'consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
            ],
        ];
        // the producer's topic rule would fail (root and producer topic), but only the consumer side is processed
        yield 'topic rule of the other side' => [
            PulsarTransportConfiguration::SIDE_CONSUMER,
            [
                'topic' => self::TOPIC,
                'producer' => ['topic' => self::TOPIC],
                'consumer' => ['subscription' => self::SUBSCRIPTION],
            ],
        ];
    }

    /**
     * A transport used only to send (or only to consume) must not fail because of the other side's section.
     *
     * @param PulsarTransportConfiguration::SIDE_* $side
     * @param array<mixed>                         $options
     */
    #[DataProvider('otherSideProvider')]
    public function testProcessIgnoresTheSectionOfTheOtherSide(string $side, array $options): void
    {
        $config = PulsarTransportConfiguration::process($options, $side);

        $otherSide = PulsarTransportConfiguration::SIDE_PRODUCER === $side
            ? PulsarTransportConfiguration::SIDE_CONSUMER
            : PulsarTransportConfiguration::SIDE_PRODUCER;

        self::assertArrayHasKey($side, $config);
        self::assertArrayNotHasKey($otherSide, $config);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidOptionsProvider(): iterable
    {
        $consumer = static fn (array $consumer): array => [
            'consumer' => $consumer + ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ];

        yield 'unknown root option' => [
            ['topic' => self::TOPIC, 'topci' => self::TOPIC],
            'Unrecognized option "topci" under "options"',
        ];
        yield 'root and consumer topic' => [
            ['topic' => self::TOPIC] + $consumer([]),
            self::CONSUMER_TOPIC_RULE,
        ];
        yield 'root and consumer topics' => [
            ['topic' => self::TOPIC, 'consumer' => ['topics' => [self::TOPIC], 'subscription' => self::SUBSCRIPTION]],
            self::CONSUMER_TOPIC_RULE,
        ];
        yield 'no consumer topic' => [
            ['consumer' => ['subscription' => self::SUBSCRIPTION]],
            self::CONSUMER_TOPIC_RULE,
        ];
        yield 'empty root topic' => [
            ['topic' => ''],
            'The path "options.topic" cannot contain an empty value',
        ];
        yield 'root topic not a string' => [
            ['topic' => 5],
            'Invalid configuration for path "options.topic": Invalid value 5. Expected a string.',
        ];
        yield 'connect_timeout 0' => [
            ['connection' => ['connect_timeout' => 0]],
            'The value 0 is too small for path "options.connection.connect_timeout"',
        ];
        yield 'connect_timeout not an integer' => [
            ['connection' => ['connect_timeout' => '10']],
            'Invalid type for path "options.connection.connect_timeout". Expected "int"',
        ];
        yield 'verify_peer not a boolean' => [
            ['connection' => ['tls' => ['verify_peer' => 'no']]],
            'Invalid type for path "options.connection.tls.verify_peer". Expected "bool"',
        ];
        yield 'unknown consumer option' => [
            $consumer(['recieve_queue_size' => 10]),
            'Unrecognized option "recieve_queue_size" under "options.consumer"',
        ];
        yield 'no subscription' => [
            ['consumer' => ['topic' => self::TOPIC]],
            'The child config "subscription" under "options.consumer" must be configured',
        ];
        yield 'no subscription name' => [
            $consumer(['subscription' => ['type' => 'Shared']]),
            'The child config "name" under "options.consumer.subscription" must be configured',
        ];
        yield 'empty subscription name' => [
            $consumer(['subscription' => ['name' => '']]),
            'The path "options.consumer.subscription.name" cannot contain an empty value',
        ];
        yield 'invalid subscription type' => [
            $consumer(['subscription' => ['name' => 'sub', 'type' => 'shared']]),
            'The value "shared" is not allowed for path "options.consumer.subscription.type"',
        ];
        yield 'invalid initial position' => [
            $consumer(['subscription' => ['name' => 'sub', 'initial_position' => 'Newest']]),
            'The value "Newest" is not allowed for path "options.consumer.subscription.initial_position"',
        ];
        yield 'invalid retry topic mode' => [
            $consumer(['retry_topic_mode' => 'other']),
            'The value "other" is not allowed for path "options.consumer.retry_topic_mode"',
        ];
        yield 'zero receive queue size' => [
            $consumer(['receive_queue_size' => 0]),
            'The value 0 is too small for path "options.consumer.receive_queue_size"',
        ];
        yield 'negative receive queue size' => [
            $consumer(['receive_queue_size' => -1]),
            'The value -1 is too small for path "options.consumer.receive_queue_size"',
        ];
        yield 'negative reconnect interval' => [
            $consumer(['reconnect_policy' => ['interval' => -1]]),
            'The value -1 is too small for path "options.consumer.reconnect_policy.interval"',
        ];
        yield 'topic and topics' => [
            $consumer(['topics' => [self::TOPIC]]),
            'Invalid configuration for path "options.consumer": Set either "topic" or "topics", not both.',
        ];
        yield 'topics element not a string' => [
            ['consumer' => ['topics' => [5], 'subscription' => self::SUBSCRIPTION]],
            'Invalid value 5. Expected a string.',
        ];
        yield 'topic in retry_producer' => [
            $consumer(['retry_producer' => ['topic' => self::TOPIC]]),
            'Unrecognized option "topic" under "options.consumer.retry_producer"',
        ];
        yield 'name in retry_producer' => [
            $consumer(['retry_producer' => ['name' => 'retry']]),
            'Unrecognized option "name" under "options.consumer.retry_producer"',
        ];
        yield 'invalid retry_producer compression type' => [
            $consumer(['retry_producer' => ['compression_type' => 'LZ4']]),
            'The value "LZ4" is not allowed for path "options.consumer.retry_producer.compression_type"',
        ];
        yield 'negative retry_producer max_reconnects' => [
            $consumer(['retry_producer' => ['max_reconnects' => -1]]),
            'The value -1 is too small for path "options.consumer.retry_producer.max_reconnects"',
        ];
    }

    /**
     * @param array<mixed> $options
     */
    #[DataProvider('invalidOptionsProvider')]
    public function testProcessRejectsInvalidConsumerSideOptions(array $options, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        PulsarTransportConfiguration::process($options, PulsarTransportConfiguration::SIDE_CONSUMER);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidProducerOptionsProvider(): iterable
    {
        yield 'root and producer topic' => [
            ['topic' => self::TOPIC, 'producer' => ['topic' => self::TOPIC]],
            self::PRODUCER_TOPIC_RULE,
        ];
        yield 'no producer topic' => [
            ['producer' => []],
            self::PRODUCER_TOPIC_RULE,
        ];
        yield 'unknown producer option' => [
            ['producer' => ['topic' => self::TOPIC, 'compresion_type' => 'ZLIB']],
            'Unrecognized option "compresion_type" under "options.producer"',
        ];
        yield 'empty producer topic' => [
            ['producer' => ['topic' => '']],
            'The path "options.producer.topic" cannot contain an empty value',
        ];
        yield 'invalid compression type' => [
            ['producer' => ['topic' => self::TOPIC, 'compression_type' => 'LZ4']],
            'The value "LZ4" is not allowed for path "options.producer.compression_type"',
        ];
        yield 'producer name not a string' => [
            ['producer' => ['topic' => self::TOPIC, 'name' => true]],
            'Invalid configuration for path "options.producer.name": Invalid value true. Expected a string.',
        ];
        yield 'negative max_reconnects' => [
            ['producer' => ['topic' => self::TOPIC, 'max_reconnects' => -1]],
            'The value -1 is too small for path "options.producer.max_reconnects"',
        ];
    }

    /**
     * @param array<mixed> $options
     */
    #[DataProvider('invalidProducerOptionsProvider')]
    public function testProcessRejectsInvalidProducerSideOptions(array $options, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        PulsarTransportConfiguration::process($options, PulsarTransportConfiguration::SIDE_PRODUCER);
    }

    public function testProcessKeepsTheConfigErrorAsThePreviousException(): void
    {
        try {
            PulsarTransportConfiguration::process(['unknown' => true], PulsarTransportConfiguration::SIDE_PRODUCER);
            self::fail('No exception was thrown.');
        } catch (OptionsException $exception) {
            self::assertInstanceOf(InvalidConfigurationException::class, $exception->getPrevious());
        }
    }
}
