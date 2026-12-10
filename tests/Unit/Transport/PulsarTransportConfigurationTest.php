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
            ['connection' => ['tls' => []], 'producer' => ['topic' => self::TOPIC]]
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
            ['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]]
        );

        self::assertSame([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => ['name' => 'sub', 'type' => 'Shared', 'initial_position' => 'Latest'],
                'topics' => [],
                'receive_queue_size' => 1000,
                'reconnect_policy' => ['status' => false, 'interval' => 3, 'limit' => 5],
            ],
            // filled in without being set, so the consumer knows its retry topic mode
            'retry_producer' => [
                'topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED,
                'compression_type' => 'NONE',
                'max_reconnects' => 3,
            ],
        ], $config);
    }

    public function testProcessLeavesOutTheSectionsThatAreNotSet(): void
    {
        self::assertSame([], PulsarTransportConfiguration::process([]));
    }

    public function testProcessFillsInTheProducerWhenTheTopicIsAtTheRoot(): void
    {
        self::assertEquals(
            [
                'topic' => self::TOPIC,
                'producer' => ['compression_type' => 'NONE', 'max_reconnects' => 3],
            ],
            PulsarTransportConfiguration::process(['topic' => self::TOPIC]),
        );
    }

    public function testProcessKeepsTheConfiguredValues(): void
    {
        $consumer = [
            'name' => 'consumer-1',
            'topics' => [self::TOPIC, 'persistent://public/default/b'],
            'receive_queue_size' => 1,
            'subscription' => ['name' => 'sub', 'type' => 'Key_Shared', 'initial_position' => 'Earliest'],
            'reconnect_policy' => ['status' => true, 'interval' => 0, 'limit' => 0],
        ];

        $retryProducer = [
            'topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME,
            'compression_type' => 'ZSTD',
            'initial_subscription_name' => 's',
            'max_reconnects' => 0,
        ];

        $config = PulsarTransportConfiguration::process(
            ['consumer' => $consumer, 'retry_producer' => $retryProducer]
        );

        self::assertEquals(['consumer' => $consumer, 'retry_producer' => $retryProducer], $config);
    }

    public function testProcessAcceptsNullForAnOptionalString(): void
    {
        $config = PulsarTransportConfiguration::process(
            ['connection' => ['jwt_token' => null], 'producer' => ['name' => null, 'topic' => self::TOPIC]]
        );

        self::assertNull($config['connection']['jwt_token'] ?? null);
        self::assertNull($config['producer']['name'] ?? null);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function oneSideProvider(): iterable
    {
        yield 'producer only' => [['producer' => ['topic' => self::TOPIC]], 'producer'];
        yield 'consumer only' => [
            ['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]],
            'consumer',
        ];
    }

    /**
     * A section that isn't set isn't validated, so a transport can be used only to send or only to consume.
     *
     * @param array<mixed> $options
     */
    #[DataProvider('oneSideProvider')]
    public function testProcessAcceptsATransportWithOneSide(array $options, string $side): void
    {
        $config = PulsarTransportConfiguration::process($options);

        self::assertSame([$side], array_values(array_intersect(['producer', 'consumer'], array_keys($config))));
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function otherSectionProvider(): iterable
    {
        yield 'invalid consumer section' => [
            ['producer' => ['topic' => self::TOPIC], 'consumer' => ['unknown' => true]],
            'Unrecognized option "unknown" under "options.consumer"',
        ];
        yield 'invalid producer section' => [
            [
                'producer' => ['unknown' => true],
                'consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
            ],
            'Unrecognized option "unknown" under "options.producer"',
        ];
        yield 'invalid retry_producer section' => [
            [
                'producer' => ['topic' => self::TOPIC],
                'consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
                'retry_producer' => ['unknown' => true],
            ],
            'Unrecognized option "unknown" under "options.retry_producer"',
        ];
        // the consumer's topic is valid (at the root), but the producer's topic is set twice
        yield 'topic rule of the producer' => [
            [
                'topic' => self::TOPIC,
                'producer' => ['topic' => self::TOPIC],
                'consumer' => ['subscription' => self::SUBSCRIPTION],
            ],
            self::PRODUCER_TOPIC_RULE,
        ];
    }

    /**
     * The whole transport is validated, so an error in one section fails both sides.
     *
     * @param array<mixed> $options
     */
    #[DataProvider('otherSectionProvider')]
    public function testProcessValidatesEverySectionThatIsSet(array $options, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        PulsarTransportConfiguration::process($options);
    }

    /**
     * Nothing would read it: only a transport that consumes sends retries.
     */
    public function testProcessRejectsARetryProducerSectionWithoutConsumerSection(): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('The "retry_producer" section requires "consumer"');

        PulsarTransportConfiguration::process(
            ['producer' => ['topic' => self::TOPIC], 'retry_producer' => ['max_reconnects' => 0]],
        );
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidOptionsProvider(): iterable
    {
        $consumer = static fn (array $consumer): array => [
            'consumer' => $consumer + ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ];
        $retryProducer = static fn (array $retryProducer): array => $consumer([]) + [
            'retry_producer' => $retryProducer,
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
            $retryProducer(['topic_mode' => 'other']),
            'The value "other" is not allowed for path "options.retry_producer.topic_mode"',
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
        yield 'retry_producer under consumer' => [
            $consumer(['retry_producer' => []]),
            'Unrecognized option "retry_producer" under "options.consumer"',
        ];
        yield 'topic in retry_producer' => [
            $retryProducer(['topic' => self::TOPIC]),
            'Unrecognized option "topic" under "options.retry_producer"',
        ];
        yield 'name in retry_producer' => [
            $retryProducer(['name' => 'retry']),
            'Unrecognized option "name" under "options.retry_producer"',
        ];
        yield 'invalid retry_producer compression type' => [
            $retryProducer(['compression_type' => 'LZ4']),
            'The value "LZ4" is not allowed for path "options.retry_producer.compression_type"',
        ];
        yield 'negative retry_producer max_reconnects' => [
            $retryProducer(['max_reconnects' => -1]),
            'The value -1 is too small for path "options.retry_producer.max_reconnects"',
        ];
    }

    /**
     * @param array<mixed> $options
     */
    #[DataProvider('invalidOptionsProvider')]
    public function testProcessRejectsInvalidConsumerOptions(array $options, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        PulsarTransportConfiguration::process($options);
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
    public function testProcessRejectsInvalidProducerOptions(array $options, string $message): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        PulsarTransportConfiguration::process($options);
    }

    public function testProcessKeepsTheConfigErrorAsThePreviousException(): void
    {
        try {
            PulsarTransportConfiguration::process(['unknown' => true]);
            self::fail('No exception was thrown.');
        } catch (OptionsException $exception) {
            self::assertInstanceOf(InvalidConfigurationException::class, $exception->getPrevious());
        }
    }
}
