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
    private const DSN = 'pulsar://localhost:6650';
    private const SSL_DSN = 'pulsar+ssl://localhost:6651';
    private const TOPIC = 'persistent://public/default/a';
    private const SUBSCRIPTION = ['name' => 'sub'];
    private const PRODUCER_TOPIC_RULE
        = 'Invalid configuration for path "options": Set the topic in exactly one place: at the root or in "producer".';
    private const CONSUMER_TOPIC_RULE
        = 'Invalid configuration for path "options": Set the topic in exactly one place: at the root or in "consumer"';

    public function testProcessFillsInTheDefaultsOfTheProducerSide(): void
    {
        $config = PulsarTransportConfiguration::process(
            self::SSL_DSN,
            ['connection' => ['tls' => []], 'producer' => ['topic' => self::TOPIC]]
        );

        self::assertSame([
            'connection' => [
                'tls' => ['verify_peer' => true, 'verify_host' => true],
                'connect_timeout' => 10,
            ],
            'producer' => [
                'topic' => self::TOPIC,
                'compression_type' => 'NONE',
                'send_reconnect' => ['max_attempts' => 3, 'interval' => 1],
            ],
            'log_payload' => 'never',
        ], $config);
    }

    public function testProcessFillsInTheDefaultsOfTheConsumerSide(): void
    {
        $config = PulsarTransportConfiguration::process(
            self::DSN,
            ['consumer' => ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION]]
        );

        self::assertSame([
            'consumer' => [
                'topic' => self::TOPIC,
                'subscription' => ['name' => 'sub', 'type' => 'Shared', 'initial_position' => 'Earliest'],
                'topics' => [],
                'receive_queue_size' => 50,
                'receive_reconnect' => ['max_attempts' => 0, 'interval' => 1],
                // filled in without being set, so the consumer knows its retry topic mode
                'retry' => [
                    'topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED,
                    'producer' => [
                        'compression_type' => 'NONE',
                        'send_reconnect' => ['max_attempts' => 3, 'interval' => 1],
                    ],
                ],
            ],
            'log_payload' => 'never',
        ], $config);
    }

    public function testProcessLeavesOutTheSectionsThatAreNotSet(): void
    {
        self::assertSame(['log_payload' => 'never'], PulsarTransportConfiguration::process(self::DSN, []));
    }

    public function testProcessFillsInTheProducerWhenTheTopicIsAtTheRoot(): void
    {
        self::assertEquals(
            [
                'topic' => self::TOPIC,
                'producer' => [
                    'compression_type' => 'NONE',
                    'send_reconnect' => ['max_attempts' => 3, 'interval' => 1],
                ],
                'log_payload' => 'never',
            ],
            PulsarTransportConfiguration::process(self::DSN, ['topic' => self::TOPIC]),
        );
    }

    public function testProcessKeepsTheConfiguredValues(): void
    {
        $consumer = [
            'name' => 'consumer-1',
            'topics' => [self::TOPIC, 'persistent://public/default/b'],
            'receive_queue_size' => 1,
            'subscription' => ['name' => 'sub', 'type' => 'Key_Shared', 'initial_position' => 'Latest'],
            'receive_reconnect' => ['max_attempts' => 7, 'interval' => 10],
            'retry' => [
                'topic_mode' => PulsarTransportConfiguration::RETRY_TOPIC_MODE_SAME,
                'producer' => [
                    'compression_type' => 'ZSTD',
                    'send_reconnect' => ['max_attempts' => 0, 'interval' => 5],
                ],
            ],
        ];

        $config = PulsarTransportConfiguration::process(
            self::DSN,
            ['consumer' => $consumer, 'log_payload' => 'on_error'],
        );

        self::assertEquals(['consumer' => $consumer, 'log_payload' => 'on_error'], $config);
    }

    public function testProcessAcceptsNullForAnOptionalString(): void
    {
        $config = PulsarTransportConfiguration::process(self::DSN, [
            'topic' => null,
            'connection' => ['jwt_token' => null],
            'producer' => ['name' => null, 'topic' => self::TOPIC],
            'consumer' => ['name' => null, 'topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ]);

        self::assertNull($config['connection']['jwt_token'] ?? null);
        self::assertNull($config['producer']['name'] ?? null);
        self::assertNull($config['consumer']['name'] ?? null);
    }

    /**
     * @param array<mixed> $connection
     * @param array<mixed> $expected
     */
    #[DataProvider('secureConnectionProvider')]
    public function testProcessFillsInTheTlsDefaultsOfASecureDsn(array $connection, array $expected): void
    {
        $config = PulsarTransportConfiguration::process(self::SSL_DSN, ['topic' => self::TOPIC] + $connection);

        self::assertSame($expected, $config['connection']['tls'] ?? null);
    }

    /**
     * @return iterable<string, array{array<mixed>, array<mixed>}>
     */
    public static function secureConnectionProvider(): iterable
    {
        $defaults = ['verify_peer' => true, 'verify_host' => true];

        yield 'no connection section' => [[], $defaults];
        yield 'no tls section' => [['connection' => ['jwt_token' => 'token']], $defaults];
        yield 'empty tls section' => [['connection' => ['tls' => []]], $defaults];
        yield 'own values' => [
            ['connection' => ['tls' => ['verify_peer' => false]]],
            ['verify_peer' => false, 'verify_host' => true],
        ];
    }

    public function testProcessAddsNoTlsSectionWithoutASecureDsn(): void
    {
        $config = PulsarTransportConfiguration::process(self::DSN, ['topic' => self::TOPIC, 'connection' => []]);

        self::assertArrayNotHasKey('tls', $config['connection'] ?? []);
    }

    public function testProcessRejectsTlsWithoutASecureDsn(): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage(
            'Invalid configuration for path "options.connection.tls": It requires a "pulsar+ssl://" DSN.',
        );

        PulsarTransportConfiguration::process(
            self::DSN,
            ['topic' => self::TOPIC, 'connection' => ['tls' => []]],
        );
    }

    public function testProcessRejectsAnInvalidConnectionWithASecureDsn(): void
    {
        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage('Invalid type for path "options.connection"');

        PulsarTransportConfiguration::process(self::SSL_DSN, ['topic' => self::TOPIC, 'connection' => 'invalid']);
    }

    public function testProcessAcceptsANonPersistentTopic(): void
    {
        $config = PulsarTransportConfiguration::process(self::DSN, ['topic' => 'non-persistent://public/default/test']);

        self::assertSame('non-persistent://public/default/test', $config['topic'] ?? null);
    }

    public function testProcessAcceptsAProxyUrlWithAHostAndAPort(): void
    {
        $config = PulsarTransportConfiguration::process(
            self::DSN,
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => 'pulsar+ssl://proxy.example.com:6651']]
        );

        self::assertSame('pulsar+ssl://proxy.example.com:6651', $config['connection']['proxy_url'] ?? null);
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
        $config = PulsarTransportConfiguration::process(self::DSN, $options);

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
        yield 'invalid consumer.retry section' => [
            [
                'producer' => ['topic' => self::TOPIC],
                'consumer' => [
                    'topic' => self::TOPIC,
                    'subscription' => self::SUBSCRIPTION,
                    'retry' => ['unknown' => true],
                ],
            ],
            'Unrecognized option "unknown" under "options.consumer.retry"',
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

        PulsarTransportConfiguration::process(self::DSN, $options);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidOptionsProvider(): iterable
    {
        $consumer = static fn (array $consumer): array => [
            'consumer' => $consumer + ['topic' => self::TOPIC, 'subscription' => self::SUBSCRIPTION],
        ];
        $retry = static fn (array $retry): array => $consumer(['retry' => $retry]);
        $retryProducer = static fn (array $retryProducer): array => $retry(['producer' => $retryProducer]);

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
            'Invalid configuration for path "options.topic": It cannot be an empty string.',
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
        yield 'empty consumer name' => [
            $consumer(['name' => '']),
            'Invalid configuration for path "options.consumer.name": It cannot be an empty string.',
        ];
        yield 'empty subscription name' => [
            $consumer(['subscription' => ['name' => '']]),
            'The path "options.consumer.subscription.name" cannot contain an empty value',
        ];
        yield 'blank subscription name' => [
            $consumer(['subscription' => ['name' => ' ']]),
            'Invalid configuration for path "options.consumer.subscription.name": It cannot be an empty string.',
        ];
        yield 'null subscription name' => [
            $consumer(['subscription' => ['name' => null]]),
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
        yield 'invalid log_payload' => [
            ['log_payload' => 'sometimes'],
            'The value "sometimes" is not allowed for path "options.log_payload"',
        ];
        yield 'invalid retry topic mode' => [
            $retry(['topic_mode' => 'other']),
            'The value "other" is not allowed for path "options.consumer.retry.topic_mode"',
        ];
        yield 'zero receive queue size' => [
            $consumer(['receive_queue_size' => 0]),
            'The value 0 is too small for path "options.consumer.receive_queue_size"',
        ];
        yield 'negative receive queue size' => [
            $consumer(['receive_queue_size' => -1]),
            'The value -1 is too small for path "options.consumer.receive_queue_size"',
        ];
        yield 'zero receive_reconnect interval' => [
            $consumer(['receive_reconnect' => ['interval' => 0]]),
            'The value 0 is too small for path "options.consumer.receive_reconnect.interval"',
        ];
        yield 'negative receive_reconnect max_attempts' => [
            $consumer(['receive_reconnect' => ['max_attempts' => -1]]),
            'The value -1 is too small for path "options.consumer.receive_reconnect.max_attempts"',
        ];
        yield 'topic and topics' => [
            $consumer(['topics' => [self::TOPIC]]),
            'Invalid configuration for path "options.consumer": Set either "topic" or "topics", not both.',
        ];
        yield 'short consumer topic' => [
            $consumer(['topic' => 'orders']),
            'Invalid configuration for path "options.consumer.topic": Invalid topic "orders"',
        ];
        yield 'short topic in topics' => [
            ['consumer' => ['topics' => [self::TOPIC, 'orders'], 'subscription' => self::SUBSCRIPTION]],
            'Invalid configuration for path "options.consumer.topics.1": Invalid topic "orders"',
        ];
        yield 'topics element not a string' => [
            ['consumer' => ['topics' => [5], 'subscription' => self::SUBSCRIPTION]],
            'Invalid value 5. Expected a string.',
        ];
        yield 'topic in the retry producer' => [
            $retryProducer(['topic' => self::TOPIC]),
            'Unrecognized option "topic" under "options.consumer.retry.producer"',
        ];
        yield 'name in the retry producer' => [
            $retryProducer(['name' => 'retry']),
            'Unrecognized option "name" under "options.consumer.retry.producer"',
        ];
        yield 'initial subscription name in the retry producer' => [
            $retryProducer(['initial_subscription_name' => 'sub']),
            'Unrecognized option "initial_subscription_name" under "options.consumer.retry.producer"',
        ];
        yield 'invalid compression type of the retry producer' => [
            $retryProducer(['compression_type' => 'LZ4']),
            'The value "LZ4" is not allowed for path "options.consumer.retry.producer.compression_type"',
        ];
        yield 'negative send_reconnect max_attempts of the retry producer' => [
            $retryProducer(['send_reconnect' => ['max_attempts' => -1]]),
            'The value -1 is too small for path "options.consumer.retry.producer.send_reconnect.max_attempts"',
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

        PulsarTransportConfiguration::process(self::DSN, $options);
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
            'Invalid configuration for path "options.producer.topic": It cannot be an empty string.',
        ];
        yield 'invalid compression type' => [
            ['producer' => ['topic' => self::TOPIC, 'compression_type' => 'LZ4']],
            'The value "LZ4" is not allowed for path "options.producer.compression_type"',
        ];
        yield 'empty producer name' => [
            ['producer' => ['topic' => self::TOPIC, 'name' => '']],
            'Invalid configuration for path "options.producer.name": It cannot be an empty string.',
        ];
        yield 'blank producer name' => [
            ['producer' => ['topic' => self::TOPIC, 'name' => ' ']],
            'Invalid configuration for path "options.producer.name": It cannot be an empty string.',
        ];
        yield 'empty proxy URL' => [
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => '']],
            'Invalid configuration for path "options.connection.proxy_url": It cannot be an empty string.',
        ];
        yield 'proxy URL not a URL' => [
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => 'garbage']],
            'Invalid configuration for path "options.connection.proxy_url": It must be a URL with a host and a port',
        ];
        yield 'proxy URL without a port' => [
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => 'pulsar://proxy']],
            'Invalid configuration for path "options.connection.proxy_url": It must be a URL with a host and a port',
        ];
        yield 'proxy URL without a host' => [
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => 'pulsar://:6650']],
            'Invalid configuration for path "options.connection.proxy_url": It must be a URL with a host and a port',
        ];
        yield 'proxy URL with an invalid port' => [
            ['topic' => self::TOPIC, 'connection' => ['proxy_url' => 'pulsar://proxy:abc']],
            'Invalid configuration for path "options.connection.proxy_url": It must be a URL with a host and a port',
        ];
        yield 'empty TLS certificate' => [
            ['topic' => self::TOPIC, 'connection' => ['tls' => ['cert' => '']]],
            'Invalid configuration for path "options.connection.tls.cert": It cannot be an empty string.',
        ];
        yield 'empty TLS key' => [
            ['topic' => self::TOPIC, 'connection' => ['tls' => ['key' => '']]],
            'Invalid configuration for path "options.connection.tls.key": It cannot be an empty string.',
        ];
        yield 'empty TLS CA certificates' => [
            ['topic' => self::TOPIC, 'connection' => ['tls' => ['cacert' => '']]],
            'Invalid configuration for path "options.connection.tls.cacert": It cannot be an empty string.',
        ];
        yield 'TLS certificate without a key' => [
            ['topic' => self::TOPIC, 'connection' => ['tls' => ['cert' => '/cert.pem']]],
            'Invalid configuration for path "options.connection.tls": "cert" and "key" must be set together.',
        ];
        yield 'TLS key without a certificate' => [
            ['topic' => self::TOPIC, 'connection' => ['tls' => ['cert' => null, 'key' => '/key.pem']]],
            'Invalid configuration for path "options.connection.tls": "cert" and "key" must be set together.',
        ];
        yield 'empty initial subscription name' => [
            ['topic' => self::TOPIC, 'producer' => ['initial_subscription_name' => '']],
            'Invalid configuration for path "options.producer.initial_subscription_name": It cannot be an empty',
        ];
        yield 'short root topic' => [
            ['topic' => 'orders'],
            'Invalid configuration for path "options.topic": Invalid topic "orders"',
        ];
        yield 'root topic without a topic name' => [
            ['topic' => 'persistent://public/default/'],
            'Invalid configuration for path "options.topic": Invalid topic "persistent:\/\/public\/default\/"',
        ];
        yield 'root topic without a namespace' => [
            ['topic' => 'persistent://public/orders'],
            'Invalid configuration for path "options.topic": Invalid topic "persistent:\/\/public\/orders"',
        ];
        yield 'root topic with another scheme' => [
            ['topic' => 'http://public/default/orders'],
            'Invalid configuration for path "options.topic": Invalid topic "http:\/\/public\/default\/orders"',
        ];
        yield 'short producer topic' => [
            ['producer' => ['topic' => 'orders']],
            'Invalid configuration for path "options.producer.topic": Invalid topic "orders"',
        ];
        yield 'blank topic' => [
            ['topic' => ' '],
            'Invalid configuration for path "options.topic": It cannot be an empty string.',
        ];
        yield 'empty JWT' => [
            ['topic' => self::TOPIC, 'connection' => ['jwt_token' => '']],
            'Invalid configuration for path "options.connection.jwt_token": It cannot be an empty string.',
        ];
        yield 'producer name not a string' => [
            ['producer' => ['topic' => self::TOPIC, 'name' => true]],
            'Invalid configuration for path "options.producer.name": Invalid value true. Expected a string.',
        ];
        yield 'negative send_reconnect max_attempts' => [
            ['producer' => ['topic' => self::TOPIC, 'send_reconnect' => ['max_attempts' => -1]]],
            'The value -1 is too small for path "options.producer.send_reconnect.max_attempts"',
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

        PulsarTransportConfiguration::process(self::DSN, $options);
    }

    public function testProcessKeepsTheConfigErrorAsThePreviousException(): void
    {
        try {
            PulsarTransportConfiguration::process(self::DSN, ['unknown' => true]);
            self::fail('No exception was thrown.');
        } catch (OptionsException $exception) {
            self::assertInstanceOf(InvalidConfigurationException::class, $exception->getPrevious());
        }
    }
}
