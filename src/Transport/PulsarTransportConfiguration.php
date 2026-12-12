<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use Pulsar\Exception\OptionsException;
use Symfony\Component\Config\Definition\Builder\ArrayNodeDefinition;
use Symfony\Component\Config\Definition\Builder\NodeBuilder;
use Symfony\Component\Config\Definition\Builder\ScalarNodeDefinition;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;
use Symfony\Component\Config\Definition\ConfigurationInterface;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Config\Definition\Processor;

/**
 * Defines and validates the `options` of a Pulsar transport. This tree is the authoritative schema of the options.
 *
 * Messenger hands the options to `PulsarTransportFactory` unvalidated (FrameworkBundle accepts any array there), so the
 * tree can't be part of the bundle's `configure()`. The factories process the options instead, the first time one of
 * their methods needs them (see `process()`), so an invalid config fails inside the transport method that was called
 * like any other transport error.
 *
 * The whole transport is validated, whichever side asks: an error in one section fails both sides. A section that
 * isn't set isn't validated, so a transport can still be only a producer or only a consumer.
 *
 * The types below describe the processed config: a section that is set gets the defaults of its children, and
 * `producer` is filled in whenever the root `topic` is set, so a transport with only a topic can send, and
 * `consumer.retry` whenever `consumer` is set, so a consumer without it still knows its retry topic mode.
 *
 * @phpstan-type PulsarReconnectConfig array{
 *     max_attempts: int,
 *     interval: int,
 * }
 * @phpstan-type PulsarProducerConfig array{
 *     name?: ?string,
 *     topic?: ?string,
 *     compression_type: string,
 *     initial_subscription_name?: ?string,
 *     send_reconnect: PulsarReconnectConfig,
 * }
 * @phpstan-type PulsarRetryProducerConfig array{
 *     compression_type: string,
 *     send_reconnect: PulsarReconnectConfig,
 * }
 * @phpstan-type PulsarRetryConfig array{
 *     topic_mode: string,
 *     producer: PulsarRetryProducerConfig,
 * }
 * @phpstan-type PulsarSubscriptionConfig array{
 *     name: string,
 *     type: string,
 *     initial_position: string,
 * }
 * @phpstan-type PulsarConsumerConfig array{
 *     name?: ?string,
 *     topic?: ?string,
 *     topics: list<string>,
 *     receive_queue_size: int,
 *     subscription: PulsarSubscriptionConfig,
 *     receive_reconnect: PulsarReconnectConfig,
 *     retry: PulsarRetryConfig,
 * }
 * @phpstan-type PulsarTlsConfig array{
 *     cert?: ?string,
 *     key?: ?string,
 *     cacert?: ?string,
 *     verify_peer: bool,
 *     verify_host: bool,
 * }
 * @phpstan-type PulsarConnectionConfig array{
 *     connect_timeout: int,
 *     jwt_token?: ?string,
 *     proxy_url?: ?string,
 *     tls?: PulsarTlsConfig,
 * }
 * @phpstan-type PulsarConfig array{
 *     topic?: ?string,
 *     log_payload: string,
 *     connection?: PulsarConnectionConfig,
 *     producer?: PulsarProducerConfig,
 *     consumer?: PulsarConsumerConfig,
 * }
 */
final class PulsarTransportConfiguration implements ConfigurationInterface
{
    public const RETRY_TOPIC_MODE_SAME = 'same';
    public const RETRY_TOPIC_MODE_DERIVED = 'derived';

    public const COMPRESSION_TYPES = ['NONE', 'ZLIB', 'ZSTD'];
    public const SUBSCRIPTION_TYPES = ['Exclusive', 'Shared', 'Failover', 'Key_Shared'];
    public const INITIAL_POSITIONS = ['Earliest', 'Latest'];

    private const EXAMPLE_TOPIC = 'persistent://public/default/my-topic';
    private const INVALID_TOPIC_MESSAGE = 'Invalid topic %s. Expected "persistent://tenant/namespace/topic".';

    /**
     * Validates the options of the whole transport and fills in their defaults. Every key is checked, so an unknown key
     * (for example a typo) fails.
     *
     * @param string       $dsn     says whether the connection is secure, which decides on `connection.tls`
     * @param array<mixed> $options the transport options, as Messenger passes them
     *
     * @return PulsarConfig
     *
     * @throws OptionsException
     */
    public static function process(#[\SensitiveParameter] string $dsn, array $options): array
    {
        $isSecure = str_starts_with($dsn, 'pulsar+ssl://');
        $connection = $options['connection'] ?? [];

        // the client refuses a secure DSN without TLS options, so "tls" isn't required: its defaults apply
        if ($isSecure && is_array($connection)) {
            $options['connection'] = $connection + ['tls' => []];
        }

        // the root topic is all a producer needs, so it sends with the default settings without "producer"
        if (isset($options['topic'])) {
            $options['producer'] ??= [];
        }

        try {
            /** @var PulsarConfig $config the tree guarantees this shape */
            $config = (new Processor())->processConfiguration(new self(), [$options]);
        } catch (InvalidConfigurationException $exception) {
            throw new OptionsException($exception->getMessage(), 0, $exception);
        }

        if (!$isSecure && isset($config['connection']['tls'])) {
            throw new OptionsException(
                'Invalid configuration for path "options.connection.tls": It requires a "pulsar+ssl://" DSN.',
            );
        }

        return $config;
    }

    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('options');

        $treeBuilder->getRootNode()
            ->children()
                ->append(self::topicNode()
                    ->info('The topic of both sides. Set it here or in "producer"/"consumer", not in both.')
                )
                ->enumNode('log_payload')
                    ->info(
                        'When the logs include the message\'s payload, which may hold personal data. "on_error": in '
                        .'the error logs only, for example of a message that couldn\'t be published or decoded, and is '
                        .'in no topic.'
                    )
                    ->values(array_column(LogPayload::cases(), 'value'))
                    ->defaultValue(LogPayload::Never->value)
                ->end()
                ->append(self::connectionNode())
                ->append(self::producerNode())
                ->append(self::consumerNode())
            ->end()
            // each topic rule passes when its section isn't set, so a producer-only or consumer-only transport is valid
            ->validate()
                ->ifTrue(static fn (array $options): bool => !self::isTopicInOnePlace($options, 'producer'))
                ->thenInvalid('Set the topic in exactly one place: at the root or in "producer".')
            ->end()
            ->validate()
                ->ifTrue(static fn (array $options): bool => !self::isTopicInOnePlace($options, 'consumer'))
                ->thenInvalid('Set the topic in exactly one place: at the root or in "consumer" ("topic" or "topics").')
            ->end()
        ;

        return $treeBuilder;
    }

    private static function connectionNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('connection');

        $node
            ->info('Shared by the producer, the consumer and the retry producers.')
            ->children()
                ->integerNode('connect_timeout')
                    ->info(
                        'How many seconds to wait for a connection to the broker to open, on each connect and '
                        .'reconnect. It doesn\'t limit how long a send or a receive takes.'
                    )
                    ->min(1)
                    ->defaultValue(10)
                ->end()
                ->append(self::nonEmptyStringNode('jwt_token')->info('JWT used to authenticate.'))
                ->append(self::nonEmptyStringNode('proxy_url')
                    ->info('The proxy to reach the topic\'s broker through. The DSN\'s host is still contacted first.')
                    ->example('pulsar://proxy:6650')
                    ->validate()
                        // without them, the client fails with a TypeError when it connects
                        ->ifTrue(static fn (mixed $value): bool => is_string($value) && !self::hasHostAndPort($value))
                        ->thenInvalid('It must be a URL with a host and a port, like "pulsar://proxy:6650".')
                    ->end()
                )
                ->arrayNode('tls')
                    ->info('Requires a pulsar+ssl:// DSN, which uses these defaults without it. The files must exist.')
                    ->children()
                        ->append(self::nonEmptyStringNode('cert')
                            ->info('Path to the client certificate. Requires "key".')
                        )
                        ->append(self::nonEmptyStringNode('key')
                            ->info('Path to the client private key. Requires "cert", and can be the same file.')
                        )
                        ->append(self::nonEmptyStringNode('cacert')
                            ->info('Path to the trusted CA certificates. Unset, the system\'s are used.')
                        )
                        ->booleanNode('verify_peer')
                            ->info('Check that a trusted CA issued the broker\'s certificate.')
                            ->defaultTrue()
                        ->end()
                        ->booleanNode('verify_host')
                            ->info('Check that the broker\'s certificate is for its host name.')
                            ->defaultTrue()
                        ->end()
                    ->end()
                    ->validate()
                        // the client ignores a key without a certificate, and can't connect with only a certificate
                        ->ifTrue(
                            static fn (mixed $tls): bool => is_array($tls) && isset($tls['cert']) !== isset($tls['key'])
                        )
                        ->thenInvalid('"cert" and "key" must be set together.')
                    ->end()
                ->end()
            ->end()
        ;

        return $node;
    }

    private static function producerNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('producer');

        $children = $node
            ->info('Optional when the topic is set at the root: without it, messages are sent with the defaults.')
            ->children()
                ->append(self::nonEmptyStringNode('name')
                    ->info(
                        'Identifies the producer in the broker\'s stats. Only one connected producer per topic can use '
                        .'a name, so leave it unset (random) when several processes send. Required to deduplicate '
                        .'messages.'
                    )
                )
                ->append(self::topicNode()
                    ->info('Set it here or at the root, not in both.')
                )
                ->append(self::nonEmptyStringNode('initial_subscription_name')
                    ->info('Creates this subscription with the producer, so no message is lost before a consumer.')
                )
        ;

        self::appendProducerSettings($children);

        return $node;
    }

    private static function consumerNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('consumer');

        $node
            ->info('Required to consume.')
            ->children()
                ->append(self::nonEmptyStringNode('name')
                    ->info(
                        'Identifies the consumer in the broker\'s stats. Several workers can use the same name. '
                        .'Unset, it is random.'
                    )
                )
                ->append(self::topicNode()
                    ->info('To read a single topic. Set here, in "topics", or "topic" at the root: only one of them.')
                )
                ->arrayNode('topics')
                    ->info('To read several topics. Set here, in "topic", or "topic" at the root: only one of them.')
                    ->example(['persistent://public/default/a', 'persistent://public/default/b'])
                    ->scalarPrototype()
                        ->cannotBeEmpty()
                        ->validate()
                            ->ifTrue(static fn (mixed $value): bool => !is_string($value))
                            ->thenInvalid('Invalid value %s. Expected a string.')
                        ->end()
                        ->validate()
                            ->ifTrue(self::isInvalidTopic(...))
                            ->thenInvalid(self::INVALID_TOPIC_MESSAGE)
                        ->end()
                    ->end()
                ->end()
                ->integerNode('receive_queue_size')
                    ->info(
                        'How many messages of each topic a worker receives ahead. Other workers can\'t handle them '
                        .'meanwhile, so lower it when the handlers are slow.'
                    )
                    ->min(1)
                    ->defaultValue(50)
                ->end()
                ->arrayNode('subscription')
                    ->isRequired()
                    ->children()
                        ->append(self::nonEmptyStringNode('name')
                            ->info(
                                'The name of the group of workers that reads the topic. Workers of the same group '
                                .'share the messages, and each group gets its own copy of every message.'
                            )
                            ->isRequired()
                            ->cannotBeEmpty()
                        )
                        ->enumNode('type')
                            ->info(
                                'How the subscription\'s workers split the messages. "Shared": each message goes '
                                .'to any of them. "Key_Shared": messages with the same key go to the same worker. '
                                .'"Failover": one worker gets them all, and another takes over if it stops. '
                                .'"Exclusive": only one worker can connect. "Failover" and "Exclusive" ignore '
                                .'delays, retry delays included.'
                            )
                            ->values(self::SUBSCRIPTION_TYPES)
                            ->defaultValue('Shared')
                        ->end()
                        ->enumNode('initial_position')
                            ->info(
                                'Where a new subscription starts: "Earliest" also reads the messages already in the '
                                .'topic, "Latest" only the ones sent from then on.'
                            )
                            ->values(self::INITIAL_POSITIONS)
                            ->defaultValue('Earliest')
                        ->end()
                    ->end()
                ->end()
                ->append(self::reconnectNode(
                    'receive_reconnect',
                    'Reconnects when the connection is lost while receiving, but not while acknowledging. Off by '
                    .'default until the client notices a connection lost while acknowledging (a pull request to the '
                    .'client will fix it). Until then, reconnecting would hide that a handler runs longer than the '
                    .'broker\'s keep-alive timeout, so its message is delivered again and again.',
                    maxAttempts: 0,
                    interval: 1,
                ))
                ->append(self::retryNode())
            ->end()
            ->validate()
                ->ifTrue(static fn (array $consumer): bool => isset($consumer['topic']) && [] !== $consumer['topics'])
                ->thenInvalid('Set either "topic" or "topics", not both.')
            ->end()
        ;

        return $node;
    }

    private static function retryNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('retry');

        $node
            ->info(
                'Where and how failed messages are sent again. '
                .'Messenger\'s "retry_strategy" decides whether and when.'
            )
            // a consumer without "retry" still needs its retry topic mode
            ->addDefaultsIfNotSet()
            ->children()
                ->enumNode('topic_mode')
                    ->info(sprintf(
                        '"%s" retries on <topic>-<subscription>-retry, "%s" on the original topic.',
                        self::RETRY_TOPIC_MODE_DERIVED,
                        self::RETRY_TOPIC_MODE_SAME,
                    ))
                    ->values([self::RETRY_TOPIC_MODE_DERIVED, self::RETRY_TOPIC_MODE_SAME])
                    ->defaultValue(self::RETRY_TOPIC_MODE_DERIVED)
                ->end()
                ->append(self::retryProducerNode())
            ->end()
        ;

        return $node;
    }

    private static function retryProducerNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('producer');

        $children = $node
            ->info(
                'The producers that send the retries. They have no topic option (see "topic_mode"), and no name '
                .'option: the client names each one randomly, so several workers can send retries to the same topic.'
            )
            ->addDefaultsIfNotSet()
            ->children()
        ;

        self::appendProducerSettings($children);

        return $node;
    }

    /**
     * Appends the settings that `producer` and `consumer.retry.producer` share.
     */
    private static function appendProducerSettings(NodeBuilder $children): void
    {
        $children
            ->enumNode('compression_type')
                ->info('ZLIB and ZSTD need the zlib and zstd PHP extensions.')
                ->values(self::COMPRESSION_TYPES)
                ->defaultValue('NONE')
            ->end()
            ->append(self::reconnectNode(
                'send_reconnect',
                'Reconnects and sends again when the connection is lost while sending.',
                maxAttempts: 3,
                interval: 1,
            ))
        ;
    }

    /**
     * The section that says how a connection that was lost is opened again, with the given defaults. Every side has one
     * with the same options.
     */
    private static function reconnectNode(
        string $name,
        string $info,
        int $maxAttempts,
        int $interval,
    ): ArrayNodeDefinition {
        $node = new ArrayNodeDefinition($name);

        $node
            ->info($info)
            ->addDefaultsIfNotSet()
            ->children()
                ->integerNode('max_attempts')
                    ->info('How many times to reconnect before failing. 0 never reconnects.')
                    ->min(0)
                    ->defaultValue($maxAttempts)
                ->end()
                ->integerNode('interval')
                    ->info('Seconds to wait between two attempts. The first one is immediate.')
                    ->min(1)
                    ->defaultValue($interval)
                ->end()
            ->end()
        ;

        return $node;
    }

    /**
     * Whether the topic of the given side is set in exactly one place: at the root, or in the side's section (`topic`,
     * or `topics` for the consumer). True when the section isn't set, since the side isn't configured then.
     *
     * @param array<mixed>          $options
     * @param 'producer'|'consumer' $side
     */
    private static function isTopicInOnePlace(array $options, string $side): bool
    {
        if (!isset($options[$side])) {
            return true;
        }

        $section = $options[$side];
        $hasSectionTopic = is_array($section) && (isset($section['topic']) || !empty($section['topics']));

        return isset($options['topic']) !== $hasSectionTopic;
    }

    private static function topicNode(): ScalarNodeDefinition
    {
        $node = self::nonEmptyStringNode('topic');

        $node
            ->example(self::EXAMPLE_TOPIC)
            ->validate()
                ->ifTrue(self::isInvalidTopic(...))
                ->thenInvalid(self::INVALID_TOPIC_MESSAGE)
            ->end()
        ;

        return $node;
    }

    /**
     * Whether the topic isn't a full topic name (`persistent://` or `non-persistent://`). The client requires one:
     * unlike other Pulsar clients, it doesn't complete a short name such as `my-topic`.
     */
    private static function isInvalidTopic(mixed $topic): bool
    {
        return is_string($topic) && 1 !== preg_match('#^(non-)?persistent://[^/\s]+/[^/\s]+/\S+$#D', $topic);
    }

    private static function hasHostAndPort(string $url): bool
    {
        return is_array($parts = parse_url($url)) && isset($parts['host'], $parts['port']);
    }

    /**
     * A scalar node that only accepts strings that aren't empty or blank, and null for an unset value (which
     * `cannotBeEmpty()` rejects). Symfony 6.4 has no `stringNode()`.
     */
    private static function nonEmptyStringNode(string $name): ScalarNodeDefinition
    {
        $node = new ScalarNodeDefinition($name);

        $node
            ->validate()
                ->ifTrue(static fn (mixed $value): bool => null !== $value && !is_string($value))
                ->thenInvalid('Invalid value %s. Expected a string.')
            ->end()
            ->validate()
                ->ifTrue(static fn (mixed $value): bool => is_string($value) && '' === trim($value))
                ->thenInvalid('It cannot be an empty string. Leave it unset instead.')
            ->end()
        ;

        return $node;
    }
}
