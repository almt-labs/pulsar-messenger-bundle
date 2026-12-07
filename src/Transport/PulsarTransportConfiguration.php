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
 * tree can't be part of the bundle's `configure()`. Each side processes the options instead, the first time one of its
 * methods needs them (see `process()`), so an invalid config fails inside that method like any other transport error.
 *
 * The types below describe the processed config: a section that is set gets the defaults of its children.
 *
 * @phpstan-type PulsarProducerConfig array{
 *     name?: ?string,
 *     topic?: ?string,
 *     compression_type: string,
 *     initial_subscription_name?: ?string,
 *     max_reconnects: int,
 * }
 * @phpstan-type PulsarRetryProducerConfig array{
 *     compression_type: string,
 *     initial_subscription_name?: ?string,
 *     max_reconnects: int,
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
 *     retry_topic_mode: string,
 *     retry_producer: PulsarRetryProducerConfig,
 *     receive_queue_size: int,
 *     subscription: PulsarSubscriptionConfig,
 *     reconnect_policy: array{
 *         status: bool,
 *         interval: int,
 *         limit: int,
 *     },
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
 *     connection?: PulsarConnectionConfig,
 *     producer?: PulsarProducerConfig,
 *     consumer?: PulsarConsumerConfig,
 * }
 */
final class PulsarTransportConfiguration implements ConfigurationInterface
{
    /** Processes the options of the sending side: the root options, `connection` and `producer`. */
    public const SIDE_PRODUCER = 'producer';
    /** Processes the options of the consuming side and its retries: the root options, `connection` and `consumer`. */
    public const SIDE_CONSUMER = 'consumer';

    public const RETRY_TOPIC_MODE_SAME = 'same';
    public const RETRY_TOPIC_MODE_DERIVED = 'derived';

    public const COMPRESSION_TYPES = ['NONE', 'ZLIB', 'ZSTD'];
    public const SUBSCRIPTION_TYPES = ['Exclusive', 'Shared', 'Failover', 'Key_Shared'];
    public const INITIAL_POSITIONS = ['Earliest', 'Latest'];

    private const EXAMPLE_TOPIC = 'persistent://public/default/my-topic';

    /**
     * Validates the options one side uses and fills in their defaults.
     *
     * The section of the other side is left out, so a transport used only to send (or only to consume) never fails
     * because of the other side's section. Every other key is checked, so an unknown key (for example a typo) fails.
     *
     * @param array<mixed>                            $options the transport options, as Messenger passes them
     * @param self::SIDE_PRODUCER|self::SIDE_CONSUMER $side
     *
     * @return PulsarConfig
     *
     * @throws OptionsException
     */
    public static function process(array $options, string $side): array
    {
        unset($options[self::SIDE_PRODUCER === $side ? self::SIDE_CONSUMER : self::SIDE_PRODUCER]);

        try {
            /** @var PulsarConfig $config the tree guarantees this shape */
            $config = (new Processor())->processConfiguration(new self(), [$options]);
        } catch (InvalidConfigurationException $exception) {
            throw new OptionsException($exception->getMessage(), 0, $exception);
        }

        return $config;
    }

    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('options');

        $treeBuilder->getRootNode()
            ->children()
                ->append(self::stringNode('topic')
                    ->info('The topic of both sides. Set it here or in "producer"/"consumer", not in both.')
                    ->example(self::EXAMPLE_TOPIC)
                    ->cannotBeEmpty()
                )
                ->append(self::connectionNode())
                ->append(self::producerNode())
                ->append(self::consumerNode())
            ->end()
            // `process()` removes the other side's section first, so each rule only sees the side being processed
            ->validate()
                ->ifTrue(static fn (array $options): bool => !self::isTopicInOnePlace($options, self::SIDE_PRODUCER))
                ->thenInvalid('Set the topic in exactly one place: at the root or in "producer".')
            ->end()
            ->validate()
                ->ifTrue(static fn (array $options): bool => !self::isTopicInOnePlace($options, self::SIDE_CONSUMER))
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
                    ->info('In seconds.')
                    ->min(1)
                    ->defaultValue(10)
                ->end()
                ->append(self::stringNode('jwt_token')->info('JWT used to authenticate.'))
                ->append(self::stringNode('proxy_url')->example('pulsar://proxy:6650'))
                ->arrayNode('tls')
                    ->info('Requires a pulsar+ssl:// DSN. The files must exist.')
                    ->children()
                        ->append(self::stringNode('cert')->info('Path to the client certificate.'))
                        ->append(self::stringNode('key')->info('Path to the client private key.'))
                        ->append(self::stringNode('cacert')->info('Path to the trusted CA certificates.'))
                        ->booleanNode('verify_peer')->defaultTrue()->end()
                        ->booleanNode('verify_host')->defaultTrue()->end()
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
            ->info('Required to send.')
            ->children()
                ->append(self::stringNode('name')
                    ->info('Must be unique per topic: leave it unset when several processes send to the topic.')
                )
                ->append(self::stringNode('topic')
                    ->example(self::EXAMPLE_TOPIC)
                    ->cannotBeEmpty()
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
                ->append(self::stringNode('name'))
                ->append(self::stringNode('topic')
                    ->info('Set "topic" or "topics", not both.')
                    ->example(self::EXAMPLE_TOPIC)
                    ->cannotBeEmpty()
                )
                ->arrayNode('topics')
                    ->example(['persistent://public/default/a', 'persistent://public/default/b'])
                    ->scalarPrototype()
                        ->cannotBeEmpty()
                        ->validate()
                            ->ifTrue(static fn (mixed $value): bool => !is_string($value))
                            ->thenInvalid('Invalid value %s. Expected a string.')
                        ->end()
                    ->end()
                ->end()
                ->enumNode('retry_topic_mode')
                    ->info(sprintf(
                        '"%s" retries on <topic>-<subscription>-retry, "%s" on the original topic.',
                        self::RETRY_TOPIC_MODE_DERIVED,
                        self::RETRY_TOPIC_MODE_SAME,
                    ))
                    ->values([self::RETRY_TOPIC_MODE_DERIVED, self::RETRY_TOPIC_MODE_SAME])
                    ->defaultValue(self::RETRY_TOPIC_MODE_DERIVED)
                ->end()
                ->append(self::retryProducerNode())
                ->integerNode('receive_queue_size')
                    ->min(1)
                    ->defaultValue(1000)
                ->end()
                ->arrayNode('subscription')
                    ->isRequired()
                    ->children()
                        ->append(self::stringNode('name')->isRequired()->cannotBeEmpty())
                        ->enumNode('type')
                            ->info('Delayed messages, retries included, are delivered later only with "Shared".')
                            ->values(self::SUBSCRIPTION_TYPES)
                            ->defaultValue('Shared')
                        ->end()
                        ->enumNode('initial_position')
                            ->values(self::INITIAL_POSITIONS)
                            ->defaultValue('Latest')
                        ->end()
                    ->end()
                ->end()
                ->arrayNode('reconnect_policy')
                    ->addDefaultsIfNotSet()
                    ->children()
                        ->booleanNode('status')->defaultFalse()->end()
                        ->integerNode('interval')->info('In seconds.')->min(0)->defaultValue(3)->end()
                        ->integerNode('limit')->min(0)->defaultValue(5)->end()
                    ->end()
                ->end()
            ->end()
            ->validate()
                ->ifTrue(static fn (array $consumer): bool => isset($consumer['topic']) && [] !== $consumer['topics'])
                ->thenInvalid('Set either "topic" or "topics", not both.')
            ->end()
        ;

        return $node;
    }

    private static function retryProducerNode(): ArrayNodeDefinition
    {
        $node = new ArrayNodeDefinition('retry_producer');

        $children = $node
            ->info(
                'The producers that send failed messages to their retry topic. They have no topic option, and no name '
                .'option: the client names each one randomly, so several workers can send retries to the same topic.'
            )
            ->addDefaultsIfNotSet()
            ->children()
        ;

        self::appendProducerSettings($children);

        return $node;
    }

    /**
     * Appends the settings that `producer` and `retry_producer` share.
     */
    private static function appendProducerSettings(NodeBuilder $children): void
    {
        $children
            ->enumNode('compression_type')
                ->info('ZLIB and ZSTD need the zlib and zstd PHP extensions.')
                ->values(self::COMPRESSION_TYPES)
                ->defaultValue('NONE')
            ->end()
            ->append(self::stringNode('initial_subscription_name')
                ->info('Creates this subscription with the producer, so no message is lost before a consumer.')
            )
            ->integerNode('max_reconnects')
                ->info('Reconnects and sends again when the connection is lost: 0 fails at once.')
                ->min(0)
                ->defaultValue(3)
            ->end()
        ;
    }

    /**
     * Whether the topic of the given side is set in exactly one place: at the root, or in the side's section (`topic`,
     * or `topics` for the consumer). True when the section isn't set, since the side isn't configured then.
     *
     * @param array<mixed> $options
     * @param self::SIDE_* $side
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

    /**
     * A scalar node that only accepts strings (and null, for an unset value). Config's native `stringNode()` rejects
     * null.
     */
    private static function stringNode(string $name): ScalarNodeDefinition
    {
        $node = new ScalarNodeDefinition($name);

        $node
            ->validate()
                ->ifTrue(static fn (mixed $value): bool => null !== $value && !is_string($value))
                ->thenInvalid('Invalid value %s. Expected a string.')
            ->end()
        ;

        return $node;
    }
}
