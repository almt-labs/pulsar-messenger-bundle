<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ConnectionOptionsFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\DsnSanitizer;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\LogPayload;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;

/**
 * Turns the transport config into the options of the Pulsar consumer, then creates the consumer and connects it to the
 * broker. It also subscribes to the retry topic of each topic, which it gets from
 * `RetryProducerFactory::getRetryTopic()`, so it reads the topics the retries are sent to. Not `final`, so tests can
 * mock it.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarConsumerConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarSubscriptionConfig from PulsarTransportConfiguration
 */
class ConsumerFactory
{
    /**
     * @var PulsarConfig|null
     */
    private ?array $config = null;

    /**
     * @param array<mixed> $options the transport options, as Messenger passes them
     */
    public function __construct(
        #[\SensitiveParameter]
        private readonly string $dsn,
        private readonly array $options,
        private readonly RetryProducerFactory $retryProducerFactory,
    ) {
    }

    /**
     * @param list<string>|null $queueNames the configured topics to subscribe to (see `getTopics()`); null for all
     *
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function create(?array $queueNames = null): Consumer
    {
        $consumer = new Consumer($this->dsn, $this->createOptions($queueNames));

        $consumer->connect();

        return $consumer;
    }

    /**
     * @param list<string>|null $queueNames the configured topics to subscribe to (see `getTopics()`); null for all
     *
     * @throws OptionsException
     */
    public function createOptions(?array $queueNames = null): ConsumerOptions
    {
        $consumerOptions = ConnectionOptionsFactory::configure(new ConsumerOptions(), $this->getConfig());

        if (null !== $name = $this->getName()) {
            $consumerOptions->setConsumerName($name);
        }

        $consumerOptions->setTopics($this->getTopics($queueNames));

        $consumerOptions->setSubscription($this->getSubscriptionName());

        $consumerOptions->setSubscriptionType($this->getSubscriptionType());

        $consumerOptions->setSubscriptionInitialPosition($this->getSubscriptionInitialPosition());

        $consumerOptions->setReceiveQueueSize($this->getConsumerConfig()['receive_queue_size']);

        $reconnectConfig = $this->getConsumerConfig()['receive_reconnect'];

        // for the client, a limit of 0 means no limit, so 0 attempts turns the reconnection off instead
        $consumerOptions->setReconnectPolicy(
            status: $reconnectConfig['max_attempts'] > 0,
            interval: $reconnectConfig['interval'],
            limit: $reconnectConfig['max_attempts'],
        );

        return $consumerOptions;
    }

    /**
     * When the logs include the message's payload.
     *
     * @throws OptionsException
     */
    public function getLogPayload(): LogPayload
    {
        return LogPayload::from($this->getConfig()['log_payload']);
    }

    /**
     * The broker's address, for the logs. Without the DSN's credentials.
     */
    public function getDsn(): string
    {
        return DsnSanitizer::sanitize($this->dsn);
    }

    /**
     * @throws OptionsException
     */
    public function getName(): ?string
    {
        return $this->getConsumerConfig()['name'] ?? null;
    }

    /**
     * Returns the topics the consumer subscribes to: the configured ones (only those named in `$queueNames`, the
     * `--queues` of `messenger:consume`, when given), each followed by its retry topic, without duplicates. With
     * `consumer.retry.topic_mode: same`, the retry topic is the topic itself, so only the configured topics remain.
     *
     * @param list<string>|null $queueNames
     *
     * @return list<string>
     *
     * @throws OptionsException
     */
    public function getTopics(?array $queueNames = null): array
    {
        $topics = $this->getConfiguredTopics();

        if (null !== $queueNames) {
            $topics = $this->filterTopics($topics, $queueNames);
        }

        $topicsWithRetry = [];

        foreach ($topics as $topic) {
            $topicsWithRetry[] = $topic;
            $topicsWithRetry[] = $this->retryProducerFactory->getRetryTopic($topic);
        }

        // a configured retry topic, or any topic with topic_mode: same, is its own retry topic
        return array_values(array_unique($topicsWithRetry));
    }

    /**
     * @return list<string>
     *
     * @throws OptionsException
     */
    private function getConfiguredTopics(): array
    {
        $consumerConfig = $this->getConsumerConfig();
        $topic = $consumerConfig['topic'] ?? null;
        // PulsarTransportConfiguration requires the topic in exactly one place: the root, "topic" or "topics"
        $topics = null === $topic ? $consumerConfig['topics'] : [$topic];

        if ([] === $topics) {
            $topics = [
                $this->getConfig()['topic']
                    // unreachable: see above
                    ?? throw new OptionsException('No topic configured for the Pulsar consumer.'),
            ];
        }

        return $topics;
    }

    /**
     * Keeps the configured topics named in `$queueNames`, in their configured order. Every name must be a configured
     * topic: the consumer reads only what the transport is configured for.
     *
     * @param list<string> $topics
     * @param list<string> $queueNames
     *
     * @return list<string>
     *
     * @throws OptionsException
     */
    private function filterTopics(array $topics, array $queueNames): array
    {
        if ([] === $queueNames) {
            throw new OptionsException('No queue given: pass at least one topic of the Pulsar transport.');
        }

        foreach ($queueNames as $queueName) {
            if (!in_array($queueName, $topics, true)) {
                throw new OptionsException(sprintf(
                    'Queue "%s" is not a topic of this Pulsar transport. Its topics are: "%s".',
                    $queueName,
                    implode('", "', $topics),
                ));
            }
        }

        return array_values(array_intersect($topics, $queueNames));
    }

    /**
     * @throws OptionsException
     */
    public function getSubscriptionName(): string
    {
        return $this->getSubscriptionConfig()['name'];
    }

    /**
     * @return SubscriptionType::*
     *
     * @throws OptionsException
     */
    private function getSubscriptionType(): int
    {
        $type = $this->getSubscriptionConfig()['type'];

        return match ($type) {
            'Exclusive' => SubscriptionType::Exclusive,
            'Shared' => SubscriptionType::Shared,
            'Failover' => SubscriptionType::Failover,
            'Key_Shared' => SubscriptionType::Key_Shared,
            // unreachable: PulsarTransportConfiguration only accepts the values above
            default => throw new OptionsException(sprintf('Invalid subscription type "%s".', $type)),
        };
    }

    /**
     * @throws OptionsException
     */
    private function getSubscriptionInitialPosition(): InitialPosition
    {
        $initialPosition = $this->getSubscriptionConfig()['initial_position'];

        return match ($initialPosition) {
            'Earliest' => InitialPosition::Earliest(),
            'Latest' => InitialPosition::Latest(),
            // unreachable: PulsarTransportConfiguration only accepts the values above
            default => throw new OptionsException(
                sprintf('Invalid subscription initial_position "%s".', $initialPosition),
            ),
        };
    }

    /**
     * @return PulsarSubscriptionConfig
     *
     * @throws OptionsException
     */
    private function getSubscriptionConfig(): array
    {
        return $this->getConsumerConfig()['subscription'];
    }

    /**
     * @return PulsarConsumerConfig
     *
     * @throws OptionsException
     */
    private function getConsumerConfig(): array
    {
        return $this->getConfig()['consumer']
            ?? throw new OptionsException('No consumer configured for Pulsar transport.');
    }

    /**
     * Processes the options on first use and not in the constructor: `PulsarTransportFactory` builds this factory for
     * every transport, so a producer-only transport must not fail before a `PulsarReceiver` method is called.
     *
     * @return PulsarConfig
     *
     * @throws OptionsException
     */
    private function getConfig(): array
    {
        return $this->config ??= PulsarTransportConfiguration::process($this->dsn, $this->options);
    }
}
