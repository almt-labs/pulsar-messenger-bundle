<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;

/**
 * Creates the producers that send failed messages to their retry topic, for `ConsumerConnection::sendToRetry()`.
 *
 * The settings come from `consumer.retry_producer` (`compression_type`, `initial_subscription_name`,
 * `max_reconnects`), not from the `producer` section, which is only for sending. The section is optional: without it,
 * the producers use the client defaults. The shared `connection` config applies in both cases. The retry topic is
 * given for each producer (it comes from `consumer.retry_topic_mode`), so the section can't set a `topic`, and the
 * producers have no name (see `getName()`).
 *
 * Use `createForTopic()`/`createOptionsForTopic()`, not the inherited `create()`/`createOptions()`, which use the
 * configured topic. It processes the options of the consuming side, since retries belong to the consumer. Not
 * `final`, so tests can mock it.
 *
 * @phpstan-import-type PulsarRetryProducerConfig from PulsarTransportConfiguration
 */
class RetryProducerFactory extends ProducerFactory
{
    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function createForTopic(string $retryTopic): Producer
    {
        $producer = new Producer($this->dsn, $this->createOptionsForTopic($retryTopic));

        $producer->connect();

        return $producer;
    }

    /**
     * @throws OptionsException
     */
    public function createOptionsForTopic(string $retryTopic): ProducerOptions
    {
        return $this->buildOptions($retryTopic);
    }

    /**
     * Always null, so the client gives each retry producer a random name. Pulsar allows one connected producer per name
     * and topic, and every worker of a transport sends retries to the same retry topic, so a fixed name would let only
     * one worker send retries.
     */
    public function getName(): ?string
    {
        return null;
    }

    protected function getSide(): string
    {
        return PulsarTransportConfiguration::SIDE_CONSUMER;
    }

    /**
     * Returns `consumer.retry_producer`, which takes the place of the `producer` section for the retry producers.
     * `PulsarTransportConfiguration` rejects a `topic` or a `name` in it.
     *
     * @return PulsarRetryProducerConfig
     *
     * @throws OptionsException
     */
    protected function getProducerConfig(): array
    {
        return $this->getConfig()['consumer']['retry_producer']
            ?? throw new OptionsException('No consumer configured for Pulsar transport.');
    }
}
