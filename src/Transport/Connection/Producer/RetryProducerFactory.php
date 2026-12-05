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
 * The settings come from `consumer.retry_producer` (`name`, `compression_type`, `initial_subscription_name`,
 * `max_reconnects`), not from the `producer` section, which is only for sending. The section is optional: without it,
 * the producers use the client defaults. The shared `connection` config applies in both cases. The retry topic is
 * given for each producer (it comes from `consumer.retry_topic_mode`), so the section can't set a `topic`.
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

    protected function getSide(): string
    {
        return PulsarTransportConfiguration::SIDE_CONSUMER;
    }

    /**
     * Returns `consumer.retry_producer`, which takes the place of the `producer` section for the retry producers.
     * `PulsarTransportConfiguration` rejects a `topic` in it.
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
