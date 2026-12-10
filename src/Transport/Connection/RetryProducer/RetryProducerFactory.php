<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;

/**
 * Owns the retry topic rule (`getRetryTopic()`), which `PulsarRetrySender` sends to and `ConsumerFactory` subscribes
 * to, and creates the producers that send failed messages to their retry topic, for `PulsarRetrySender::send()`.
 *
 * The settings come from the `consumer.retry` section (`topic_mode`, and `compression_type` and `send_reconnect` in
 * `producer`), not from the root `producer` section. It is optional: without it, the retry topic is derived and the
 * producers use the client defaults. The shared `connection` config applies in both cases. The retry topic is given for
 * each producer (it comes from `topic_mode`), so the section can't set a `topic`, and the producers have no name (see
 * `getName()`). Nor can it set an `initial_subscription_name`: the consumer subscribes to the retry topics before it
 * receives a message, so no retry can be sent before its subscription exists.
 *
 * Use `createForTopic()`/`createOptionsForTopic()`, not the inherited `create()`/`createOptions()`, which use the
 * configured topic. Retries belong to the consumer, so it fails without a `consumer` section. Not `final`, so tests
 * can mock it.
 *
 * @phpstan-import-type PulsarConsumerConfig from PulsarTransportConfiguration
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
     * Returns the topic a failed message from the given topic is sent to for retry: `<topic>-<subscription>-retry` with
     * `topic_mode: derived` (a topic that already is this subscription's retry topic is kept), the topic itself with
     * `topic_mode: same`.
     *
     * @throws OptionsException
     */
    public function getRetryTopic(string $topic): string
    {
        // the consumer section first, so a missing section fails with its own message
        $consumerConfig = $this->getConsumerConfig();
        $subscriptionName = $consumerConfig['subscription']['name'];

        if (PulsarTransportConfiguration::RETRY_TOPIC_MODE_DERIVED !== $consumerConfig['retry']['topic_mode']) {
            return $topic;
        }

        // remove partition topic flag
        $topic = (string) preg_replace('/-partition-\d+$/', '', $topic);
        $suffix = sprintf('-%s-retry', $subscriptionName);

        // already this subscription's retry topic: keep it, so a message failing again isn't sent to a new topic
        if (str_ends_with($topic, $suffix)) {
            return $topic;
        }

        return $topic.$suffix;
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

    /**
     * Returns `consumer.retry.producer`, which takes the place of the `producer` section for the retry producers.
     * `PulsarTransportConfiguration` fills it in with its defaults whenever
     * `consumer` is set. Retries need a consumer, so it fails without one, like `ConsumerFactory`.
     *
     * @return PulsarRetryProducerConfig
     *
     * @throws OptionsException
     */
    protected function getProducerConfig(): array
    {
        return $this->getConsumerConfig()['retry']['producer'];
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
}
