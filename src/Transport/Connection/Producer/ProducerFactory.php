<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ConnectionOptionsFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\DsnSanitizer;
use AlmtLabs\MessengerPulsarBundle\Transport\LogPayload;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Pulsar\Proto\CompressionType;

/**
 * Turns the transport config into the options of the Pulsar producer, then creates the producer and connects it
 * to the broker. Not `final`, so tests can mock it and `RetryProducerFactory` can extend it.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarProducerConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarReconnectConfig from PulsarTransportConfiguration
 */
class ProducerFactory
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
        protected readonly string $dsn,
        private readonly array $options = [],
    ) {
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function create(): Producer
    {
        $producer = new Producer($this->dsn, $this->createOptions());

        $producer->connect();

        return $producer;
    }

    /**
     * @throws OptionsException
     */
    public function createOptions(): ProducerOptions
    {
        return $this->buildOptions($this->getTopic());
    }

    /**
     * @throws OptionsException
     */
    public function getTopic(): string
    {
        // the producer section first, so a missing section fails with its own message
        return $this->getProducerConfig()['topic']
            ?? $this->getConfig()['topic']
            // unreachable: PulsarTransportConfiguration requires the topic at the root or in "producer"
            ?? throw new OptionsException('No topic configured for the Pulsar producer.');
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
        return $this->getProducerConfig()['name'] ?? null;
    }

    /**
     * How a send reconnects when the connection is lost (see `ProducerReconnector`).
     *
     * @return PulsarReconnectConfig
     *
     * @throws OptionsException
     */
    public function getSendReconnect(): array
    {
        return $this->getProducerConfig()['send_reconnect'];
    }

    /**
     * @return CompressionType::*_VALUE
     *
     * @throws OptionsException
     */
    public function getCompressionType(): int
    {
        $compressionType = $this->getProducerConfig()['compression_type'];

        return match ($compressionType) {
            'NONE' => CompressionType::NONE_VALUE,
            'ZLIB' => CompressionType::ZLIB_VALUE,
            'ZSTD' => CompressionType::ZSTD_VALUE,
            // unreachable: PulsarTransportConfiguration only accepts the values above
            default => throw new OptionsException(sprintf('Invalid compression_type "%s".', $compressionType)),
        };
    }

    /**
     * Builds the options from the producer config, with the given topic in place of the configured one.
     *
     * @throws OptionsException
     */
    protected function buildOptions(string $topic): ProducerOptions
    {
        $producerOptions = ConnectionOptionsFactory::configure(new ProducerOptions(), $this->getConfig());

        if (null !== $name = $this->getName()) {
            $producerOptions->setProducerName($name);
        }

        $producerOptions->setTopic($topic);

        $producerOptions->setCompression($this->getCompressionType());

        if (null !== $initialSubscriptionName = $this->getInitialSubscriptionName()) {
            $producerOptions->setInitialSubscriptionName($initialSubscriptionName);
        }

        return $producerOptions;
    }

    /**
     * @return PulsarProducerConfig
     *
     * @throws OptionsException
     */
    protected function getProducerConfig(): array
    {
        return $this->getConfig()['producer']
            ?? throw new OptionsException(
                'No producer configured for Pulsar transport. Set "topic" at the root of its options, or "producer".'
            );
    }

    /**
     * Processes the options on first use and not in the constructor: `PulsarTransportFactory` builds this factory for
     * every transport, so a consumer-only transport must not fail before a `PulsarSender` method is called.
     *
     * @return PulsarConfig
     *
     * @throws OptionsException
     */
    protected function getConfig(): array
    {
        return $this->config ??= PulsarTransportConfiguration::process($this->dsn, $this->options);
    }

    /**
     * @throws OptionsException
     */
    private function getInitialSubscriptionName(): ?string
    {
        return $this->getProducerConfig()['initial_subscription_name'] ?? null;
    }
}
