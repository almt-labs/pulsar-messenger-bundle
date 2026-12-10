<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use Psr\Log\LoggerAwareInterface;
use Psr\Log\LoggerAwareTrait;
use Psr\Log\NullLogger;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportFactoryInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * Creates the transport for `pulsar://` and `pulsar+ssl://` DSNs. `PulsarTransportConfiguration` defines its options.
 *
 * A transport that consumes sends its failed messages to their retry topic (chosen by `consumer.retry.topic_mode`)
 * with the settings of the `consumer.retry.producer` section, or with the client defaults without it. The root
 * `producer` section is only for sending.
 *
 * The container sets the logger with `setLogger()`. Without one, the transports don't log.
 *
 * @implements TransportFactoryInterface<PulsarTransport>
 */
final class PulsarTransportFactory implements TransportFactoryInterface, LoggerAwareInterface
{
    use LoggerAwareTrait;

    /**
     * The options are validated later, on the first use of a side, see `PulsarTransportConfiguration::process()`.
     *
     * @param array<mixed> $options
     */
    public function createTransport(
        #[\SensitiveParameter]
        string $dsn,
        array $options,
        SerializerInterface $serializer,
    ): TransportInterface {
        // Messenger adds the transport's name to its options; it isn't a Pulsar option
        unset($options['transport_name']);

        $logger = $this->logger ?? new NullLogger();

        $sender = new PulsarSender(
            new ProducerFactory($dsn, $options),
            $logger,
            $serializer,
        );

        // shared: it owns the retry topic rule, which the consumer subscribes to and the retry sender sends to
        $retryProducerFactory = new RetryProducerFactory($dsn, $options);

        $receiver = new PulsarReceiver(
            new ConsumerFactory($dsn, $options, $retryProducerFactory),
            $logger,
            $serializer,
        );

        $retrySender = new PulsarRetrySender(
            $retryProducerFactory,
            $logger,
            $serializer,
        );

        // All three are created here, but each one reads its config section and connects only when Messenger calls
        // one of its methods, so a transport can be used only to produce or only to consume.
        return new PulsarTransport($sender, $receiver, $retrySender);
    }

    /**
     * @param array<mixed> $options
     */
    public function supports(#[\SensitiveParameter] string $dsn, array $options): bool
    {
        return str_starts_with($dsn, 'pulsar://')
            || str_starts_with($dsn, 'pulsar+ssl://');
    }
}
