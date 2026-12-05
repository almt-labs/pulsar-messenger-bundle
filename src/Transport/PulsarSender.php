<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerReconnector;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Sender\SenderInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class PulsarSender implements SenderInterface
{
    private ?ProducerConnection $producerConnection = null;

    private readonly ProducerReconnector $producerReconnector;

    public function __construct(
        private readonly ProducerFactory $producerFactory,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
        $this->producerReconnector = new ProducerReconnector($logger);
    }

    /**
     * Closes the current connection, if any, so the next method call creates a new one.
     */
    public function close(): void
    {
        $this->producerConnection?->close();
        $this->producerConnection = null;
    }

    /**
     * Sends the given envelope.
     *
     * The sender can read different stamps for transport configuration,
     * like delivery delay.
     *
     * If applicable, the returned Envelope should contain a TransportMessageIdStamp.
     *
     * @throws TransportException
     */
    public function send(Envelope $envelope): Envelope
    {
        /**
         * @var array{body: string, headers: array<string, string>} $encoded
         */
        $encoded = $this->serializer->encode($envelope);
        $messageClass = $encoded['headers']['type'];
        $messagePayload = $encoded['body'];

        $delayStamp = $envelope->last(DelayStamp::class);
        $delaySeconds = $delayStamp?->getDelay() ? (int) ceil($delayStamp->getDelay() / 1000) : null;

        $messageSequenceIdStamp = $envelope->last(MessageSequenceIdStamp::class);
        $messageKeyStamp = $envelope->last(MessageKeyStamp::class);

        try {
            $topic = $this->producerFactory->getTopic();
            $maxReconnects = $this->producerFactory->getMaxReconnects();
        } catch (OptionsException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        try {
            $messageId = $this->producerReconnector->send(
                fn (): string => $this->getProducerConnection()->send(
                    payload: $messagePayload,
                    properties: $encoded['headers'],
                    delaySeconds: $delaySeconds,
                    sequenceId: $messageSequenceIdStamp?->getId(),
                    key: $messageKeyStamp?->getKey(),
                ),
                fn () => $this->close(),
                [
                    'topic' => $topic,
                    'producer' => $this->producerFactory->getName(),
                ],
                $maxReconnects,
            );

            $this->logger->info('Message published.', [
                'id' => $messageId,
                'topic' => $topic,
                'class' => $messageClass,
                'payload' => $messagePayload,
            ]);

            return $envelope->with(new TransportMessageIdStamp($messageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // the client may be left in a broken state (e.g. no handshake);
            // the next method call creates a new connection
            $this->close();

            // Use ALERT because a publish failure prevents the application from delivering
            // the message and requires immediate operational attention.
            $this->logger->alert(
                'Failed to publish message.',
                [
                    'topic' => $topic,
                    'class' => $messageClass,
                    'payload' => $messagePayload,
                    'exception' => $exception,
                ]
            );

            // SenderInterface does not explicitly declare TransportException.
            // However, Symfony transports such as AMQP wrap transport-level failures
            // in TransportException to avoid leaking implementation-specific exceptions.
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Creates the connection on the first call, inside the try/catch of the calling method, so a connection or config
     * error is logged and turned into a TransportException like any other receive failure.
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    private function getProducerConnection(): ProducerConnection
    {
        if (null === $this->producerConnection) {
            $producer = $this->producerFactory->create();
            $producerName = $this->producerFactory->getName();

            $this->producerConnection = new ProducerConnection($this->logger, $producer, $producerName);

            $this->logger->debug('Producer connection established.', [
                'producer' => $producerName,
            ]);
        }

        return $this->producerConnection;
    }
}
