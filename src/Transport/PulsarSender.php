<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerReconnector;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Sender\SenderInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class PulsarSender implements SenderInterface
{
    private const SEND_FAILED_LOG = 'Failed to publish message.';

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
        $outgoingMessage = $this->createOutgoingMessage($envelope);
        $originalMessageId = $outgoingMessage->getOriginalMessageId();

        $logContext = [
            'class' => $outgoingMessage->getMessageClass(),
            ...(null === $originalMessageId ? [] : ['original_message_id' => $originalMessageId]),
        ];
        $logContext = ['topic' => $this->getTopic($logContext), ...$logContext];

        $logPayload = $this->getLogPayload();
        $successLogContext = [...$logContext, ...$logPayload->successContext($outgoingMessage->getPayload())];

        try {
            $messageId = $this->producerReconnector->send(
                fn (): ?string => $this->getProducerConnection()->send($outgoingMessage),
                fn () => $this->close(),
                [
                    ...$successLogContext,
                    ...$this->getConnectionLogContext(),
                ],
                $this->producerFactory->getSendReconnect(),
            );

            // The broker stored nothing: the message's sequence ID isn't higher than the last one of the producer name.
            if (null === $messageId) {
                // Without a MessageSequenceIdStamp, the client generated the ID from the current time, so it can't be
                // a message sent again: the message is lost, for example after the clock went back.
                if (null === $outgoingMessage->getSequenceId()) {
                    throw new RuntimeException('The broker discarded the message as a duplicate.');
                }

                // With one, the application already sent this ID: the message is there once, as deduplication
                // intends, for example a send that reached the broker before the connection was lost, sent again.
                // No new message was stored, so there is no ID to return.
                $this->logger->warning('Message discarded by the broker as a duplicate.', [
                    'sequence_id' => $outgoingMessage->getSequenceId(),
                    ...$successLogContext,
                ]);

                return $envelope;
            }

            $this->logger->info('Message published.', [
                'id' => $messageId,
                ...$successLogContext,
            ]);

            return $envelope->with(new TransportMessageIdStamp($messageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // the client may be left in a broken state (e.g. no handshake);
            // the next method call creates a new connection
            $this->close();

            // Use ALERT because a publish failure prevents the application from delivering
            // the message and requires immediate operational attention.
            $this->logger->alert(
                self::SEND_FAILED_LOG,
                [
                    ...$logContext,
                    ...$logPayload->errorContext($outgoingMessage->getPayload()),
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
     * Closes the current connection, if any, so the next method call creates a new one.
     */
    public function close(): void
    {
        $this->producerConnection?->close();
        $this->producerConnection = null;
    }

    /**
     * Encodes the envelope. A received message sent again, such as a failed message sent to the failure transport,
     * is sent without its sequence id and, when it was received from Pulsar, with the ID it was first published with.
     */
    private function createOutgoingMessage(Envelope $envelope): OutgoingMessage
    {
        if (null === $envelope->last(ReceivedStamp::class)) {
            return OutgoingMessage::fromEnvelope($envelope, $this->serializer);
        }

        // With deduplication, the broker would drop it whenever an earlier message of
        // this producer had a higher id, so it is sent without one.
        $envelope = $envelope->withoutAll(MessageSequenceIdStamp::class);
        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->serializer);

        // received from Pulsar, it keeps the ID it was first published with, as its retries do
        $originalMessageId = $envelope->last(PulsarReceivedStamp::class)?->getOriginalMessageId();

        return null === $originalMessageId
            ? $outgoingMessage
            : $outgoingMessage->withOriginalMessageId($originalMessageId);
    }

    /**
     * The configured topic, resolved before the send's try/catch, whose log context needs it. A config error is
     * logged like a send failure.
     *
     * @param array<string, mixed> $logContext
     *
     * @throws TransportException if the transport has no producer config
     */
    private function getTopic(array $logContext): string
    {
        try {
            return $this->producerFactory->getTopic();
        } catch (OptionsException $exception) {
            $this->logger->alert(self::SEND_FAILED_LOG, [
                ...$logContext,
                'exception' => $exception,
            ]);

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * When the logs include the payload. Read after `getTopic()`, which fails first on an invalid config.
     */
    private function getLogPayload(): LogPayload
    {
        try {
            return $this->producerFactory->getLogPayload();
        } catch (OptionsException) {
            return LogPayload::Never;
        }
    }

    /**
     * @return array<string, string>
     *
     * @throws OptionsException
     */
    private function getConnectionLogContext(): array
    {
        $producerName = $this->producerFactory->getName();

        return [
            'dsn' => $this->producerFactory->getDsn(),
            'topic' => $this->producerFactory->getTopic(),
            // without a configured name, the client generates a random one
            ...(null === $producerName ? [] : ['producer' => $producerName]),
        ];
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
            $logContext = $this->getConnectionLogContext();
            $producer = $this->producerFactory->create();

            $this->producerConnection = new ProducerConnection($this->logger, $producer, $logContext);

            $this->logger->debug('Producer connection established.', $logContext);
        }

        return $this->producerConnection;
    }
}
