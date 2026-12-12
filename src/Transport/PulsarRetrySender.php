<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ProducerReconnector;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Sender\SenderInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Sends a failed message, received by `PulsarReceiver`, to its retry topic (see
 * `RetryProducerFactory::getRetryTopic()`).
 */
final class PulsarRetrySender implements SenderInterface
{
    private const SEND_FAILED_LOG = 'Failed to send message to retry.';

    /**
     * One per retry topic: a producer is bound to one topic, and the retry topic depends on the failed message's topic.
     *
     * @var array<string, RetryProducerConnection>
     */
    private array $retryProducerConnections = [];

    private readonly ProducerReconnector $producerReconnector;

    public function __construct(
        private readonly RetryProducerFactory $retryProducerFactory,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
        $this->producerReconnector = new ProducerReconnector($logger);
    }

    /**
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function send(Envelope $envelope): Envelope
    {
        $receivedStamp = PulsarReceivedStamp::fromEnvelope($envelope);
        $receivedMessage = $receivedStamp->getMessage();
        $outgoingMessage = $this->createOutgoingMessage($envelope, $receivedStamp);

        $topic = $receivedMessage->getTopic();

        $logContext = [
            'failed_message_id' => $receivedMessage->getMessageId(),
            'original_message_id' => $outgoingMessage->getOriginalMessageId(),
            'retry_count' => $envelope->last(RedeliveryStamp::class)?->getRetryCount() ?? 0,
            'topic' => $topic,
            'class' => $outgoingMessage->getMessageClass(),
        ];

        $retryTopic = $this->getRetryTopic($topic, $logContext);
        $logContext['retry_topic'] = $retryTopic;

        $logPayload = $this->getLogPayload();
        $successLogContext = [...$logContext, ...$logPayload->successContext($receivedMessage->getPayload())];

        try {
            $retryMessageId = $this->producerReconnector->send(
                fn (): ?string => $this->getRetryProducerConnection($retryTopic)->send($outgoingMessage),
                fn () => $this->closeRetryProducerConnection($retryTopic),
                $successLogContext,
                $this->retryProducerFactory->getSendReconnect(),
            )
                // Unexpected: a retry has no sequence ID, so the broker can't take it for a duplicate. Had it been
                // discarded, the failed message, acknowledged after this send, would be lost: an error, not a warning.
                ?? throw new RuntimeException('The broker discarded the retry as a duplicate.');

            $this->logger->info('Message sent to retry.', [
                'retry_message_id' => $retryMessageId,
                ...$successLogContext,
            ]);

            return $envelope->with(new TransportMessageIdStamp($retryMessageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // only the failed retry topic's producer: the other retry producers still work
            $this->closeRetryProducerConnection($retryTopic);

            $this->logger->error(
                self::SEND_FAILED_LOG,
                [
                    ...$logContext,
                    ...$logPayload->errorContext($receivedMessage->getPayload()),
                    'exception' => $exception,
                ]
            );

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Closes the current connections, if any, so the next retry creates new ones.
     */
    public function close(): void
    {
        foreach (array_keys($this->retryProducerConnections) as $retryTopic) {
            $this->closeRetryProducerConnection($retryTopic);
        }
    }

    /**
     * Encodes the failed message for its retry topic: without the sequence id, which the broker would take for a
     * duplicate, and with the ID it was first published with.
     */
    private function createOutgoingMessage(Envelope $envelope, PulsarReceivedStamp $receivedStamp): OutgoingMessage
    {
        $envelope = $envelope->withoutAll(MessageSequenceIdStamp::class);

        return OutgoingMessage::fromEnvelope($envelope, $this->serializer)
            ->withOriginalMessageId($receivedStamp->getOriginalMessageId());
    }

    /**
     * The retry topic of a failed message from the given topic, resolved before the send's try/catch, whose log context
     * needs it. A config error is logged like a send failure.
     *
     * @param array<string, mixed> $logContext
     *
     * @throws TransportException if the transport has no consumer config
     */
    private function getRetryTopic(string $topic, array $logContext): string
    {
        try {
            return $this->retryProducerFactory->getRetryTopic($topic);
        } catch (OptionsException $exception) {
            $this->logger->error(self::SEND_FAILED_LOG, [
                ...$logContext,
                'exception' => $exception,
            ]);

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * When the logs include the payload. Read after `getRetryTopic()`, which fails first on an invalid config.
     */
    private function getLogPayload(): LogPayload
    {
        try {
            return $this->retryProducerFactory->getLogPayload();
        } catch (OptionsException) {
            return LogPayload::Never;
        }
    }

    /**
     * Closes the retry producer connection of the given retry topic, if any, so the next retry to it creates a new one.
     */
    private function closeRetryProducerConnection(string $retryTopic): void
    {
        ($this->retryProducerConnections[$retryTopic] ?? null)?->close();

        unset($this->retryProducerConnections[$retryTopic]);
    }

    /**
     * Creates the retry topic's connection on its first retry, inside the try/catch of `send()`, so a connection or
     * config error is logged and turned into a TransportException like any other send failure.
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    private function getRetryProducerConnection(string $retryTopic): RetryProducerConnection
    {
        if (!isset($this->retryProducerConnections[$retryTopic])) {
            $producer = $this->retryProducerFactory->createForTopic($retryTopic);

            $logContext = [
                'dsn' => $this->retryProducerFactory->getDsn(),
                'retry_topic' => $retryTopic,
            ];

            $this->retryProducerConnections[$retryTopic] = new RetryProducerConnection(
                $this->logger,
                $producer,
                $logContext,
            );

            $this->logger->debug('Retry producer connection established.', $logContext);
        }

        return $this->retryProducerConnections[$retryTopic];
    }
}
