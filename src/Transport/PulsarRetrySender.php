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
     * Closes the current connections, if any, so the next retry creates new ones.
     */
    public function close(): void
    {
        foreach (array_keys($this->retryProducerConnections) as $retryTopic) {
            $this->closeRetryProducerConnection($retryTopic);
        }
    }

    /**
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function send(Envelope $envelope): Envelope
    {
        $envelope = $envelope
            ->withoutAll(TransportMessageIdStamp::class)
            ->withoutAll(MessageSequenceIdStamp::class) // remove the sequence id to avoid duplicate message error
        ;

        $redeliveryStamp = $envelope->last(RedeliveryStamp::class);
        $retryCount = $redeliveryStamp?->getRetryCount() ?? 0;

        $receivedMessage = PulsarReceivedStamp::getReceivedMessage($envelope);

        /**
         * @var array<string, string> $messageProperties
         */
        $messageProperties = $receivedMessage->getProperties();

        $originalMessageId = $messageProperties['original-message-id'] ?? $receivedMessage->getMessageId();

        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->serializer)
            ->withProperty('original-message-id', $originalMessageId);

        $topic = $receivedMessage->getTopic();

        // resolved first, with its own exception handling, because the try/catch below uses it in both blocks
        try {
            $retryTopic = $this->retryProducerFactory->getRetryTopic($topic);
        } catch (OptionsException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        $logContext = [
            'failed_message_id' => $receivedMessage->getMessageId(),
            'original_message_id' => $originalMessageId,
            'class' => get_class($envelope->getMessage()),
            'retry_count' => $retryCount,
            'topic' => $topic,
            'retry_topic' => $retryTopic,
            'payload' => $receivedMessage->getPayload(),
        ];

        try {
            $retryMessageId = $this->producerReconnector->send(
                fn (): string => $this->getRetryProducerConnection($retryTopic)->send($outgoingMessage),
                fn () => $this->closeRetryProducerConnection($retryTopic),
                [...$logContext],
                $this->retryProducerFactory->getSendReconnect(),
            );

            $this->logger->info('Message sent to retry.', [
                'retry_message_id' => $retryMessageId,
                ...$logContext,
            ]);

            return $envelope->with(new TransportMessageIdStamp($retryMessageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // only the failed retry topic's producer: the other retry producers still work
            $this->closeRetryProducerConnection($retryTopic);

            $this->logger->error(
                'Failed to send message to retry.',
                [
                    ...$logContext,
                    'exception' => $exception,
                ]
            );

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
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

    /**
     * Closes the retry producer connection of the given retry topic, if any, so the next retry to it creates a new one.
     */
    private function closeRetryProducerConnection(string $retryTopic): void
    {
        ($this->retryProducerConnections[$retryTopic] ?? null)?->close();

        unset($this->retryProducerConnections[$retryTopic]);
    }
}
