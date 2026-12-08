<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerReconnector;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\RetryProducerFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Receiver\ListableReceiverInterface;
use Symfony\Component\Messenger\Transport\Receiver\MessageCountAwareInterface;
use Symfony\Component\Messenger\Transport\Receiver\QueueReceiverInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class PulsarReceiver implements ListableReceiverInterface, MessageCountAwareInterface, QueueReceiverInterface
{
    private ?ConsumerConnection $consumerConnection = null;

    /**
     * One per retry topic: a producer is bound to one topic, and the retry topic depends on the failed message's topic.
     *
     * @var array<string, ProducerConnection>
     */
    private array $retryProducerConnections = [];

    private readonly ProducerReconnector $producerReconnector;

    public function __construct(
        private readonly ConsumerFactory $consumerFactory,
        private readonly RetryProducerFactory $retryProducerFactory,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
        $this->producerReconnector = new ProducerReconnector($logger);
    }

    /**
     * Closes the current connections, if any, so the next method call creates new ones.
     */
    public function close(): void
    {
        $this->consumerConnection?->close();
        $this->consumerConnection = null;

        foreach (array_keys($this->retryProducerConnections) as $retryTopic) {
            $this->closeRetryProducerConnection($retryTopic);
        }
    }

    /**
     * Receives some messages.
     *
     * While this method could return an unlimited number of messages,
     * the intention is that it returns only one, or a "small number"
     * of messages each time. This gives the user more flexibility:
     * they can finish processing the one (or "small number") of messages
     * from this receiver and move on to check other receivers for messages.
     * If this method returns too many messages, it could cause a
     * blocking effect where handling the messages received from one
     * call to get() takes a long time, blocking other receivers from
     * being called.
     *
     * If applicable, the Envelope should contain a TransportMessageIdStamp.
     *
     * If a received message cannot be decoded, the message should not
     * be retried again (e.g. if there's a queue, it should be removed)
     * and a MessageDecodingFailedException should be thrown.
     *
     * @return iterable<Envelope>
     *
     * @throws TransportException             If there is an issue communicating with the transport
     * @throws MessageDecodingFailedException
     */
    public function get(): iterable
    {
        return $this->receive(null);
    }

    /**
     * Receives some messages from the given queues only, for the `--queues` option of `messenger:consume`. A queue is
     * one of the configured topics; with `retry_topic_mode: derived`, its retry topic is read too.
     *
     * @param string[] $queueNames
     *
     * @return iterable<Envelope>
     *
     * @throws TransportException             If there is an issue communicating with the transport, or a queue isn't
     *                                        a configured topic
     * @throws MessageDecodingFailedException
     */
    public function getFromQueues(array $queueNames): iterable
    {
        return $this->receive(array_values($queueNames));
    }

    /**
     * Acknowledges that the passed message was handled.
     *
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function ack(Envelope $envelope): void
    {
        $receivedMessage = $this->getReceivedMessage($envelope);

        $logContext = [
            'id' => $receivedMessage->getMessageId(),
            'topic' => $receivedMessage->getTopic(),
            'class' => get_class($envelope->getMessage()),
            'payload' => $receivedMessage->getPayload(),
        ];

        try {
            $this->getConsumerConnection()->ack($receivedMessage);

            $this->logger->info('Message acknowledged.', $logContext);
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            $this->close();

            $this->logger->error(
                'Failed to acknowledge message.',
                [
                    ...$logContext,
                    'exception' => $exception,
                ]
            );

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Called when handling the message failed and it should not be retried.
     *
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function reject(Envelope $envelope): void
    {
        $receivedMessage = $this->getReceivedMessage($envelope);

        $logContext = [
            'id' => $receivedMessage->getMessageId(),
            'topic' => $receivedMessage->getTopic(),
            'class' => get_class($envelope->getMessage()),
            'payload' => $receivedMessage->getPayload(),
        ];

        try {
            $this->getConsumerConnection()->ack($receivedMessage);

            $this->logger->info('Message rejected.', $logContext);
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            $this->close();

            $this->logger->error(
                'Failed to reject message.',
                [
                    ...$logContext,
                    'exception' => $exception,
                ]
            );

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function sendToRetry(Envelope $envelope): Envelope
    {
        $envelope = $envelope
            ->withoutAll(TransportMessageIdStamp::class)
            ->withoutAll(MessageSequenceIdStamp::class) // remove the sequence id to avoid duplicate message error
        ;

        $redeliveryStamp = $envelope->last(RedeliveryStamp::class);
        $retryCount = $redeliveryStamp?->getRetryCount() ?? 0;

        $receivedMessage = $this->getReceivedMessage($envelope);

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
            $retryTopic = $this->consumerFactory->getRetryTopic($topic);
        } catch (OptionsException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        $logContext = [
            'failed_message_id' => $receivedMessage->getMessageId(),
            'original_message_id' => $originalMessageId,
            'class' => get_class($envelope->getMessage()),
            'topic' => $topic,
            'retry_topic' => $retryTopic,
            'payload' => $receivedMessage->getPayload(),
        ];

        try {
            $retryMessageId = $this->producerReconnector->send(
                fn (): string => $this->getRetryProducerConnection($retryTopic)->send($outgoingMessage),
                fn () => $this->closeRetryProducerConnection($retryTopic),
                [
                    'retry_count' => $retryCount,
                    ...$logContext,
                ],
                $this->retryProducerFactory->getMaxReconnects(),
            );

            $this->logger->info('Message sent to retry.', [
                'retry_count' => $retryCount,
                'retry_message_id' => $retryMessageId,
                ...$logContext,
            ]);

            return $envelope->with(new TransportMessageIdStamp($retryMessageId));
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            // only the failed retry topic's producer: the consumer and the other retry producers still work, and
            // closing the consumer would redeliver its unacked messages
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
     * Returns all the messages (up to the limit) in this receiver.
     *
     * Messages should be given the same stamps as when using ReceiverInterface::get().
     *
     * @return Envelope[]|iterable
     *
     * @throws TransportException             If there is an issue communicating with the transport
     * @throws MessageDecodingFailedException
     */
    public function all(?int $limit = null): iterable
    {
        try {
            $messages = $this->getConsumerConnection()->all($limit);

            if (empty($messages)) {
                return [];
            }

            foreach ($messages as $message) {
                yield $this->createEnvelope($message);
            }
        } catch (ConnectException|IOException|MessageNotFound|OptionsException|RuntimeException  $exception) {
            $this->close();

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Returns the Envelope by id or none.
     *
     * Message should be given the same stamps as when using ReceiverInterface::get().
     *
     * @throws TransportException             If there is an issue communicating with the transport
     * @throws MessageDecodingFailedException
     */
    public function find(mixed $id): ?Envelope
    {
        try {
            $message = $this->getConsumerConnection()->find($id);

            if (null === $message) {
                return null;
            }

            return $this->createEnvelope($message);
        } catch (ConnectException|IOException|MessageNotFound|OptionsException|RuntimeException  $exception) {
            $this->close();

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Returns the number of messages waiting to be handled.
     *
     * In some systems, this may be an approximate number.
     *
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function getMessageCount(): int
    {
        try {
            return $this->getConsumerConnection()->getMessageCount();
        } catch (ConnectException|IOException|MessageNotFound|OptionsException|RuntimeException  $exception) {
            $this->close();

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * The body of `get()` (null: every configured topic) and `getFromQueues()`.
     *
     * @param list<string>|null $queueNames
     *
     * @return iterable<Envelope>
     *
     * @throws TransportException
     * @throws MessageDecodingFailedException
     */
    private function receive(?array $queueNames): iterable
    {
        $queuesContext = null === $queueNames ? [] : ['queues' => $queueNames];

        try {
            $message = $this->getConsumerConnection($queueNames)->get();

            if (null === $message) {
                return [];
            }

            $envelope = $this->createEnvelope($message);

            $this->logger->info('Message received.', [
                'id' => $message->getMessageId(),
                'topic' => $message->getTopic(),
                'class' => get_class($envelope->getMessage()),
                'payload' => $message->getPayload(),
                ...$queuesContext,
            ]);

            return [$envelope];
        } catch (ConnectException|IOException|MessageNotFound|OptionsException|RuntimeException  $exception) {
            // the client may be left in a broken state (e.g. no handshake); the next call creates a new connection
            $this->close();

            $this->logger->error(
                'Failed to receive message.',
                [
                    ...$queuesContext,
                    'exception' => $exception,
                ]
            );

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * @throws MessageDecodingFailedException
     * @throws TransportException
     */
    private function createEnvelope(Message $message): Envelope
    {
        $envelope = $this->decode($message);

        return $envelope
            ->withoutAll(TransportMessageIdStamp::class)
            ->with(
                new PulsarReceivedStamp($message),
                new TransportMessageIdStamp($message->getMessageId())
            )
        ;
    }

    /**
     * @throws MessageDecodingFailedException
     * @throws TransportException
     */
    private function decode(Message $message): Envelope
    {
        try {
            return $this->serializer->decode([
                'body' => $message->getPayload(),
                'headers' => $message->getProperties(),
            ]);
        } catch (MessageDecodingFailedException $exception) {
            $this->logger->error('Failed to decode message.', [
                'id' => $message->getMessageId(),
                'payload' => $message->getPayload(),
                'properties' => $message->getProperties(),
                'exception' => $exception,
            ]);

            try {
                $this->getConsumerConnection()->ack($message);

                $this->logger->info('Undecodable message rejected.', [
                    'id' => $message->getMessageId(),
                ]);
            } catch (ConnectException|IOException|OptionsException|RuntimeException $ackException) {
                $this->close();

                $this->logger->error('Failed to reject undecodable message.', [
                    'id' => $message->getMessageId(),
                ]);

                throw new TransportException($ackException->getMessage(), 0, $ackException);
            }

            throw $exception;
        }
    }

    /**
     * Creates the connection on the first call, inside the try/catch of the calling method, so a connection or config
     * error is logged and turned into a TransportException like any other receive failure.
     *
     * The connection subscribes to the queues of the first call (null: every configured topic) and keeps them: a
     * worker always reads the same way, `get()` or `getFromQueues()` with the same queues, and other queues mean
     * another `messenger:consume` process.
     *
     * @param list<string>|null $queueNames
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    private function getConsumerConnection(?array $queueNames = null): ConsumerConnection
    {
        if (null === $this->consumerConnection) {
            $consumerName = $this->consumerFactory->getName();
            $consumer = $this->consumerFactory->create($queueNames);

            $this->consumerConnection = new ConsumerConnection($this->logger, $consumer, $consumerName);

            $this->logger->debug('Consumer connection established.', [
                'consumer' => $consumerName,
                ...(null === $queueNames ? [] : ['queues' => $queueNames]),
            ]);
        }

        return $this->consumerConnection;
    }

    /**
     * Creates the retry producer connection of the given retry topic on the first retry to it, inside the try/catch of
     * `sendToRetry()`, like `getConsumerConnection()`.
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    private function getRetryProducerConnection(string $retryTopic): ProducerConnection
    {
        if (!isset($this->retryProducerConnections[$retryTopic])) {
            $producer = $this->retryProducerFactory->createForTopic($retryTopic);

            $this->retryProducerConnections[$retryTopic] = new ProducerConnection($this->logger, $producer);

            $this->logger->debug('Retry producer connection established.', [
                'retry_topic' => $retryTopic,
            ]);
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

    /**
     * The Pulsar message the envelope was received as, from its `PulsarReceivedStamp`.
     *
     * @throws TransportException
     */
    private function getReceivedMessage(Envelope $envelope): Message
    {
        $stamp = $envelope->last(PulsarReceivedStamp::class)
            ?? throw new TransportException('No "PulsarReceivedStamp" stamp found on the Envelope.');

        return $stamp->getMessage();
    }
}
