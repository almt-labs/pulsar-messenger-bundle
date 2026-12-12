<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerConnection;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\ConsumerFactory;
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
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Receiver\ListableReceiverInterface;
use Symfony\Component\Messenger\Transport\Receiver\QueueReceiverInterface;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class PulsarReceiver implements ListableReceiverInterface, QueueReceiverInterface
{
    private ?ConsumerConnection $consumerConnection = null;

    public function __construct(
        private readonly ConsumerFactory $consumerFactory,
        private readonly LoggerInterface $logger,
        private readonly SerializerInterface $serializer,
    ) {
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
     * one of the configured topics; with `consumer.retry.topic_mode: derived`, its retry topic is read too.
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
        $receivedMessage = PulsarReceivedStamp::getReceivedMessage($envelope);

        $logContext = [
            'id' => $receivedMessage->getMessageId(),
            'topic' => $receivedMessage->getTopic(),
            'class' => get_class($envelope->getMessage()),
        ];
        $logPayload = $this->getLogPayload();

        try {
            $this->getConsumerConnection()->ack($receivedMessage);

            $this->logger->info('Message acknowledged.', [
                ...$logContext,
                ...$logPayload->successContext($receivedMessage->getPayload()),
            ]);
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            $this->close();

            $this->logger->error(
                'Failed to acknowledge message.',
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
     * Called when handling the message failed and it should not be retried.
     *
     * @throws TransportException If there is an issue communicating with the transport
     */
    public function reject(Envelope $envelope): void
    {
        $receivedMessage = PulsarReceivedStamp::getReceivedMessage($envelope);

        $logContext = [
            'id' => $receivedMessage->getMessageId(),
            'topic' => $receivedMessage->getTopic(),
            'class' => get_class($envelope->getMessage()),
        ];
        $logPayload = $this->getLogPayload();

        try {
            $this->getConsumerConnection()->ack($receivedMessage);

            $this->logger->info('Message rejected.', [
                ...$logContext,
                ...$logPayload->successContext($receivedMessage->getPayload()),
            ]);
        } catch (ConnectException|IOException|OptionsException|RuntimeException  $exception) {
            $this->close();

            $this->logger->error(
                'Failed to reject message.',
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

            $this->logger->error('Failed to list messages.', [
                'limit' => $limit,
                'exception' => $exception,
            ]);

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

            $this->logger->error('Failed to find message.', [
                'id' => $id,
                'exception' => $exception,
            ]);

            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Closes the current connections, if any, so the next method call creates new ones.
     */
    public function close(): void
    {
        $this->consumerConnection?->close();
        $this->consumerConnection = null;
    }

    /**
     * Receives at most one message, for `get()` and `getFromQueues()`.
     *
     * Returns an empty list when no message arrives in time. On any client error, it closes the connection, so the
     * next call creates a new one, and throws a TransportException.
     *
     * @param list<string>|null $queueNames the topics to read (null: every configured topic, as `get()` does); the
     *                                      connection keeps the queues of its first call until `close()`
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
                ...$this->getLogPayload()->successContext($message->getPayload()),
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
            $logContext = [
                'id' => $message->getMessageId(),
                'topic' => $message->getTopic(),
            ];

            $logPayload = $this->getLogPayload();

            $this->logger->error('Failed to decode message.', [
                ...$logContext,
                ...$logPayload->errorContext($message->getPayload()),
                'properties' => $message->getProperties(),
                'exception' => $exception,
            ]);

            try {
                $this->getConsumerConnection()->ack($message);

                $this->logger->info('Undecodable message rejected.', [
                    ...$logContext,
                    ...$logPayload->successContext($message->getPayload()),
                ]);
            } catch (ConnectException|IOException|OptionsException|RuntimeException $ackException) {
                $this->close();

                $this->logger->error('Failed to reject undecodable message.', [
                    ...$logContext,
                    ...$logPayload->errorContext($message->getPayload()),
                    'exception' => $ackException,
                ]);

                throw new TransportException($ackException->getMessage(), 0, $ackException);
            }

            throw $exception;
        }
    }

    /**
     * When the logs include the payload. Only read once a message was received, so with a valid config.
     */
    private function getLogPayload(): LogPayload
    {
        try {
            return $this->consumerFactory->getLogPayload();
        } catch (OptionsException) {
            return LogPayload::Never;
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

            $logContext = [
                'dsn' => $this->consumerFactory->getDsn(),
                'topics' => $this->consumerFactory->getTopics($queueNames),
                'subscription' => $this->consumerFactory->getSubscriptionName(),
                // without a configured name, the client generates a random one
                ...(null === $consumerName ? [] : ['consumer' => $consumerName]),
            ];

            $consumer = $this->consumerFactory->create($queueNames);

            $this->consumerConnection = new ConsumerConnection($this->logger, $consumer, $logContext);

            $this->logger->debug('Consumer connection established.', $logContext);
        }

        return $this->consumerConnection;
    }
}
