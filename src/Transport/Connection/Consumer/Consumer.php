<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer;

use Pulsar\Consumer as PulsarConsumer;
use Pulsar\Exception\IOException;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Exception\RuntimeException;
use Pulsar\Message;
use Pulsar\Proto\CommandMessage;
use Pulsar\Util\Packer;

/**
 * The original PulsarClientPhp Consumer class implements the message redelivery
 * strategy referred to in the Pulsar documentation as
 * [Negative Acknowledgment](https://pulsar.apache.org/docs/next/concepts-messaging/#negative-acknowledgment).
 *
 * This version implements the strategy referred to in the Pulsar documentation as
 * [Retry Letter Topic](https://pulsar.apache.org/docs/next/concepts-messaging/#retry-letter-topic).
 *
 * It extends the original consumer and overrides only what has to change:
 *   - `receive` is copied from the original, with two changes: it no longer calls
 *     `executeInternalNack`, so the client never sends `REDELIVER_UNACKNOWLEDGED_MESSAGES`
 *     commands, and it waits for incoming messages for up to three seconds instead of
 *     deriving the timeout from `$nackRedeliveryDelay` (`getWaitSeconds`).
 *   - `nack` throws: failed messages are published to a retry topic instead. The inherited
 *     `nack` would queue the message in `$nackMessageQueue`, which `receive` no longer reads.
 *   - `$messageQueue` is redeclared only to give it a precise type for static analysis.
 *
 * `connect` still creates the inherited `$nackMessageQueue`, and `getWaitSeconds` is still
 * inherited; neither is used.
 */
class Consumer extends PulsarConsumer
{
    /**
     * @var \SplQueue<Message>
     */
    protected $messageQueue;

    /**
     * @throws IOException
     * @throws RuntimeException
     * @throws MessageNotFound
     */
    public function receive(bool $loop = true): Message
    {
        if (!$this->isHandshake) {
            throw new RuntimeException('not connect to pulsar server');
        }

        // send FLOW command
        $this->flow();

        // get message from local queue
        if (!$this->messageQueue->isEmpty()) {
            return $this->messageQueue->dequeue();
        }

        try {
            $response = $this->eventloop->wait(3);
        } catch (IOException $e) {
            $response = null;

            /**
             * @var array{status: bool, interval: int, limit: int} $policy
             */
            $policy = $this->options->getReconnectPolicy();
            // not enable reconnect
            if (!$policy['status']) {
                throw $e;
            }

            if ($this->reconnect($policy)) {
                return $this->receive($loop);
            }
        }

        // ping
        $this->ping();

        if (is_null($response)) {
            if (!$loop) {
                throw new MessageNotFound();
            }

            return $this->receive($loop);
        }

        $commandMessage = $response->getSubCommand();
        // It may appear that the current message is not CommandMessage
        if (!$commandMessage instanceof CommandMessage) {
            if (!$loop) {
                throw new MessageNotFound('command parse fail', MessageNotFound::CommandParseFail);
            }

            return $this->receive($loop);
        }

        $consumer = $this->getPartitionConsumer($commandMessage->getConsumerId());

        /**
         * @var array<Message> $messages
         */
        $messages = Packer::decode($commandMessage, $response->getBuffer(), $consumer->getTopic());

        foreach ($messages as $message) {
            // Save Options to Message Object
            $message->setOptions($this->options);

            $this->messageQueue->enqueue($message);
        }

        $consumer->decrement(sizeof($messages));

        return $this->messageQueue->dequeue();
    }

    /**
     * @throws \LogicException always: failed messages are published to a retry topic instead
     */
    public function nack(Message $message): never
    {
        throw new \LogicException(
            'Negative acknowledgement is not supported: failed messages are published to a retry topic.',
        );
    }
}
