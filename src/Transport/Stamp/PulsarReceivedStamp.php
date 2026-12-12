<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Stamp;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use Pulsar\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\NonSendableStampInterface;

final class PulsarReceivedStamp implements NonSendableStampInterface
{
    public function __construct(private readonly Message $message)
    {
    }

    /**
     * The Pulsar message the envelope was received as, from its last `PulsarReceivedStamp`.
     *
     * @throws TransportException
     */
    public static function getReceivedMessage(Envelope $envelope): Message
    {
        return self::fromEnvelope($envelope)->getMessage();
    }

    /**
     * The envelope's last `PulsarReceivedStamp`.
     *
     * @throws TransportException
     */
    public static function fromEnvelope(Envelope $envelope): self
    {
        return $envelope->last(self::class)
            ?? throw new TransportException('No "PulsarReceivedStamp" stamp found on the Envelope.');
    }

    public function getMessage(): Message
    {
        return $this->message;
    }

    /**
     * The ID of the message as it was first published: its `original-message-id` property when it was already sent
     * again, else its own ID.
     */
    public function getOriginalMessageId(): string
    {
        /** @var array<string, string> $properties */
        $properties = $this->message->getProperties();

        return $properties[OutgoingMessage::ORIGINAL_MESSAGE_ID_PROPERTY] ?? $this->message->getMessageId();
    }
}
