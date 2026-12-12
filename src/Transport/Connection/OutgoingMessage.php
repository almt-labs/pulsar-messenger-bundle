<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use Pulsar\MessageOptions;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * The Pulsar message an envelope is sent as: the serializer's body and headers, and the values of its stamps.
 */
final readonly class OutgoingMessage
{
    /**
     * The property that a message sent again (to a retry topic or to the failure transport) carries: the ID of the
     * message as it was first published.
     */
    public const ORIGINAL_MESSAGE_ID_PROPERTY = 'original-message-id';

    /**
     * @param array<string, string> $properties
     * @param ?string               $messageClass the class of the message, for the logs
     */
    public function __construct(
        private string $payload,
        private array $properties = [],
        private ?int $delaySeconds = null,
        private ?int $sequenceId = null,
        private ?string $key = null,
        private ?string $messageClass = null,
    ) {
    }

    public static function fromEnvelope(Envelope $envelope, SerializerInterface $serializer): self
    {
        /**
         * @var array{body: string, headers?: array<string, string>} $encoded
         */
        $encoded = $serializer->encode($envelope);

        // Pulsar delays by whole seconds, so a delay in milliseconds is rounded up
        $delay = $envelope->last(DelayStamp::class)?->getDelay();

        return new self(
            payload: $encoded['body'],
            // Messenger's default serializer, PhpSerializer, puts the whole envelope in the body and sets no headers
            properties: $encoded['headers'] ?? [],
            delaySeconds: $delay ? (int) ceil($delay / 1000) : null,
            sequenceId: $envelope->last(MessageSequenceIdStamp::class)?->getId(),
            key: $envelope->last(MessageKeyStamp::class)?->getKey(),
            messageClass: $envelope->getMessage()::class,
        );
    }

    /**
     * The client's message options: the properties, and each other option only when it is set.
     *
     * @return array<string, array<string, string>|int|string>
     */
    public function getOptions(): array
    {
        $options = [
            MessageOptions::PROPERTIES => $this->properties,
        ];

        if (null !== $this->delaySeconds) {
            $options[MessageOptions::DELAY_SECONDS] = $this->delaySeconds;
        }

        if (null !== $this->sequenceId) {
            $options[MessageOptions::SEQUENCE_ID] = $this->sequenceId;
        }

        if (null !== $this->key) {
            $options[MessageOptions::KEY] = $this->key;
        }

        return $options;
    }

    public function getPayload(): string
    {
        return $this->payload;
    }

    /**
     * @return array<string, string>
     */
    public function getProperties(): array
    {
        return $this->properties;
    }

    public function getDelaySeconds(): ?int
    {
        return $this->delaySeconds;
    }

    public function getSequenceId(): ?int
    {
        return $this->sequenceId;
    }

    public function getKey(): ?string
    {
        return $this->key;
    }

    public function getMessageClass(): ?string
    {
        return $this->messageClass;
    }

    /**
     * The ID the message was first published with, from its `original-message-id` property, for a message sent
     * again; null for a message sent for the first time.
     */
    public function getOriginalMessageId(): ?string
    {
        return $this->properties[self::ORIGINAL_MESSAGE_ID_PROPERTY] ?? null;
    }

    /**
     * A copy of the message, as sent again, with the ID it was first published with.
     */
    public function withOriginalMessageId(string $originalMessageId): self
    {
        return $this->withProperty(self::ORIGINAL_MESSAGE_ID_PROPERTY, $originalMessageId);
    }

    private function withProperty(string $name, string $value): self
    {
        return new self(
            $this->payload,
            [...$this->properties, $name => $value],
            $this->delaySeconds,
            $this->sequenceId,
            $this->key,
            $this->messageClass,
        );
    }
}
