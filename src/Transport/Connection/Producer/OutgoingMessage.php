<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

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
     * The class of the message, from the `type` header the Symfony serializer sets; null when the serializer sets none.
     */
    public ?string $messageClass;

    /**
     * @param array<string, string> $properties
     */
    public function __construct(
        public string $payload,
        public array $properties = [],
        public ?int $delaySeconds = null,
        public ?int $sequenceId = null,
        public ?string $key = null,
    ) {
        $this->messageClass = $properties['type'] ?? null;
    }

    public static function fromEnvelope(Envelope $envelope, SerializerInterface $serializer): self
    {
        /**
         * @var array{body: string, headers: array<string, string>} $encoded
         */
        $encoded = $serializer->encode($envelope);

        // Pulsar delays by whole seconds, so a delay in milliseconds is rounded up
        $delay = $envelope->last(DelayStamp::class)?->getDelay();

        return new self(
            payload: $encoded['body'],
            properties: $encoded['headers'],
            delaySeconds: $delay ? (int) ceil($delay / 1000) : null,
            sequenceId: $envelope->last(MessageSequenceIdStamp::class)?->getId(),
            key: $envelope->last(MessageKeyStamp::class)?->getKey(),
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

    public function withProperty(string $name, string $value): self
    {
        return new self(
            $this->payload,
            [...$this->properties, $name => $value],
            $this->delaySeconds,
            $this->sequenceId,
            $this->key,
        );
    }
}
