<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Stamp;

use Symfony\Component\Messenger\Stamp\StampInterface;

/**
 * Defines the sequence ID of the message.
 *
 * The sequence ID is used by Pulsar for message de-duplication. When enabled on the broker,
 * Pulsar can detect and discard duplicate messages that share the same producer name and
 * sequence ID.
 *
 * The value should be:
 * - Unique per message (for a given producer)
 * - Monotonically increasing (recommended)
 *
 * If not explicitly set, the Pulsar client may automatically generate a sequence ID.
 *
 * Important:
 * - De-duplication must be enabled on the broker/topic to have any effect.
 * - The sequence ID is scoped to the producer, not globally across the topic.
 *
 * Common use cases:
 * - Preventing duplicate messages in retry scenarios
 * - Ensuring idempotent publishing in distributed systems
 *
 * Example:
 * If a message with sequence_id = 100 is sent twice by the same producer,
 * Pulsar can discard the duplicate (if de-duplication is enabled).
 */
final class MessageSequenceIdStamp implements StampInterface
{
    public function __construct(private readonly int $id)
    {
    }

    public function getId(): int
    {
        return $this->id;
    }
}
