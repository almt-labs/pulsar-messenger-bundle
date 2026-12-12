<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\Message;

/**
 * The `$handler…` properties tell `SendPasswordResetEmailHandler` what to simulate, for manual tests.
 */
final class SendPasswordResetEmail
{
    public function __construct(
        public readonly string $email,
        public readonly float $handlerSleep = 0,
        public readonly int $handlerFailures = 0,
        public readonly int $handlerFailurePercentage = 0,
    ) {
    }
}
