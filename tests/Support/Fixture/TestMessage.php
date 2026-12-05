<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture;

/**
 * The message of the integration and functional tests, so the demo's `SendPasswordResetEmail` stays free for manual
 * tests. Handled by `TestMessageHandler`, which fails the first `$failures` attempts for each `$id`: with the default
 * 0, it is handled at the first attempt.
 */
final class TestMessage
{
    public function __construct(
        public readonly string $id,
        public readonly int $failures = 0,
    ) {
    }
}
