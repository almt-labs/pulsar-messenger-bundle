<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture;

use Symfony\Component\Messenger\Attribute\AsMessageHandler;

/**
 * Registered only in the test env (`when@test` in `config/services.yaml`). The worker runs in the test's process and
 * uses the same instance for every attempt, so the attempts are counted in a property.
 */
#[AsMessageHandler]
final class TestMessageHandler
{
    /**
     * @var array<string, int>
     */
    private array $attempts = [];

    public function __invoke(TestMessage $message): void
    {
        // counts this attempt (starting at 1) for the message's id, then fails while the count is at most `failures`:
        // with `failures: 0` the first attempt succeeds, with `failures: 1` the first attempt fails and the retry
        // succeeds, and with a value above the retry limit every attempt fails, so the message goes to the failure
        // transport
        $attempt = $this->attempts[$message->id] = ($this->attempts[$message->id] ?? 0) + 1;

        if ($attempt <= $message->failures) {
            throw new \RuntimeException(sprintf(
                'Attempt %d of message "%s" failed on purpose.',
                $attempt,
                $message->id,
            ));
        }
    }
}
