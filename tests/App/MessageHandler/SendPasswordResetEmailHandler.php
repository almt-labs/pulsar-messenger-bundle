<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\MessageHandler;

use AlmtLabs\MessengerPulsarBundle\Tests\App\Message\SendPasswordResetEmail;
use Psr\Log\LoggerInterface;
use Symfony\Component\Messenger\Attribute\AsMessageHandler;

#[AsMessageHandler]
final class SendPasswordResetEmailHandler
{
    public function __construct(
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * @param int $retryCount how many times the message was retried (0 on the first attempt), passed by
     *                        `PassRetryCountToHandlerMiddleware`
     */
    public function __invoke(SendPasswordResetEmail $message, int $retryCount = 0): void
    {
        usleep((int) ($message->handlerSleep * 1_000_000));

        // fails while fewer than `handlerFailures` retries have happened: with 0 (the default) no attempt fails here,
        // with 2 the first attempt and retry #1 fail; the next attempts fail with `handlerFailurePercentage`
        if ($retryCount < $message->handlerFailures) {
            $this->fail(sprintf(
                'Simulated handler failure (attempt %d of %d).',
                $retryCount + 1,
                $message->handlerFailures,
            ));
        }

        // drawn again on each attempt, so a retry can succeed: 0 never fails, 100 always does
        if (random_int(1, 100) <= $message->handlerFailurePercentage) {
            $this->fail(sprintf('Simulated handler failure (%d%%).', $message->handlerFailurePercentage));
        }

        $this->logger->info('Password reset email sent.', ['email' => $message->email]);
    }

    private function fail(string $reason): never
    {
        throw new \RuntimeException(
            $reason,
            // random exception code, since Messenger drops an ErrorDetailsStamp with the same class,
            // code, file and line as the previous one, whatever its message
            code: random_int(1, 1000),
        );
    }
}
