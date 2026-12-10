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

    public function __invoke(SendPasswordResetEmail $message): void
    {
        usleep((int) ($message->handlerSleep * 1_000_000));

        // drawn again on each attempt, so a retry can succeed: 0 never fails, 100 always does
        if (random_int(1, 100) <= $message->handlerFailurePercentage) {
            throw new \RuntimeException(
                sprintf('Simulated handler failure (%d%%).', $message->handlerFailurePercentage),
                // random exception code, since Messenger drops an ErrorDetailsStamp with the same class,
                // code, file and line as the previous one, whatever its message
                code: random_int(1, 1000),
            );
        }

        $this->logger->info('Password reset email sent.', ['email' => $message->email]);
    }
}
