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
        // To test a succeding handler, uncomment:
        $this->logger->info('Password reset email sent.', ['email' => $message->email]);

        // To test a failing handler, uncomment:
        // throw new \RuntimeException('Simulated handler failure.');

        // To make a random share of the attempts fail, set the percentage and uncomment:
        // $failurePercentage = 30;
        // if (random_int(1, 100) <= $failurePercentage) {
        //     throw new \RuntimeException(
        //         sprintf('Simulated random failure (%d%%).', $failurePercentage),
        //         // random exception code, since Messenger drops an ErrorDetailsStamp with the same class,
        //         // code, file and line as the previous one, whatever its message
        //         code: random_int(1, 1000),
        //     );
        // }

        // To test a slow handler, uncomment:
        // sleep(10);
    }
}
