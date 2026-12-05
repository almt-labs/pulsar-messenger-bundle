<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\MessageHandler;

use AlmtLabs\MessengerPulsarBundle\Tests\App\Message\SendPasswordResetEmail;
use Exception;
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

        // To test a slow handler, uncomment:
        // sleep(10);
    }
}
