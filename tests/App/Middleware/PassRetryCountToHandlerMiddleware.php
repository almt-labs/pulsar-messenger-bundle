<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\Middleware;

use AlmtLabs\MessengerPulsarBundle\Tests\App\Message\SendPasswordResetEmail;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Middleware\MiddlewareInterface;
use Symfony\Component\Messenger\Middleware\StackInterface;
use Symfony\Component\Messenger\Stamp\HandlerArgumentsStamp;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;

/**
 * Passes the message's retry count to `SendPasswordResetEmailHandler`, as its second argument.
 *
 * The count comes from the `RedeliveryStamp`, which travels with the message through the retry topic, so every worker
 * sees the same count, even after a restart. Registered on the default bus in `messenger.yaml`, where Messenger puts
 * it before `handle_message`.
 */
final class PassRetryCountToHandlerMiddleware implements MiddlewareInterface
{
    public function handle(Envelope $envelope, StackInterface $stack): Envelope
    {
        // only a received message is handled; on dispatch, the message is sent to its transport instead
        if (
            $envelope->getMessage() instanceof SendPasswordResetEmail
            && null !== $envelope->last(ReceivedStamp::class)
        ) {
            $envelope = $envelope->with(
                new HandlerArgumentsStamp([RedeliveryStamp::getRetryCountFromEnvelope($envelope)]),
            );
        }

        return $stack->next()->handle($envelope, $stack);
    }
}
