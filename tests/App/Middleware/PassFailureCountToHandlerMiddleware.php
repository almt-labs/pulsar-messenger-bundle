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
 * Passes how many times the message failed to `SendPasswordResetEmailHandler`, as its second argument.
 *
 * The count is the number of `RedeliveryStamp`s, not the retry count of the last one: Messenger adds one after each
 * failure, a retry with the retry number and the failure transport with 0, so the retry count would start again from 0
 * on a message that comes back from the failure transport, while the number of stamps keeps counting. The stamps
 * travel with the message through the retry and failure topics, so every worker sees the same count, even after a
 * restart.
 *
 * What can go wrong:
 * - The count stops at about 10: Messenger's retry listener keeps the first stamp and the newest ones, at most
 *   `historySize` (10 by default) in all; the failure transport's stamp can make it 11.
 * - A message delivered twice (an acknowledgement lost with its connection) has two copies of its history, which
 *   count apart. A count shared by every copy must be stored by the application, under the message's original ID
 *   (`PulsarReceivedStamp::getOriginalMessageId()`).
 *
 * Registered on the default bus in `messenger.yaml`, where Messenger puts it before `handle_message`.
 */
final class PassFailureCountToHandlerMiddleware implements MiddlewareInterface
{
    public function handle(Envelope $envelope, StackInterface $stack): Envelope
    {
        // only a received message is handled; on dispatch, the message is sent to its transport instead
        if (
            $envelope->getMessage() instanceof SendPasswordResetEmail
            && null !== $envelope->last(ReceivedStamp::class)
        ) {
            $envelope = $envelope->with(
                new HandlerArgumentsStamp([\count($envelope->all(RedeliveryStamp::class))]),
            );
        }

        return $stack->next()->handle($envelope, $stack);
    }
}
