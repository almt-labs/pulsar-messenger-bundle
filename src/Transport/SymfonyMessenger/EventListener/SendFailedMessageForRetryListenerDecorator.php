<?php

/*
 * This file is part of the Symfony package.
 *
 * (c) Fabien Potencier <fabien@symfony.com>
 *
 * For the full copyright and license information, please view the LICENSE
 * file that was distributed with this source code.
 */

namespace AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\EventListener;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use Psr\Container\ContainerInterface;
use Psr\EventDispatcher\EventDispatcherInterface;
use Psr\Log\LoggerInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Event\WorkerMessageFailedEvent;
use Symfony\Component\Messenger\Event\WorkerMessageRetriedEvent;
use Symfony\Component\Messenger\EventListener\SendFailedMessageForRetryListener;
use Symfony\Component\Messenger\Exception\HandlerFailedException;
use Symfony\Component\Messenger\Exception\RecoverableExceptionInterface;
use Symfony\Component\Messenger\Exception\RuntimeException;
use Symfony\Component\Messenger\Exception\UnrecoverableExceptionInterface;
use Symfony\Component\Messenger\Retry\RetryStrategyInterface;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\RedeliveryStamp;
use Symfony\Component\Messenger\Stamp\SentForRetryStamp;
use Symfony\Component\Messenger\Stamp\StampInterface;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * @author Tobias Schultze <http://tobion.de>
 * @author Daniel Backes
 *
 * The original listener sends retry messages back to the same transport and,
 * consequently, to the original topic.
 *
 * This decorator changes that behavior for `PulsarTransport` by calling its
 * `sendToRetry` method. When the transport has `retry_topic_mode` configured as
 * `derived`, the message is sent to a topic named using the following format:
 * `original_topic-subscription_name-retry`.
 *
 * In Pulsar, a topic can have multiple subscriptions. Using a retry topic derived
 * from both the original topic and the subscription name isolates retries for each
 * subscription and prevents other subscriptions from consuming those retry messages.
 *
 * For transports other than `PulsarTransport`, the original listener is called
 * without changing its behavior.
 */
final class SendFailedMessageForRetryListenerDecorator implements EventSubscriberInterface
{
    public function __construct(
        private readonly SendFailedMessageForRetryListener $inner,
        private readonly ContainerInterface $retryStrategyLocator,
        private readonly ContainerInterface $receiversLocator,
        private readonly ?LoggerInterface $logger = null,
        private readonly ?EventDispatcherInterface $eventDispatcher = null,
        private readonly int $historySize = 10,
    ) {
    }

    public function onMessageFailed(WorkerMessageFailedEvent $event): void
    {
        $transport = $this->getTransport($event->getReceiverName());

        if (!$transport instanceof PulsarTransport) {
            $this->inner->onMessageFailed($event);

            return;
        }

        $retryStrategy = $this->getRetryStrategyForTransport($event->getReceiverName());
        $envelope = $event->getEnvelope();
        $throwable = $event->getThrowable();

        $message = $envelope->getMessage();
        $context = [
            'class' => $message::class,
            'message_id' => $envelope->last(TransportMessageIdStamp::class)?->getId(),
        ];

        $shouldRetry = $retryStrategy && $this->shouldRetry($throwable, $envelope, $retryStrategy);

        $retryCount = RedeliveryStamp::getRetryCountFromEnvelope($envelope);
        if ($shouldRetry) {
            $event->setForRetry();

            ++$retryCount;

            $delay = $this->getWaitingTime($envelope, $throwable, $retryStrategy);

            $this->logger?->warning(
                'Error thrown while handling message {class}. Sending for retry #{retryCount} '
                .'using {delay} ms delay. Error: "{error}"',
                $context + [
                    'retryCount' => $retryCount,
                    'delay' => $delay,
                    'error' => $throwable->getMessage(),
                    'exception' => $throwable,
                ]
            );

            // add the delay and retry stamp info
            $retryEnvelope = $this
                ->withLimitedHistory(
                    $envelope,
                    new DelayStamp($delay),
                    new RedeliveryStamp($retryCount)
                )
            ;

            // re-send the message for retry
            $retryEnvelope = $transport->sendToRetry($retryEnvelope);

            $this->eventDispatcher?->dispatch(new WorkerMessageRetriedEvent($retryEnvelope, $event->getReceiverName()));
        } else {
            $this->logger?->critical(
                'Error thrown while handling message {class}. Removing from transport after '
                .'{retryCount} retries. Error: "{error}"',
                $context + ['retryCount' => $retryCount, 'error' => $throwable->getMessage(), 'exception' => $throwable]
            );
        }

        $event->addStamps(new SentForRetryStamp($shouldRetry));
    }

    public static function getSubscribedEvents(): array
    {
        return [
            // must have higher priority than SendFailedMessageToFailureTransportListener
            WorkerMessageFailedEvent::class => ['onMessageFailed', 100],
        ];
    }

    /**
     * Adds stamps to the envelope by keeping only the First + Last N stamps.
     */
    private function withLimitedHistory(Envelope $envelope, StampInterface ...$stamps): Envelope
    {
        foreach ($stamps as $stamp) {
            $history = $envelope->all($stamp::class);
            if (\count($history) < $this->historySize) {
                $envelope = $envelope->with($stamp);

                continue;
            }

            $history = array_merge(
                [$history[0]],
                \array_slice($history, -$this->historySize + 2),
                [$stamp]
            );

            $envelope = $envelope->withoutAll($stamp::class)->with(...$history);
        }

        return $envelope;
    }

    private function shouldRetry(\Throwable $e, Envelope $envelope, RetryStrategyInterface $retryStrategy): bool
    {
        if ($e instanceof RecoverableExceptionInterface) {
            return true;
        }

        // if one or more nested Exceptions is an instance of RecoverableExceptionInterface we should retry
        // if ALL nested Exceptions are an instance of UnrecoverableExceptionInterface we should not retry
        if ($e instanceof HandlerFailedException) {
            $shouldNotRetry = true;
            foreach ($e->getWrappedExceptions() as $nestedException) {
                if ($nestedException instanceof RecoverableExceptionInterface) {
                    return true;
                }

                if (!$nestedException instanceof UnrecoverableExceptionInterface) {
                    $shouldNotRetry = false;

                    break;
                }
            }
            if ($shouldNotRetry) {
                return false;
            }
        }

        if ($e instanceof UnrecoverableExceptionInterface) {
            return false;
        }

        return $retryStrategy->isRetryable($envelope, $e);
    }

    private function getWaitingTime(
        Envelope $envelope,
        \Throwable $throwable,
        RetryStrategyInterface $retryStrategy,
    ): int {
        $delay = null;
        if ($throwable instanceof RecoverableExceptionInterface && method_exists($throwable, 'getRetryDelay')) {
            $delay = $throwable->getRetryDelay();
        }

        if ($throwable instanceof HandlerFailedException) {
            foreach ($throwable->getWrappedExceptions() as $nestedException) {
                if (!$nestedException instanceof RecoverableExceptionInterface
                    || !method_exists($nestedException, 'getRetryDelay')
                    || 0 > $retryDelay = $nestedException->getRetryDelay() ?? -1
                ) {
                    continue;
                }
                if ($retryDelay < ($delay ?? \PHP_INT_MAX)) {
                    $delay = $retryDelay;
                }
            }
        }

        return $delay ?? $retryStrategy->getWaitingTime($envelope, $throwable);
    }

    private function getRetryStrategyForTransport(string $alias): ?RetryStrategyInterface
    {
        if (!$this->retryStrategyLocator->has($alias)) {
            return null;
        }

        $retryStrategy = $this->retryStrategyLocator->get($alias);

        return $retryStrategy instanceof RetryStrategyInterface ? $retryStrategy : null;
    }

    private function getTransport(string $receiverName): TransportInterface
    {
        $exceptionMessage = \sprintf(
            'Could not find the transport "%s" to send the failed message to retry.',
            $receiverName
        );

        if (!$this->receiversLocator->has($receiverName)) {
            throw new RuntimeException($exceptionMessage);
        }

        $transport = $this->receiversLocator->get($receiverName);

        if (!$transport instanceof TransportInterface) {
            throw new RuntimeException($exceptionMessage);
        }

        return $transport;
    }
}
