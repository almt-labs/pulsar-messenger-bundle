<?php

namespace AlmtLabs\MessengerPulsarBundle\DependencyInjection\Compiler;

use AlmtLabs\MessengerPulsarBundle\Transport\SymfonyMessenger\Retry\RetrySendersLocator;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;

/**
 * Wraps the senders locator of Messenger's retry listener in a `RetrySendersLocator`, so failed Pulsar
 * messages go to their retry topic while the retry logic stays Symfony's.
 *
 * FrameworkBundle sets the locator as the listener's first argument. The same locator is also given to
 * other services (the senders locator of the bus), so only this listener's argument is replaced, never the
 * locator itself. Nothing is done when Messenger is disabled, since the listener doesn't exist then.
 */
final class RetrySendersLocatorPass implements CompilerPassInterface
{
    public const RETRY_LISTENER_ID = 'messenger.retry.send_failed_message_for_retry_listener';

    public function process(ContainerBuilder $container): void
    {
        if (!$container->hasDefinition(self::RETRY_LISTENER_ID)) {
            return;
        }

        $listener = $container->getDefinition(self::RETRY_LISTENER_ID);
        $listener->replaceArgument(0, new Definition(RetrySendersLocator::class, [$listener->getArgument(0)]));
    }
}
