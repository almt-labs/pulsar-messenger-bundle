<?php

namespace Symfony\Component\DependencyInjection\Loader\Configurator;

use AlmtLabs\MessengerPulsarBundle\Command\ConfigDumpReferenceCommand;
use AlmtLabs\MessengerPulsarBundle\EventListener\CloseTransportsOnWorkerStoppedListener;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

return static function (ContainerConfigurator $container): void {
    $container->services()
        // Lets Messenger create transports from pulsar:// and pulsar+ssl:// DSNs.
        ->set('almt_labs.messenger_pulsar.transport_factory', PulsarTransportFactory::class)
            ->call('setLogger', [service('logger')->ignoreOnInvalid()])
            ->tag('messenger.transport_factory')
            // Logs on its own channel, so an app can route or filter the transport's logs.
            ->tag('monolog.logger', ['channel' => 'pulsar'])

        // Waits for the last acknowledgements of a worker that stops, then closes its Pulsar transports.
        ->set('almt_labs.messenger_pulsar.close_transports_listener', CloseTransportsOnWorkerStoppedListener::class)
            ->args([service('messenger.receiver_locator')->nullOnInvalid()])
            ->tag('kernel.event_listener', ['event' => WorkerStoppedEvent::class])

        // Prints the reference of the transport options (bin/console almt-labs:pulsar:config:dump-reference).
        ->set('almt_labs.messenger_pulsar.config_dump_reference_command', ConfigDumpReferenceCommand::class)
            ->tag('console.command')
    ;
};
