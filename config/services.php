<?php

namespace Symfony\Component\DependencyInjection\Loader\Configurator;

use AlmtLabs\MessengerPulsarBundle\Command\ConfigDumpReferenceCommand;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;

return static function (ContainerConfigurator $container): void {
    $container->services()
        // Lets Messenger create transports from pulsar:// and pulsar+ssl:// DSNs.
        ->set('almt_labs.messenger_pulsar.transport_factory', PulsarTransportFactory::class)
            ->call('setLogger', [service('logger')->ignoreOnInvalid()])
            ->tag('messenger.transport_factory')
            // Logs on Messenger's own channel, next to the worker's logs.
            ->tag('monolog.logger', ['channel' => 'messenger'])

        // Prints the reference of the transport options (bin/console almt-labs:pulsar:config:dump-reference).
        ->set('almt_labs.messenger_pulsar.config_dump_reference_command', ConfigDumpReferenceCommand::class)
            ->tag('console.command')
    ;
};
