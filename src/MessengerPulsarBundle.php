<?php

namespace AlmtLabs\MessengerPulsarBundle;

use AlmtLabs\MessengerPulsarBundle\DependencyInjection\Compiler\RetrySendersLocatorPass;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\HttpKernel\Bundle\AbstractBundle;

final class MessengerPulsarBundle extends AbstractBundle
{
    public function build(ContainerBuilder $container): void
    {
        parent::build($container);

        // Sends failed Pulsar messages to their retry topic.
        $container->addCompilerPass(new RetrySendersLocatorPass());
    }

    /**
     * @param array<array-key, mixed> $config
     */
    public function loadExtension(array $config, ContainerConfigurator $container, ContainerBuilder $builder): void
    {
        $container->import('../config/services.php');
    }
}
