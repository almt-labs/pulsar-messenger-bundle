<?php

namespace AlmtLabs\MessengerPulsarBundle\Command;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Symfony\Component\Config\Definition\Dumper\YamlReferenceDumper;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;

/**
 * Prints the reference of the Pulsar transport options as YAML.
 *
 * Symfony's `config:dump-reference` only lists the config of bundles, and the transport options belong to
 * `framework.messenger.transports.<name>.options`, so they need a command of their own.
 */
#[AsCommand(
    name: 'almt-labs:pulsar:config:dump-reference',
    description: 'Dump the default configuration for a Pulsar transport',
)]
final class ConfigDumpReferenceCommand extends Command
{
    protected function configure(): void
    {
        $this->setHelp(<<<'HELP'
            The <info>%command.name%</info> command dumps the default configuration for a Pulsar
            transport: its options, with their defaults, allowed values and examples:

              <info>php %command.full_name%</info>

            Set them under <comment>framework.messenger.transports.<name>.options</comment>, for a transport
            whose DSN starts with <comment>pulsar://</comment> or <comment>pulsar+ssl://</comment>.
            HELP);
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        // raw: the reference contains placeholders like <topic> that the formatter would read as style tags
        $output->writeln(
            [
                '# framework.messenger.transports.<name>.options of a Pulsar transport',
                (new YamlReferenceDumper())->dump(new PulsarTransportConfiguration()),
            ],
            OutputInterface::OUTPUT_RAW,
        );

        return Command::SUCCESS;
    }
}
