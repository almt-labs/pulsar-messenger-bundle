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
    // the longest line of the reference, as in the code (`.editorconfig`)
    private const MAX_LINE_LENGTH = 120;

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
                self::wrapComments((new YamlReferenceDumper())->dump(new PulsarTransportConfiguration())),
            ],
            OutputInterface::OUTPUT_RAW,
        );

        return Command::SUCCESS;
    }

    /**
     * Wraps the comments longer than `MAX_LINE_LENGTH`: the dumper writes each option's info on one line, however long.
     * The continuation lines keep the comment's indentation. Other lines are left as they are.
     */
    private static function wrapComments(string $reference): string
    {
        return (string) preg_replace_callback(
            '/^( *# )(.+)$/m',
            static function (array $matches): string {
                [$line, $prefix, $text] = $matches;

                if (strlen($line) <= self::MAX_LINE_LENGTH) {
                    return $line;
                }

                $lines = explode("\n", wordwrap($text, self::MAX_LINE_LENGTH - strlen($prefix)));

                return $prefix.implode("\n".$prefix, $lines);
            },
            $reference,
        );
    }
}
