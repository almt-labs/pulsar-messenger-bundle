<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Functional\Command;

use AlmtLabs\MessengerPulsarBundle\Command\ConfigDumpReferenceCommand;
use PHPUnit\Framework\Attributes\CoversClass;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

/**
 * Proves that the bundle registers the command by itself and that it prints the options reference. Needs no broker.
 */
#[CoversClass(ConfigDumpReferenceCommand::class)]
final class ConfigDumpReferenceCommandTest extends KernelTestCase
{
    public function testTheBundleRegistersTheCommand(): void
    {
        $application = new Application(self::bootKernel());

        $tester = new CommandTester($application->find('almt-labs:pulsar:config:dump-reference'));

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertStringContainsString("\noptions:\n", $tester->getDisplay());
    }
}
