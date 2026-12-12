<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\Command;

use AlmtLabs\MessengerPulsarBundle\Tests\App\Message\SendPasswordResetEmail;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;
use Symfony\Component\Messenger\MessageBusInterface;

#[AsCommand(
    name: 'app:publish-send-password-reset-email',
    description: 'Publish SendPasswordResetEmail message',
)]
class PublishSendPasswordResetEmailCommand extends Command
{
    public function __construct(private readonly MessageBusInterface $bus)
    {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addArgument(
            'email',
            InputArgument::OPTIONAL,
            'Email address of the user who requested the password reset',
        );
        $this->addOption(
            'amount',
            'a',
            InputOption::VALUE_REQUIRED,
            'Number of messages to publish',
            '1',
        );
        $this->addOption(
            'publish-sleep',
            's',
            InputOption::VALUE_REQUIRED,
            'Seconds the command sleeps after publishing each message (e.g. 0.5)',
            '0',
        );
        $this->addOption(
            'handler-sleep',
            null,
            InputOption::VALUE_REQUIRED,
            'Seconds the handler sleeps on each attempt (e.g. 0.5)',
            '0',
        );
        $this->addOption(
            'handler-failures',
            null,
            InputOption::VALUE_REQUIRED,
            'Number of first attempts of each message that fail, before --handler-failure-percentage applies',
            '0',
        );
        $this->addOption(
            'handler-failure-percentage',
            null,
            InputOption::VALUE_REQUIRED,
            'Chance that each attempt to handle a message fails, from 0 (never) to 100 (always)',
            '0',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        if (!is_string($email = $input->getArgument('email'))) {
            $email = 'messenger.pulsar@almt-labs.gov';
        }

        if (false === filter_var($email, FILTER_VALIDATE_EMAIL)) {
            $io->error(sprintf('"%s" is not a valid email address.', $email));

            return Command::INVALID;
        }

        $amount = filter_var($input->getOption('amount'), FILTER_VALIDATE_INT, ['options' => ['min_range' => 1]]);

        if (false === $amount) {
            $io->error('The --amount option must be a positive integer.');

            return Command::INVALID;
        }

        $publishSleep = filter_var(
            $input->getOption('publish-sleep'),
            FILTER_VALIDATE_FLOAT,
            ['options' => ['min_range' => 0]],
        );

        if (false === $publishSleep) {
            $io->error('The --publish-sleep option must be a number of seconds, 0 or more.');

            return Command::INVALID;
        }

        $handlerSleep = filter_var(
            $input->getOption('handler-sleep'),
            FILTER_VALIDATE_FLOAT,
            ['options' => ['min_range' => 0]],
        );

        if (false === $handlerSleep) {
            $io->error('The --handler-sleep option must be a number of seconds, 0 or more.');

            return Command::INVALID;
        }

        $handlerFailures = filter_var(
            $input->getOption('handler-failures'),
            FILTER_VALIDATE_INT,
            ['options' => ['min_range' => 0]],
        );

        if (false === $handlerFailures) {
            $io->error('The --handler-failures option must be an integer, 0 or more.');

            return Command::INVALID;
        }

        $handlerFailurePercentage = filter_var(
            $input->getOption('handler-failure-percentage'),
            FILTER_VALIDATE_INT,
            ['options' => ['min_range' => 0, 'max_range' => 100]],
        );

        if (false === $handlerFailurePercentage) {
            $io->error('The --handler-failure-percentage option must be an integer from 0 to 100.');

            return Command::INVALID;
        }

        for ($i = 1; $i <= $amount; ++$i) {
            $recipient = 1 === $amount ? $email : self::numberEmail($email, $i);

            $this->bus->dispatch(
                new SendPasswordResetEmail(
                    $recipient,
                    $handlerSleep,
                    $handlerFailures,
                    $handlerFailurePercentage,
                ),
                // Key by email so every reset request of the same user goes to the same partition, in order.
                [new MessageKeyStamp($recipient)],
            );

            if ($io->isVeryVerbose()) {
                // a colored block, to stand out from the logs that -vv and -vvv print
                $io->block($recipient, 'PUBLISHED', 'fg=white;bg=blue', ' ', true);
            } else {
                $io->writeln(sprintf(' <fg=blue>[PUBLISHED]</> %s', $recipient));
            }

            usleep((int) ($publishSleep * 1_000_000));
        }

        $io->success(1 === $amount
            ? sprintf('SendPasswordResetEmail message published for "%s".', $email)
            : sprintf(
                '%d SendPasswordResetEmail messages published for "%s".',
                $amount,
                self::numberEmail($email, 'N'),
            ));

        return Command::SUCCESS;
    }

    /**
     * Adds the number as a plus address ("user@example.com" becomes "user+2@example.com"), so each message differs.
     */
    private static function numberEmail(string $email, int|string $number): string
    {
        $at = (int) strrpos($email, '@');

        return sprintf('%s+%s%s', substr($email, 0, $at), $number, substr($email, $at));
    }
}
