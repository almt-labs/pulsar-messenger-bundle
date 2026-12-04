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
            'count',
            'c',
            InputOption::VALUE_REQUIRED,
            'Number of messages to publish',
            '1',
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

        $count = filter_var($input->getOption('count'), FILTER_VALIDATE_INT, ['options' => ['min_range' => 1]]);

        if (false === $count) {
            $io->error('The --count option must be a positive integer.');

            return Command::INVALID;
        }

        for ($i = 1; $i <= $count; ++$i) {
            $recipient = 1 === $count ? $email : self::numberEmail($email, $i);

            // Key by email so every reset request of the same user goes to the same partition, in order.
            $this->bus->dispatch(new SendPasswordResetEmail($recipient), [new MessageKeyStamp($recipient)]);

            $io->writeln(sprintf('Published for "%s".', $recipient), OutputInterface::VERBOSITY_VERBOSE);
        }

        $io->success(1 === $count
            ? sprintf('SendPasswordResetEmail message published for "%s".', $email)
            : sprintf(
                '%d SendPasswordResetEmail messages published for "%s".',
                $count,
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
