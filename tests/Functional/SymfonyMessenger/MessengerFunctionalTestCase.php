<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Functional\SymfonyMessenger;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\PulsarTestClient;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Runs against the Pulsar broker of the test stack (`MESSENGER_TRANSPORT_DSN`, `docker/test/compose.yml`), in its
 * `almt-labs/test` namespace.
 *
 * Each test drives one side through Messenger (the bus or `messenger:consume`) and does the other side with
 * `$pulsarClient`, the raw client, so it never goes through the other half of the transport.
 *
 * The `when@test` section of `config/packages/messenger.yaml` ends every topic with the `MESSENGER_TEST_RUN_ID` env
 * var. Each test sets it to a random value before booting the kernel, so it starts on empty topics and messages left
 * by earlier tests or runs (delayed retries included) never reach it. The transports read the env var when they are
 * built, so a kernel booted again in the same test keeps using the same topics.
 */
abstract class MessengerFunctionalTestCase extends KernelTestCase
{
    protected const RECEIVE_TIMEOUT_SECONDS = PulsarTestClient::RECEIVE_TIMEOUT_SECONDS;

    private const RUN_ID_ENV = 'MESSENGER_TEST_RUN_ID';

    protected PulsarTestClient $pulsarClient;

    private string $runId;

    protected function setUp(): void
    {
        $this->pulsarClient = PulsarTestClient::fromEnv();

        $this->runId = bin2hex(random_bytes(8));
        $_ENV[self::RUN_ID_ENV] = $this->runId;

        self::bootKernel();
    }

    protected function tearDown(): void
    {
        // not set when setUp() skipped the test
        if (isset($this->pulsarClient)) {
            $this->pulsarClient->close();
        }

        // shuts the kernel down, which closes the Pulsar clients of the transports
        parent::tearDown();

        unset($_ENV[self::RUN_ID_ENV]);
    }

    /**
     * The topic of the `send_password_reset_email_producer` and `consumer` transports in this test.
     */
    protected function getTopic(): string
    {
        return sprintf('persistent://almt-labs/test/messenger-send-password-reset-email-%s', $this->runId);
    }

    /**
     * The derived retry topic that a transport consuming `getTopic()` with this subscription sends failed messages to.
     */
    protected function getRetryTopic(string $subscription): string
    {
        return sprintf('%s-%s-retry', $this->getTopic(), $subscription);
    }

    /**
     * The topic of the `failed` transport in this test.
     */
    protected function getFailedTopic(): string
    {
        return sprintf('persistent://almt-labs/test/messenger-failed-%s', $this->runId);
    }

    /**
     * The serializer set as `default_serializer` in `config/packages/messenger.yaml`.
     */
    protected function getSerializer(): SerializerInterface
    {
        $serializer = self::getContainer()->get('messenger.transport.symfony_serializer');
        self::assertInstanceOf(SerializerInterface::class, $serializer);

        return $serializer;
    }
}
