<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Integration\Transport;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\PulsarTestClient;
use PHPUnit\Framework\TestCase;

/**
 * Runs against the Pulsar broker of the Docker stack (`MESSENGER_TRANSPORT_DSN`), in the `almt-labs/test` namespace
 * that `make pulsar-provision` creates with deduplication enabled.
 * Each test uses its own topic, so tests don't see each other's messages.
 *
 * The other side of each test doesn't go through the other half of the transport but through `$pulsarClient`, the raw
 * client: the sender test reads with it, and the receiver test publishes with it.
 */
abstract class PulsarIntegrationTestCase extends TestCase
{
    protected const SUBSCRIPTION = 'integration-test';

    protected const RECEIVE_TIMEOUT_SECONDS = PulsarTestClient::RECEIVE_TIMEOUT_SECONDS;

    protected const DELAY_SECONDS = 5;

    /**
     * Longer than the time the broker takes to close an idle connection: it pings every `keepAliveIntervalSeconds`
     * (5 in `docker/development/compose.yml`) and closes the connection when no answer came by the next ping, so
     * after 5 to 10 seconds. The margin keeps the test from racing the broker's second ping.
     */
    protected const IDLE_SECONDS = 11;

    protected string $topic;

    protected PulsarTestClient $pulsarClient;

    protected function setUp(): void
    {
        $this->pulsarClient = PulsarTestClient::fromEnv();
        $this->topic = sprintf('persistent://almt-labs/test/integration-%s', bin2hex(random_bytes(8)));
    }

    protected function tearDown(): void
    {
        // not set when setUp() skipped the test
        if (isset($this->pulsarClient)) {
            $this->pulsarClient->close();
        }

        parent::tearDown();
    }

    /**
     * @return array{jwt_token: string, tls: array{cert: string, key: string, cacert: string}}
     */
    protected function getConnectionConfig(): array
    {
        return [
            'jwt_token' => $this->pulsarClient->getToken(),
            'tls' => $this->pulsarClient->getTlsConfig(),
        ];
    }

    protected function getDsn(): string
    {
        return $this->pulsarClient->getDsn();
    }

    protected function failReceiveTimeout(): never
    {
        self::fail(sprintf(
            'No message received from "%s" within %d seconds.',
            $this->topic,
            self::RECEIVE_TIMEOUT_SECONDS,
        ));
    }

    protected static function assertDelayed(float $elapsedSeconds): void
    {
        // the client rounds the delivery time down to the second, so the delay can be up to 1 second shorter
        self::assertGreaterThanOrEqual(self::DELAY_SECONDS - 1, $elapsedSeconds);
        // the broker checks delayed messages every second and a receive waits up to 1 second
        self::assertLessThan(self::DELAY_SECONDS + 4, $elapsedSeconds);
    }
}
