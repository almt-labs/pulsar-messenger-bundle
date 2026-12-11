<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Support;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use PHPUnit\Framework\Assert;
use Pulsar\Authentication\Jwt;
use Pulsar\ConsumerOptions;
use Pulsar\Exception\MessageNotFound;
use Pulsar\Message;
use Pulsar\MessageOptions;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Pulsar\Proto\CommandSubscribe\InitialPosition;
use Pulsar\SubscriptionType;
use Pulsar\TLSOptions;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * The raw Pulsar client a test uses for the side it doesn't test, so that side never goes through the other half of
 * the transport: a test of the sending side reads with it, and a test of the receiving side publishes with it.
 *
 * Producers come from the client library (`Pulsar\Producer`). Consumers are the bundle's forked `Consumer`, used
 * directly and not through `PulsarReceiver`, because the client library's own consumer redelivers on negative
 * acknowledgement, which the transport never uses. The base test cases create one instance per test and `close()` it
 * in `tearDown()`, which closes every client it created.
 */
final class PulsarTestClient
{
    // the consumer waits up to 1 second for each receive, so this allows a few attempts
    public const RECEIVE_TIMEOUT_SECONDS = 15;

    /**
     * @var list<Producer|Consumer>
     */
    private array $clients = [];

    public function __construct(
        private readonly string $dsn,
        #[\SensitiveParameter]
        private readonly string $token,
        private readonly string $tlsDir,
    ) {
    }

    /**
     * Reads `MESSENGER_TRANSPORT_DSN`, `MESSENGER_TOKEN` (set in `.env.test`) and `MESSENGER_TLS_DIR` (set in `.env`)
     * and skips the test without them.
     */
    public static function fromEnv(): self
    {
        return new self(
            self::getEnv('MESSENGER_TRANSPORT_DSN'),
            self::getEnv('MESSENGER_TOKEN'),
            self::getEnv('MESSENGER_TLS_DIR'),
        );
    }

    public function getDsn(): string
    {
        return $this->dsn;
    }

    public function getToken(): string
    {
        return $this->token;
    }

    /**
     * The `connection.tls` option of a transport that connects to the same broker, with the certificates that the certs
     * service of the test stack creates.
     *
     * @return array{cert: string, key: string, cacert: string}
     */
    public function getTlsConfig(): array
    {
        return [
            'cert' => $this->tlsDir.'/client.cert.pem',
            'key' => $this->tlsDir.'/client.key.pem',
            'cacert' => $this->tlsDir.'/broker.cert.pem',
        ];
    }

    /**
     * @param string|null $initialSubscription creates this subscription with the producer, so the messages published
     *                                         before its consumer first subscribes are kept
     */
    public function createProducer(string $topic, ?string $initialSubscription = null): Producer
    {
        $producerOptions = new ProducerOptions();
        $producerOptions->setAuthentication(new Jwt($this->token));
        $producerOptions->setTLS($this->createTlsOptions());
        $producerOptions->setTopic($topic);

        if (null !== $initialSubscription) {
            $producerOptions->setInitialSubscriptionName($initialSubscription);
        }

        $producer = new Producer($this->dsn, $producerOptions);
        $producer->connect();

        $this->clients[] = $producer;

        return $producer;
    }

    /**
     * Subscribes from the earliest message, so it also gets the messages published before it subscribed, as long as
     * the subscription already existed.
     */
    public function createConsumer(
        string $topic,
        string $subscription,
        int $subscriptionType = SubscriptionType::Shared,
    ): Consumer {
        $consumerOptions = new ConsumerOptions();
        $consumerOptions->setAuthentication(new Jwt($this->token));
        $consumerOptions->setTLS($this->createTlsOptions());
        $consumerOptions->setTopic($topic);
        $consumerOptions->setSubscription($subscription);
        $consumerOptions->setSubscriptionType($subscriptionType);
        $consumerOptions->setSubscriptionInitialPosition(InitialPosition::Earliest());

        $consumer = new Consumer($this->dsn, $consumerOptions);
        $consumer->connect();

        $this->clients[] = $consumer;

        return $consumer;
    }

    /**
     * Publishes the envelope the way `PulsarSender` does: the encoded body as the payload and the encoded headers as
     * the message properties.
     *
     * @return string the message ID
     */
    public function publish(Producer $producer, Envelope $envelope, SerializerInterface $serializer): string
    {
        $encodedEnvelope = $serializer->encode($envelope);

        $body = $encodedEnvelope['body'] ?? null;
        $headers = $encodedEnvelope['headers'] ?? [];
        Assert::assertIsString($body);
        Assert::assertIsArray($headers);

        return $producer->send($body, [
            MessageOptions::PROPERTIES => $headers,
        ]);
    }

    /**
     * Returns the next message without acknowledging it.
     */
    public function receive(Consumer $consumer, int $timeoutSeconds = self::RECEIVE_TIMEOUT_SECONDS): Message
    {
        $deadline = microtime(true) + $timeoutSeconds;

        do {
            try {
                return $consumer->receive(false);
            } catch (MessageNotFound) {
                // no message yet, or a frame that isn't a message (for example a pong), so try again
            }
        } while (microtime(true) < $deadline);

        Assert::fail(sprintf('No message received within %d seconds.', $timeoutSeconds));
    }

    /**
     * Receives until no message comes for `$idleSeconds`, without acknowledging. To check that no message comes,
     * assert that it returns an empty list.
     *
     * @return list<Message>
     */
    public function receiveAll(Consumer $consumer, int $idleSeconds = 3): array
    {
        $messages = [];
        $deadline = microtime(true) + $idleSeconds;

        do {
            try {
                $messages[] = $consumer->receive(false);
                $deadline = microtime(true) + $idleSeconds;
            } catch (MessageNotFound) {
                // no message, or a frame that isn't a message, so keep waiting until the deadline
            }
        } while (microtime(true) < $deadline);

        return $messages;
    }

    public function close(): void
    {
        foreach ($this->clients as $client) {
            try {
                $client->close();
            } catch (\Throwable) {
                // already closed, for example by the broker
            }
        }

        $this->clients = [];
    }

    private function createTlsOptions(): TLSOptions
    {
        $tlsConfig = $this->getTlsConfig();

        $tlsOptions = new TLSOptions($tlsConfig['cert'], $tlsConfig['key']);
        $tlsOptions->setTrustCertsFilePath($tlsConfig['cacert']);

        return $tlsOptions;
    }

    private static function getEnv(string $name): string
    {
        $value = $_SERVER[$name] ?? $_ENV[$name] ?? null;

        if (!is_string($value) || '' === $value) {
            Assert::markTestSkipped(sprintf('The "%s" env var is required by the tests that use Pulsar.', $name));
        }

        return $value;
    }
}
