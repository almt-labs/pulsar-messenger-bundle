<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Functional\SymfonyMessenger;

use AlmtLabs\MessengerPulsarBundle\Tests\Support\Fixture\TestMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Consumer\Consumer;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransport;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use Symfony\Component\Messenger\MessageBusInterface;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Stamp\SentStamp;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;

/**
 * Dispatches with the message bus of the host app's kernel, so the message goes through the transport factory, the
 * routing, the send middleware and the configured serializer, and checks what reached the broker with the raw client.
 *
 * The message carries the stamps the sender supports, so the test shows they pass through Messenger to the transport.
 */
#[CoversClass(PulsarTransport::class)]
final class MessageBusTest extends MessengerFunctionalTestCase
{
    private const TRANSPORT = 'send_password_reset_email_producer';

    private const SUBSCRIPTION = 'functional-test';

    private Consumer $pulsarConsumer;

    protected function setUp(): void
    {
        parent::setUp();

        // subscribes before the dispatch, so the subscription keeps the message
        $this->pulsarConsumer = $this->pulsarClient->createConsumer($this->getTopic(), self::SUBSCRIPTION);
    }

    public function testDispatchPublishesTheMessageToTheRoutedPulsarTopic(): void
    {
        $bus = self::getContainer()->get(MessageBusInterface::class);
        self::assertInstanceOf(MessageBusInterface::class, $bus);

        $message = new TestMessage('dispatched');

        $sentEnvelope = $bus->dispatch($message, [
            new MessageKeyStamp('user@example.com'),
            new MessageSequenceIdStamp(1),
            new DelayStamp(1000),
        ]);

        $sentMessageId = $sentEnvelope->last(TransportMessageIdStamp::class)?->getId();
        self::assertIsString($sentMessageId);
        self::assertSame(self::TRANSPORT, $sentEnvelope->last(SentStamp::class)?->getSenderAlias());

        $pulsarMessage = $this->pulsarClient->receive($this->pulsarConsumer);

        self::assertSame($sentMessageId, $pulsarMessage->getMessageId());
        self::assertSame($this->getTopic(), $pulsarMessage->getTopic());

        $receivedEnvelope = $this->getSerializer()->decode([
            'body' => $pulsarMessage->getPayload(),
            'headers' => $pulsarMessage->getProperties(),
        ]);

        self::assertEquals($message, $receivedEnvelope->getMessage());
    }
}
