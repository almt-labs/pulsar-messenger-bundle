<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Stamp;

use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\PulsarReceivedStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Pulsar\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;

#[CoversClass(PulsarReceivedStamp::class)]
final class PulsarReceivedStampTest extends TestCase
{
    public function testTheOriginalMessageIdOfAMessageSentOnceIsItsOwnId(): void
    {
        $stamp = new PulsarReceivedStamp($this->createMessage('5:1:-1:0'));

        self::assertSame('5:1:-1:0', $stamp->getOriginalMessageId());
    }

    public function testTheOriginalMessageIdOfAMessageSentAgainIsTheOneItCarries(): void
    {
        $stamp = new PulsarReceivedStamp($this->createMessage('7:3:-1:0', ['original-message-id' => '5:1:-1:0']));

        self::assertSame('5:1:-1:0', $stamp->getOriginalMessageId());
    }

    public function testFromEnvelopeReturnsTheLastStamp(): void
    {
        $first = new PulsarReceivedStamp($this->createMessage('5:1:-1:0'));
        $last = new PulsarReceivedStamp($this->createMessage('7:3:-1:0'));

        self::assertSame($last, PulsarReceivedStamp::fromEnvelope(new Envelope(new \stdClass(), [$first, $last])));
    }

    public function testFromEnvelopeThrowsWithoutTheStamp(): void
    {
        $this->expectException(TransportException::class);

        PulsarReceivedStamp::fromEnvelope(new Envelope(new \stdClass()));
    }

    /**
     * @param array<string, string> $properties
     */
    private function createMessage(string $id, array $properties = []): Message
    {
        $message = $this->createStub(Message::class);
        $message->method('getMessageId')->willReturn($id);
        $message->method('getProperties')->willReturn($properties);

        return $message;
    }
}
