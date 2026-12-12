<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\MessageOptions;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(OutgoingMessage::class)]
final class OutgoingMessageTest extends TestCase
{
    public function testFromEnvelopeLeavesTheOptionsNullWithoutStamps(): void
    {
        $outgoingMessage = OutgoingMessage::fromEnvelope(new Envelope(new \stdClass()), $this->createSerializer());

        self::assertNull($outgoingMessage->getDelaySeconds());
        self::assertNull($outgoingMessage->getSequenceId());
        self::assertNull($outgoingMessage->getKey());
    }

    public function testFromEnvelopeReadsTheLastStamps(): void
    {
        $envelope = new Envelope(new \stdClass(), [
            new MessageSequenceIdStamp(4),
            new MessageSequenceIdStamp(5),
            new MessageKeyStamp('key-1'),
            new MessageKeyStamp('key-2'),
        ]);

        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->createSerializer());

        self::assertSame(5, $outgoingMessage->getSequenceId());
        self::assertSame('key-2', $outgoingMessage->getKey());
    }

    /**
     * @return iterable<string, array{int, ?int}>
     */
    public static function delayProvider(): iterable
    {
        yield 'no delay' => [0, null];
        yield 'less than a second' => [1, 1];
        yield 'exactly one second' => [1000, 1];
        yield 'just over one second' => [1001, 2];
        yield 'several seconds' => [30000, 30];
    }

    #[DataProvider('delayProvider')]
    public function testFromEnvelopeRoundsTheDelayUpToWholeSeconds(int $delayMs, ?int $expectedSeconds): void
    {
        $envelope = new Envelope(new \stdClass(), [new DelayStamp($delayMs)]);

        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->createSerializer());

        self::assertSame($expectedSeconds, $outgoingMessage->getDelaySeconds());
    }

    public function testWithOriginalMessageIdAddsThePropertyToACopy(): void
    {
        $envelope = new Envelope(new \stdClass(), [
            new DelayStamp(2000),
            new MessageSequenceIdStamp(5),
            new MessageKeyStamp('key-1'),
        ]);
        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->createSerializer());

        $sentAgain = $outgoingMessage->withOriginalMessageId('1:2:-1:0');

        // the original is unchanged
        self::assertSame(['type' => \stdClass::class], $outgoingMessage->getProperties());
        self::assertNull($outgoingMessage->getOriginalMessageId());

        self::assertSame(
            ['type' => \stdClass::class, 'original-message-id' => '1:2:-1:0'],
            $sentAgain->getProperties(),
        );
        self::assertSame('1:2:-1:0', $sentAgain->getOriginalMessageId());
        self::assertSame($outgoingMessage->getPayload(), $sentAgain->getPayload());
        self::assertSame(\stdClass::class, $sentAgain->getMessageClass());
        self::assertSame(2, $sentAgain->getDelaySeconds());
        self::assertSame(5, $sentAgain->getSequenceId());
        self::assertSame('key-1', $sentAgain->getKey());
    }

    public function testWithOriginalMessageIdReplacesAnEarlierOne(): void
    {
        $outgoingMessage = OutgoingMessage::fromEnvelope(new Envelope(new \stdClass()), $this->createSerializer())
            ->withOriginalMessageId('1:2:-1:0')
            ->withOriginalMessageId('3:4:-1:0');

        self::assertSame('3:4:-1:0', $outgoingMessage->getOriginalMessageId());
    }

    public function testFromEnvelopeAcceptsASerializerThatSetsNoHeaders(): void
    {
        // Messenger's default serializer: the whole envelope goes in the body
        $outgoingMessage = OutgoingMessage::fromEnvelope(new Envelope(new \stdClass()), new PhpSerializer());

        self::assertNotSame('', $outgoingMessage->getPayload());
        self::assertSame([], $outgoingMessage->getProperties());
        self::assertSame(\stdClass::class, $outgoingMessage->getMessageClass());
    }

    public function testAMessageWithOnlyAPayloadHasNoClassAndOnlyThePropertiesOption(): void
    {
        $outgoingMessage = new OutgoingMessage('payload');

        self::assertNull($outgoingMessage->getMessageClass());
        self::assertSame([MessageOptions::PROPERTIES => []], $outgoingMessage->getOptions());
    }

    public function testGetOptionsSetsEveryGivenOption(): void
    {
        $outgoingMessage = new OutgoingMessage('payload', ['type' => 'App\Message\Foo'], 30, 5, 'key-1');

        self::assertSame([
            MessageOptions::PROPERTIES => ['type' => 'App\Message\Foo'],
            MessageOptions::DELAY_SECONDS => 30,
            MessageOptions::SEQUENCE_ID => 5,
            MessageOptions::KEY => 'key-1',
        ], $outgoingMessage->getOptions());
    }

    /**
     * @return iterable<string, array{?int, ?int, ?string, array<string, array<string, string>|int|string>}>
     */
    public static function singleOptionProvider(): iterable
    {
        yield 'delay only' => [30, null, null, [
            MessageOptions::PROPERTIES => [],
            MessageOptions::DELAY_SECONDS => 30,
        ]];
        yield 'sequence id only' => [null, 5, null, [
            MessageOptions::PROPERTIES => [],
            MessageOptions::SEQUENCE_ID => 5,
        ]];
        yield 'key only' => [null, null, 'key-1', [
            MessageOptions::PROPERTIES => [],
            MessageOptions::KEY => 'key-1',
        ]];
        yield 'zero and empty values' => [0, 0, '', [
            MessageOptions::PROPERTIES => [],
            MessageOptions::DELAY_SECONDS => 0,
            MessageOptions::SEQUENCE_ID => 0,
            MessageOptions::KEY => '',
        ]];
    }

    /**
     * @param array<string, array<string, string>|int|string> $expected
     */
    #[DataProvider('singleOptionProvider')]
    public function testGetOptionsOnlySkipsNullOptions(
        ?int $delaySeconds,
        ?int $sequenceId,
        ?string $key,
        array $expected,
    ): void {
        $outgoingMessage = new OutgoingMessage('payload', [], $delaySeconds, $sequenceId, $key);

        self::assertSame($expected, $outgoingMessage->getOptions());
    }

    private function createSerializer(): SerializerInterface
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $serializer->method('encode')->willReturn([
            'body' => '{"id":1}',
            'headers' => ['type' => \stdClass::class],
        ]);

        return $serializer;
    }
}
