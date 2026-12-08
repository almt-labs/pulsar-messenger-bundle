<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\MessageOptions;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Stamp\DelayStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(OutgoingMessage::class)]
final class OutgoingMessageTest extends TestCase
{
    public function testFromEnvelopeLeavesTheOptionsNullWithoutStamps(): void
    {
        $outgoingMessage = OutgoingMessage::fromEnvelope(new Envelope(new \stdClass()), $this->createSerializer());

        self::assertNull($outgoingMessage->delaySeconds);
        self::assertNull($outgoingMessage->sequenceId);
        self::assertNull($outgoingMessage->key);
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

        self::assertSame(5, $outgoingMessage->sequenceId);
        self::assertSame('key-2', $outgoingMessage->key);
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

        self::assertSame($expectedSeconds, $outgoingMessage->delaySeconds);
    }

    public function testWithPropertyAddsThePropertyToACopy(): void
    {
        $envelope = new Envelope(new \stdClass(), [
            new DelayStamp(2000),
            new MessageSequenceIdStamp(5),
            new MessageKeyStamp('key-1'),
        ]);
        $outgoingMessage = OutgoingMessage::fromEnvelope($envelope, $this->createSerializer());

        $withProperty = $outgoingMessage->withProperty('original-message-id', '1:2:-1:0');

        self::assertSame(['type' => \stdClass::class], $outgoingMessage->properties);
        self::assertSame(
            ['type' => \stdClass::class, 'original-message-id' => '1:2:-1:0'],
            $withProperty->properties,
        );
        self::assertSame($outgoingMessage->payload, $withProperty->payload);
        self::assertSame(\stdClass::class, $withProperty->messageClass);
        self::assertSame(2, $withProperty->delaySeconds);
        self::assertSame(5, $withProperty->sequenceId);
        self::assertSame('key-1', $withProperty->key);
    }

    public function testWithPropertyReplacesAnExistingProperty(): void
    {
        $outgoingMessage = OutgoingMessage::fromEnvelope(new Envelope(new \stdClass()), $this->createSerializer())
            ->withProperty('type', 'App\Message\Foo');

        self::assertSame(['type' => 'App\Message\Foo'], $outgoingMessage->properties);
        self::assertSame('App\Message\Foo', $outgoingMessage->messageClass);
    }

    public function testAMessageWithOnlyAPayloadHasNoClassAndOnlyThePropertiesOption(): void
    {
        $outgoingMessage = new OutgoingMessage('payload');

        self::assertNull($outgoingMessage->messageClass);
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
