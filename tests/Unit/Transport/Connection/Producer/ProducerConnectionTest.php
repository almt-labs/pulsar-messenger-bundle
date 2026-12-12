<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\OutgoingMessage;
use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;

#[CoversClass(ProducerConnection::class)]
final class ProducerConnectionTest extends TestCase
{
    public function testSendReturnsTheIdOfThePublishedMessage(): void
    {
        self::assertSame('11:0:0', $this->createConnection('11:0:0')->send(new OutgoingMessage('payload')));
    }

    public function testSendReturnsNullWhenTheBrokerDiscardsTheMessageAsADuplicate(): void
    {
        self::assertNull($this->createConnection('-1:-1:0')->send(new OutgoingMessage('payload')));
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function invalidIdProvider(): iterable
    {
        yield 'negative ledger' => ['-2:5:0'];
        yield 'negative entry' => ['5:-1:0'];
        yield 'negative ledger only' => ['-1:5:0'];
    }

    #[DataProvider('invalidIdProvider')]
    public function testSendThrowsForAnyOtherInvalidId(string $id): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('Invalid message ID returned from Pulsar producer: '.$id);

        $this->createConnection($id)->send(new OutgoingMessage('payload'));
    }

    private function createConnection(string $returnedId): ProducerConnection
    {
        $producer = $this->createStub(Producer::class);
        $producer->method('send')->willReturn($returnedId);

        return new ProducerConnection(new NullLogger(), $producer);
    }
}
