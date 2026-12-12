<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport;

use AlmtLabs\MessengerPulsarBundle\Transport\LogPayload;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

#[CoversClass(LogPayload::class)]
final class LogPayloadTest extends TestCase
{
    /**
     * @param array{payload?: string} $success
     * @param array{payload?: string} $error
     */
    #[DataProvider('modeProvider')]
    public function testTheModeDecidesWhichLogsIncludeThePayload(LogPayload $mode, array $success, array $error): void
    {
        self::assertSame($success, $mode->successContext('payload'));
        self::assertSame($error, $mode->errorContext('payload'));
    }

    /**
     * @return iterable<string, array{LogPayload, array{payload?: string}, array{payload?: string}}>
     */
    public static function modeProvider(): iterable
    {
        yield 'never' => [LogPayload::Never, [], []];
        yield 'on_error' => [LogPayload::OnError, [], ['payload' => 'payload']];
        yield 'always' => [LogPayload::Always, ['payload' => 'payload'], ['payload' => 'payload']];
    }
}
