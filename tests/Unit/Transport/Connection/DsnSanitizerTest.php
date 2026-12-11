<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\DsnSanitizer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class DsnSanitizerTest extends TestCase
{
    #[DataProvider('dsnProvider')]
    public function testSanitizeKeepsOnlySchemeHostAndPort(string $dsn, string $expected): void
    {
        self::assertSame($expected, DsnSanitizer::sanitize($dsn));
    }

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function dsnProvider(): iterable
    {
        yield 'plain' => ['pulsar://pulsar:6650', 'pulsar://pulsar:6650'];
        yield 'TLS' => ['pulsar+ssl://pulsar:6651', 'pulsar+ssl://pulsar:6651'];
        yield 'without a port' => ['pulsar://pulsar', 'pulsar://pulsar'];
        yield 'credentials' => ['pulsar://user:secret@pulsar:6650', 'pulsar://pulsar:6650'];
        yield 'special characters in the password' => ['pulsar://user:a/b?c@d@pulsar:6650', 'pulsar://pulsar:6650'];
        yield 'path and query' => ['pulsar://pulsar:6650/path?token=secret', 'pulsar://pulsar:6650'];
    }
}
