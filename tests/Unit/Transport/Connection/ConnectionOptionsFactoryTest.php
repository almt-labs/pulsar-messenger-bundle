<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Unit\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ConnectionOptionsFactory;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Pulsar\Authentication\Jwt;
use Pulsar\Exception\OptionsException;
use Pulsar\Options;
use Pulsar\ProducerOptions;
use Pulsar\TLSOptions;

/**
 * `ConnectionOptionsFactory` receives the config processed by `PulsarTransportConfiguration`, so the tests process
 * it too.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportConfiguration
 */
#[CoversClass(ConnectionOptionsFactory::class)]
final class ConnectionOptionsFactoryTest extends TestCase
{
    private const DSN = 'pulsar://localhost:6650';
    private const SSL_DSN = 'pulsar+ssl://localhost:6651';
    private const MISSING_FILE = '/path/that/does/not/exist.pem';

    private string $existingFile;

    protected function setUp(): void
    {
        $existingFile = tempnam(sys_get_temp_dir(), 'pulsar-tls-');
        self::assertIsString($existingFile);

        $this->existingFile = $existingFile;
    }

    protected function tearDown(): void
    {
        if (file_exists($this->existingFile)) {
            unlink($this->existingFile);
        }
    }

    public function testConfigureReturnsTheSameOptionsInstance(): void
    {
        $options = new ProducerOptions();

        $config = self::process(['connection' => []]);

        self::assertSame($options, ConnectionOptionsFactory::configure($options, $config));
    }

    public function testConfigureLeavesTheOptionsUnchangedWithoutConnectionConfig(): void
    {
        $options = new ProducerOptions();
        $expected = $options->all();

        ConnectionOptionsFactory::configure($options);

        self::assertSame($expected, $options->all());
    }

    public function testConfigureUsesTheDefaultConnectTimeout(): void
    {
        $options = new ProducerOptions();
        $options->setConnectTimeout(30);

        ConnectionOptionsFactory::configure($options, self::process(['connection' => []]));

        self::assertSame(10, $options->offsetGet(Options::CONNECT_TIMEOUT));
        self::assertNull($options->offsetGet(Options::Authentication));
        self::assertNull($options->offsetGet(Options::PROXY_URL));
        self::assertNull($options->offsetGet('tls'));
    }

    public function testConfigureAppliesTheConnectionConfig(): void
    {
        $options = ConnectionOptionsFactory::configure(new ProducerOptions(), self::process([
            'connection' => [
                'connect_timeout' => 5,
                'jwt_token' => 'token',
                'proxy_url' => 'pulsar://proxy:6650',
            ],
        ]));

        self::assertSame(5, $options->offsetGet(Options::CONNECT_TIMEOUT));
        self::assertSame('pulsar://proxy:6650', $options->offsetGet(Options::PROXY_URL));

        $authentication = $options->offsetGet(Options::Authentication);
        self::assertInstanceOf(Jwt::class, $authentication);
        self::assertSame('token', $authentication->authData());
    }

    /**
     * @param array<mixed> $options
     */
    #[DataProvider('tlsDefaultsProvider')]
    public function testConfigureAppliesTheTlsDefaultsToASecureDsn(array $options): void
    {
        $config = self::process($options, self::SSL_DSN);

        $options = ConnectionOptionsFactory::configure(new ProducerOptions(), $config);

        $tlsOptions = $options->getTLS();
        self::assertInstanceOf(TLSOptions::class, $tlsOptions);

        $data = $tlsOptions->all();
        self::assertTrue($data['verify_peer']);
        self::assertTrue($data['verify_peer_name']);
        self::assertFalse($data['allow_self_signed']);
        // PHP rejects an empty path
        self::assertArrayNotHasKey('cafile', $data);
        self::assertArrayNotHasKey('local_cert', $data);
    }

    /**
     * @return iterable<string, array{array<mixed>}>
     */
    public static function tlsDefaultsProvider(): iterable
    {
        yield 'empty tls section' => [['connection' => ['tls' => []]]];
        yield 'no tls section' => [['connection' => ['jwt_token' => 'token']]];
        yield 'no connection section' => [[]];
    }

    public function testConfigureAppliesTheTlsConfig(): void
    {
        $config = self::process([
            'connection' => [
                'tls' => [
                    'cert' => $this->existingFile,
                    'key' => $this->existingFile,
                    'cacert' => $this->existingFile,
                    'verify_peer' => false,
                    'verify_host' => false,
                ],
            ],
        ], self::SSL_DSN);

        $options = ConnectionOptionsFactory::configure(new ProducerOptions(), $config);

        $tlsOptions = $options->getTLS();
        self::assertInstanceOf(TLSOptions::class, $tlsOptions);

        $data = $tlsOptions->all();
        self::assertSame($this->existingFile, $data['local_cert']);
        self::assertSame($this->existingFile, $data['local_pk']);
        self::assertSame($this->existingFile, $data['cafile']);
        self::assertFalse($data['verify_peer']);
        self::assertFalse($data['verify_peer_name']);
        self::assertTrue($data['allow_self_signed']);
    }

    /**
     * @return iterable<string, array{array<mixed>, string}>
     */
    public static function invalidTlsConfigProvider(): iterable
    {
        yield 'missing cert' => [
            ['connection' => ['tls' => ['cert' => self::MISSING_FILE, 'key' => __FILE__]]],
            sprintf('TLS certificate file "%s" does not exist.', self::MISSING_FILE),
        ];
        yield 'missing key' => [
            ['connection' => ['tls' => ['cert' => __FILE__, 'key' => self::MISSING_FILE]]],
            sprintf('TLS key file "%s" does not exist.', self::MISSING_FILE),
        ];
        yield 'missing cacert' => [
            ['connection' => ['tls' => ['cacert' => self::MISSING_FILE]]],
            sprintf('TLS CA certificate file "%s" does not exist.', self::MISSING_FILE),
        ];
    }

    /**
     * @param array<mixed> $options
     */
    #[DataProvider('invalidTlsConfigProvider')]
    public function testConfigureRejectsAnInvalidTlsConfig(array $options, string $message): void
    {
        $config = self::process($options, self::SSL_DSN);

        $this->expectException(OptionsException::class);
        $this->expectExceptionMessage($message);

        ConnectionOptionsFactory::configure(new ProducerOptions(), $config);
    }

    /**
     * @param array<mixed> $options
     *
     * @return PulsarConfig
     */
    private static function process(array $options, string $dsn = self::DSN): array
    {
        return PulsarTransportConfiguration::process($dsn, $options);
    }
}
