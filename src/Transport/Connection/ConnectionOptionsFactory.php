<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\Authentication\Jwt;
use Pulsar\Exception\OptionsException;
use Pulsar\Options;
use Pulsar\TLSOptions;

/**
 * Applies the shared "connection" config (timeout, JWT, proxy, TLS) to producer and consumer options. It receives the
 * config processed by `PulsarTransportConfiguration`, so the defaults are already filled in; it checks what the tree
 * can't: that TLS goes with a `pulsar+ssl://` DSN and that its files exist.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarTlsConfig from PulsarTransportConfiguration
 */
final class ConnectionOptionsFactory
{
    /**
     * @template T of Options
     *
     * @param T            $clientOptions
     * @param PulsarConfig $config
     *
     * @return T
     *
     * @throws OptionsException
     */
    public static function configure(
        Options $clientOptions,
        #[\SensitiveParameter]
        string $dsn,
        array $config = [],
    ): Options {
        $connectionConfig = $config['connection'] ?? null;

        if (null === $connectionConfig) {
            return $clientOptions;
        }

        $clientOptions->setConnectTimeout($connectionConfig['connect_timeout']);

        if (null !== $jwtToken = $connectionConfig['jwt_token'] ?? null) {
            $clientOptions->setAuthentication(new Jwt($jwtToken));
        }

        if (null !== $proxyUrl = $connectionConfig['proxy_url'] ?? null) {
            $clientOptions->setProxyUrl($proxyUrl);
        }

        if (null !== $tlsOptions = self::createTlsOptions($dsn, $connectionConfig['tls'] ?? null)) {
            $clientOptions->setTLS($tlsOptions);
        }

        return $clientOptions;
    }

    /**
     * @param PulsarTlsConfig|null $tlsConfig
     *
     * @throws OptionsException
     */
    private static function createTlsOptions(#[\SensitiveParameter] string $dsn, ?array $tlsConfig): ?TLSOptions
    {
        if (null === $tlsConfig) {
            return null;
        }

        $options = new TLSOptions('', '');
        $options->setUrl($dsn);

        if (!$options->isTLS()) {
            throw new OptionsException('TLS options provided but DSN does not indicate a secure connection.');
        }

        $cert = $tlsConfig['cert'] ?? '';
        if (!empty($cert) && !file_exists($cert)) {
            throw new OptionsException(sprintf('TLS certificate file "%s" does not exist.', $cert));
        }

        $key = $tlsConfig['key'] ?? '';
        if (!empty($key) && !file_exists($key)) {
            throw new OptionsException(sprintf('TLS key file "%s" does not exist.', $key));
        }

        $cacert = $tlsConfig['cacert'] ?? null;
        if (!empty($cacert) && !file_exists($cacert)) {
            throw new OptionsException(sprintf('TLS CA certificate file "%s" does not exist.', $cacert));
        }

        $verifyPeer = $tlsConfig['verify_peer'];
        $verifyHost = $tlsConfig['verify_host'];

        $tlsOptions = new TLSOptions($cert, $key);
        $tlsOptions->setUrl($dsn);
        if (!empty($cacert)) {
            $tlsOptions->setTrustCertsFilePath($cacert);
        }
        $tlsOptions->setAllowInsecureConnection(!$verifyPeer);
        $tlsOptions->setValidateHostname($verifyHost);

        return $tlsOptions;
    }
}
