<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportConfiguration;
use Pulsar\Authentication\Jwt;
use Pulsar\Exception\OptionsException;
use Pulsar\Options;
use Pulsar\TLSOptions;

/**
 * Applies the shared "connection" config (timeout, JWT, proxy, TLS) to producer and consumer options. It receives the
 * config processed by `PulsarTransportConfiguration`, so the defaults are already filled in; it checks what the
 * tree can't: that the TLS files exist.
 *
 * @phpstan-import-type PulsarConnectionConfig from PulsarTransportConfiguration
 * @phpstan-import-type PulsarTlsConfig from PulsarTransportConfiguration
 */
final class ConnectionOptionsFactory
{
    /**
     * @template T of Options
     *
     * @param T                                          $clientOptions
     * @param array{connection?: PulsarConnectionConfig} $config
     *
     * @return T
     *
     * @throws OptionsException
     */
    public static function configure(Options $clientOptions, array $config = []): Options
    {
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

        if (null !== $tlsConfig = $connectionConfig['tls'] ?? null) {
            $clientOptions->setTLS(self::createTlsOptions($tlsConfig));
        }

        return $clientOptions;
    }

    /**
     * @param PulsarTlsConfig $tlsConfig
     *
     * @throws OptionsException
     */
    private static function createTlsOptions(array $tlsConfig): TLSOptions
    {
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
        if (!empty($cacert)) {
            $tlsOptions->setTrustCertsFilePath($cacert);
        } else {
            // PHP rejects the client's default, an empty path, with a ValueError; without it, it uses the system's CAs
            unset($tlsOptions->data['cafile']);
        }
        $tlsOptions->setAllowInsecureConnection(!$verifyPeer);
        $tlsOptions->setValidateHostname($verifyHost);
        // the client allows any self-signed certificate, even an untrusted one, so verify_peer would check nothing
        $tlsOptions->offsetSet('allow_self_signed', !$verifyPeer);

        return $tlsOptions;
    }
}
