<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

/**
 * Reduces a DSN to its scheme, host and port, so the logs can show it without leaking credentials.
 */
final class DsnSanitizer
{
    public static function sanitize(#[\SensitiveParameter] string $dsn): string
    {
        return preg_replace('~^([^:/]+://)(?:.*@)?([^/?#]*).*$~s', '$1$2', $dsn) ?? '';
    }
}
