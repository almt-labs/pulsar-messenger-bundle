<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

/**
 * When the transport's logs include the message's payload (the `log_payload` option). It may hold personal data, so
 * it is left out by default.
 */
enum LogPayload: string
{
    case Never = 'never';

    // the error logs, for example when a message couldn't be published or decoded, and is in no topic
    case OnError = 'on_error';

    case Always = 'always';

    /**
     * The payload's entry of the log context of a success (or a warning, such as a reconnect).
     *
     * @return array{payload?: string}
     */
    public function successContext(string $payload): array
    {
        return self::Always === $this ? ['payload' => $payload] : [];
    }

    /**
     * The payload's entry of the log context of an error.
     *
     * @return array{payload?: string}
     */
    public function errorContext(string $payload): array
    {
        return self::Never === $this ? [] : ['payload' => $payload];
    }
}
