<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;

/**
 * One connection to the broker: wraps a retry producer that is already connected (created by
 * `RetryProducerFactory::createForTopic()`), and lives until `close()`. `PulsarRetrySender` keeps one per retry topic,
 * creates it on the first retry to that topic, and creates a new one after an error.
 *
 * It sends like any producer connection; it exists so the retry side has its own connection type and its own log
 * message.
 */
final class RetryProducerConnection extends ProducerConnection
{
    /** @var string */
    protected const CLOSED_MESSAGE = 'Retry producer connection closed.';
}
