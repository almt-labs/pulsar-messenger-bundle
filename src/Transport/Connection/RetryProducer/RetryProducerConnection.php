<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\RetryProducer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer\ProducerConnection;

/**
 * The connection of a retry producer, created by `RetryProducerFactory::createForTopic()`. `PulsarRetrySender` keeps
 * one per retry topic. It sends like any producer connection; it exists so the retry side has its own connection type
 * and its own log message.
 */
final class RetryProducerConnection extends ProducerConnection
{
    /** @var string */
    protected const CLOSED_MESSAGE = 'Retry producer connection closed.';
}
