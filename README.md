# Pulsar Messenger Bundle

[![CI](https://github.com/almt-labs/pulsar-messenger-bundle/actions/workflows/ci.yml/badge.svg)](https://github.com/almt-labs/pulsar-messenger-bundle/actions/workflows/ci.yml)

A [Symfony Messenger](https://symfony.com/doc/6.4/messenger.html) transport for
[Apache Pulsar](https://pulsar.apache.org/), built on the
[`ikilobyte/pulsar-client-php`](https://github.com/ikilobyte/pulsar-client-php) client.

- Send and consume through Messenger with a `pulsar://` or `pulsar+ssl://` DSN.
- A transport can be producer-only, consumer-only, or both.
- Failed messages are retried through a retry topic with Pulsar's delayed delivery, instead of a negative
  acknowledgement.
- Works as a Messenger failure transport (`messenger:failed:show`, `messenger:failed:retry`).
- Message keys and sequence IDs (deduplication) through stamps.
- JWT authentication, TLS and proxy connections.

## 1. Requirements

- PHP 8.2 or later
- Symfony 6.4 (Messenger, Config, Console)
- `ext-bcmath`: the Pulsar client encodes its protocol commands with `protobuf-php/protobuf`, which needs bcmath
  (or gmp) to encode negative integers. Without either extension, it throws `Negative integers are only supported
  with GMP or BC (64bit) intextensions.`
- `ext-zlib` or `ext-zstd`, only to use the `ZLIB` or `ZSTD` `compression_type`
- Apache Pulsar. CI tests the bundle against Pulsar 3.3 and 4.0.

## 2. Installation

```bash
composer require almt-labs/pulsar-messenger-bundle
```

The bundle registers the transport factory by itself: there's nothing to add to
`services.yaml`.

## 3. Configuration

A transport uses the bundle when its DSN starts with `pulsar://` or `pulsar+ssl://`. The DSN is the broker URL,
for example `pulsar://localhost:6650`. Everything else goes under the transport's `options`.

```yaml
# .env
MESSENGER_TRANSPORT_DSN=pulsar://localhost:6650
MESSENGER_TOKEN=<your JWT>
```

```yaml
# config/packages/messenger.yaml
framework:
    messenger:
        transports:
            orders:
                dsn: "%env(MESSENGER_TRANSPORT_DSN)%"
                options:
                    topic: "persistent://my-tenant/my-namespace/orders"
                    connection:
                        jwt_token: "%env(MESSENGER_TOKEN)%"
                    consumer:
                        subscription:
                            name: "my-app"

        routing:
            'App\Message\PlaceOrder': orders
```

- To send, set the topic at the root or a `producer` section. With the topic at the root, `producer` is optional: set
  it only to change its defaults. To consume, set `consumer` (with `subscription.name`). A transport can be send-only
  or consume-only. The options are validated the first
  time the transport is used, and every section that is set is checked, so an error in `consumer` also makes sending
  fail.
- `consumer.retry` configures where and how failed messages are sent again (see [Retries](#54-retries)). It is optional.
- The topic can be set once at the root (`topic`), for both sides, or in `producer.topic` and
  `consumer.topic`/`consumer.topics`, but not in both places.

### 3.1 Options reference

The options are validated: an unknown key, a wrong type or a value outside the allowed ones fails with a message
that names the option. To print every option with its default value and description:

```bash
php bin/console almt-labs:pulsar:config:dump-reference
```

In this repository, `make dump-reference` prints it in color (it needs
[`pygmentize`](https://pygments.org/docs/cmdline/) on your computer).

It prints:

```yaml
# framework.messenger.transports.<name>.options of a Pulsar transport
options:

    # The topic of both sides. Set it here or in "producer"/"consumer", not in both.
    topic:                ~ # Example: 'persistent://public/default/my-topic'

    # When the logs include the message's payload, which may hold personal data. "on_error": in the error logs only, for
    # example of a message that couldn't be published or decoded, and is in no topic.
    log_payload:          never # One of "never"; "on_error"; "always"

    # Shared by the producer, the consumer and the retry producers.
    connection:

        # How many seconds to wait for a connection to the broker to open, on each connect and reconnect. It doesn't
        # limit how long a send or a receive takes.
        connect_timeout:      10

        # JWT used to authenticate.
        jwt_token:            ~

        # The proxy to reach the topic's broker through. The DSN's host is still contacted first.
        proxy_url:            ~ # Example: 'pulsar://proxy:6650'

        # Requires a pulsar+ssl:// DSN, which uses these defaults without it. The files must exist.
        tls:

            # Path to the client certificate. Requires "key".
            cert:                 ~

            # Path to the client private key. Requires "cert", and can be the same file.
            key:                  ~

            # Path to the trusted CA certificates. Unset, the system's are used.
            cacert:               ~

            # Check that a trusted CA issued the broker's certificate.
            verify_peer:          true

            # Check that the broker's certificate is for its host name.
            verify_host:          true

    # Optional when the topic is set at the root: without it, messages are sent with the defaults.
    producer:

        # Identifies the producer in the broker's stats. Only one connected producer per topic can use a name, so leave
        # it unset (random) when several processes send. Required to deduplicate messages.
        name:                 ~

        # Set it here or at the root, not in both.
        topic:                ~ # Example: 'persistent://public/default/my-topic'

        # Creates this subscription with the producer, so no message is lost before a consumer.
        initial_subscription_name: ~

        # ZLIB and ZSTD need the zlib and zstd PHP extensions.
        compression_type:     NONE # One of "NONE"; "ZLIB"; "ZSTD"

        # Reconnects and sends again when the connection is lost while sending.
        send_reconnect:

            # How many times to reconnect before failing. 0 never reconnects.
            max_attempts:         3

            # Seconds to wait between two attempts. The first one is immediate.
            interval:             1

    # Required to consume.
    consumer:

        # Identifies the consumer in the broker's stats. Several workers can use the same name. Unset, it is random.
        name:                 ~

        # To read a single topic. Set here, in "topics", or "topic" at the root: only one of them.
        topic:                ~ # Example: 'persistent://public/default/my-topic'

        # To read several topics. Set here, in "topic", or "topic" at the root: only one of them.
        topics:               []

            # Examples:
            # - 'persistent://public/default/a'
            # - 'persistent://public/default/b'

        # How many messages of each topic a worker receives ahead. Other workers can't handle them meanwhile, so lower
        # it when the handlers are slow.
        receive_queue_size:   50
        subscription:         # Required

            # The name of the group of workers that reads the topic. Workers of the same group share the messages, and
            # each group gets its own copy of every message.
            name:                 ~ # Required

            # How the subscription's workers split the messages. "Shared": each message goes to any of them.
            # "Key_Shared": messages with the same key go to the same worker. "Failover": one worker gets them all, and
            # another takes over if it stops. "Exclusive": only one worker can connect. "Failover" and "Exclusive"
            # ignore delays, retry delays included.
            type:                 Shared # One of "Exclusive"; "Shared"; "Failover"; "Key_Shared"

            # Where a new subscription starts: "Earliest" also reads the messages already in the topic, "Latest" only
            # the ones sent from then on.
            initial_position:     Earliest # One of "Earliest"; "Latest"

        # Reconnects when the connection is lost while receiving, but not while acknowledging. Off by default until the
        # client notices a connection lost while acknowledging (a pull request to the client will fix it). Until then,
        # reconnecting would hide that a handler runs longer than the broker's keep-alive timeout, so its message is
        # delivered again and again.
        receive_reconnect:

            # How many times to reconnect before failing. 0 never reconnects.
            max_attempts:         0

            # Seconds to wait between two attempts. The first one is immediate.
            interval:             1

        # Where and how failed messages are sent again. Messenger's "retry_strategy" decides whether and when.
        retry:

            # "derived" retries on <topic>-<subscription>-retry, "same" on the original topic.
            topic_mode:           derived # One of "derived"; "same"

            # The producers that send the retries. They have no topic option (see "topic_mode"), and no name option: the
            # client names each one randomly, so several workers can send retries to the same topic.
            producer:

                # ZLIB and ZSTD need the zlib and zstd PHP extensions.
                compression_type:     NONE # One of "NONE"; "ZLIB"; "ZSTD"

                # Reconnects and sends again when the connection is lost while sending.
                send_reconnect:

                    # How many times to reconnect before failing. 0 never reconnects.
                    max_attempts:         3

                    # Seconds to wait between two attempts. The first one is immediate.
                    interval:             1
```

## 4. Sending

Messages are sent with Messenger as usual. The serializer's body becomes the Pulsar payload, and its headers
become the message properties. The returned envelope has a `TransportMessageIdStamp` with the Pulsar message ID.

Three stamps change how a message is sent:

```php
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageKeyStamp;
use AlmtLabs\MessengerPulsarBundle\Transport\Stamp\MessageSequenceIdStamp;
use Symfony\Component\Messenger\Stamp\DelayStamp;

$bus->dispatch(new PlaceOrder($orderId), [
    new MessageKeyStamp('order-'.$orderId),
    new MessageSequenceIdStamp($sequenceId),
    new DelayStamp(30_000),
]);
```

- `MessageKeyStamp` sets the message key. Pulsar uses it to route messages with the same key to the same partition,
  to deliver them to the same consumer on a `Key_Shared` subscription, and for topic compaction.
- `MessageSequenceIdStamp` sets the sequence ID, which the broker uses to drop duplicates when deduplication is
  enabled on the namespace or topic. The broker keeps the highest ID each producer name has sent to the topic, and
  drops any message whose ID isn't higher, whatever the subscriptions and even after the earlier messages were
  consumed. So deduplication needs:
  - a fixed `producer.name`: otherwise each connection gets a random name, and a message sent again after a
    reconnect or a restart isn't recognized;
  - a single process sending with that name: the broker refuses a second producer with a name already connected;
  - IDs that only increase, such as an auto-increment ID: with random IDs, the broker drops real messages;
  - the stamp on every message sent with that name: without it, the client uses the current time in milliseconds
    as the ID, and the broker then drops every stamped message with a lower ID;
  - on a partitioned topic, a `MessageKeyStamp` that stays the same when the message is sent again: the broker
    checks the IDs per partition, and the client picks a random partition for a message without a key.

  When the broker drops a stamped message, the send succeeds: the transport logs a warning
  (`Message discarded by the broker as a duplicate.`) and returns the envelope without a `TransportMessageIdStamp`.
  So a publisher can send the same messages again, for example after a crash. But the broker answers the same way to
  an ID that is only too low, so if the requirements above aren't met, this warning means a message was lost. When
  it drops a message without the stamp, the send fails with a `TransportException`.

  This fits a single publisher, such as a process that publishes an outbox table. The consumer side is still
  at-least-once, so handlers should be idempotent in any case.
- `DelayStamp` uses Pulsar's delayed delivery. The delay is rounded up to whole seconds, and Pulsar applies it only
  to `Shared` and `Key_Shared` subscriptions: other subscription types receive the message immediately.

If the send fails because the connection to the broker is lost (an idle connection closed by the broker, a broker
restart, a network error), the transport reconnects and sends the message again, up to
`producer.send_reconnect.max_attempts` times (3 by default): first at once, then every
`producer.send_reconnect.interval` seconds (1 by default). If every attempt fails, or the send fails for another reason,
the transport throws Messenger's `TransportException`. Each attempt can wait up to `connection.connect_timeout` when the
broker can't be reached, so lower `max_attempts` (or set it to `0`) when a slow failure is worse than a failed send, as
in a web request. A send that reached the broker before the connection was lost can be published twice: use
`MessageSequenceIdStamp` with deduplication to discard the duplicate.

## 5. Consuming

```bash
php bin/console messenger:consume orders
```

The worker acknowledges a message once it is handled. If the worker stops or loses its connection before that, the
broker delivers the message again, so handlers should be idempotent (at-least-once delivery).

When a worker stops, it waits 300 ms before it closes its connections, so that the broker receives its last
acknowledgements. A worker that is killed (`SIGKILL`) can't wait, so its last messages may be delivered again.

### 5.1 Slow handlers

**A handler must finish before the broker's keep-alive timeout.** While a handler runs, the worker can't answer the
broker's pings. If it runs for too long, the broker closes the connection and makes the unacknowledged messages
available for redelivery.

The worker then loses the acknowledgement without noticing, because the Pulsar client sends it without waiting for the
broker's answer, and PHP can still write to a connection that the broker has closed. The client takes the message as
acknowledged, but the broker delivers it again, to this worker or to another one. If the handler is always that slow,
this repeats forever.

To avoid it, raise `keepAliveIntervalSeconds` on the broker above the longest time a handler can take, with a margin.

#### 5.1.1 Why `receive_reconnect` is off by default

Reconnecting wouldn't fix this problem; it would hide it. `consumer.receive_reconnect` applies only when the worker
reads messages, not when it acknowledges them. So the lost acknowledgement would stay silent (the Pulsar client doesn't
wait for the broker to confirm it), the next read would reconnect, and the worker would carry on while the broker
delivers the same message again and again.

Reconnecting to acknowledge wouldn't help either: once the connection is closed, the broker may already have delivered
the message to another worker, so it would be handled twice.

With `receive_reconnect` off, the next read after the lost connection throws a `TransportException` and the worker
stops. The message is still delivered again, but the error shows that a handler takes longer than the broker's
keep-alive timeout. As long as you run the workers under a process manager that restarts them, such as Supervisor or
systemd, the stopped worker starts again.

#### 5.1.2 What will change

- A pull request to the Pulsar client makes it wait for the broker's answer to an acknowledgement. Once it is released,
  a lost acknowledgement will no longer be silent, so `receive_reconnect` could stay on without hiding the problem.
- The next version of the transport, for Symfony Messenger 7.4, should fix the cause: it will use the `--keepalive`
  option of `messenger:consume` (Symfony 7.2 and later) to answer the broker while a handler runs.

#### 5.1.3 Retries can be published twice

The retry producers don't share the consumer's connection. Each retry topic has its own producer, with its own
connection to the broker, so with `consumer.retry.topic_mode: derived` each subscription of a topic has its own (see
[Retries](#54-retries)). The broker's keep-alive timeout applies to every one of these connections, and the worker can't
answer pings on any of them while a handler runs.

When a handler fails, Messenger first publishes the retry copy and only then acknowledges the failed message. If the
broker has closed the worker's connections in the meantime, the two sides don't recover the same way:

1. The retry producer finds its connection lost, reconnects (`consumer.retry.producer.send_reconnect`) and publishes
   the copy.
2. The consumer can't reconnect to acknowledge (see [5.1.1](#511-why-receive_reconnect-is-off-by-default)). The
   acknowledgement is lost, either silently or with a `TransportException` that stops the worker.

Either way, the broker delivers the failed message again while its copy is already on the retry topic, so the
message is handled twice.

Until the version for Symfony Messenger 7.4 keeps the connections open with `--keepalive`
(see [5.1.2](#512-what-will-change)):

- Make handlers idempotent, and raise `keepAliveIntervalSeconds` as described above.
- Or set `consumer.retry.producer.send_reconnect.max_attempts: 0`. A lost retry producer connection then stops the
  worker before the copy is published, so the message is delivered again without a duplicate. The duplicate can still
  happen if the broker received the copy just before closing the connection. Because the retry producers are only used
  when a handler fails, they are idle for long periods and are the first connections the broker closes, so expect the
  worker to stop more often.

### 5.2 Topic unloads stop the worker

Pulsar unloads a topic to move it to another broker: to balance the load in a cluster, before a broker shuts down
(for example during a rolling upgrade), or when an admin runs `pulsar-admin topics unload`. The broker then closes the
topic's consumers, which must subscribe again.

The Pulsar client doesn't support this yet: it takes the broker's command as an unknown one, so the next read throws a
`TransportException` (`command parse fail`) and the worker stops. Run the workers under a process manager that
restarts them, such as Supervisor or systemd: the new worker subscribes again, and the broker delivers the
unacknowledged messages again.

### 5.3 Consuming only some topics

A transport that consumes several topics (`consumer.topics`) can be limited to some of them with `--queues`. Each
queue name is one of the transport's configured topics, written exactly as in the config:

```bash
php bin/console messenger:consume orders --queues=persistent://public/default/orders-eu
```

The worker subscribes to the named topics and, with `consumer.retry.topic_mode: derived`, to their retry topics, so
a message that fails is retried by the same worker. A name that isn't a configured topic makes the worker fail.

### 5.4 Retries

When a handler fails and Messenger's `retry_strategy` allows another attempt, the bundle doesn't send a negative
acknowledgement. It keeps Messenger's default behaviour, the same as with the other transports: the failed message is
acknowledged and a copy of it is sent again, with the delay from the retry strategy as Pulsar's delayed delivery.
`consumer.retry.topic_mode` chooses where the copy goes:

- `derived` (the default): the bundle changes where the copy goes. It goes to a retry topic,
  `<topic>-<subscription>-retry`, like Pulsar's
  [retry letter topic](https://pulsar.apache.org/docs/5.0.x/concepts-messaging/#retry-letter-topic), so each
  subscription retries independently. The consumer subscribes to its topics and to their retry topics by itself. A
  message that fails on a retry topic before reaching the retry strategy's `max_retries` stays on it: the bundle
  acknowledges it and publishes a copy to the same retry topic.
- `same`: the copy goes back to the original topic, as Messenger does with the other transports. Every subscription
  of the topic receives the retry, so use it only when the transport is the topic's only subscription, as with a
  failure transport.

Each copy gets an `original-message-id` property: the ID the message was first published with. It stays the same on
every retry, so all the copies of a message can be linked to it.

Use a `Shared` or `Key_Shared` subscription for retries with a delay: with the other types, Pulsar delivers the retry
immediately.

The retry producers use the `connection` section and the optional `consumer.retry.producer` section, not the root
`producer`, so a transport that sends and consumes can configure each side separately. When the connection to the broker
is lost, they reconnect and publish the retry again, the same way as [when sending](#4-sending), up to
`consumer.retry.producer.send_reconnect.max_attempts` times (3 by default). Because the consumer can't reconnect the
same way, a retry can be published twice: see [5.1.3](#513-retries-can-be-published-twice).

`consumer.retry.producer` has no `name` option, because every worker of a transport sends its retries to the same
retry topic, and Pulsar allows only one connected producer per name and topic: with a fixed name, only one worker could
send retries. A fixed name would only help deduplication, which doesn't apply to retries. The client gives each retry
producer a random name instead.

### 5.5 Failure transport

A Pulsar transport can be Messenger's failure transport:

```yaml
framework:
    messenger:
        failure_transport: failed

        transports:
            failed:
                dsn: "%env(MESSENGER_TRANSPORT_DSN)%"
                options:
                    topic: "persistent://my-tenant/my-namespace/failed"
                    connection:
                        jwt_token: "%env(MESSENGER_TOKEN)%"
                    consumer:
                        subscription:
                            name: "my-app"
                        retry:
                            topic_mode: same
```

Messenger sends a message that has no retries left to the failure transport, which publishes it to the failure topic
with its producer. A message received from Pulsar keeps its `original-message-id` property (see
[Retries](#54-retries)), or gets one if it failed on its first attempt. With the topic at the root, the transport needs
no `producer` section, unless you want to change the producer's defaults. Don't set `producer.name`: every worker sends
its failed messages to the same failure topic, and the broker accepts only one connected producer per name, so the
other workers would fail to send theirs.

The `consumer` section is for `messenger:failed:show`, `messenger:failed:retry` and `messenger:failed:remove`, which
read the failure topic. To find the messages, the transport receives the waiting ones without acknowledging them, until
none has come for about 2 seconds, and keeps them in memory. It stops earlier when it has enough: `--max` messages (50
by default) for `messenger:failed:show`, or the message with the ID you asked for. `--stats` without `--max` and
`messenger:failed:remove --all` receive every message.

It should use `consumer.retry.topic_mode: same` because the failure topic doesn't have the problem `derived` solves.
`derived` is for topics that several subscriptions read, typically several applications: each subscription retries its
own failed messages on its own retry topic, so a retry doesn't reach the other subscriptions, which already handled the
message. The failure topic belongs to one application and has a single subscription, so no other subscription can
receive its retries.

Use a `Shared` subscription (the default). When a message retried with `messenger:failed:retry` fails again, Messenger
sends it back to the failure topic with the delay of the failure transport's `retry_strategy`, and Pulsar applies
delays only to `Shared` and `Key_Shared` subscriptions: with `Exclusive` or `Failover`, the retry would come back at
once.


### 5.6 Message count

The transport doesn't count its messages, so `messenger:stats` reports every Pulsar transport as `Unable to get message
count`, and the `messenger:failed:*` commands don't show how many messages are pending.

The Pulsar client can't ask the broker for a count. The only way would be to receive every waiting message without
acknowledging it, count them, and close the consumer so that the broker delivers them again. That has too many problems,
mostly because `messenger:stats` counts every transport, including the ones your workers are reading:

- **It takes messages from the workers.** Until the command finishes, no worker gets the messages it received.
- **The count is wrong.** It leaves out the messages that the workers already hold.
- **It conflicts with a running worker.** An `Exclusive` subscription accepts only one consumer, so the command fails
  while a worker is connected. On a `Failover` subscription, the command can take over from the worker, and the messages
  that the worker already held are delivered again.
- **It is slow and uses a lot of memory.** Every message is transferred and kept in memory just to be counted, and the
  client waits about 2 seconds at the end to be sure that nothing else is coming.
- **It fails on a transport that only sends.** Without a `consumer` section there is nothing to receive with, and one
  such transport makes the whole `messenger:stats` command fail.

To know how many messages are waiting, ask the broker, which doesn't touch them. `msgBacklog` is the backlog of each
subscription:

```bash
pulsar-admin topics stats persistent://my-tenant/my-namespace/my-topic
```

## 6. Logging

The transport logs on the `pulsar` channel. Each line has the message's ID, class and topic. The logs of retries and
of messages sent to the failure transport also have the message's [`original-message-id`](#54-retries) as
`original_message_id`.

The payload may hold personal data, so it isn't logged by default. The `log_payload` option decides:

- `never` (the default);
- `on_error`: only in the error logs. For two errors, the log is then the only copy of the message: a message that
  couldn't be published never reached the broker, and a message that couldn't be decoded is removed from the topic;
- `always`: in every log line.

## 7. Serializer

The transport works with any Messenger serializer. If you set the Symfony Serializer (JSON) as the transport
serializer, install its packages too:

```yaml
# config/packages/messenger.yaml
framework:
    messenger:
        serializer:
            default_serializer: messenger.transport.symfony_serializer
```

```bash
composer require symfony/serializer symfony/property-access
```

- `symfony/serializer` provides the `serializer` service used by `messenger.transport.symfony_serializer`.
  Without it, the container fails with `The service "messenger.transport.symfony_serializer" has a dependency on a
  non-existent service "serializer"`.
- `symfony/property-access` enables the `ObjectNormalizer`, which (de)normalizes the messages and the stamps.
  Without it, sending fails with `Could not normalize object of type "Symfony\Component\Messenger\Stamp\BusNameStamp",
  no supporting normalizer found`.

## 8. Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to set up the project with
Docker, run the tests against a local Pulsar broker, and try the transport in the test application.

## 9. License

MIT, see [LICENSE](LICENSE). The bundle includes adapted code from the Pulsar PHP client: see
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
