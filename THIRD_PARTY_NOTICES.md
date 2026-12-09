# Third-Party Notices

This project, `almt-labs/pulsar-messenger-bundle`, incorporates modified source code from the projects listed below. The original authors retain copyright in their respective contributions.

These notices apply to source code incorporated into this repository, not to every Composer dependency installed separately.

## Symfony Messenger

- **Project:** Symfony Messenger
- **Source:** https://github.com/symfony/messenger/tree/6.4
- **License:** MIT
- **Copyright:** Copyright (c) 2018-present Fabien Potencier
- **Adapted file:** `src/Transport/SymfonyMessenger/EventListener/SendFailedMessageForRetryListenerDecorator.php`

The adapted listener handles retry messages for the Pulsar transport while delegating other transports to Symfony's original listener.

Original license: https://github.com/symfony/messenger/blob/6.4/LICENSE

## Pulsar PHP Client

- **Project:** ikilobyte/pulsar-client-php
- **Source:** https://github.com/ikilobyte/pulsar-client-php
- **License:** MIT
- **Adapted file:** `src/Transport/Connection/Consumer/Consumer.php`

The adapted consumer extends the original one and overrides its `receive()` method (copied and modified) and its `nack()` method, so that retries are published to a retry topic instead of using negative-acknowledgement redelivery.

Original license: https://github.com/ikilobyte/pulsar-client-php/blob/master/LICENSE
