# Third-Party Notices

This project, `almt-labs/pulsar-messenger-bundle`, incorporates modified source code from the project listed below. The original authors retain copyright in their respective contributions.

These notices apply to source code incorporated into this repository, not to every Composer dependency installed separately.

## Pulsar PHP Client

- **Project:** ikilobyte/pulsar-client-php
- **Source:** https://github.com/ikilobyte/pulsar-client-php
- **License:** MIT
- **Adapted file:** `src/Transport/Connection/Consumer/Consumer.php`

The adapted consumer extends the original one and overrides its `receive()` method (copied and modified) and its `nack()` method, so that retries are published to a retry topic instead of using negative-acknowledgement redelivery.

Original license: https://github.com/ikilobyte/pulsar-client-php/blob/master/LICENSE
