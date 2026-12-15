# Contributing

The bundle is at the root of the repository: its code is in `src/`, its service definitions in `config/` and its
tests in `tests/`.

`tests/App/` holds a small Symfony 6.4 application that registers the bundle. The functional tests boot it, and
`bin/console` runs it, so you can try the transport by hand: it has a demo message (`SendPasswordResetEmail`), its
handler, and the `app:publish-send-password-reset-email` command, which dispatches it.

The tests don't use the demo (they use `tests/Support/Fixture/TestMessage`), so you can change its handler freely.
Its config is in `tests/App/config/`, with the transports in `tests/App/config/packages/messenger.yaml`. Its project
dir is the repository root, so the `.env` files and `var/` are there.

Only `src/`, `config/`, `composer.json`, `README.md`, `LICENSE` and `THIRD_PARTY_NOTICES.md` reach the projects
that install the bundle: `.gitattributes` leaves everything else out of the Composer download. The packages only the
tests and the test app need (FrameworkBundle, PHPUnit…) are in `require-dev`.

[`AGENTS.md`](AGENTS.md) describes the architecture and the design decisions (lazy connections, the retry topics,
the forked consumer) in detail. Read it before changing the transport.

## 1. Setup

Everything runs in Docker. You need Docker with Compose and GNU Make.

```bash
make deploy
```

This builds the PHP image, installs the Composer packages, clears the cache, starts the stack and creates the Pulsar
tenants and namespaces. The stack in `docker/development/compose.yml` has five services:

- `app`: PHP 8.2 CLI with the Symfony CLI, Composer, Xdebug and zstd. The container runs with your user and group IDs,
  so the files it writes belong to you.
- `pulsar`: a standalone Pulsar with JWT authentication, on `127.0.0.1:6650`, and with TLS too on `127.0.0.1:6651`. The
  TLS port requires a client certificate. The demo uses it.
- `certs`: runs before `pulsar` and creates the missing self-signed certificates in the stack's `tls` volume, then
  exits. `pulsar` and `app` mount it at `/tls`.
- `dekaf`: a web UI for Pulsar, on <http://localhost:8090>.
- `pulsar-provision`: waits for `pulsar` to be healthy, creates the missing tenants and namespaces set in `TENANTS` and
  `NAMESPACES` in `.env.dev`, then exits. `make up` starts it.

The development stack reads `.env`, `.env.dev` and `.env.local`; the test stack reads `.env`, `.env.test` and
`.env.test.local`. Each has its own secret key and JWTs, for its local broker only.

`make help` lists every target. The ones you'll use most:

| Command | What it does |
|---|---|
| `make deploy` | Build the image, reinstall the packages, clear the cache, start the stack, provision Pulsar |
| `make up` / `make down` | Start or stop the stack |
| `make test` | Run the test suites (see [Tests](#2-tests)) |
| `make composer cmd="..."` | Run Composer |
| `make console cmd="..."` | Run Symfony console |
| `make pulsar-admin cmd="..."` | Run `pulsar-admin`, already authenticated |
| `make pulsar-reset` | Delete the Pulsar data and provision it again |

To try the transport, publish messages, then consume them.

Publish a message. The email address is optional (`messenger.pulsar@almt-labs.gov` by default):

```bash
make console cmd="app:publish-send-password-reset-email user@example.com -vvv"
```

The publish command also has options to try other scenarios:

| Option | What it does |
|---|---|
| `--amount` (`-a`) | Publish this many messages (1 by default) |
| `--publish-sleep` (`-s`) | Sleep this many seconds after publishing each message |
| `--handler-sleep` | Make the handler sleep this many seconds on each attempt |
| `--handler-failures` | Make the first this many attempts of each message fail |
| `--handler-failure-percentage` | Chance that each attempt to handle a message fails, from 0 (never) to 100 (always) |

The two failure options can be combined. With `--handler-failures=2 --handler-failure-percentage=30`, the first
attempt and retry #1 always fail, and each later retry fails 30% of the time. The handler gets the retry count from
the message's `RedeliveryStamp`, so the count holds across workers and restarts. A message retried from the failure
transport (`messenger:failed:retry`) keeps its count too: it doesn't start again from 0.

Then consume the messages:

```bash
make console cmd="messenger:consume consumer -vvv"
```

To build the image with another PHP version, set `PHP_VERSION` in `.env.local` (for example `PHP_VERSION=8.4`) and
run `make build service=app`.

## 2. Tests

| Suite | Needs a broker | Command |
|---|---|---|
| `unit` | no | `make test suite=unit` |
| `integration` | yes | `make test suite=integration` |
| `functional` | yes | `make test suite=functional` |

Run all three with `make test`. Other options: `target=path/to/Test.php`, `filter='regex'` and `opt="..."` (any
PHPUnit option).

`make test` runs on its own stack, `docker/test/compose.yml`, so the development stack can stay up. It has its own
certificates, in its own `tls` volume, which its `certs` service creates the same way as the development one. Its Pulsar
has the settings the tests need and no data volume: each run starts an empty broker and removes it at the end. The
broker's logs of the last run are in `var/log/pulsar-test.log`. The unit tests alone don't start Pulsar. Run
`make test` only once at a time: a second run removes the broker of the first.

- **Unit** tests one class, with the Pulsar client mocked. `tests/Unit/` mirrors `src/`.
- **Integration** tests `PulsarSender`, `PulsarReceiver` and `PulsarRetrySender` against the broker, built directly
  from their factories and an options array. Most transport behaviour belongs here.
- **Functional** tests the transport through the test application: the message bus, `messenger:consume`, and the
  config in `tests/App/config/packages/messenger.yaml`. Keep this suite small.

In the integration and functional tests, one side goes through the bundle and the other side uses the raw Pulsar
client (`tests/Support/PulsarTestClient`), never the other half of the transport. Otherwise a bug in the sender and a
matching bug in the receiver could hide each other. `AGENTS.md` has the details.

## 3. Code quality

| Command | What it does |
|---|---|
| `make lint` | `make cs-fixer` and `make stan` |
| `make cs-fixer` / `make cs-fixer-fix` | PHP-CS-Fixer: check the code style (with a diff) / fix it |
| `make stan` / `make stan-fix` | PHPStan, level 10: analyse / fix what it can (experimental) |
| `make requirements` | Check the Composer platform and Symfony requirements |
| `make security` | Composer audit, Symfony security check and a Trivy scan |
| `make check` | All of the above, and the tests |

Code style:

- Lines are at most 120 characters (`.editorconfig`).
- `src/Transport/Connection/Consumer/Consumer.php` is a fork of the client library's
  consumer: it extends it and overrides only `receive()` and `nack()`. Keep it as close to upstream as possible,
  update the list of changes in its docblock when you edit it, and compare upstream's `receive()` with the override
  when you update the client library.

## 4. Debugging with Xdebug

Xdebug is installed in the image. Every `make` target runs with `XDEBUG_MODE=debug` (from `.env.dev`), and
`make test` uses `debug,coverage`.

Every PHP process tries to connect to your IDE on port 9003. To step through the code, start listening in your IDE;
when it isn't listening, the script runs normally:

- VS Code: use the "Listen for Xdebug (Docker)" configuration in `.vscode/launch.json` (requires the PHP Debug
  extension).
- PhpStorm: in Settings > PHP > Servers, create a server named `messenger-pulsar` (the `PHP_IDE_CONFIG` value in
  `docker/development/compose.yml`) with path mappings enabled, mapping the project root to `/app`.

Xdebug slows PHP down. To turn it off for one command, pass `XDEBUG_MODE=off` to make (for example
`make lint XDEBUG_MODE=off`); to turn it off by default, set `XDEBUG_MODE=off` in `.env.local`. A shell environment
variable doesn't work, because the values from the env files win.

## 5. Continuous integration

`.github/workflows/ci.yml` runs on pushes to the version branches (`1.x`, `2.x`) and on pull requests. It uses the
same Makefile targets as above, so a change that passes `make check` locally should pass in CI.

- **Tests**: the three suites, on PHP 8.2 to 8.5 and Pulsar 4.0 and 3.3. Each job builds the app image with its PHP
  version.
- **Checks**: requirements, PHP-CS-Fixer, PHPStan and the security checks, on the PHP version of `.env`.

## 6. Commits and pull requests

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`,
  `refactor:`, `test:`, `docs:`, `ci:`, `chore:`. Explain in the body why the change is needed. Mark a breaking
  change to the transport options or behaviour with a `BREAKING CHANGE:` footer.
- Add or update tests with every change to the bundle, in the suite that answers the question the change raises.
- Update `AGENTS.md` when you change the architecture, and `README.md` when you change an option or a user-visible
  behaviour.
- Run `make check` before opening a pull request.
