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

## Setup

### With Docker and Make (recommended)

You need Docker with Compose and GNU Make.

```bash
make deploy
```

This builds the PHP image, installs the Composer packages, clears the cache, starts the stack and creates the Pulsar
tenants and namespaces. The stack in `docker/development/compose.yml` has three services:

- `app`: PHP 8.2 CLI with the Symfony CLI, Composer, Xdebug and zstd. The repository is mounted at `/app`, and the
  container runs with your user and group IDs, so the files it writes belong to you.
- `pulsar`: a standalone Pulsar with JWT authentication, on `127.0.0.1:6650`, and with TLS too on `127.0.0.1:6651`. The
  TLS port requires a client certificate. The demo and the tests use it. `make certs` creates the certificates in
  `docker/development/tls/`, and `make up` and `make run` call it.
- `dekaf`: a web UI for Pulsar, on <http://localhost:8090>.

The Makefile loads `.env`, `.env.dev` and `.env.local`. The JWTs and the secret key in `.env.dev` are for the local
broker only.

`make help` lists every target. The ones you'll use most:

| Command | What it does |
|---|---|
| `make deploy` | Build the image, reinstall the packages, clear the cache, start the stack, provision Pulsar |
| `make up` / `make down` | Start or stop the stack |
| `make test` | Run the test suites (see [Tests](#tests)) |
| `make composer cmd="..."` | Run Composer |
| `make console cmd="..."` | Run Symfony console |
| `make pulsar-admin cmd="..."` | Run `pulsar-admin`, already authenticated |
| `make pulsar-reset` | Delete the Pulsar data and provision it again |

To try the transport, send a message and consume it:

```bash
make console cmd="app:publish-send-password-reset-email"
make console cmd="messenger:consume consumer -vv"
```

The publish command has options to try other scenarios:

| Option | What it does |
|---|---|
| `--amount` (`-a`) | Publish this many messages (1 by default) |
| `--publish-sleep` (`-s`) | Sleep this many seconds after publishing each message |
| `--handler-failure-percentage` | Chance that each attempt to handle a message fails, from 0 (never) to 100 (always) |
| `--handler-sleep` | Make the handler sleep this many seconds on each attempt |

To build the image with another PHP version, set `PHP_VERSION` in `.env.local` (for example `PHP_VERSION=8.4`) and
run `make build service=app`.

### Without Docker

You need PHP 8.2 or later with `bcmath` (and `zstd` or `zlib` to try those compression types), Composer, and
optionally the [Symfony CLI](https://symfony.com/download) for the requirements and security checks.

```bash
composer install
```

The unit tests, PHPStan and PHP-CS-Fixer need nothing else. The integration and functional tests need a Pulsar
broker with JWT authentication: the simplest is the one from the Docker stack (`docker compose --file
docker/development/compose.yml --env-file .env --env-file .env.dev up --detach pulsar`, after `make certs` and
before `make pulsar-provision`). The test DSN in `.env.test` and the broker's advertised address both use the hostname
`pulsar`, so add it to your hosts file:

```
127.0.0.1 pulsar
```

## Tests

| Suite | Needs a broker | Command |
|---|---|---|
| `unit` | no | `make test suite=unit` |
| `integration` | yes | `make test suite=integration` |
| `functional` | yes | `make test suite=functional` |

Run all three with `make test`. Other options: `target=path/to/Test.php`, `filter='regex'` and `opt="..."` (any
PHPUnit option). Without Docker, run `vendor/bin/phpunit --testsuite unit`, and so on.

The broker suites need the `almt-labs/test` namespace with deduplication enabled, which `make pulsar-provision`
creates. Every test uses its own topics, so the suites can run again without cleaning up the broker.

- **Unit** tests one class, with the Pulsar client mocked. `tests/Unit/` mirrors `src/`.
- **Integration** tests `PulsarSender`, `PulsarReceiver` and `PulsarRetrySender` against the broker, built directly
  from their factories and an options array. Most transport behaviour belongs here.
- **Functional** tests the transport through the test application: the message bus, `messenger:consume`, and the
  config in `tests/App/config/packages/messenger.yaml`. Keep this suite small.

In the integration and functional tests, one side goes through the bundle and the other side uses the raw Pulsar
client (`tests/Support/PulsarTestClient`), never the other half of the transport. Otherwise a bug in the sender and a
matching bug in the receiver could hide each other. `AGENTS.md` has the details.

## Code quality

| Command | What it does |
|---|---|
| `make lint` | PHP-CS-Fixer (check only, with a diff) and PHPStan |
| `make cs-fixer-fix` | Fix the code style |
| `make stan` | PHPStan, level 10 |
| `make requirements` | Check the Composer platform and Symfony requirements |
| `make security` | Composer audit, Symfony security check and a Trivy scan |
| `make check` | All of the above, and the tests |

Without Docker:

```bash
php vendor/bin/php-cs-fixer check --diff
php vendor/bin/phpstan analyse
composer check-platform-reqs
symfony local:check:requirements
composer audit
symfony local:check:security
```

Code style:

- Lines are at most 120 characters (`.editorconfig`).
- `src/Transport/Connection/Consumer/Consumer.php` is a fork of the client library's
  consumer: it extends it and overrides only `receive()` and `nack()`. Keep it as close to upstream as possible,
  update the list of changes in its docblock when you edit it, and compare upstream's `receive()` with the override
  when you update the client library.

## Debugging with Xdebug

Xdebug is installed in the image. Every `make` target runs with `XDEBUG_MODE=debug` (from `.env.dev`), and
`make test` uses `debug,coverage`. Every PHP process tries to connect to your IDE on port 9003. To step through the
code, start listening in your IDE; when it isn't listening, the script runs normally.

- VS Code: use the "Listen for Xdebug (Docker)" configuration in `.vscode/launch.json` (requires the PHP Debug
  extension).
- PhpStorm: in Settings > PHP > Servers, create a server named `messenger-pulsar` (the `PHP_IDE_CONFIG` value in
  `docker/development/compose.yml`) with path mappings enabled, mapping the project root to `/app`.

Xdebug slows PHP down. To turn it off for one command, pass `XDEBUG_MODE=off` to make (for example
`make lint XDEBUG_MODE=off`); to turn it off by default, set `XDEBUG_MODE=off` in `.env.local`. A shell environment
variable doesn't work, because the values from the env files win.

## Continuous integration

`.github/workflows/ci.yml` runs on pushes to `main`, on pull requests and twice a month. It uses the same Makefile
targets as above, so a change that passes `make check` locally should pass in CI.

- **Tests**: the three suites, on PHP 8.2 to 8.5 and Pulsar 4.0 and 3.3. Each job builds the app image with its PHP
  version.
- **Checks**: requirements, PHP-CS-Fixer, PHPStan and the security checks, on the PHP version of `.env`.

## Commits and pull requests

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`,
  `refactor:`, `test:`, `docs:`, `ci:`, `chore:`. Explain in the body why the change is needed. Mark a breaking
  change to the transport options or behaviour with a `BREAKING CHANGE:` footer.
- Add or update tests with every change to the bundle, in the suite that answers the question the change raises.
- Update `AGENTS.md` when you change the architecture, and `README.md` when you change an option or a user-visible
  behaviour.
- Run `make check` before opening a pull request.
