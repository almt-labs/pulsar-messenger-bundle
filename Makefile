SHELL := /bin/bash
.SILENT:
# The values are for make itself (e.g. PULSAR_ADMIN_TOKEN in pulsar-admin). Docker Compose reads the env files of each
# stack itself (DOCKER_COMPOSE, DOCKER_COMPOSE_TEST), and an exported variable would win over them, so only the
# variables below are exported: a command-line variable (e.g. XDEBUG_MODE=off) is exported too, so it wins.
-include .env
-include .env.dev
-include .env.local
export XDEBUG_MODE

export HOST_UID:=$(shell id --user)
export HOST_USER:=$(shell id --user --name)
export HOST_GID:=$(shell id --group)
export HOST_GROUP:=$(shell id --group --name)

COLOR_RESET := $(shell tput sgr0)
COLOR_ITEM := $(shell tput setaf 2)
COLOR_VAL := $(shell tput setaf 4)
COLOR_SESSION := $(shell tput setaf 208)
COLOR_DEFAULT_VAL := $(shell tput setaf 130)

CMAKE := $(MAKE) --no-print-directory

SERVICE_APP=app
SERVICE_PULSAR=pulsar
SERVICE_DEKAF=dekaf

DOCKER_COMPOSE=docker compose --file docker/development/compose.yml --env-file .env --env-file .env.dev \
	$(if $(wildcard .env.local),--env-file .env.local)
DOCKER_COMPOSE_TEST=docker compose --file docker/test/compose.yml --env-file .env --env-file .env.test \
	$(if $(wildcard .env.test.local),--env-file .env.test.local)

TEST_PULSAR_LOG=var/log/pulsar-test.log

.PHONY: help

help:
	@echo '${COLOR_SESSION}Getting started to use the application:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}1. Execute:${COLOR_RESET} make deploy'
	@echo '     Build the Docker images, install the Composer packages, clear the Symfony cache, start Pulsar and Dekaf, and provision the Pulsar tenants and namespaces.'
	@echo '  ${COLOR_ITEM}2. Execute:${COLOR_RESET} make check'
	@echo '     Check the platform requirements, run the linters (PHPCSFixer and PHPStan) and the security scans to confirm the environment is ready.'
	@echo ''
	@echo '${COLOR_SESSION}Using the targets:${COLOR_RESET}'
	@echo '  make TARGET [OPTIONS]'
	@echo ''
	@echo '  ${COLOR_ITEM}help${COLOR_RESET}                   Display this help message'
	@echo ''
	@echo '${COLOR_SESSION}Docker targets:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}build${COLOR_RESET}                  Build docker image'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: all services will be executed]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}options=${COLOR_VAL}VAL${COLOR_RESET} (optional)'
	@echo ''
	@echo '  ${COLOR_ITEM}rebuild${COLOR_RESET}                Rebuild docker image without cache'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: all services will be executed]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}options=${COLOR_VAL}VAL${COLOR_RESET} (optional)'
	@echo ''
	@echo '  ${COLOR_ITEM}up${COLOR_RESET}                     Start the application'
	@echo ''
	@echo '  ${COLOR_ITEM}down${COLOR_RESET}                   Stop the application'
	@echo ''
	@echo '  ${COLOR_ITEM}run${COLOR_RESET}                    Execute the command in a new service container'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: $(SERVICE_APP)]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (mandatory)'
	@echo ''
	@echo '  ${COLOR_ITEM}exec${COLOR_RESET}                   Execute the command in the current service container'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: $(SERVICE_APP)]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (mandatory)'
	@echo ''
	@echo '  ${COLOR_ITEM}bash${COLOR_RESET}                   Execute the command in a new service container using bash as command-line'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: $(SERVICE_APP)]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: the prompt will be executed]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}shell${COLOR_RESET}                  Execute the command in a new service container using shell as command-line'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: $(SERVICE_APP)]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: the prompt will be executed]${COLOR_RESET}'
	@echo ''
	@echo "  ${COLOR_ITEM}log${COLOR_RESET}                    Display the service's logs"
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}service=${COLOR_VAL}VAL${COLOR_RESET} (optional) ${COLOR_DEFAULT_VAL}[default: all services will be executed]${COLOR_RESET}'
	@echo ''
	@echo '${COLOR_SESSION}Compound targets:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}deploy${COLOR_RESET}                 Build the Docker images, refresh the dependencies and the cache, start the containers and provision Pulsar'
	@echo ''
	@echo '  ${COLOR_ITEM}refresh${COLOR_RESET}                Reinstall the Composer packages and rebuild the Symfony cache'
	@echo ''
	@echo '${COLOR_SESSION}Pulsar targets:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}pulsar${COLOR_RESET}                 Run pulsar commands'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (optional) ${COLOR_DEFAULT_VAL}[default: list]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}pulsar-admin${COLOR_RESET}           Run pulsar-admin commands'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (optional) ${COLOR_DEFAULT_VAL}[default: --help]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}pulsar-create-token${COLOR_RESET}    Create a new token'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}subject=${COLOR_VAL}VAL${COLOR_RESET}     (mandatory) Subject for the token'
	@echo ''
	@echo '  ${COLOR_ITEM}pulsar-reset${COLOR_RESET}           Remove the Pulsar data volume, restart the containers and provision Pulsar again'
	@echo ''
	@echo '${COLOR_SESSION}App targets:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}symfony${COLOR_RESET}                Run Symfony CLI'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (optional) ${COLOR_DEFAULT_VAL}[default: overview of common commands]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}php${COLOR_RESET}                    Run PHP'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (mandatory)'
	@echo ''
	@echo '  ${COLOR_ITEM}composer${COLOR_RESET}               Run Composer'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (optional) ${COLOR_DEFAULT_VAL}[default: list]${COLOR_RESET}'
	@echo ''
	@echo "  ${COLOR_ITEM}console${COLOR_RESET}                Run Symfony's console"
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}     (optional) ${COLOR_DEFAULT_VAL}[default: list]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}dependency${COLOR_RESET}             Install Composer packages'
	@echo ''
	@echo '  ${COLOR_ITEM}cache${COLOR_RESET}                  Rebuild Symfony cache'
	@echo ''
	@echo '  ${COLOR_ITEM}dump-reference${COLOR_RESET}         Print the reference of the Pulsar transport options, in color (needs pygmentize)'
	@echo ''
	@echo '${COLOR_SESSION}Quality targets:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}requirements${COLOR_RESET}           Check the Composer platform requirements and the Symfony requirements'
	@echo ''
	@echo '  ${COLOR_ITEM}cs-fixer${COLOR_RESET}               Run PHPCSFixer without changing files, and show the diff of what it would fix'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}cmd=${COLOR_VAL}VAL${COLOR_RESET}      (values: any cs fixer command and options) (optional) ${COLOR_DEFAULT_VAL}[default: check]${COLOR_RESET}'
	@echo ''
	@echo '  ${COLOR_ITEM}cs-fixer-fix${COLOR_RESET}           Run PHPCSFixer and fix the files'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}opt=${COLOR_VAL}VAL${COLOR_RESET}      (values: any cs fixer options) (optional)'
	@echo ''
	@echo '  ${COLOR_ITEM}stan${COLOR_RESET}                   Run PHPStan analysis'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}opt=${COLOR_VAL}VAL${COLOR_RESET}      (values: any phpstan analyse options) (optional)'
	@echo ''
	@echo '  ${COLOR_ITEM}stan-fix${COLOR_RESET}               Run PHPStan analysis and fix the auto-fixable errors (experimental)'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}opt=${COLOR_VAL}VAL${COLOR_RESET}      (values: any phpstan analyse options) (optional)'
	@echo ''
	@echo '  ${COLOR_ITEM}security${COLOR_RESET}               Run Composer audit, Symfony security check and Trivy security scan on the application filesystem'
	@echo ''
	@echo '  ${COLOR_ITEM}lint${COLOR_RESET}                   Run PHPCSFixer check and PHPStan analysis'
	@echo ''
	@echo '  ${COLOR_ITEM}check${COLOR_RESET}                  Run requirements, lint, security and test'
	@echo ''
	@echo '  ${COLOR_ITEM}test${COLOR_RESET}                   Run the tests on their own Pulsar broker, started empty for each run and removed at the end (the unit tests run without it)'
	@echo '                           Options:'
	@echo '                             ${COLOR_ITEM}target=${COLOR_VAL}VAL${COLOR_RESET}  The folder or file to be tested (optional) ${COLOR_DEFAULT_VAL}[default: all test suites]${COLOR_RESET}'
	@echo '                             ${COLOR_ITEM}suite=${COLOR_VAL}VAL${COLOR_RESET}   The test suite to be executed (values: unit, integration, functional, or several separated by commas) (optional)'
	@echo '                             ${COLOR_ITEM}filter=${COLOR_VAL}VAL${COLOR_RESET}  The regex of the tests to be executed, quoted for the shell (optional)'
	@echo '                             ${COLOR_ITEM}opt=${COLOR_VAL}VAL${COLOR_RESET}     (values: any phpunit options) (optional)'
	@echo ''
	@echo '${COLOR_SESSION}Environment:${COLOR_RESET}'
	@echo '  ${COLOR_ITEM}app_env${COLOR_RESET}                $(APP_ENV)'
	@echo '  ${COLOR_ITEM}user${COLOR_RESET}                   $(HOST_USER)(uid=$(HOST_UID))'
	@echo '  ${COLOR_ITEM}group${COLOR_RESET}                  $(HOST_GROUP)(gid=$(HOST_GID))'


# Docker targets
.PHONY: build rebuild up down run exec bash shell log

build:
	DOCKER_BUILDKIT=1 $(DOCKER_COMPOSE) build $(options) $(if $(service),$(service),)

rebuild:
	$(CMAKE) build options="--no-cache $(options)"

up:
	$(DOCKER_COMPOSE) up --detach

down:
	$(DOCKER_COMPOSE) down

run:
	$(DOCKER_COMPOSE) run --rm $(if $(service),$(service),$(SERVICE_APP)) $(cmd)

exec:
	$(DOCKER_COMPOSE) exec $(if $(service),$(service),$(SERVICE_APP)) $(cmd)

bash:
	$(CMAKE) run cmd="/bin/bash $(cmd)"

shell:
	$(CMAKE) run cmd="/bin/sh $(cmd)"

log:
	$(DOCKER_COMPOSE) logs $(service)

# Compound targets:
.PHONY: deploy refresh

deploy:
	$(CMAKE) build
	$(CMAKE) refresh
	$(CMAKE) up

refresh:
	$(CMAKE) dependency
	$(CMAKE) cache

# Pulsar targets:
.PHONY: pulsar pulsar-admin pulsar-create-token pulsar-reset

pulsar:
	$(CMAKE) exec service=${SERVICE_PULSAR} cmd="bin/pulsar ${cmd}"

pulsar-admin:
	$(CMAKE) exec service=${SERVICE_PULSAR} cmd="bin/pulsar-admin --auth-plugin org.apache.pulsar.client.impl.auth.AuthenticationToken --auth-params "token:${PULSAR_ADMIN_TOKEN}" $(if $(cmd),$(cmd),--help)"

pulsar-create-token:
	$(CMAKE) pulsar cmd="tokens create --secret-key '${PULSAR_SECRECT_KEY}' $(if $(subject),--subject ${subject})"

pulsar-reset:
	$(CMAKE) down
	docker volume rm pulsar_data
	$(CMAKE) up

# App targets:
.PHONY: symfony php composer console dependency cache dump-reference

symfony:
	$(CMAKE) run cmd="symfony $(cmd)"

php:
	$(CMAKE) symfony cmd="php $(cmd)"

composer:
	$(CMAKE) symfony cmd="composer $(cmd)"

console:
	$(CMAKE) symfony cmd="console $(cmd)"

dependency:
	@rm --force --recursive --verbose vendor/
	$(CMAKE) composer cmd="install --no-interaction -vvv"

cache:
	$(CMAKE) console cmd="cache:clear --env=${APP_ENV} --no-interaction"

dump-reference:
	$(CMAKE) console cmd="almt-labs:pulsar:config:dump-reference" 2>/dev/null | pygmentize -l yaml

# Quality targets:
.PHONY: requirements cs-fixer cs-fixer-fix stan stan-fix lint security check test

requirements:
	$(CMAKE) composer cmd="check-platform-reqs"
	$(CMAKE) symfony cmd="local:check:requirements"

cs-fixer:
	$(CMAKE) php cmd="vendor/bin/php-cs-fixer -vvv $(if $(cmd),$(cmd),check --diff)"

cs-fixer-fix:
	$(CMAKE) cs-fixer cmd="fix $(opt)"

stan:
	$(CMAKE) php cmd="vendor/bin/phpstan -vvv analyse $(opt)"

stan-fix:
	$(CMAKE) stan opt="--fix $(opt)"

lint:
	$(CMAKE) cs-fixer
	$(CMAKE) stan

security:
	$(CMAKE) composer cmd="audit -vvv"
	$(CMAKE) symfony cmd="local:check:security"
	@docker container run --rm --interactive -v $(CURDIR):/app --workdir=/app aquasec/trivy:latest fs /app

test: XDEBUG_MODE = debug,coverage
# The unit tests don't need the broker
test: TEST_RUN_OPTIONS = $(if $(filter-out unit,$(suite))$(if $(suite),,$(if $(filter tests/Unit%,$(target)),,broker)),,--no-deps)
test:
	compose="$(DOCKER_COMPOSE_TEST)"; \
	clean() { \
		mkdir --parents $(dir $(TEST_PULSAR_LOG)); \
		$$compose logs --no-color pulsar pulsar-provision > $(TEST_PULSAR_LOG) 2>&1; \
		$$compose down --volumes --remove-orphans > /dev/null 2>&1; \
	}; \
	$$compose down --volumes --remove-orphans > /dev/null 2>&1; \
	trap clean EXIT; \
	trap 'exit 130' INT TERM; \
	$$compose run --rm $(TEST_RUN_OPTIONS) $(SERVICE_APP) bin/phpunit $(target) $(if $(suite),--testsuite=$(suite),) $(if $(filter),--filter='$(filter)',) $(opt)

check: requirements lint security test

