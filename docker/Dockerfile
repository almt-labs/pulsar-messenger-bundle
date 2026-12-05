# check=skip=InvalidDefaultArgInFrom

# Set in .env, and passed by Compose as a build arg; CI overrides it to test other PHP versions. No default, so the
# version stays in one place: a build without the arg fails, hence the skipped check above.
ARG PHP_VERSION

FROM php:${PHP_VERSION}-cli-trixie AS app_dev

RUN apt-get update -y \
    # symfony-cli
    && curl -1sLf 'https://dl.cloudsmith.io/public/symfony/stable/setup.deb.sh' | bash \
    && apt-get install -y symfony-cli \
    # composer requirements
    && apt-get install -y git unzip \
    # libraries
    && docker-php-ext-install \
    -j$(nproc) \
    bcmath \
    # xdebug, zstd (compression_type ZSTD)
    && apt-get install -y $PHPIZE_DEPS \
    && pecl install xdebug-3.5.3 zstd-0.18.0 \
    && docker-php-ext-enable xdebug zstd \
    && apt-get purge -y --auto-remove $PHPIZE_DEPS \
    # clear
    && apt-get clean \
    && rm --recursive --force --verbose /var/lib/apt/lists/* /tmp/* /var/tmp/* \
    && true

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer

COPY docker/php/conf.d/xdebug.ini /usr/local/etc/php/conf.d/zz-xdebug.ini

WORKDIR /app

# User permissions
ARG HOST_UID
ARG HOST_GID

RUN usermod -u ${HOST_UID} www-data \
    && groupmod -g ${HOST_GID} www-data \
    && chown --recursive www-data:www-data /var/www \
    && true

USER www-data:www-data
