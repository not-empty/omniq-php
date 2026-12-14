FROM php:8.3.37-cli

RUN apt-get update \
    && apt-get install -y --no-install-recommends git unzip zip \
    && docker-php-ext-install pcntl \
    && pecl install redis-6.3.0 \
    && docker-php-ext-enable redis \
    && rm -rf /var/lib/apt/lists/*

COPY --from=composer/composer:2.11.4-bin /composer /usr/bin/composer

WORKDIR /app
