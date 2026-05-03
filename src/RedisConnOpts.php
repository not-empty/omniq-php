<?php

declare(strict_types=1);

namespace Omniq;

final readonly class RedisConnOpts
{
    public function __construct(
        public ?string $host = null,
        public int $port = 6379,
        public int $db = 0,
        public ?string $username = null,
        public ?string $password = null,
        public bool $ssl = false,
        public float $timeout = 0.0,
        public float $readTimeout = 0.0,
        public ?float $connectTimeout = null,
    ) {
    }
}
