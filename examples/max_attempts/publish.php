<?php

declare(strict_types=1);

use Omniq\Client;

require __DIR__ . '/../../vendor/autoload.php';

$omniq = new Client(
    host: 'omniq-redis',
    port: 6379,
);

$jobId = $omniq->publish(
    queue: 'max-attempts',
    payload: ['hello' => 'world'],
    maxAttempts: 3,
    backoffMs: 1000,
    timeoutMs: 30000,
);

echo 'OK ' . $jobId . PHP_EOL;
