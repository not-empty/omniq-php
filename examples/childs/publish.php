<?php

declare(strict_types=1);

use Omniq\Client;

require __DIR__ . '/../../vendor/autoload.php';

$omniq = new Client(
    host: 'omniq-redis',
    port: 6379,
);

$jobId = $omniq->publish(
    queue: 'documents',
    payload: [
        'document_id' => 'doc-123',
        'pages' => 5,
    ],
);

echo 'OK ' . $jobId . PHP_EOL;
