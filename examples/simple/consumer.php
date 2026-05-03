<?php

declare(strict_types=1);

use Omniq\Client;
use Omniq\JobCtx;

require __DIR__ . '/../../vendor/autoload.php';

$omniq = new Client(
    host: 'omniq-redis',
    port: 6379,
);

$omniq->consume(
    queue: 'demo',
    handler: static function (JobCtx $ctx): void {
        $isLastAttempt = $ctx->attempt >= $ctx->maxAttempts;
        if ($isLastAttempt) {
            $lastAttemptText = 'true';
        } else {
            $lastAttemptText = 'false';
        }
        echo 'Last attempt? ' . $lastAttemptText . PHP_EOL;
        echo 'Waiting 2 seconds' . PHP_EOL;
        sleep(2);
        echo 'Done' . PHP_EOL;
    },
    verbose: true,
    drain: false,
);
