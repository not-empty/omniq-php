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
    queue: 'test',
    handler: static function (JobCtx $ctx): void {
        echo 'Waiting 2 seconds' . PHP_EOL;

        $isPaused = $ctx->exec->isPaused('test');
        if ($isPaused) {
            $pausedText = 'true';
        } else {
            $pausedText = 'false';
        }
        echo 'Is paused ' . $pausedText . PHP_EOL;
        sleep(2);

        echo 'Pausing' . PHP_EOL;
        $ctx->exec->pause('test');

        $isPaused = $ctx->exec->isPaused('test');
        if ($isPaused) {
            $pausedText = 'true';
        } else {
            $pausedText = 'false';
        }
        echo 'Is paused ' . $pausedText . PHP_EOL;
        sleep(2);

        echo 'Resuming' . PHP_EOL;
        $ctx->exec->resume('test');

        $isPaused = $ctx->exec->isPaused('test');
        if ($isPaused) {
            $pausedText = 'true';
        } else {
            $pausedText = 'false';
        }
        echo 'Is paused ' . $pausedText . PHP_EOL;
        sleep(2);

        echo 'Done' . PHP_EOL;
    },
    verbose: true,
    drain: false,
);
