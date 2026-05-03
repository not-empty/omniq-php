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
    queue: 'pages',
    handler: static function (JobCtx $ctx): void {
        if (is_array($ctx->payload)) {
            $payload = $ctx->payload;
        } else {
            $payload = [];
        }
        $page = (int) ($payload['page'] ?? 0);
        $completionKey = (string) ($payload['completion_key'] ?? '');

        echo "[page_worker] Processing page {$page} (job_id={$ctx->jobId})" . PHP_EOL;
        usleep(1_500_000);

        $remaining = $ctx->exec->childAck($completionKey);

        echo "[page_worker] Page {$page} done. Remaining={$remaining}" . PHP_EOL;

        if ($remaining === 0) {
            echo '[page_worker] Last page finished.' . PHP_EOL;
        }
    },
    verbose: true,
    drain: false,
);
