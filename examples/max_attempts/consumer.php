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
    queue: 'max-attempts',
    handler: static function (JobCtx $ctx): void {
        $isLastAttempt = $ctx->attempt >= $ctx->maxAttempts;
        if ($isLastAttempt) {
            $lastAttemptText = 'true';
        } else {
            $lastAttemptText = 'false';
        }

        echo sprintf(
            '[max_attempts] job_id=%s attempt=%d/%d last_attempt=%s',
            $ctx->jobId,
            $ctx->attempt,
            $ctx->maxAttempts,
            $lastAttemptText
        ) . PHP_EOL;

        if (!$isLastAttempt) {
            echo '[max_attempts] Failing on purpose to force a retry.' . PHP_EOL;
            throw new RuntimeException('Intentional failure before the last attempt');
        }

        echo '[max_attempts] Last attempt reached. Finishing successfully.' . PHP_EOL;
        sleep(1);
    },
    verbose: true,
    drain: false,
);
