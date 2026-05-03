<?php

declare(strict_types=1);

namespace Omniq;

final readonly class JobCtx
{
    public function __construct(
        public string $queue,
        public string $jobId,
        public string $payloadRaw,
        public array|string $payload,
        public int $attempt,
        public int $maxAttempts,
        public int $lockUntilMs,
        public string $leaseToken,
        public Exec $exec,
        public string $gid = '',
    ) {
    }
}
