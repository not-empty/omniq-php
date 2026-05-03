<?php

declare(strict_types=1);

namespace Omniq;

final readonly class ReserveJob
{
    public function __construct(
        public string $status,
        public string $jobId,
        public string $payload,
        public int $lockUntilMs,
        public int $attempt,
        public int $maxAttempts,
        public string $gid,
        public string $leaseToken,
    ) {
    }
}
