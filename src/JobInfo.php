<?php

declare(strict_types=1);

namespace Omniq;

final readonly class JobInfo
{
    public function __construct(
        public string $jobId,
        public string $state,
        public string $gid,
        public int $attempt,
        public int $maxAttempts,
        public int $timeoutMs,
        public int $backoffMs,
        public string $leaseToken,
        public int $lockUntilMs,
        public int $dueMs,
        public string $payload,
        public string $lastError,
        public int $lastErrorMs,
        public int $createdMs,
        public int $updatedMs,
        public int $queuedMs,
        public int $firstStartedMs,
        public int $lastStartedMs,
        public int $completedMs,
        public int $failedMs,
    ) {
    }
}
