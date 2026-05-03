<?php

declare(strict_types=1);

namespace Omniq;

final readonly class LaneJob
{
    public function __construct(
        public string $lane,
        public string $jobId,
        public int $idxScoreMs,
        public string $state,
        public string $gid,
        public int $attempt,
        public int $maxAttempts,
        public int $dueMs,
        public int $lockUntilMs,
        public int $queuedMs,
        public int $firstStartedMs,
        public int $lastStartedMs,
        public int $completedMs,
        public int $failedMs,
        public int $updatedMs,
        public string $lastError,
    ) {
    }
}
