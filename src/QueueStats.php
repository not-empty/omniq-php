<?php

declare(strict_types=1);

namespace Omniq;

final readonly class QueueStats
{
    public function __construct(
        public string $queue,
        public bool $paused,
        public int $waiting,
        public int $groupWaiting,
        public int $waitingTotal,
        public int $active,
        public int $delayed,
        public int $failed,
        public int $completedKept,
        public int $groupsReady,
        public int $lastActivityMs,
        public int $lastEnqueueMs,
        public int $lastReserveMs,
        public int $lastFinishMs,
    ) {
    }
}
