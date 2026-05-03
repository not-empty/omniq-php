<?php

declare(strict_types=1);

namespace Omniq;

final readonly class QueueOverview
{
    /** @param list<GroupReady> $readyGroups
     *  @param list<LaneJob> $active
     *  @param list<LaneJob> $delayed
     *  @param list<LaneJob> $failed
     *  @param list<LaneJob> $completed
     */
    public function __construct(
        public QueueStats $stats,
        public array $readyGroups,
        public array $active,
        public array $delayed,
        public array $failed,
        public array $completed,
    ) {
    }
}
