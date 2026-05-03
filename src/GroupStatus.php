<?php

declare(strict_types=1);

namespace Omniq;

final readonly class GroupStatus
{
    public function __construct(
        public string $gid,
        public int $inflight,
        public int $limit,
        public bool $ready,
        public int $waitingCount,
    ) {
    }
}
