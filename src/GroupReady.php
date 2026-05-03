<?php

declare(strict_types=1);

namespace Omniq;

final readonly class GroupReady
{
    public function __construct(
        public string $gid,
        public int $scoreMs,
    ) {
    }
}
