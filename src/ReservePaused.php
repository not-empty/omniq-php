<?php

declare(strict_types=1);

namespace Omniq;

final readonly class ReservePaused
{
    public function __construct(
        public string $status = 'PAUSED',
    ) {
    }
}
