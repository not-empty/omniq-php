<?php

declare(strict_types=1);

namespace Omniq;

final readonly class BatchResultItem
{
    public function __construct(
        public string $jobId,
        public string $status,
        public ?string $reason = null,
    ) {
    }
}
