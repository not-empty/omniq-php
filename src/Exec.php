<?php

declare(strict_types=1);

namespace Omniq;

use InvalidArgumentException;

final readonly class Exec
{
    public function __construct(
        private Client $client,
        private string $defaultChildId,
    ) {
    }

    public function publish(
        string $queue,
        array $payload,
        ?string $jobId = null,
        int $maxAttempts = 3,
        int $timeoutMs = 30000,
        int $backoffMs = 5000,
        int $dueMs = 0,
        ?string $gid = null,
        int $groupLimit = 0,
    ): string {
        return $this->client->publish(
            queue: $queue,
            payload: $payload,
            jobId: $jobId,
            maxAttempts: $maxAttempts,
            timeoutMs: $timeoutMs,
            backoffMs: $backoffMs,
            dueMs: $dueMs,
            gid: $gid,
            groupLimit: $groupLimit,
        );
    }

    public function pause(string $queue): string
    {
        return $this->client->pause(queue: $queue);
    }

    public function resume(string $queue): int
    {
        return $this->client->resume(queue: $queue);
    }

    public function isPaused(string $queue): bool
    {
        return $this->client->isPaused(queue: $queue);
    }

    public function childsInit(string $key, int $expected): void
    {
        $this->client->childsInit(key: $key, expected: $expected);
    }

    public function childAck(string $key, ?string $childId = null): int
    {
        $candidate = trim($childId ?? $this->defaultChildId);

        if ($candidate === '') {
            throw new InvalidArgumentException('child_id is required (or provide default_child_id)');
        }

        return $this->client->childAck(key: $key, childId: $candidate);
    }
}
