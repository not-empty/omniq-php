<?php

declare(strict_types=1);

namespace Omniq;

use InvalidArgumentException;

final class QueueMonitorCore
{
    private const MAX_LIST_LIMIT = 25;
    private const MAX_GROUP_LIMIT = 500;
    private const QUEUE_SCAN_MATCH = '*:stats';

    private Transport $redis;

    public function __construct(Client $client)
    {
        $this->redis = $client->ops()->transport;
    }

    /** @return list<string> */
    public function scanQueues(): array
    {
        try {
            $keys = $this->redis->scanKeys(self::QUEUE_SCAN_MATCH);
        } catch (\Throwable) {
            return [];
        }

        $names = [];
        foreach ($keys as $key) {
            if (!str_ends_with($key, ':stats')) {
                continue;
            }

            $base = substr($key, 0, -strlen(':stats'));
            $normalized = self::normalizeQueueName($base);
            if ($normalized === '') {
                continue;
            }

            try {
                $names[$normalized] = Helper::validateQueueName($normalized);
            } catch (\Throwable) {
            }
        }

        $names = array_values($names);
        sort($names);

        return $names;
    }

    public function stats(string $queue): QueueStats
    {
        $base = Helper::queueBase($queue);

        try {
            $statsMap = $this->decodeHash($this->redis->hgetall($base . ':stats'));
        } catch (\Throwable) {
            $statsMap = [];
        }

        try {
            $paused = $this->redis->exists($base . ':paused') === 1;
        } catch (\Throwable) {
            $paused = false;
        }

        $waiting = self::toInt($statsMap['waiting'] ?? null);
        $groupWaiting = self::toInt($statsMap['group_waiting'] ?? null);
        $waitingTotal = self::toInt($statsMap['waiting_total'] ?? null);

        if ($waitingTotal <= 0 && ($waiting > 0 || $groupWaiting > 0)) {
            $waitingTotal = $waiting + $groupWaiting;
        }

        return new QueueStats(
            queue: self::normalizeQueueName($queue),
            paused: $paused,
            waiting: $waiting,
            groupWaiting: $groupWaiting,
            waitingTotal: $waitingTotal,
            active: self::toInt($statsMap['active'] ?? null),
            delayed: self::toInt($statsMap['delayed'] ?? null),
            failed: self::toInt($statsMap['failed'] ?? null),
            completedKept: self::toInt($statsMap['completed_kept'] ?? null),
            groupsReady: self::toInt($statsMap['groups_ready'] ?? null),
            lastActivityMs: self::toInt($statsMap['last_activity_ms'] ?? null),
            lastEnqueueMs: self::toInt($statsMap['last_enqueue_ms'] ?? null),
            lastReserveMs: self::toInt($statsMap['last_reserve_ms'] ?? null),
            lastFinishMs: self::toInt($statsMap['last_finish_ms'] ?? null),
        );
    }

    /** @param iterable<string>|null $queues
     *  @return list<QueueStats>
     */
    public function statsMany(iterable|null $queues = null): array
    {
        if ($queues === null) {
            $target = $this->scanQueues();
        } else {
            $target = iterator_to_array((function () use ($queues): \Generator {
                foreach ($queues as $queue) {
                    yield $queue;
                }
            })(), false);
        }

        $items = [];
        foreach ($target as $queue) {
            $items[] = $this->stats($queue);
        }

        return $items;
    }

    /** @return list<string> */
    public function groupsReady(string $queue, int $offset = 0, int $limit = 200): array
    {
        return array_map(
            static fn(GroupReady $item): string => $item->gid,
            $this->groupsReadyWithScores($queue, $offset, $limit),
        );
    }

    /** @return list<GroupReady> */
    public function groupsReadyWithScores(string $queue, int $offset = 0, int $limit = 200): array
    {
        $base = Helper::queueBase($queue);
        $offset = max(0, $offset);
        $limit = self::clampGroupLimit($limit);

        try {
            $rows = $this->redis->zrangeWithScores($base . ':groups:ready', $offset, $offset + $limit - 1);
        } catch (\Throwable) {
            return [];
        }

        $items = [];
        foreach ($rows as $gid => $score) {
            if ($gid === '') {
                continue;
            }

            $items[] = new GroupReady($gid, self::toInt($score));
        }

        return $items;
    }

    /** @param list<string> $gids
     *  @return list<GroupStatus>
     */
    public function groupStatus(string $queue, array $gids, int $defaultLimit = 1): array
    {
        $base = Helper::queueBase($queue);
        $defaultLimit = max(1, $defaultLimit);

        $normalized = [];
        foreach ($gids as $gid) {
            $gid = Helper::asString($gid);
            if ($gid !== '') {
                $normalized[] = $gid;
            }
        }
        $normalized = array_slice($normalized, 0, self::MAX_GROUP_LIMIT);

        $items = [];
        foreach ($normalized as $gid) {
            try {
                $inflight = self::toInt($this->redis->get($base . ':g:' . $gid . ':inflight'));
            } catch (\Throwable) {
                $inflight = 0;
            }

            try {
                $rawLimit = self::toInt($this->redis->get($base . ':g:' . $gid . ':limit'));
            } catch (\Throwable) {
                $rawLimit = 0;
            }

            try {
                $waitingCount = $this->redis->llen($base . ':g:' . $gid . ':wait');
            } catch (\Throwable) {
                $waitingCount = 0;
            }

            if ($rawLimit > 0) {
                $limit = $rawLimit;
            } else {
                $limit = $defaultLimit;
            }

            $items[] = new GroupStatus(
                gid: $gid,
                inflight: $inflight,
                limit: $limit,
                ready: $this->isGroupReady($base, $gid),
                waitingCount: $waitingCount,
            );
        }

        return $items;
    }

    /** @return list<LaneJob> */
    public function lanePage(string $queue, string $lane, int $offset = 0, int $limit = 25, bool $reverse = false): array
    {
        $base = Helper::queueBase($queue);
        $offset = max(0, $offset);
        $limit = self::clampListLimit($limit);
        $key = $base . ':idx:' . $lane;

        try {
            $rows = $reverse
                ? $this->redis->zrevrangeWithScores($key, $offset, $offset + $limit - 1)
                : $this->redis->zrangeWithScores($key, $offset, $offset + $limit - 1);
        } catch (\Throwable) {
            return [];
        }

        $items = [];
        foreach ($rows as $jobId => $score) {
            $jobId = Helper::asString($jobId);
            if ($jobId === '') {
                continue;
            }

            $map = $this->readJobMap($base, $jobId);
            if ($map === null) {
                continue;
            }

            $items[] = $this->laneJobFromMap($lane, $jobId, self::toInt($score), $map);
        }

        return $items;
    }

    public function getJob(string $queue, string $jobId): JobInfo|null
    {
        $base = Helper::queueBase($queue);
        $jobId = Helper::asString($jobId);
        if ($jobId === '') {
            return null;
        }

        $map = $this->readJobMap($base, $jobId);
        if ($map === null) {
            return null;
        }

        return $this->jobInfoFromMap($jobId, $map);
    }

    /** @param iterable<string> $jobIds
     *  @return list<LaneJob>
     */
    public function findJobs(string $queue, string $lane, iterable $jobIds): array
    {
        $base = Helper::queueBase($queue);
        $idxKey = $base . ':idx:' . $lane;
        $items = [];

        foreach ($jobIds as $rawJobId) {
            $jobId = Helper::asString($rawJobId);
            if ($jobId === '') {
                continue;
            }

            try {
                $score = $this->redis->zscore($idxKey, $jobId);
            } catch (\Throwable) {
                $score = null;
            }

            if ($score === null) {
                continue;
            }

            $map = $this->readJobMap($base, $jobId);
            if ($map === null) {
                continue;
            }

            $items[] = $this->laneJobFromMap($lane, $jobId, self::toInt($score), $map);
        }

        return $items;
    }

    public function overview(string $queue, int $samplesPerLane = 10): QueueOverview
    {
        $samplesPerLane = self::clampListLimit($samplesPerLane);

        return new QueueOverview(
            stats: $this->stats($queue),
            readyGroups: $this->groupsReadyWithScores($queue, 0, $samplesPerLane),
            active: $this->lanePage($queue, 'active', 0, $samplesPerLane),
            delayed: $this->lanePage($queue, 'delayed', 0, $samplesPerLane),
            failed: $this->lanePage($queue, 'failed', 0, $samplesPerLane),
            completed: $this->lanePage($queue, 'completed', 0, $samplesPerLane),
        );
    }

    private static function toInt(mixed $value, int $default = 0): int
    {
        $string = Helper::asString($value);
        if ($string === '') {
            return $default;
        }

        if (is_numeric($string)) {
            return (int) floor((float) $string);
        }

        return $default;
    }

    private static function normalizeQueueName(string $baseOrQueue): string
    {
        $value = trim($baseOrQueue);
        if (str_starts_with($value, '{') && str_ends_with($value, '}')) {
            return substr($value, 1, -1);
        }

        return $value;
    }

    /** @param array<string, mixed> $raw
     *  @return array<string, mixed>
     */
    private function decodeHash(array $raw): array
    {
        $decoded = [];
        foreach ($raw as $key => $value) {
            $decoded[Helper::asString($key)] = $value;
        }

        return $decoded;
    }

    private static function clampListLimit(int $limit): int
    {
        return max(1, min($limit, self::MAX_LIST_LIMIT));
    }

    private static function clampGroupLimit(int $limit): int
    {
        return max(1, min($limit, self::MAX_GROUP_LIMIT));
    }

    /** @return array<string, mixed>|null */
    private function readJobMap(string $base, string $jobId): array|null
    {
        $key = $base . ':job:' . $jobId;

        try {
            if ($this->redis->exists($key) !== 1) {
                return null;
            }

            return $this->decodeHash($this->redis->hgetall($key));
        } catch (\Throwable) {
            return null;
        }
    }

    private function isGroupReady(string $base, string $gid): bool
    {
        try {
            return $this->redis->zscore($base . ':groups:ready', $gid) !== null;
        } catch (\Throwable) {
            return false;
        }
    }

    /** @param array<string, mixed> $map */
    private function jobInfoFromMap(string $jobId, array $map): JobInfo
    {
        return new JobInfo(
            jobId: $jobId,
            state: Helper::asString($map['state'] ?? null),
            gid: Helper::asString($map['gid'] ?? null),
            attempt: self::toInt($map['attempt'] ?? null),
            maxAttempts: self::toInt($map['max_attempts'] ?? null),
            timeoutMs: self::toInt($map['timeout_ms'] ?? null),
            backoffMs: self::toInt($map['backoff_ms'] ?? null),
            leaseToken: Helper::asString($map['lease_token'] ?? null),
            lockUntilMs: self::toInt($map['lock_until_ms'] ?? null),
            dueMs: self::toInt($map['due_ms'] ?? null),
            payload: Helper::asString($map['payload'] ?? null),
            lastError: Helper::asString($map['last_error'] ?? null),
            lastErrorMs: self::toInt($map['last_error_ms'] ?? null),
            createdMs: self::toInt($map['created_ms'] ?? null),
            updatedMs: self::toInt($map['updated_ms'] ?? null),
            queuedMs: self::toInt($map['queued_ms'] ?? null),
            firstStartedMs: self::toInt($map['first_started_ms'] ?? null),
            lastStartedMs: self::toInt($map['last_started_ms'] ?? null),
            completedMs: self::toInt($map['completed_ms'] ?? null),
            failedMs: self::toInt($map['failed_ms'] ?? null),
        );
    }

    /** @param array<string, mixed> $map */
    private function laneJobFromMap(string $lane, string $jobId, int $idxScoreMs, array $map): LaneJob
    {
        return new LaneJob(
            lane: $lane,
            jobId: $jobId,
            idxScoreMs: $idxScoreMs,
            state: Helper::asString($map['state'] ?? null),
            gid: Helper::asString($map['gid'] ?? null),
            attempt: self::toInt($map['attempt'] ?? null),
            maxAttempts: self::toInt($map['max_attempts'] ?? null),
            dueMs: self::toInt($map['due_ms'] ?? null),
            lockUntilMs: self::toInt($map['lock_until_ms'] ?? null),
            queuedMs: self::toInt($map['queued_ms'] ?? null),
            firstStartedMs: self::toInt($map['first_started_ms'] ?? null),
            lastStartedMs: self::toInt($map['last_started_ms'] ?? null),
            completedMs: self::toInt($map['completed_ms'] ?? null),
            failedMs: self::toInt($map['failed_ms'] ?? null),
            updatedMs: self::toInt($map['updated_ms'] ?? null),
            lastError: Helper::asString($map['last_error'] ?? null),
        );
    }
}
