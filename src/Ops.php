<?php

declare(strict_types=1);

namespace Omniq;

use InvalidArgumentException;
use RedisException;
use RuntimeException;

final readonly class Ops
{
    /** @param array<string, array{sha:string, src:string}> $scripts */
    public function __construct(
        public Transport $transport,
        private array $scripts,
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
        int $nowMsOverride = 0,
        ?string $gid = null,
        int $groupLimit = 0,
    ): string {
        if (!Helper::isStructuredPayload($payload)) {
            throw new InvalidArgumentException(
                "publish(payload=...) must be a dict or list (structured JSON). Wrap strings as ['text' => '...'] or ['value' => '...']."
            );
        }

        $anchor = Helper::queueAnchor($queue);
        if ($nowMsOverride > 0) {
            $now = $nowMsOverride;
        } else {
            $now = Clock::nowMs();
        }

        if ($jobId === null) {
            $resolvedJobId = Ids::newUlid();
        } else {
            $resolvedJobId = $jobId;
        }

        $encoded = json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);

        if (!is_string($encoded)) {
            throw new RuntimeException('Failed to encode payload as JSON');
        }

        if ($gid === null) {
            $groupId = '';
        } else {
            $groupId = trim($gid);
        }

        if ($groupLimit > 0) {
            $groupLimitString = (string) $groupLimit;
        } else {
            $groupLimitString = '0';
        }

        $result = $this->evalShaWithNoscriptFallback(
            'enqueue',
            1,
            $anchor,
            $resolvedJobId,
            $encoded,
            (string) $maxAttempts,
            (string) $timeoutMs,
            (string) $backoffMs,
            (string) $now,
            (string) $dueMs,
            $groupId,
            $groupLimitString,
        );

        if (!is_array($result) || count($result) < 2) {
            throw new RuntimeException('Unexpected ENQUEUE response');
        }

        $status = Helper::asString($result[0] ?? null);
        $outId = Helper::asString($result[1] ?? null);

        if ($status !== 'OK') {
            throw new RuntimeException("ENQUEUE failed: {$status}");
        }

        return $outId;
    }

    public function pause(string $queue): string
    {
        return Helper::asString(
            $this->evalShaWithNoscriptFallback('pause', 1, Helper::queueAnchor($queue))
        );
    }

    public function resume(string $queue): int
    {
        return (int) $this->evalShaWithNoscriptFallback('resume', 1, Helper::queueAnchor($queue));
    }

    public function isPaused(string $queue): bool
    {
        return $this->transport->exists(Helper::queueBase($queue) . ':paused') === 1;
    }

    public function reserve(string $queue, int $nowMsOverride = 0): ReservePaused|ReserveJob|null
    {
        $result = $this->evalShaWithNoscriptFallback(
            'reserve',
            1,
            Helper::queueAnchor($queue),
            (string) $this->resolveNowMs($nowMsOverride),
        );

        if (!is_array($result) || count($result) < 1) {
            throw new RuntimeException('Unexpected RESERVE response');
        }

        if (($result[0] ?? null) === 'EMPTY') {
            return null;
        }

        if (($result[0] ?? null) === 'PAUSED') {
            return new ReservePaused();
        }

        if (($result[0] ?? null) !== 'JOB' || count($result) < 8) {
            throw new RuntimeException('Unexpected RESERVE response');
        }

        return new ReserveJob(
            status: 'JOB',
            jobId: Helper::asString($result[1] ?? null),
            payload: Helper::asString($result[2] ?? null),
            lockUntilMs: (int) ($result[3] ?? 0),
            attempt: (int) ($result[4] ?? 0),
            maxAttempts: (int) ($result[5] ?? 0),
            gid: Helper::asString($result[6] ?? ''),
            leaseToken: Helper::asString($result[7] ?? ''),
        );
    }

    public function heartbeat(string $queue, string $jobId, string $leaseToken, int $nowMsOverride = 0): int
    {
        $result = $this->evalShaWithNoscriptFallback(
            'heartbeat',
            1,
            Helper::queueAnchor($queue),
            $jobId,
            (string) $this->resolveNowMs($nowMsOverride),
            $leaseToken,
        );

        if (!is_array($result) || count($result) < 1) {
            throw new RuntimeException('Unexpected HEARTBEAT response');
        }

        if (($result[0] ?? null) === 'OK') {
            return (int) ($result[1] ?? 0);
        }

        if (($result[0] ?? null) === 'ERR') {
            throw new RuntimeException('HEARTBEAT failed: ' . Helper::asString($result[1] ?? 'UNKNOWN'));
        }

        throw new RuntimeException('Unexpected HEARTBEAT response');
    }

    public function ackSuccess(string $queue, string $jobId, string $leaseToken, int $nowMsOverride = 0): void
    {
        $result = $this->evalShaWithNoscriptFallback(
            'ack_success',
            1,
            Helper::queueAnchor($queue),
            $jobId,
            (string) $this->resolveNowMs($nowMsOverride),
            $leaseToken,
        );

        $this->expectOkVoid('ACK_SUCCESS', $result);
    }

    /** @return array{0:'RETRY'|'FAILED',1:?int} */
    public function ackFail(
        string $queue,
        string $jobId,
        string $leaseToken,
        ?string $error = null,
        int $nowMsOverride = 0,
    ): array {
        $args = [
            Helper::queueAnchor($queue),
            $jobId,
            (string) $this->resolveNowMs($nowMsOverride),
            $leaseToken,
        ];

        if ($error !== null && trim($error) !== '') {
            $args[] = $error;
        }

        $result = $this->evalShaWithNoscriptFallback('ack_fail', 1, ...$args);

        if (!is_array($result) || count($result) < 1) {
            throw new RuntimeException('Unexpected ACK_FAIL response');
        }

        if (($result[0] ?? null) === 'RETRY') {
            return ['RETRY', (int) ($result[1] ?? 0)];
        }

        if (($result[0] ?? null) === 'FAILED') {
            return ['FAILED', null];
        }

        if (($result[0] ?? null) === 'ERR') {
            throw new RuntimeException('ACK_FAIL failed: ' . Helper::asString($result[1] ?? 'UNKNOWN'));
        }

        throw new RuntimeException('Unexpected ACK_FAIL response');
    }

    public function promoteDelayed(string $queue, int $maxPromote = 1000, int $nowMsOverride = 0): int
    {
        $result = $this->evalShaWithNoscriptFallback(
            'promote_delayed',
            1,
            Helper::queueAnchor($queue),
            (string) $this->resolveNowMs($nowMsOverride),
            (string) $maxPromote,
        );

        return $this->expectOkWithInt('PROMOTE_DELAYED', $result);
    }

    public function reapExpired(string $queue, int $maxReap = 1000, int $nowMsOverride = 0): int
    {
        $result = $this->evalShaWithNoscriptFallback(
            'reap_expired',
            1,
            Helper::queueAnchor($queue),
            (string) $this->resolveNowMs($nowMsOverride),
            (string) $maxReap,
        );

        return $this->expectOkWithInt('REAP_EXPIRED', $result);
    }

    public function jobTimeoutMs(string $queue, string $jobId, int $defaultMs = 60000): int
    {
        $value = $this->transport->hget(Helper::queueBase($queue) . ':job:' . $jobId, 'timeout_ms');
        if ($value !== null && $value !== '') {
            $timeout = (int) $value;
        } else {
            $timeout = 0;
        }

        if ($timeout > 0) {
            return $timeout;
        }

        return $defaultMs;
    }

    public function retryFailed(string $queue, string $jobId, int $nowMsOverride = 0): void
    {
        $result = $this->evalShaWithNoscriptFallback(
            'retry_failed',
            1,
            Helper::queueAnchor($queue),
            $jobId,
            (string) $this->resolveNowMs($nowMsOverride),
        );

        $this->expectOkVoid('RETRY_FAILED', $result);
    }

    /** @return list<BatchResultItem> */
    public function retryFailedBatch(string $queue, array $jobIds, int $nowMsOverride = 0): array
    {
        if (count($jobIds) > 100) {
            throw new InvalidArgumentException('retry_failed_batch max is 100 job_ids per call');
        }

        $result = $this->evalShaWithNoscriptFallback(
            'retry_failed_batch',
            1,
            Helper::queueAnchor($queue),
            (string) $this->resolveNowMs($nowMsOverride),
            (string) count($jobIds),
            ...array_map('strval', $jobIds),
        );

        return $this->parseBatchResult('RETRY_FAILED_BATCH', $result);
    }

    public function removeJob(string $queue, string $jobId, string $lane): string
    {
        $result = $this->evalShaWithNoscriptFallback(
            'remove_job',
            1,
            Helper::queueAnchor($queue),
            $jobId,
            $lane,
        );

        if (!is_array($result) || count($result) < 1) {
            throw new RuntimeException('Unexpected REMOVE_JOB response');
        }

        if (($result[0] ?? null) === 'OK') {
            return 'OK';
        }

        if (($result[0] ?? null) === 'ERR') {
            throw new RuntimeException('REMOVE_JOB failed: ' . Helper::asString($result[1] ?? 'UNKNOWN'));
        }

        throw new RuntimeException('Unexpected REMOVE_JOB response');
    }

    /** @return list<BatchResultItem> */
    public function removeJobsBatch(string $queue, string $lane, array $jobIds): array
    {
        if (count($jobIds) > 100) {
            throw new InvalidArgumentException('remove_jobs_batch max is 100 job_ids per call');
        }

        $result = $this->evalShaWithNoscriptFallback(
            'remove_jobs_batch',
            1,
            Helper::queueAnchor($queue),
            $lane,
            (string) count($jobIds),
            ...array_map('strval', $jobIds),
        );

        return $this->parseBatchResult('REMOVE_JOBS_BATCH', $result);
    }

    public function childsInit(string $key, int $expected): void
    {
        $result = $this->evalShaWithNoscriptFallback(
            'childs_init',
            1,
            Helper::childsAnchor($key),
            (string) $expected,
        );

        $this->expectOkVoid('CHILDS_INIT', $result);
    }

    public function childAck(string $key, string $childId): int
    {
        $candidate = trim($childId);

        if ($candidate === '') {
            throw new InvalidArgumentException('child_ack child_id is required');
        }

        try {
            $result = $this->evalShaWithNoscriptFallback(
                'child_ack',
                1,
                Helper::childsAnchor($key),
                $candidate,
            );
        } catch (\Throwable) {
            return -1;
        }

        if (!is_array($result) || count($result) < 1) {
            return -1;
        }

        if (($result[0] ?? null) === 'OK') {
            if (isset($result[1])) {
                return (int) $result[1];
            }

            return -1;
        }

        return -1;
    }

    public static function pausedBackoffS(float $pollIntervalS): float
    {
        return max(0.25, $pollIntervalS * 10.0);
    }

    public static function deriveHeartbeatIntervalS(int $timeoutMs): float
    {
        $half = max(1.0, ($timeoutMs / 1000.0) / 2.0);

        return max(1.0, min(10.0, $half));
    }

    private function resolveNowMs(int $nowMsOverride): int
    {
        if ($nowMsOverride > 0) {
            return $nowMsOverride;
        }

        return Clock::nowMs();
    }

    private function evalShaWithNoscriptFallback(string $scriptName, int $numKeys, string ...$args): mixed
    {
        $script = $this->scripts[$scriptName] ?? null;

        if (!is_array($script)) {
            throw new RuntimeException("Missing script definition: {$scriptName}");
        }

        try {
            $result = $this->transport->evalSha($script['sha'], $numKeys, ...$args);
            if ($result !== false) {
                return $result;
            }
        } catch (RedisException $exception) {
            if (!str_contains(strtoupper($exception->getMessage()), 'NOSCRIPT')) {
                throw $exception;
            }
        }

        return $this->transport->evalScript($script['src'], $numKeys, ...$args);
    }

    private function expectOkWithInt(string $action, mixed $result): int
    {
        if (!is_array($result) || count($result) < 2 || ($result[0] ?? null) !== 'OK') {
            throw new RuntimeException("Unexpected {$action} response");
        }

        return (int) $result[1];
    }

    private function expectOkVoid(string $action, mixed $result): void
    {
        if (!is_array($result) || count($result) < 1) {
            throw new RuntimeException("Unexpected {$action} response");
        }

        if (($result[0] ?? null) === 'OK') {
            return;
        }

        if (($result[0] ?? null) === 'ERR') {
            throw new RuntimeException("{$action} failed: " . Helper::asString($result[1] ?? 'UNKNOWN'));
        }

        throw new RuntimeException("Unexpected {$action} response");
    }

    /** @return list<BatchResultItem> */
    private function parseBatchResult(string $action, mixed $result): array
    {
        if (!is_array($result)) {
            throw new RuntimeException("Unexpected {$action} response");
        }

        if (count($result) >= 2 && ($result[0] ?? null) === 'ERR') {
            $reason = Helper::asString($result[1] ?? 'UNKNOWN');
            $extra = Helper::asString($result[2] ?? '');
            $suffix = trim($reason . ' ' . $extra);
            throw new RuntimeException("{$action} failed: {$suffix}");
        }

        $items = [];
        $count = count($result);
        $index = 0;

        while ($index < $count) {
            $jobId = Helper::asString($result[$index] ?? '');
            $status = Helper::asString($result[$index + 1] ?? '');
            $reason = null;

            if ($status === 'ERR') {
                $reason = Helper::asString($result[$index + 2] ?? 'UNKNOWN');
                $index += 3;
            } else {
                $index += 2;
            }

            $items[] = new BatchResultItem(
                jobId: $jobId,
                status: $status,
                reason: $reason,
            );
        }

        return $items;
    }
}
