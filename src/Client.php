<?php

declare(strict_types=1);

namespace Omniq;

use InvalidArgumentException;
use JsonSerializable;
use RuntimeException;
use stdClass;

final class Client
{
    private readonly Ops $ops;
    private readonly bool $ownsTransport;
    private readonly ?RedisConnOpts $redisConnOpts;
    private readonly string $scriptsDir;
    private readonly ?string $clientName;

    /** @param array<string, array{sha:string, src:string}>|null $loadedScripts */
    public function __construct(
        ?Transport $transport = null,
        ?RedisConnOpts $redisConnOpts = null,
        ?string $scriptsDir = null,
        ?string $clientName = null,
        ?array $loadedScripts = null,
        ?string $host = null,
        int $port = 6379,
        int $db = 0,
        ?string $username = null,
        ?string $password = null,
        bool $ssl = false,
        float $timeout = 0.0,
        float $readTimeout = 0.0,
        ?float $connectTimeout = null,
    ) {
        if ($transport === null) {
            $this->ownsTransport = true;
        } else {
            $this->ownsTransport = false;
        }

        if ($redisConnOpts === null) {
            if ($host === null) {
                $host = '127.0.0.1';
            }

            $this->redisConnOpts = new RedisConnOpts(
                host: $host,
                port: $port,
                db: $db,
                username: $username,
                password: $password,
                ssl: $ssl,
                timeout: $timeout,
                readTimeout: $readTimeout,
                connectTimeout: $connectTimeout,
            );
        } else {
            $this->redisConnOpts = $redisConnOpts;
        }

        if ($scriptsDir === null) {
            $this->scriptsDir = Scripts::defaultScriptsDir();
        } else {
            $this->scriptsDir = $scriptsDir;
        }

        $this->clientName = $clientName;

        if ($transport === null) {
            $resolvedTransport = PhpRedisTransport::connect($this->redisConnOpts);
        } else {
            $resolvedTransport = $transport;
        }

        if ($clientName !== null && $resolvedTransport instanceof PhpRedisTransport) {
            try {
                $resolvedTransport->clientSetName($clientName);
            } catch (\Throwable) {
            }
        }

        if ($loadedScripts === null) {
            $scripts = Scripts::load($resolvedTransport, $this->scriptsDir);
        } else {
            $scripts = $loadedScripts;
        }
        $this->ops = new Ops($resolvedTransport, $scripts);
    }

    public static function queueBase(string $queueName): string
    {
        return Helper::queueBase($queueName);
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
        int $nowMsOverride = 0,
    ): string {
        return $this->ops->publish(
            queue: $queue,
            payload: $payload,
            jobId: $jobId,
            maxAttempts: $maxAttempts,
            timeoutMs: $timeoutMs,
            backoffMs: $backoffMs,
            dueMs: $dueMs,
            gid: $gid,
            groupLimit: $groupLimit,
            nowMsOverride: $nowMsOverride,
        );
    }

    public function publishJson(
        string $queue,
        mixed $payload,
        ?string $jobId = null,
        int $maxAttempts = 3,
        int $timeoutMs = 30000,
        int $backoffMs = 5000,
        int $dueMs = 0,
        ?string $gid = null,
        int $groupLimit = 0,
        int $nowMsOverride = 0,
    ): string {
        if (is_array($payload)) {
            $structured = $payload;
        } elseif ($payload instanceof JsonSerializable || $payload instanceof stdClass || is_object($payload)) {
            $encoded = json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);

            if (!is_string($encoded)) {
                throw new InvalidArgumentException(
                    'publishJson(payload=...) must be array or object that converts to structured JSON.'
                );
            }

            $decoded = json_decode($encoded, true);

            if (!is_array($decoded)) {
                throw new InvalidArgumentException(
                    'publishJson(payload=...) must convert to dict or list (structured JSON).'
                );
            }

            $structured = $decoded;
        } else {
            throw new InvalidArgumentException(
                'publishJson(payload=...) must be array or object that converts to structured JSON.'
            );
        }

        return $this->publish(
            queue: $queue,
            payload: $structured,
            jobId: $jobId,
            maxAttempts: $maxAttempts,
            timeoutMs: $timeoutMs,
            backoffMs: $backoffMs,
            dueMs: $dueMs,
            gid: $gid,
            groupLimit: $groupLimit,
            nowMsOverride: $nowMsOverride,
        );
    }

    public function reserve(string $queue, int $nowMsOverride = 0): ReservePaused|ReserveJob|null
    {
        return $this->ops->reserve(queue: $queue, nowMsOverride: $nowMsOverride);
    }

    public function heartbeat(string $queue, string $jobId, string $leaseToken, int $nowMsOverride = 0): int
    {
        return $this->ops->heartbeat(queue: $queue, jobId: $jobId, leaseToken: $leaseToken, nowMsOverride: $nowMsOverride);
    }

    public function ackSuccess(string $queue, string $jobId, string $leaseToken, int $nowMsOverride = 0): void
    {
        $this->ops->ackSuccess(queue: $queue, jobId: $jobId, leaseToken: $leaseToken, nowMsOverride: $nowMsOverride);
    }

    /** @return array{0:'RETRY'|'FAILED',1:?int} */
    public function ackFail(
        string $queue,
        string $jobId,
        string $leaseToken,
        ?string $error = null,
        int $nowMsOverride = 0,
    ): array {
        return $this->ops->ackFail(
            queue: $queue,
            jobId: $jobId,
            leaseToken: $leaseToken,
            error: $error,
            nowMsOverride: $nowMsOverride,
        );
    }

    public function promoteDelayed(string $queue, int $maxPromote = 1000, int $nowMsOverride = 0): int
    {
        return $this->ops->promoteDelayed(queue: $queue, maxPromote: $maxPromote, nowMsOverride: $nowMsOverride);
    }

    public function reapExpired(string $queue, int $maxReap = 1000, int $nowMsOverride = 0): int
    {
        return $this->ops->reapExpired(queue: $queue, maxReap: $maxReap, nowMsOverride: $nowMsOverride);
    }

    public function pause(string $queue): string
    {
        return $this->ops->pause(queue: $queue);
    }

    public function resume(string $queue): int
    {
        return $this->ops->resume(queue: $queue);
    }

    public function isPaused(string $queue): bool
    {
        return $this->ops->isPaused(queue: $queue);
    }

    public function retryFailed(string $queue, string $jobId, int $nowMsOverride = 0): void
    {
        $this->ops->retryFailed(queue: $queue, jobId: $jobId, nowMsOverride: $nowMsOverride);
    }

    /** @return list<BatchResultItem> */
    public function retryFailedBatch(string $queue, array $jobIds, int $nowMsOverride = 0): array
    {
        return $this->ops->retryFailedBatch(queue: $queue, jobIds: $jobIds, nowMsOverride: $nowMsOverride);
    }

    public function removeJob(string $queue, string $jobId, string $lane): string
    {
        return $this->ops->removeJob(queue: $queue, jobId: $jobId, lane: $lane);
    }

    /** @return list<BatchResultItem> */
    public function removeJobsBatch(string $queue, string $lane, array $jobIds): array
    {
        return $this->ops->removeJobsBatch(queue: $queue, lane: $lane, jobIds: $jobIds);
    }

    public function childsInit(string $key, int $expected): void
    {
        $this->ops->childsInit(key: $key, expected: $expected);
    }

    public function childAck(string $key, string $childId): int
    {
        return $this->ops->childAck(key: $key, childId: $childId);
    }

    public function consume(
        string $queue,
        callable $handler,
        float $pollIntervalS = 0.05,
        float $promoteIntervalS = 1.0,
        int $promoteBatch = 1000,
        float $reapIntervalS = 1.0,
        int $reapBatch = 1000,
        ?float $heartbeatIntervalS = null,
        bool $verbose = false,
        ?callable $logger = null,
        bool $drain = true,
    ): void
    {
        Consumer::consume(
            client: $this,
            queue: $queue,
            handler: $handler,
            pollIntervalS: $pollIntervalS,
            promoteIntervalS: $promoteIntervalS,
            promoteBatch: $promoteBatch,
            reapIntervalS: $reapIntervalS,
            reapBatch: $reapBatch,
            heartbeatIntervalS: $heartbeatIntervalS,
            verbose: $verbose,
            logger: $logger,
            drain: $drain,
        );
    }

    public function close(): void
    {
        if (!$this->ownsTransport) {
            return;
        }

        $this->ops->transport->close();
    }

    public function ops(): Ops
    {
        return $this->ops;
    }

    public function newSiblingClient(?string $clientName = null): self
    {
        if ($this->redisConnOpts === null) {
            throw new RuntimeException('Cannot create sibling client without Redis connection options.');
        }

        return new self(
            redisConnOpts: $this->redisConnOpts,
            scriptsDir: $this->scriptsDir,
            clientName: $clientName,
        );
    }
}
