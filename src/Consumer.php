<?php

declare(strict_types=1);

namespace Omniq;

use RuntimeException;
use Throwable;

final class Consumer
{
    public static function consume(
        Client $client,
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
        bool $stopOnCtrlC = true,
    ): void
    {
        if (!extension_loaded('pcntl')) {
            throw new RuntimeException('consume() requires ext-pcntl for heartbeat support in the CLI worker runtime.');
        }

        pcntl_async_signals(true);

        if ($logger === null) {
            $log = static function (string $message): void {
                echo $message . PHP_EOL;
            };
        } else {
            $log = $logger;
        }

        $lastPromote = 0.0;
        $lastReap = 0.0;
        $stopRequested = false;
        $sigintCount = 0;
        $previousSigterm = null;
        $previousSigint = null;

        if ($stopOnCtrlC) {
            $previousSigterm = pcntl_signal_get_handler(SIGTERM);
            pcntl_signal(SIGTERM, static function () use (&$stopRequested, $verbose, $log, $queue): void {
                $stopRequested = true;

                if ($verbose) {
                    self::safeLog($log, "[consume] SIGTERM received; stopping... queue={$queue}");
                }
            });

            $previousSigint = pcntl_signal_get_handler(SIGINT);
            pcntl_signal(SIGINT, static function () use (&$stopRequested, &$sigintCount, $drain, $verbose, $log, $queue): void {
                $sigintCount++;

                if (!$drain) {
                    if ($verbose) {
                        self::safeLog($log, "[consume] SIGINT; hard exit now (drain=false). queue={$queue}");
                    }

                    exit(130);
                }

                if ($sigintCount >= 2) {
                    if ($verbose) {
                        self::safeLog($log, "[consume] SIGINT x2; hard exit now. queue={$queue}");
                    }

                    exit(130);
                }

                $stopRequested = true;

                if ($verbose) {
                    self::safeLog($log, "[consume] Ctrl+C received; draining current job then exiting. queue={$queue}");
                }
            });
        }

        try {
            while (true) {
                if ($stopRequested) {
                    if ($verbose) {
                        self::safeLog($log, "[consume] stop requested; exiting (idle). queue={$queue}");
                    }

                    return;
                }

                $nowS = microtime(true);

                if (($nowS - $lastPromote) >= $promoteIntervalS) {
                    try {
                        $client->promoteDelayed(
                            queue: $queue,
                            maxPromote: $promoteBatch,
                        );
                    } catch (Throwable $exception) {
                        if ($verbose) {
                            self::safeLog($log, '[consume] promote_delayed error: ' . $exception->getMessage());
                        }
                    }

                    $lastPromote = $nowS;
                }

                if (($nowS - $lastReap) >= $reapIntervalS) {
                    try {
                        $client->reapExpired(
                            queue: $queue,
                            maxReap: $reapBatch,
                        );
                    } catch (Throwable $exception) {
                        if ($verbose) {
                            self::safeLog($log, '[consume] reap_expired error: ' . $exception->getMessage());
                        }
                    }

                    $lastReap = $nowS;
                }

                try {
                    $reserved = $client->reserve(queue: $queue);
                } catch (Throwable $exception) {
                    if ($verbose) {
                        self::safeLog($log, '[consume] reserve error: ' . $exception->getMessage());
                    }

                    self::sleepSeconds(0.2);
                    continue;
                }

                if ($reserved === null) {
                    self::sleepSeconds($pollIntervalS);
                    continue;
                }

                if ($reserved instanceof ReservePaused) {
                    self::sleepSeconds(Ops::pausedBackoffS($pollIntervalS));
                    continue;
                }

                if (trim($reserved->leaseToken) === '') {
                    if ($verbose) {
                        self::safeLog($log, "[consume] invalid reserve (missing lease_token) job_id={$reserved->jobId}");
                    }

                    self::sleepSeconds(0.2);
                    continue;
                }

                if ($stopRequested && !$drain) {
                    if ($verbose) {
                        self::safeLog($log, "[consume] stop requested; fast-exit after reserve job_id={$reserved->jobId}");
                    }

                    return;
                }

                $payload = json_decode($reserved->payload, true);
                if (!is_array($payload)) {
                    $payload = $reserved->payload;
                }

                $ctx = new JobCtx(
                    queue: $queue,
                    jobId: $reserved->jobId,
                    payloadRaw: $reserved->payload,
                    payload: $payload,
                    attempt: $reserved->attempt,
                    maxAttempts: $reserved->maxAttempts,
                    lockUntilMs: $reserved->lockUntilMs,
                    leaseToken: $reserved->leaseToken,
                    exec: new Exec($client, $reserved->jobId),
                    gid: $reserved->gid,
                );

                if ($verbose) {
                    $gidPreview = '-';
                    if ($ctx->gid !== '') {
                        $gidPreview = $ctx->gid;
                    }

                    self::safeLog(
                        $log,
                        sprintf(
                            '[consume] received job_id=%s attempt=%d gid=%s payload=%s',
                            $ctx->jobId,
                            $ctx->attempt,
                            $gidPreview,
                            self::payloadPreview($ctx->payload)
                        )
                    );
                }

                if ($heartbeatIntervalS === null) {
                    $hbIntervalS = Ops::deriveHeartbeatIntervalS(
                        $client->ops()->jobTimeoutMs(queue: $queue, jobId: $ctx->jobId)
                    );
                } else {
                    $hbIntervalS = $heartbeatIntervalS;
                }

                $heartbeatLost = false;
                $previousSigusr1 = pcntl_signal_get_handler(SIGUSR1);

                pcntl_signal(SIGUSR1, static function () use (&$heartbeatLost, $verbose, $log, $ctx): void {
                    $heartbeatLost = true;

                    if ($verbose) {
                        self::safeLog($log, "[consume] heartbeat lost lease job_id={$ctx->jobId}");
                    }
                });

                $heartbeaterPid = self::startHeartbeater(
                    client: $client,
                    queue: $queue,
                    jobId: $ctx->jobId,
                    leaseToken: $ctx->leaseToken,
                    intervalS: $hbIntervalS,
                );

                try {
                    $handler($ctx);

                    if (!$heartbeatLost) {
                        try {
                            $client->ackSuccess(
                                queue: $queue,
                                jobId: $ctx->jobId,
                                leaseToken: $ctx->leaseToken,
                            );

                            if ($verbose) {
                                self::safeLog($log, "[consume] ack success job_id={$ctx->jobId}");
                            }
                        } catch (Throwable $exception) {
                            if ($verbose) {
                                self::safeLog($log, "[consume] ack success error job_id={$ctx->jobId}: " . $exception->getMessage());
                            }
                        }
                    }
                } catch (Throwable $exception) {
                    if (!$heartbeatLost) {
                        try {
                            $result = $client->ackFail(
                                queue: $queue,
                                jobId: $ctx->jobId,
                                leaseToken: $ctx->leaseToken,
                                error: $exception::class . ': ' . $exception->getMessage(),
                            );

                            if ($verbose) {
                                if ($result[0] === 'RETRY') {
                                    self::safeLog($log, "[consume] ack fail job_id={$ctx->jobId} => RETRY due_ms={$result[1]}");
                                } else {
                                    self::safeLog($log, "[consume] ack fail job_id={$ctx->jobId} => FAILED");
                                }

                                self::safeLog($log, "[consume] error job_id={$ctx->jobId} => " . $exception->getMessage());
                            }
                        } catch (Throwable $ackException) {
                            if ($verbose) {
                                self::safeLog($log, "[consume] ack fail error job_id={$ctx->jobId}: " . $ackException->getMessage());
                            }
                        }
                    } elseif ($verbose) {
                        self::safeLog($log, "[consume] skipped ack_fail after lost lease job_id={$ctx->jobId}");
                    }
                } finally {
                    self::stopHeartbeater($heartbeaterPid);
                    pcntl_signal(SIGUSR1, $previousSigusr1);
                }

                if ($stopRequested && $drain) {
                    if ($verbose) {
                        self::safeLog($log, "[consume] stop requested; exiting after draining job_id={$ctx->jobId}");
                    }

                    return;
                }
            }
        } finally {
            if ($stopOnCtrlC) {
                try {
                    if ($previousSigterm !== null) {
                        pcntl_signal(SIGTERM, $previousSigterm);
                    }
                } catch (Throwable) {
                }
                try {
                    if ($previousSigint !== null) {
                        pcntl_signal(SIGINT, $previousSigint);
                    }
                } catch (Throwable) {
                }
            }

            try {
                $client->close();
            } catch (Throwable) {
            }
        }
    }

    private static function sleepSeconds(float $seconds): void
    {
        if ($seconds <= 0) {
            return;
        }

        usleep((int) round($seconds * 1_000_000));
    }

    private static function safeLog(callable $logger, string $message): void
    {
        try {
            $logger($message);
        } catch (Throwable) {
        }
    }

    private static function payloadPreview(array|string $payload, int $maxLen = 300): string
    {
        if (is_string($payload)) {
            $rendered = $payload;
        } else {
            $encoded = json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
            if (is_string($encoded)) {
                $rendered = $encoded;
            } else {
                $rendered = '[unserializable]';
            }
        }

        if (strlen($rendered) > $maxLen) {
            return substr($rendered, 0, $maxLen) . '...';
        }

        return $rendered;
    }

    private static function startHeartbeater(
        Client $client,
        string $queue,
        string $jobId,
        string $leaseToken,
        float $intervalS,
    ): int {
        $pid = pcntl_fork();

        if ($pid === -1) {
            throw new RuntimeException('Failed to fork heartbeater process.');
        }

        if ($pid > 0) {
            return $pid;
        }

        pcntl_async_signals(true);
        pcntl_signal(SIGTERM, static function (): void {
            exit(0);
        });

        $heartbeatClient = null;

        try {
            $heartbeatClient = $client->newSiblingClient('omniq-php-heartbeat');
            self::heartbeatLoop(
                client: $heartbeatClient,
                queue: $queue,
                jobId: $jobId,
                leaseToken: $leaseToken,
                intervalS: $intervalS,
                parentPid: posix_getppid(),
            );
        } catch (Throwable) {
        } finally {
            $heartbeatClient?->close();
        }

        exit(0);
    }

    private static function stopHeartbeater(int $pid): void
    {
        if ($pid <= 0) {
            return;
        }

        @posix_kill($pid, SIGTERM);
        pcntl_waitpid($pid, $status);
    }

    private static function heartbeatLoop(
        Client $client,
        string $queue,
        string $jobId,
        string $leaseToken,
        float $intervalS,
        int $parentPid,
    ): void {
        try {
            $client->heartbeat(
                queue: $queue,
                jobId: $jobId,
                leaseToken: $leaseToken,
            );
        } catch (Throwable $exception) {
            if (self::isLostLeaseError($exception->getMessage())) {
                @posix_kill($parentPid, SIGUSR1);
                return;
            }

            self::sleepSeconds(min(0.2, max(0.01, $intervalS)));
        }

        while (true) {
            self::sleepSeconds($intervalS);

            try {
                $client->heartbeat(
                    queue: $queue,
                    jobId: $jobId,
                    leaseToken: $leaseToken,
                );
            } catch (Throwable $exception) {
                if (self::isLostLeaseError($exception->getMessage())) {
                    @posix_kill($parentPid, SIGUSR1);
                    return;
                }

                self::sleepSeconds(min(0.2, max(0.01, $intervalS)));
            }
        }
    }

    private static function isLostLeaseError(string $message): bool
    {
        $upper = strtoupper($message);

        return str_contains($upper, 'NOT_ACTIVE') || str_contains($upper, 'TOKEN_MISMATCH');
    }
}
