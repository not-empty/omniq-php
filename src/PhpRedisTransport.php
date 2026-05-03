<?php

declare(strict_types=1);

namespace Omniq;

use Redis;
use RedisCluster;
use RedisClusterException;
use RedisException;
use RuntimeException;

final class PhpRedisTransport implements Transport
{
    public function __construct(
        private readonly Redis|RedisCluster $redis,
    ) {
    }

    public static function connect(RedisConnOpts $opts): self
    {
        [$host, $port, $db, $scheme, $username, $password] = self::normalizeConnection($opts);

        if (class_exists(RedisCluster::class)) {
            try {
                return new self(self::connectCluster($host, $port, $scheme, $username, $password, $opts));
            } catch (RedisClusterException $exception) {
                if (!self::looksLikeClusterFallbackError($exception)) {
                    throw $exception;
                }
            }
        }

        $redis = new Redis();

        $timeout = $opts->connectTimeout ?? $opts->timeout;
        if ($scheme === 'tls') {
            $connected = $redis->connect($host, $port, $timeout, null, 0, 0.0, ['ssl' => []]);
        } else {
            $connected = $redis->connect($host, $port, $timeout);
        }

        if ($connected !== true) {
            throw new RuntimeException('Failed to connect to Redis');
        }

        if ($password !== null && $password !== '') {
            $auth = $username !== null && $username !== ''
                ? [$username, $password]
                : $password;

            if ($redis->auth($auth) !== true) {
                throw new RuntimeException('Redis AUTH failed');
            }
        }

        if ($opts->readTimeout > 0.0) {
            $redis->setOption(Redis::OPT_READ_TIMEOUT, $opts->readTimeout);
        }

        if ($db > 0 && $redis->select($db) !== true) {
            throw new RuntimeException('Redis SELECT failed');
        }

        return new self($redis);
    }

    public function clientSetName(string $clientName): void
    {
        if ($clientName === '') {
            return;
        }

        if ($this->redis instanceof RedisCluster) {
            try {
                foreach ($this->redis->_masters() as $master) {
                    if (is_array($master) && count($master) >= 2) {
                        $this->redis->rawCommand($master, 'CLIENT', 'SETNAME', $clientName);
                    }
                }
            } catch (\Throwable) {
            }

            return;
        }

        $this->redis->rawCommand('CLIENT', 'SETNAME', $clientName);
    }

    public function evalSha(string $sha, int $numKeys, string ...$args): mixed
    {
        return $this->redis->evalSha($sha, $args, $numKeys);
    }

    public function evalScript(string $script, int $numKeys, string ...$args): mixed
    {
        return $this->redis->eval($script, $args, $numKeys);
    }

    public function scriptLoad(string $script, ?string $routeKey = null): string
    {
        if ($this->redis instanceof RedisCluster) {
            return $this->scriptLoadCluster($script, $routeKey);
        }

        $sha = $this->redis->script('load', $script);

        if (!is_string($sha) || $sha === '') {
            throw new RuntimeException('SCRIPT LOAD failed');
        }

        return $sha;
    }

    public function exists(string $key): int
    {
        return (int) $this->redis->exists($key);
    }

    public function hget(string $key, string $field): string|null
    {
        $value = $this->redis->hGet($key, $field);

        if ($value === false) {
            return null;
        }

        return (string) $value;
    }

    public function hgetall(string $key): array
    {
        $value = $this->redis->hGetAll($key);

        if (!is_array($value)) {
            return [];
        }

        return $value;
    }

    public function get(string $key): string|null
    {
        $value = $this->redis->get($key);

        if ($value === false) {
            return null;
        }

        return (string) $value;
    }

    public function llen(string $key): int
    {
        return (int) $this->redis->lLen($key);
    }

    public function zrangeWithScores(string $key, int $start, int $stop): array
    {
        $value = $this->redis->zRange($key, $start, $stop, true);

        if (!is_array($value)) {
            return [];
        }

        $normalized = [];
        foreach ($value as $member => $score) {
            $normalized[(string) $member] = (float) $score;
        }

        return $normalized;
    }

    public function zrevrangeWithScores(string $key, int $start, int $stop): array
    {
        $value = $this->redis->zRevRange($key, $start, $stop, true);

        if (!is_array($value)) {
            return [];
        }

        $normalized = [];
        foreach ($value as $member => $score) {
            $normalized[(string) $member] = (float) $score;
        }

        return $normalized;
    }

    public function zscore(string $key, string $member): float|null
    {
        $value = $this->redis->zScore($key, $member);

        if ($value === false) {
            return null;
        }

        return (float) $value;
    }

    public function scanKeys(string $pattern, int $count = 200): array
    {
        if ($this->redis instanceof RedisCluster) {
            return $this->scanKeysCluster($pattern, $count);
        }

        $iterator = null;
        $items = [];

        while (true) {
            $batch = $this->redis->scan($iterator, $pattern, $count);
            if (is_array($batch)) {
                foreach ($batch as $key) {
                    $items[(string) $key] = true;
                }
            }

            if ($iterator === 0) {
                break;
            }
        }

        $keys = array_keys($items);
        sort($keys);

        return $keys;
    }

    public function close(): void
    {
        try {
            $this->redis->close();
        } catch (\Throwable) {
        }
    }

    private static function connectCluster(
        string $host,
        int $port,
        string $scheme,
        ?string $username,
        ?string $password,
        RedisConnOpts $opts,
    ): RedisCluster {
        if ($opts->connectTimeout !== null) {
            $timeout = $opts->connectTimeout;
        } else {
            $timeout = $opts->timeout;
        }
        $auth = self::clusterAuth($username, $password);
        if ($scheme === 'tls') {
            $context = [];
        } else {
            $context = null;
        }

        return new RedisCluster(
            null,
            [self::formatSeed($host, $port)],
            $timeout,
            $opts->readTimeout,
            false,
            $auth,
            $context,
        );
    }

    private static function clusterAuth(?string $username, ?string $password): mixed
    {
        if ($password === null || $password === '') {
            return null;
        }

        if ($username !== null && $username !== '') {
            return [$username, $password];
        }

        return $password;
    }

    private static function formatSeed(string $host, int $port): string
    {
        if (str_contains($host, ':') && !str_starts_with($host, '[')) {
            return sprintf('[%s]:%d', $host, $port);
        }

        return sprintf('%s:%d', $host, $port);
    }

    private static function looksLikeClusterFallbackError(\Throwable $exception): bool
    {
        $message = strtolower($exception->getMessage());

        return str_contains($message, 'cluster support disabled')
            || str_contains($message, 'cluster mode is not enabled')
            || str_contains($message, "couldn't map cluster keyspace")
            || str_contains($message, 'this instance has cluster support disabled')
            || (str_contains($message, 'unknown command') && str_contains($message, 'cluster'))
            || str_contains($message, 'moved')
            || str_contains($message, 'ask');
    }

    private function scriptLoadCluster(string $script, ?string $routeKey): string
    {
        if ($routeKey !== null && $routeKey !== '') {
            $sha = $this->redis->script($routeKey, 'load', $script);

            if (!is_string($sha) || $sha === '') {
                throw new RuntimeException('SCRIPT LOAD failed');
            }

            return $sha;
        }

        $sha = null;

        foreach ($this->redis->_masters() as $master) {
            if (!is_array($master) || count($master) < 2) {
                continue;
            }

            $loaded = $this->redis->script($master, 'load', $script);
            if (!is_string($loaded) || $loaded === '') {
                throw new RuntimeException('SCRIPT LOAD failed');
            }

            if ($sha === null) {
                $sha = $loaded;
            }
        }

        if (!is_string($sha) || $sha === '') {
            throw new RuntimeException('SCRIPT LOAD failed');
        }

        return $sha;
    }

    /** @return list<string> */
    private function scanKeysCluster(string $pattern, int $count): array
    {
        $items = [];

        foreach ($this->redis->_masters() as $master) {
            if (!is_array($master) || count($master) < 2) {
                continue;
            }

            $cursor = '0';

            while (true) {
                $reply = $this->redis->rawCommand($master, 'SCAN', $cursor, 'MATCH', $pattern, 'COUNT', (string) $count);
                if (!is_array($reply) || count($reply) < 2) {
                    break;
                }

                $cursor = (string) ($reply[0] ?? '0');
                $keys = $reply[1] ?? [];

                if (is_array($keys)) {
                    foreach ($keys as $key) {
                        $items[(string) $key] = true;
                    }
                }

                if ($cursor === '0') {
                    break;
                }
            }
        }

        $keys = array_keys($items);
        sort($keys);

        return $keys;
    }

    private static function normalizeConnection(RedisConnOpts $opts): array
    {
        if ($opts->host === null || $opts->host === '') {
            throw new RuntimeException('RedisConnOpts requires host');
        }

        if ($opts->ssl === true) {
            $scheme = 'tls';
        } else {
            $scheme = 'tcp';
        }

        return [
            $opts->host,
            $opts->port,
            $opts->db,
            $scheme,
            $opts->username,
            $opts->password,
        ];
    }
}
