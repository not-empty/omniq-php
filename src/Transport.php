<?php

declare(strict_types=1);

namespace Omniq;

interface Transport
{
    public function evalSha(string $sha, int $numKeys, string ...$args): mixed;

    public function evalScript(string $script, int $numKeys, string ...$args): mixed;

    public function scriptLoad(string $script, ?string $routeKey = null): string;

    public function exists(string $key): int;

    public function hget(string $key, string $field): string|null;

    /** @return array<string, mixed> */
    public function hgetall(string $key): array;

    public function get(string $key): string|null;

    /** @return list<string> */
    public function scanKeys(string $pattern, int $count = 200): array;

    public function llen(string $key): int;

    /** @return array<string, float> */
    public function zrangeWithScores(string $key, int $start, int $stop): array;

    /** @return array<string, float> */
    public function zrevrangeWithScores(string $key, int $start, int $stop): array;

    public function zscore(string $key, string $member): float|null;

    public function close(): void;
}
