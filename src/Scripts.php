<?php

declare(strict_types=1);

namespace Omniq;

use RuntimeException;

final class Scripts
{
    private const NAMES = [
        'enqueue',
        'reserve',
        'ack_success',
        'ack_fail',
        'promote_delayed',
        'reap_expired',
        'heartbeat',
        'pause',
        'resume',
        'retry_failed',
        'retry_failed_batch',
        'remove_job',
        'remove_jobs_batch',
        'childs_init',
        'child_ack',
    ];

    /** @var array<string, array<string, array{sha:string, src:string}>> */
    private static array $cache = [];

    public static function defaultScriptsDir(): string
    {
        return __DIR__ . '/core/scripts';
    }

    /** @return array<string, array{sha:string, src:string}> */
    public static function load(Transport $transport, string $scriptsDir): array
    {
        if (isset(self::$cache[$scriptsDir])) {
            return self::$cache[$scriptsDir];
        }

        $loaded = [];

        foreach (self::NAMES as $name) {
            $path = $scriptsDir . '/' . $name . '.lua';
            $src = @file_get_contents($path);

            if (!is_string($src)) {
                throw new RuntimeException("Failed to read script: {$path}");
            }

            $loaded[$name] = [
                'sha' => $transport->scriptLoad($src),
                'src' => $src,
            ];
        }

        self::$cache[$scriptsDir] = $loaded;

        return $loaded;
    }
}
