<?php

declare(strict_types=1);

namespace Omniq;

use InvalidArgumentException;

final class Helper
{
    private const QUEUE_NAME_MAX_LEN = 128;
    private const QUEUE_NAME_PATTERN = '/^[A-Za-z0-9._-]+$/';

    public static function validateQueueName(string $queueName, int $maxLen = self::QUEUE_NAME_MAX_LEN): string
    {
        if ($queueName === '') {
            throw new InvalidArgumentException('queue name is required');
        }

        $trimmed = trim($queueName);
        if ($trimmed !== $queueName) {
            throw new InvalidArgumentException('queue name must not have leading or trailing whitespace');
        }

        if (strlen($trimmed) > $maxLen) {
            throw new InvalidArgumentException("queue name too long (max {$maxLen} chars)");
        }

        if (preg_match(self::QUEUE_NAME_PATTERN, $trimmed) !== 1) {
            throw new InvalidArgumentException("queue name contains invalid characters; allowed: letters, numbers, '.', '_', '-'");
        }

        return $trimmed;
    }

    public static function queueBase(string $queueName): string
    {
        return '{' . self::validateQueueName($queueName) . '}';
    }

    public static function queueAnchor(string $queueName): string
    {
        return self::queueBase($queueName) . ':meta';
    }

    public static function asString(mixed $value): string
    {
        if ($value === null) {
            return '';
        }

        if (is_string($value)) {
            return $value;
        }

        if (is_scalar($value)) {
            return (string) $value;
        }

        $encoded = json_encode($value, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        if (!is_string($encoded)) {
            return '';
        }

        return $encoded;
    }

    public static function childsAnchor(string $key, int $maxLen = 128): string
    {
        $trimmed = trim($key);

        if ($trimmed === '') {
            throw new InvalidArgumentException('childs_anchor key is required');
        }

        if (str_contains($trimmed, '{') || str_contains($trimmed, '}')) {
            throw new InvalidArgumentException("childs_anchor key must not contain '{' or '}'");
        }

        if (strlen($trimmed) > $maxLen) {
            throw new InvalidArgumentException("childs_anchor key too long (max {$maxLen} chars)");
        }

        return '{cc:' . $trimmed . '}:meta';
    }

    public static function isList(array $value): bool
    {
        return array_is_list($value);
    }

    public static function isStructuredPayload(mixed $payload): bool
    {
        return is_array($payload);
    }
}
