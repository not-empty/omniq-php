<?php

declare(strict_types=1);

namespace Omniq;

use Ulid\Ulid;

final class Ids
{
    public static function newUlid(): string
    {
        return (new Ulid())->generate();
    }
}
