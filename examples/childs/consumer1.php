<?php

declare(strict_types=1);

use Omniq\Client;
use Omniq\JobCtx;

require __DIR__ . '/../../vendor/autoload.php';

$omniq = new Client(
    host: 'omniq-redis',
    port: 6379,
);

$omniq->consume(
    queue: 'documents',
    handler: static function (JobCtx $ctx): void {
        if (is_array($ctx->payload)) {
            $payload = $ctx->payload;
        } else {
            $payload = [];
        }
        $documentId = (string) ($payload['document_id'] ?? '');
        $pages = (int) ($payload['pages'] ?? 0);
        $completionKey = "document:{$documentId}";

        echo "[document_worker] Initializing completion for {$pages} pages" . PHP_EOL;

        $ctx->exec->childsInit($completionKey, $pages);

        for ($page = 1; $page <= $pages; $page++) {
            $ctx->exec->publish(
                queue: 'pages',
                payload: [
                    'document_id' => $documentId,
                    'page' => $page,
                    'completion_key' => $completionKey,
                ],
            );
        }

        echo '[document_worker] All page jobs published.' . PHP_EOL;
    },
    verbose: true,
    drain: false,
);
