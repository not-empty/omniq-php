<?php

declare(strict_types=1);

use Omniq\Client;

require __DIR__ . '/../../vendor/autoload.php';

final readonly class Customer implements JsonSerializable
{
    public function __construct(
        public string $id,
        public string $email,
        public bool $vip,
    ) {
    }

    public function jsonSerialize(): array
    {
        return [
            'id' => $this->id,
            'email' => $this->email,
            'vip' => $this->vip,
        ];
    }
}

final readonly class OrderCreated implements JsonSerializable
{
    /**
     * @param list<string> $items
     * @param list<string>|null $tags
     */
    public function __construct(
        public string $orderId,
        public Customer $customer,
        public int $amount,
        public string $currency,
        public array $items,
        public bool $processed,
        public int $retryCount,
        public ?array $tags = null,
    ) {
    }

    public function jsonSerialize(): array
    {
        return [
            'order_id' => $this->orderId,
            'customer' => $this->customer,
            'amount' => $this->amount,
            'currency' => $this->currency,
            'items' => $this->items,
            'processed' => $this->processed,
            'retry_count' => $this->retryCount,
            'tags' => $this->tags,
        ];
    }
}

$omniq = new Client(
    host: 'omniq-redis',
    port: 6379,
);

$payload = new OrderCreated(
    orderId: 'ORD-2026-0001',
    customer: new Customer(
        id: 'CUST-99',
        email: 'leo@example.com',
        vip: true,
    ),
    amount: 1500,
    currency: 'USD',
    items: ['keyboard', 'mouse'],
    processed: false,
    retryCount: 0,
    tags: ['priority', 'online'],
);

$jobId = $omniq->publishJson(
    queue: 'demo',
    payload: $payload,
    maxAttempts: 5,
    timeoutMs: 60000,
);

echo 'OK ' . $jobId . PHP_EOL;
