<?php

declare(strict_types=1);

namespace Omniq;

final class QueueMonitor
{
    private QueueMonitorCore $core;

    public function __construct(Client $client)
    {
        $this->core = new QueueMonitorCore($client);
    }

    /** @return list<string> */
    public function scanQueues(): array
    {
        return $this->core->scanQueues();
    }

    public function stats(string $queue): QueueStats
    {
        return $this->core->stats($queue);
    }

    /** @param iterable<string>|null $queues
     *  @return list<QueueStats>
     */
    public function statsMany(iterable|null $queues = null): array
    {
        return $this->core->statsMany($queues);
    }

    /** @return list<string> */
    public function groupsReady(string $queue, int $offset = 0, int $limit = 200): array
    {
        return $this->core->groupsReady($queue, $offset, $limit);
    }

    /** @return list<GroupReady> */
    public function groupsReadyWithScores(string $queue, int $offset = 0, int $limit = 200): array
    {
        return $this->core->groupsReadyWithScores($queue, $offset, $limit);
    }

    /** @param list<string> $gids
     *  @return list<GroupStatus>
     */
    public function groupStatus(string $queue, array $gids, int $defaultLimit = 1): array
    {
        return $this->core->groupStatus($queue, $gids, $defaultLimit);
    }

    /** @return list<LaneJob> */
    public function lanePage(string $queue, string $lane, int $offset = 0, int $limit = 25, bool $reverse = false): array
    {
        return $this->core->lanePage($queue, $lane, $offset, $limit, $reverse);
    }

    public function getJob(string $queue, string $jobId): JobInfo|null
    {
        return $this->core->getJob($queue, $jobId);
    }

    /** @param iterable<string> $jobIds
     *  @return list<LaneJob>
     */
    public function findJobs(string $queue, string $lane, iterable $jobIds): array
    {
        return $this->core->findJobs($queue, $lane, $jobIds);
    }

    public function overview(string $queue, int $samplesPerLane = 10): QueueOverview
    {
        return $this->core->overview($queue, $samplesPerLane);
    }
}
