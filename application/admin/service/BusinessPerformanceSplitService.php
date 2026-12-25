<?php

namespace app\admin\service;

class BusinessPerformanceSplitService
{
    public function parseJointPersonIds($jointPerson): array
    {
        $ids = [];
        foreach ($this->parseJointPersonEntries($jointPerson) as $entry) {
            $adminId = (int)($entry['admin_id'] ?? 0);
            if ($adminId > 0) {
                $ids[$adminId] = $adminId;
            }
        }
        return array_values($ids);
    }

    public function normalizeProfitRates($ownerRate, $collaboratorRate): array
    {
        $owner = $this->toFloatOrNull($ownerRate);
        if ($owner === null || $owner <= 0) {
            $owner = 100.0;
        }
        $collaborator = $this->toFloatOrNull($collaboratorRate);
        if ($collaborator === null || $collaborator < 0) {
            $collaborator = 0.0;
        }
        return ['owner_rate' => $owner, 'collaborator_rate' => $collaborator];
    }

    public function splitOrderProfit(array $order, array $adminById = []): array
    {
        $profit = (float)($order['profit'] ?? 0);
        $money = (float)($order['money'] ?? 0);
        $ownerName = trim((string)($order['pr_user'] ?? ''));
        if ($ownerName === '') {
            $ownerName = '未知业务员';
        }
        $ownerId = (int)($order['pr_user_id'] ?? 0);
        $ownerTeam = trim((string)($order['team_name'] ?? ''));
        if ($ownerTeam === '' && $ownerId > 0 && isset($adminById[$ownerId])) {
            $ownerTeam = trim((string)($adminById[$ownerId]['team_name'] ?? ''));
        }
        if ($ownerTeam === '') {
            $ownerTeam = '未分组';
        }

        $rates = $this->normalizeProfitRates($order['owner_profit_rate'] ?? null, $order['collaborator_profit_rate'] ?? null);
        $ownerRate = (float)$rates['owner_rate'];
        $collaboratorRate = (float)$rates['collaborator_rate'];

        $adminByUsername = [];
        foreach ($adminById as $admin) {
            $username = trim((string)($admin['username'] ?? ''));
            if ($username !== '') {
                $adminByUsername[$username] = $admin;
            }
        }

        $collaborators = [];
        $seen = [];
        foreach ($this->parseJointPersonEntries($order['joint_person'] ?? '') as $entry) {
            $entryAdminId = (int)($entry['admin_id'] ?? 0);
            $entryUsername = trim((string)($entry['username'] ?? ''));
            $admin = [];
            if ($entryAdminId > 0 && isset($adminById[$entryAdminId])) {
                $admin = (array)$adminById[$entryAdminId];
            } elseif ($entryUsername !== '' && isset($adminByUsername[$entryUsername])) {
                $admin = (array)$adminByUsername[$entryUsername];
                if ($entryAdminId <= 0) {
                    $entryAdminId = (int)($admin['admin_id'] ?? 0);
                }
            }

            $resolvedUsername = trim((string)($admin['username'] ?? ''));
            if ($resolvedUsername === '') {
                $resolvedUsername = $entryUsername;
            }
            $resolvedTeam = trim((string)($admin['team_name'] ?? ''));
            if ($resolvedTeam === '') {
                $resolvedTeam = '未分组';
            }
            if ($resolvedUsername === '' && $entryAdminId > 0) {
                $resolvedUsername = '协同人#' . $entryAdminId;
            }
            if ($resolvedUsername === '') {
                continue;
            }

            $dedupKey = $entryAdminId > 0 ? ('id:' . $entryAdminId) : ('name:' . $resolvedUsername);
            if (isset($seen[$dedupKey])) {
                continue;
            }
            $seen[$dedupKey] = true;

            $collaborators[] = [
                'admin_id' => $entryAdminId,
                'username' => $resolvedUsername,
                'team_name' => $resolvedTeam,
            ];
        }

        $hasCollaborator = !empty($collaborators) && $collaboratorRate > 0;
        $ownerProfit = $hasCollaborator ? round($profit * $ownerRate / 100, 2) : round($profit, 2);
        $ownerDisplayRate = $hasCollaborator ? $ownerRate : 100.0;
        $rows = [[
            'admin_id' => $ownerId,
            'username' => $ownerName,
            'team_name' => $ownerTeam,
            'role' => 'owner',
            'rate' => $ownerDisplayRate,
            'order_count_weight' => 1,
            'money' => round($money, 2),
            'profit' => $ownerProfit,
        ]];
        if (!$hasCollaborator) {
            return $rows;
        }

        $collaboratorTotal = round($profit * $collaboratorRate / 100, 2);
        $count = count($collaborators);
        $avg = $count > 0 ? round($collaboratorTotal / $count, 2) : 0.0;
        $allocated = 0.0;
        foreach ($collaborators as $idx => $collaborator) {
            $jointProfit = ($idx === $count - 1) ? round($collaboratorTotal - $allocated, 2) : $avg;
            $allocated = round($allocated + $jointProfit, 2);
            $rows[] = [
                'admin_id' => (int)($collaborator['admin_id'] ?? 0),
                'username' => (string)($collaborator['username'] ?? ''),
                'team_name' => (string)($collaborator['team_name'] ?? '未分组'),
                'role' => 'collaborator',
                'rate' => $collaboratorRate,
                'order_count_weight' => 0,
                'money' => 0.0,
                'profit' => $jointProfit,
            ];
        }
        return $rows;
    }

    /**
     * 将元金额精确转为整型分，避免数万笔订单跨批次累计产生浮点误差。
     */
    public static function toCents($amount): int
    {
        return (int)round(((float)$amount) * 100);
    }

    /**
     * 将整型分还原为保留两位小数的元金额。
     */
    public static function fromCents(int $cents): float
    {
        return round($cents / 100, 2);
    }

    /**
     * 基于稳定主键游标（id > $lastId AND id <= $maxId ORDER BY id ASC）分批迭代订单查询，
     * 彻底消除 limit(20000) 统计截断：
     * - 稳定主键排序，不因 order_time 相同跳过或重复读取记录；
     * - 固定闭区间上界 max_id，不加长写锁且避免并发新插订单拖尾；
     * - 支持通过 $batchSize 灵活控制批次大小（默认 2000）。
     *
     * @param callable $queryFactory function(): \think\db\Query 每次返回带完整权限与筛选条件的新鲜 Query
     * @param callable $onBatch      function(array $rows): void
     * @param int      $batchSize
     * @param string   $idColumn
     * @return array{batches:int,total_rows:int,max_id:int}
     */
    public static function iterateQueryByIdCursor(callable $queryFactory, callable $onBatch, int $batchSize = 2000, string $idColumn = 'id'): array
    {
        $batchSize = max(1, (int)$batchSize);
        $maxIdVal = $queryFactory()->max($idColumn);
        $maxId = is_numeric($maxIdVal) ? (int)$maxIdVal : 0;
        if ($maxId <= 0) {
            return ['batches' => 0, 'total_rows' => 0, 'max_id' => 0];
        }

        $lastId = 0;
        $batches = 0;
        $totalRows = 0;
        $seenBatchGuard = 0;
        while ($lastId < $maxId) {
            $rows = $queryFactory()
                ->where($idColumn, '>', $lastId)
                ->where($idColumn, '<=', $maxId)
                ->order($idColumn, 'asc')
                ->limit($batchSize)
                ->select();
            if (is_object($rows) && method_exists($rows, 'toArray')) {
                $rowsArr = $rows->toArray();
            } elseif (is_array($rows)) {
                $rowsArr = $rows;
            } else {
                $rowsArr = iterator_to_array($rows);
            }

            if (empty($rowsArr)) {
                break;
            }

            $batchMaxId = $lastId;
            foreach ($rowsArr as $row) {
                $rid = (int)($row[$idColumn] ?? ($row['id'] ?? 0));
                if ($rid > $batchMaxId) {
                    $batchMaxId = $rid;
                }
            }
            if ($batchMaxId <= $lastId) {
                // 防御性保护：防止异常非单调主键导致死循环
                break;
            }

            $batches++;
            $totalRows += count($rowsArr);
            $onBatch($rowsArr);
            $lastId = $batchMaxId;

            if (count($rowsArr) < $batchSize) {
                break;
            }
            $seenBatchGuard++;
            if ($seenBatchGuard > 1000000) {
                break;
            }
        }

        return [
            'batches' => $batches,
            'total_rows' => $totalRows,
            'max_id' => $maxId,
        ];
    }

    /**
     * 创建支持跨批次流式增量聚合的业务员业绩累加器（全程整型分累计，保证 0 浮点误差与利润守恒）。
     */
    public function createPerformanceAccumulator(): array
    {
        return [
            'agg_map' => [],
            'total_profit_cents' => 0,
            'total_money_cents' => 0,
            'order_ids' => [],
        ];
    }

    /**
     * 将单笔订单增量合入业务员业绩累加器（按订单 id 去重防御，复用 splitOrderProfit）。
     */
    public function accumulateOrderPerformance(array &$state, array $order, array $adminById = []): void
    {
        $orderId = (int)($order['id'] ?? 0);
        if ($orderId > 0) {
            if (isset($state['order_ids'][$orderId])) {
                return;
            }
            $state['order_ids'][$orderId] = true;
        }

        $orderTime = trim((string)($order['order_time'] ?? ''));
        foreach ($this->splitOrderProfit($order, $adminById) as $splitRow) {
            $username = trim((string)($splitRow['username'] ?? ''));
            if ($username === '') {
                continue;
            }
            if (!isset($state['agg_map'][$username])) {
                $state['agg_map'][$username] = [
                    'username' => $username,
                    'order_count' => 0,
                    'total_profit_cents' => 0,
                    'total_money_cents' => 0,
                    'snap_team_name' => '',
                    'latest_order_time' => '',
                ];
            }
            $profitCents = self::toCents($splitRow['profit'] ?? 0);
            $moneyCents = self::toCents($splitRow['money'] ?? 0);
            $state['agg_map'][$username]['order_count'] += (int)($splitRow['order_count_weight'] ?? 0);
            $state['agg_map'][$username]['total_profit_cents'] += $profitCents;
            $state['agg_map'][$username]['total_money_cents'] += $moneyCents;

            $teamName = trim((string)($splitRow['team_name'] ?? ''));
            if ($teamName !== '' && ($state['agg_map'][$username]['latest_order_time'] === '' || strcmp($orderTime, (string)$state['agg_map'][$username]['latest_order_time']) >= 0)) {
                $state['agg_map'][$username]['snap_team_name'] = $teamName;
                $state['agg_map'][$username]['latest_order_time'] = $orderTime;
            }

            $state['total_profit_cents'] += $profitCents;
            $state['total_money_cents'] += $moneyCents;
        }
    }

    /**
     * 结束流式增量聚合，输出与 aggregateOrderPerformance 完全兼容的结果结构。
     */
    public function finalizePerformanceAccumulator(array $state): array
    {
        $aggMap = [];
        foreach ((array)($state['agg_map'] ?? []) as $username => $row) {
            $aggMap[$username] = [
                'username' => (string)($row['username'] ?? $username),
                'order_count' => (int)($row['order_count'] ?? 0),
                'total_profit' => self::fromCents((int)($row['total_profit_cents'] ?? 0)),
                'total_money' => self::fromCents((int)($row['total_money_cents'] ?? 0)),
                'snap_team_name' => (string)($row['snap_team_name'] ?? ''),
                'latest_order_time' => (string)($row['latest_order_time'] ?? ''),
            ];
        }
        return [
            'agg_map' => $aggMap,
            'total_profit' => self::fromCents((int)($state['total_profit_cents'] ?? 0)),
            'total_money' => self::fromCents((int)($state['total_money_cents'] ?? 0)),
        ];
    }

    public function aggregateOrderPerformance(array $orders, array $adminById = []): array
    {
        $state = $this->createPerformanceAccumulator();
        foreach ($orders as $order) {
            if (!is_array($order)) {
                continue;
            }
            $this->accumulateOrderPerformance($state, $order, $adminById);
        }
        return $this->finalizePerformanceAccumulator($state);
    }

    private function normalizeIdList(array $items): array
    {
        $ids = [];
        foreach ($items as $item) {
            $raw = trim((string)$item);
            if ($raw === '' || !preg_match('/^\d+$/', $raw)) {
                continue;
            }
            $id = (int)$raw;
            if ($id > 0) {
                $ids[$id] = $id;
            }
        }
        return array_values($ids);
    }

    private function toFloatOrNull($value): ?float
    {
        if ($value === null) {
            return null;
        }
        if (is_int($value) || is_float($value)) {
            return (float)$value;
        }
        $raw = trim((string)$value);
        if ($raw === '' || !is_numeric($raw)) {
            return null;
        }
        return (float)$raw;
    }

    private function parseJointPersonEntries($jointPerson): array
    {
        if ($jointPerson === null) {
            return [];
        }

        if (is_array($jointPerson)) {
            return $this->normalizeJointEntryList($jointPerson);
        }

        $raw = trim((string)$jointPerson);
        if ($raw === '') {
            return [];
        }

        if ($raw[0] === '[' || $raw[0] === '{') {
            $decoded = json_decode($raw, true);
            if (is_array($decoded)) {
                return $this->normalizeJointEntryList($decoded);
            }
        }

        $normalized = str_replace(['，', '、', ';', '|'], ',', $raw);
        $segments = explode(',', $normalized);
        $entries = [];
        foreach ($segments as $segment) {
            $this->appendJointEntryByValue($entries, $segment);
        }
        return $entries;
    }

    private function normalizeJointEntryList(array $items): array
    {
        $entries = [];
        foreach ($items as $item) {
            if (is_array($item)) {
                $adminId = 0;
                foreach (['admin_id', 'id', 'user_id', 'uid'] as $idKey) {
                    if (isset($item[$idKey]) && preg_match('/^\d+$/', trim((string)$item[$idKey]))) {
                        $adminId = (int)$item[$idKey];
                        break;
                    }
                }
                $username = '';
                foreach (['username', 'name', 'realname', 'user_name'] as $nameKey) {
                    if (isset($item[$nameKey])) {
                        $username = trim((string)$item[$nameKey]);
                        if ($username !== '') {
                            break;
                        }
                    }
                }
                if ($adminId > 0 || $username !== '') {
                    $entries[] = ['admin_id' => $adminId, 'username' => $username];
                }
                continue;
            }

            $this->appendJointEntryByValue($entries, $item);
        }

        return $entries;
    }

    private function appendJointEntryByValue(array &$entries, $value): void
    {
        $raw = trim((string)$value);
        if ($raw === '') {
            return;
        }
        if (preg_match('/^\d+$/', $raw)) {
            $entries[] = ['admin_id' => (int)$raw, 'username' => ''];
            return;
        }
        $entries[] = ['admin_id' => 0, 'username' => $raw];
    }
}
