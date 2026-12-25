<?php

namespace app\admin\service;

use app\admin\model\ClientFollow;
use think\Db;
use Throwable;

class ClientFollowService
{
    const NEXT_UP_TIME_DEFAULT_CLOCK = '09:00:00';

    /** 跟进身份快照：客户负责人 */
    const FOLLOW_ROLE_OWNER = 'owner';
    /** 跟进身份快照：客户协同人 */
    const FOLLOW_ROLE_COLLABORATOR = 'collaborator';
    /** 跟进身份快照：仅超管权限写入 */
    const FOLLOW_ROLE_ADMIN = 'admin';

    /** @var bool|null */
    private $followRoleColumnExists = null;

    /** @var bool|null */
    private $commentAuditColumnsExist = null;

    /**
     * 同一请求内权限上下文缓存（不改变规则，仅避免重复查库）
     * @var array<string, mixed>
     */
    private $requestPermissionCache = [];

    /**
     * 保存客户跟进记录，并同步更新 crm_leads 跟进字段
     *
     * @param int|string $leadsId
     * @param string $content
     * @param string|null $nextUpTime
     * @param array $operatorInfo ['admin_id' => int, 'username' => string]
     * @return array
     */
    public function saveFollow($leadsId, $content, $nextUpTime, $operatorInfo = [])
    {
        $leadsId = (int)$leadsId;
        $content = trim((string)$content);
        $nextUpTime = trim((string)$nextUpTime);
        $operatorId = (int)($operatorInfo['admin_id'] ?? 0);
        $operatorName = trim((string)($operatorInfo['username'] ?? ''));

        if ($leadsId <= 0) {
            return $this->fail('缺少客户ID');
        }
        if ($operatorId <= 0) {
            return $this->fail('登录状态已失效，请重新登录');
        }
        if ($content === '') {
            return $this->fail('请输入跟进内容');
        }

        // 不信任前端传入的 follow_role；身份仅由后端计算
        if (!$this->hasFollowRoleColumn()) {
            return $this->fail('跟进身份字段未就绪，请先执行数据库变更后再保存跟进');
        }

        $client = Db::table('crm_leads')->where('id', $leadsId)->find();
        if (!$client) {
            return $this->fail('客户不存在');
        }

        if (!$this->canOperateClient($client, $operatorId, $operatorName)) {
            return $this->fail('您没有权限操作该客户');
        }

        $followRole = $this->resolveFollowRole($client, $operatorId, $operatorName);
        if ($followRole === '') {
            return $this->fail('您没有权限操作该客户');
        }

        list($ok, $nextUpValue, $nextUpErrMsg) = $this->normalizeNextUpTimeValue($nextUpTime);
        if (!$ok) {
            return $this->fail($nextUpErrMsg);
        }

        $nowTimestamp = time();
        $nowDateTime = date('Y-m-d H:i:s', $nowTimestamp);

        Db::startTrans();
        try {
            // 提交时重新读取客户状态，避免弹窗期间客户已转移仍写入旧身份
            $freshClient = Db::table('crm_leads')
                ->where('id', $leadsId)
                ->lock(true)
                ->find();
            if (!$freshClient) {
                throw new \RuntimeException('客户不存在');
            }
            if (!$this->canOperateClient($freshClient, $operatorId, $operatorName)) {
                throw new \RuntimeException('您没有权限操作该客户');
            }
            $followRole = $this->resolveFollowRole($freshClient, $operatorId, $operatorName);
            if ($followRole === '') {
                throw new \RuntimeException('您没有权限操作该客户');
            }

            // 10 秒短窗防重：必须在行锁与权限确认之后，避免并发双插
            $duplicateComment = Db::table('crm_comment')
                ->where('leads_id', $leadsId)
                ->where('user_id', $operatorId)
                ->where('reply_msg', $content)
                ->where('is_deleted', 0)
                ->where('create_date', '>=', $nowTimestamp - 10)
                ->order('id', 'desc')
                ->find();

            if ($duplicateComment) {
                $dupCreateTs = (int)($duplicateComment['create_date'] ?? $nowTimestamp);
                $sameNextUp = $this->isSameNextUpTime($freshClient['next_up_time'] ?? null, $nextUpValue);

                if (!$sameNextUp) {
                    // 内容重复但下次跟进时间有变化：不插 comment，只更新 next_up_time / ut_time
                    Db::table('crm_leads')->where('id', $leadsId)->update([
                        'next_up_time' => $nextUpValue,
                        'ut_time' => $nowDateTime,
                    ]);
                    Db::commit();
                    return [
                        'code' => 0,
                        'msg' => '该跟进记录已保存，下次跟进时间已更新',
                        'data' => [
                            'leads_id' => $leadsId,
                            'reply_msg' => $content,
                            'create_date' => date('Y年m月d日 H:i', $dupCreateTs),
                            'next_up_time' => $this->formatNextUpTimeForDisplay($nextUpValue),
                            'follow_role' => $followRole,
                            'follow_role_text' => $this->getFollowRoleText($followRole),
                        ],
                    ];
                }

                Db::commit();
                return [
                    'code' => 0,
                    'msg' => '该跟进记录已保存，请勿重复提交',
                    'data' => [
                        'leads_id' => $leadsId,
                        'reply_msg' => $content,
                        'create_date' => date('Y年m月d日 H:i', $dupCreateTs),
                        'next_up_time' => $this->formatNextUpTimeForDisplay($freshClient['next_up_time'] ?? null),
                        'follow_role' => $followRole,
                        'follow_role_text' => $this->getFollowRoleText($followRole),
                    ],
                ];
            }

            Db::table('crm_comment')->insert([
                'leads_id' => $leadsId,
                'user_id' => $operatorId,
                'follow_role' => $followRole,
                'reply_msg' => $content,
                'create_date' => $nowTimestamp,
            ]);

            Db::table('crm_leads')->where('id', $leadsId)->update([
                'last_up_records' => $this->truncateLastUpRecords($content),
                'last_up_time' => $nowDateTime,
                'next_up_time' => $nextUpValue,
                'ut_time' => $nowDateTime,
            ]);

            Db::commit();

            return [
                'code' => 0,
                'msg' => '保存成功',
                'data' => [
                    'leads_id' => $leadsId,
                    'reply_msg' => $content,
                    'create_date' => date('Y年m月d日 H:i', $nowTimestamp),
                    'next_up_time' => $this->formatNextUpTimeForDisplay($nextUpValue),
                    'follow_role' => $followRole,
                    'follow_role_text' => $this->getFollowRoleText($followRole),
                ],
            ];
        } catch (Throwable $e) {
            Db::rollback();
            return $this->fail('保存跟进失败：' . $e->getMessage());
        }
    }

    /**
     * 比较两次下次跟进时间是否业务相同（兼容 NULL / 空串 / 可解析日期时间）
     */
    private function isSameNextUpTime($existing, $incoming)
    {
        return $this->normalizeNextUpForCompare($existing) === $this->normalizeNextUpForCompare($incoming);
    }

    /**
     * @param mixed $value
     * @return string 空表示无下次跟进；有值则尽量规范为 Y-m-d H:i:s
     */
    private function normalizeNextUpForCompare($value)
    {
        if ($value === null) {
            return '';
        }
        $raw = trim((string)$value);
        if ($raw === '' || strtolower($raw) === 'null' || strtolower($raw) === 'undefined') {
            return '';
        }
        $ts = strtotime($raw);
        if ($ts === false) {
            return $raw;
        }
        return date('Y-m-d H:i:s', $ts);
    }

    /**
     * 当前用户是否有权限操作客户（admin_id=1 超管放行）
     * 供颜色标记等场景复用，规则与跟进保存一致
     */
    public function canOperateClient(array $client, $operatorId, $operatorName)
    {
        return $this->resolveFollowRole($client, $operatorId, $operatorName) !== '';
    }

    /**
     * 计算跟进写入身份（不信任前端）
     * 优先级：owner > collaborator > admin
     *
     * @return string owner|collaborator|admin|''（空表示无写权限）
     */
    public function resolveFollowRole(array $client, $operatorId, $operatorName)
    {
        $operatorId = (int)$operatorId;
        $operatorName = trim((string)$operatorName);
        if ($operatorId <= 0) {
            return '';
        }

        $ownerName = trim((string)($client['pr_user'] ?? ''));
        if ($ownerName !== '' && $operatorName !== '' && $ownerName === $operatorName) {
            return self::FOLLOW_ROLE_OWNER;
        }

        if ($this->isJointPerson($client, $operatorId)) {
            return self::FOLLOW_ROLE_COLLABORATOR;
        }

        if ($operatorId === 1) {
            return self::FOLLOW_ROLE_ADMIN;
        }

        return '';
    }

    /**
     * 身份快照展示文案
     */
    public function getFollowRoleText($followRole)
    {
        $role = trim((string)$followRole);
        if ($role === self::FOLLOW_ROLE_OWNER) {
            return '客户负责人';
        }
        if ($role === self::FOLLOW_ROLE_COLLABORATOR) {
            return '客户协同人';
        }
        if ($role === self::FOLLOW_ROLE_ADMIN) {
            return '管理员';
        }
        if ($role === '') {
            return '初始负责人';
        }
        return '未知身份';
    }

    /**
     * 客户跟进只读权限（不扩大写权限）
     * 覆盖：负责人 / 协同人 / admin_id=1 / 全订单管理权限 / 全部客户列表可见 / 检查客户可见 / 检查订单可见
     */
    public function canReadClientFollow(array $client, $operatorId, $operatorName, array $adminContext = [])
    {
        $operatorId = (int)$operatorId;
        $operatorName = trim((string)$operatorName);
        $clientId = (int)($client['id'] ?? 0);
        if ($operatorId <= 0) {
            return false;
        }

        $adminContext = $this->normalizeFollowAdminContext($adminContext, $operatorId, $operatorName);
        $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $clientId);
        if (array_key_exists($cacheKey, $this->requestPermissionCache)) {
            return (bool)$this->requestPermissionCache[$cacheKey];
        }

        $allowed = $this->evaluateCanReadClientFollow($client, $operatorId, $operatorName, $adminContext);
        $this->requestPermissionCache[$cacheKey] = $allowed;
        return $allowed;
    }

    /**
     * 批量解析可读取跟进的客户 ID（与逐条 canReadClientFollow 结果等价）
     *
     * @param array<int,array> $clientsById [leads_id => clientRow]
     * @param int|string $operatorId
     * @param string $operatorName
     * @param array $adminContext
     * @return int[] 允许读取的客户 ID 列表
     */
    public function batchResolveReadableClientIds(array $clientsById, $operatorId, $operatorName, array $adminContext = [])
    {
        $operatorId = (int)$operatorId;
        $operatorName = trim((string)$operatorName);
        $adminContext = $this->normalizeFollowAdminContext($adminContext, $operatorId, $operatorName);

        if ($operatorId <= 0 || empty($clientsById)) {
            return [];
        }

        $allowed = [];
        $pending = [];
        foreach ($clientsById as $cid => $client) {
            $clientId = (int)($client['id'] ?? $cid);
            if ($clientId <= 0 || !is_array($client)) {
                continue;
            }
            $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $clientId);
            if (array_key_exists($cacheKey, $this->requestPermissionCache)) {
                if ($this->requestPermissionCache[$cacheKey]) {
                    $allowed[$clientId] = true;
                }
                continue;
            }
            if ($this->canOperateClient($client, $operatorId, $operatorName)) {
                $this->requestPermissionCache[$cacheKey] = true;
                $allowed[$clientId] = true;
                continue;
            }
            $pending[$clientId] = $client;
        }

        if (empty($pending)) {
            return array_map('intval', array_keys($allowed));
        }

        $adminInfo = [
            'admin_id' => $operatorId,
            'username' => $operatorName,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
        ];
        if ($this->cachedCanManageAllOrders($adminInfo)) {
            foreach ($pending as $clientId => $client) {
                $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $clientId);
                $this->requestPermissionCache[$cacheKey] = true;
                $allowed[$clientId] = true;
            }
            return array_map('intval', array_keys($allowed));
        }

        $pendingIds = array_map('intval', array_keys($pending));
        $listVisibleIds = $this->batchFindClientListVisibleIds($pendingIds);
        foreach ($listVisibleIds as $vid) {
            $vid = (int)$vid;
            if ($vid <= 0 || !isset($pending[$vid])) {
                continue;
            }
            $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $vid);
            $this->requestPermissionCache[$cacheKey] = true;
            $allowed[$vid] = true;
            unset($pending[$vid]);
        }

        if (!empty($pending)) {
            $checkVisibleIds = $this->batchFindCheckClientVisibleIds(
                array_map('intval', array_keys($pending)),
                $operatorId,
                $operatorName,
                $adminContext
            );
            foreach ($checkVisibleIds as $vid) {
                $vid = (int)$vid;
                if ($vid <= 0 || !isset($pending[$vid])) {
                    continue;
                }
                $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $vid);
                $this->requestPermissionCache[$cacheKey] = true;
                $allowed[$vid] = true;
                unset($pending[$vid]);
            }
        }

        $bridgeContext = [
            'admin_id' => $operatorId,
            'username' => $operatorName,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
            'team_name' => (string)($adminContext['team_name'] ?? ''),
        ];
        foreach ($pending as $clientId => $client) {
            $ok = $this->canReadByVisibleCheckOrder($client, $bridgeContext);
            $cacheKey = $this->buildCanReadFollowCacheKey($operatorId, $operatorName, $adminContext, $clientId);
            $this->requestPermissionCache[$cacheKey] = $ok;
            if ($ok) {
                $allowed[$clientId] = true;
            }
        }

        return array_map('intval', array_keys($allowed));
    }

    /**
     * 单客户跟进只读权限核心判断（无请求缓存写入；由 canReadClientFollow 包装）
     */
    private function evaluateCanReadClientFollow(array $client, $operatorId, $operatorName, array $adminContext)
    {
        if ($this->canOperateClient($client, $operatorId, $operatorName)) {
            return true;
        }

        $adminInfo = [
            'admin_id' => $operatorId,
            'username' => $operatorName,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
        ];
        if ($this->cachedCanManageAllOrders($adminInfo)) {
            return true;
        }

        $clientId = (int)($client['id'] ?? 0);
        if ($clientId <= 0) {
            return false;
        }

        $listVisible = $this->batchFindClientListVisibleIds([$clientId]);
        if (!empty($listVisible)) {
            return true;
        }

        $checkVisible = $this->batchFindCheckClientVisibleIds(
            [$clientId],
            $operatorId,
            $operatorName,
            $adminContext
        );
        if (!empty($checkVisible)) {
            return true;
        }

        $bridgeContext = [
            'admin_id' => $operatorId,
            'username' => $operatorName,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
            'team_name' => (string)($adminContext['team_name'] ?? ''),
        ];
        return $this->canReadByVisibleCheckOrder($client, $bridgeContext);
    }

    /**
     * 批量：客户列表可见 ID（一次 buildClientSearchAllBaseQuery + whereIn）
     *
     * @param int[] $clientIds
     * @return int[]
     */
    private function batchFindClientListVisibleIds(array $clientIds)
    {
        $clientIds = array_values(array_unique(array_filter(array_map('intval', $clientIds))));
        if (empty($clientIds)) {
            return [];
        }

        // 可见范围依赖当前请求会话身份（Admin::getMyInfo），键中带 aid 避免误复用
        $sessionAid = (int)(session('aid') ?: 0);
        $cacheBucketKey = 'client_list_visible_set|' . $sessionAid;
        if (!array_key_exists($cacheBucketKey, $this->requestPermissionCache)) {
            $this->requestPermissionCache[$cacheBucketKey] = [];
        }
        /** @var array<int,bool> $known */
        $known = &$this->requestPermissionCache[$cacheBucketKey];

        $needQuery = [];
        $found = [];
        foreach ($clientIds as $id) {
            if (array_key_exists($id, $known)) {
                if ($known[$id]) {
                    $found[] = $id;
                }
            } else {
                $needQuery[] = $id;
            }
        }

        if (!empty($needQuery)) {
            $rows = model('Client')->buildClientSearchAllBaseQuery([])
                ->whereIn('l.id', $needQuery)
                ->column('l.id');
            $hit = [];
            foreach ((array)$rows as $rid) {
                $rid = (int)$rid;
                if ($rid > 0) {
                    $hit[$rid] = true;
                    $found[] = $rid;
                }
            }
            foreach ($needQuery as $qid) {
                $known[$qid] = isset($hit[$qid]);
            }
        }

        return array_values(array_unique($found));
    }

    /**
     * 批量：检查客户可见 ID（一次 buildCheckClientQuery + whereIn）
     *
     * @param int[] $clientIds
     * @param int $operatorId
     * @param string $operatorName
     * @param array $adminContext
     * @return int[]
     */
    private function batchFindCheckClientVisibleIds(array $clientIds, $operatorId, $operatorName, array $adminContext)
    {
        $clientIds = array_values(array_unique(array_filter(array_map('intval', $clientIds))));
        if (empty($clientIds)) {
            return [];
        }

        $visibleUsers = $this->cachedCheckClientVisibleUsernames($adminContext);
        $currentAdmin = [
            'admin_id' => $operatorId,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
            'username' => $operatorName,
            'is_super_admin' => $this->cachedIsCheckClientFullViewer($adminContext) ? 1 : 0,
        ];
        $bucketKey = 'check_client_visible_set|'
            . (int)$operatorId . '|'
            . trim((string)$operatorName) . '|'
            . (int)($adminContext['group_id'] ?? 0) . '|'
            . (int)$currentAdmin['is_super_admin'];
        if (!array_key_exists($bucketKey, $this->requestPermissionCache)) {
            $this->requestPermissionCache[$bucketKey] = [];
        }
        /** @var array<int,bool> $known */
        $known = &$this->requestPermissionCache[$bucketKey];

        $needQuery = [];
        $found = [];
        foreach ($clientIds as $id) {
            if (array_key_exists($id, $known)) {
                if ($known[$id]) {
                    $found[] = $id;
                }
            } else {
                $needQuery[] = $id;
            }
        }

        if (!empty($needQuery)) {
            $built = model('Client')->buildCheckClientQuery(
                ['__id_in' => $needQuery],
                $visibleUsers,
                $currentAdmin
            );
            $hit = [];
            if ($built !== null && !empty($built['query'])) {
                $rows = $built['query']->column('l.id');
                foreach ((array)$rows as $rid) {
                    $rid = (int)$rid;
                    if ($rid > 0) {
                        $hit[$rid] = true;
                        $found[] = $rid;
                    }
                }
            }
            foreach ($needQuery as $qid) {
                $known[$qid] = isset($hit[$qid]);
            }
        }

        return array_values(array_unique($found));
    }

    /**
     * @param array $adminContext
     * @param int $operatorId
     * @param string $operatorName
     * @return array
     */
    private function normalizeFollowAdminContext(array $adminContext, $operatorId, $operatorName)
    {
        return [
            'admin_id' => (int)($adminContext['admin_id'] ?? $operatorId),
            'username' => trim((string)($adminContext['username'] ?? $operatorName)),
            'group_id' => (int)($adminContext['group_id'] ?? 0),
            'team_name' => (string)($adminContext['team_name'] ?? ''),
        ];
    }

    /**
     * @param int $operatorId
     * @param string $operatorName
     * @param array $adminContext
     * @param int $clientId
     * @return string
     */
    private function buildCanReadFollowCacheKey($operatorId, $operatorName, array $adminContext, $clientId)
    {
        return 'can_read_follow|'
            . (int)$operatorId . '|'
            . trim((string)$operatorName) . '|'
            . (int)($adminContext['group_id'] ?? 0) . '|'
            . trim((string)($adminContext['team_name'] ?? '')) . '|'
            . (int)$clientId;
    }

    /**
     * 检查订单只读桥接：当前用户对某客户对应的检查订单拥有查看权限时，允许只读跟进
     * 不扩大写权限；可见用户名复用 CheckOrderService::getAllowedUsernames，不复制特殊账号名单
     */
    private function canReadByVisibleCheckOrder(array $client, array $adminContext)
    {
        $clientId = (int)($client['id'] ?? 0);
        if ($clientId <= 0) {
            return false;
        }

        $allowedUsernames = $this->cachedCheckOrderAllowedUsernames($adminContext);
        $allowedUsernames = array_values(array_unique(array_filter(array_map('trim', (array)$allowedUsernames))));
        if (empty($allowedUsernames)) {
            return false;
        }

        $contactRows = Db::table('crm_contacts')
            ->where('leads_id', $clientId)
            ->where('is_delete', 0)
            ->column('contact_value');
        if (empty($contactRows)) {
            return false;
        }

        // 先去重候选联系方式，再批量唯一解析（口径与逐条 resolveUniqueLeadsIdByContact 一致）
        $candidateRaws = [];
        $normByRaw = [];
        $seen = [];
        foreach ($contactRows as $raw) {
            $raw = trim((string)$raw);
            if ($raw === '') {
                continue;
            }
            $norm = OrderService::normalizeContact($raw);
            $seenKey = $norm !== '' ? $norm : $raw;
            if (isset($seen[$seenKey])) {
                continue;
            }
            $seen[$seenKey] = true;
            $candidateRaws[] = $raw;
            $normByRaw[$raw] = $norm;
        }

        if (empty($candidateRaws)) {
            return false;
        }

        $matchMap = OrderService::batchResolveUniqueLeadsIdByContacts($candidateRaws);
        $uniqueRaw = [];
        $uniqueNormalized = [];
        foreach ($candidateRaws as $raw) {
            $match = $matchMap[$raw] ?? null;
            if (empty($match['ok']) || (int)($match['leads_id'] ?? 0) !== $clientId) {
                continue;
            }
            $uniqueRaw[] = $raw;
            $norm = $normByRaw[$raw] ?? '';
            if ($norm !== '') {
                $uniqueNormalized[] = $norm;
            }
        }

        $uniqueRaw = array_values(array_unique(array_filter($uniqueRaw)));
        $uniqueNormalized = array_values(array_unique(array_filter($uniqueNormalized)));
        if (empty($uniqueRaw) && empty($uniqueNormalized)) {
            return false;
        }

        $orderId = Db::table('crm_client_order')
            ->where('check_status', 2)
            ->where('is_deleted', 0)
            ->where('pr_user', 'in', $allowedUsernames)
            ->where(function ($query) use ($uniqueRaw, $uniqueNormalized) {
                if (!empty($uniqueRaw)) {
                    $query->whereIn('contact', $uniqueRaw);
                }
                foreach ($uniqueNormalized as $norm) {
                    $query->whereOrRaw(
                        "REPLACE(REPLACE(REPLACE(IFNULL(contact,''), '+', ''), '-', ''), ' ', '') = '"
                        . addslashes($norm) . "'"
                    );
                }
            })
            ->value('id');

        return !empty($orderId);
    }

    /**
     * 请求内缓存：订单全量管理权限（纯计算，结果恒等）
     */
    private function cachedCanManageAllOrders(array $adminInfo): bool
    {
        $key = 'manage_all|' . (int)($adminInfo['admin_id'] ?? 0)
            . '|' . trim((string)($adminInfo['username'] ?? ''))
            . '|' . (int)($adminInfo['group_id'] ?? 0);
        if (!array_key_exists($key, $this->requestPermissionCache)) {
            $this->requestPermissionCache[$key] = (bool)OrderService::canManageAllOrders($adminInfo);
        }
        return (bool)$this->requestPermissionCache[$key];
    }

    /**
     * 请求内缓存：检查客户全员查看识别
     */
    private function cachedIsCheckClientFullViewer(array $adminContext): bool
    {
        $key = 'check_client_full|' . (int)($adminContext['admin_id'] ?? 0)
            . '|' . (int)($adminContext['group_id'] ?? 0);
        if (!array_key_exists($key, $this->requestPermissionCache)) {
            $this->requestPermissionCache[$key] = (bool)$this->isCheckClientFullViewer($adminContext);
        }
        return (bool)$this->requestPermissionCache[$key];
    }

    /**
     * 请求内缓存：检查客户可见业务员用户名（避免每个客户重复查 admin）
     *
     * @return string[]
     */
    private function cachedCheckClientVisibleUsernames(array $adminContext): array
    {
        $key = 'check_client_users|' . (int)($adminContext['admin_id'] ?? 0)
            . '|' . trim((string)($adminContext['username'] ?? ''))
            . '|' . (int)($adminContext['group_id'] ?? 0)
            . '|' . trim((string)($adminContext['team_name'] ?? ''));
        if (!array_key_exists($key, $this->requestPermissionCache)) {
            $this->requestPermissionCache[$key] = $this->resolveCheckClientVisibleUsernames($adminContext);
        }
        return (array)$this->requestPermissionCache[$key];
    }

    /**
     * 请求内缓存：检查订单可见业务员用户名（桥接规则不变）
     *
     * @return string[]
     */
    private function cachedCheckOrderAllowedUsernames(array $adminContext): array
    {
        $key = 'check_order_users|' . (int)($adminContext['admin_id'] ?? 0)
            . '|' . trim((string)($adminContext['username'] ?? ''))
            . '|' . (int)($adminContext['group_id'] ?? 0)
            . '|' . trim((string)($adminContext['team_name'] ?? ''));
        if (!array_key_exists($key, $this->requestPermissionCache)) {
            $checkOrderService = new CheckOrderService();
            $this->requestPermissionCache[$key] = $checkOrderService->getAllowedUsernames($adminContext);
        }
        return (array)$this->requestPermissionCache[$key];
    }

    /**
     * 为评论行附加跟进身份展示字段（增量，不覆盖原字段）
     */
    public function appendFollowRoleDisplay(array $comment)
    {
        $role = '';
        if (array_key_exists('follow_role', $comment)) {
            $role = trim((string)$comment['follow_role']);
        }
        $comment['follow_role'] = $role;
        $comment['follow_role_text'] = $this->getFollowRoleText($role);
        return $comment;
    }

    /**
     * 批量获取每个客户最新一条有效跟进（crm_comment，is_deleted=0）
     * 排序：create_date DESC, id DESC；兼容 MySQL 5.7，有界查询。
     *
     * @param int[] $leadsIds
     * @return array<int, array> leads_id => 评论行（含 username / follow_role_text / create_date 原文）
     */
    public function batchGetLatestValidComments(array $leadsIds)
    {
        $leadsIds = array_values(array_unique(array_filter(array_map('intval', $leadsIds))));
        if (empty($leadsIds)) {
            return [];
        }

        $map = [];
        foreach (array_chunk($leadsIds, 100) as $chunk) {
            if (empty($chunk)) {
                continue;
            }
            $idList = implode(',', $chunk);
            // 相关子查询：每个 leads_id 取 create_date DESC, id DESC 的第一条
            $rows = Db::query(
                "SELECT c.id, c.leads_id, c.reply_msg, c.create_date, c.follow_role, c.user_id, a.username
                 FROM crm_comment c
                 LEFT JOIN admin a ON c.user_id = a.admin_id
                 WHERE c.is_deleted = 0
                   AND c.leads_id IN ({$idList})
                   AND c.id = (
                       SELECT c2.id
                       FROM crm_comment c2
                       WHERE c2.leads_id = c.leads_id
                         AND c2.is_deleted = 0
                       ORDER BY c2.create_date DESC, c2.id DESC
                       LIMIT 1
                   )"
            );
            if (!is_array($rows)) {
                continue;
            }
            foreach ($rows as $row) {
                $lid = (int)($row['leads_id'] ?? 0);
                if ($lid <= 0) {
                    continue;
                }
                $row = $this->appendFollowRoleDisplay($row);
                $map[$lid] = $row;
            }
        }

        return $map;
    }

    /**
     * 获取客户最近 N 条有效跟进（口径与 batchGetLatestValidComments 一致）
     *
     * @param int $leadsId
     * @param int $limit
     * @return array
     */
    public function getRecentValidFollowComments($leadsId, $limit = 10)
    {
        $leadsId = (int)$leadsId;
        $limit = max(1, min(10, (int)$limit));
        if ($leadsId <= 0) {
            return [];
        }

        $rows = Db::table('crm_comment')
            ->alias('com')
            ->leftJoin('admin adm', 'com.user_id = adm.admin_id')
            ->where('com.leads_id', $leadsId)
            ->where('com.is_deleted', 0)
            ->field('com.id, com.leads_id, com.reply_msg, com.create_date, com.follow_role, com.user_id, adm.username')
            ->order('com.create_date desc, com.id desc')
            ->limit($limit)
            ->select();

        if (!is_array($rows)) {
            return [];
        }

        $list = [];
        foreach ($rows as $row) {
            $row = $this->appendFollowRoleDisplay($row);
            $createDate = $row['create_date'] ?? '';
            if (is_numeric($createDate)) {
                $timeText = date('Y-m-d H:i:s', (int)$createDate);
            } else {
                $ts = strtotime((string)$createDate);
                $timeText = $ts ? date('Y-m-d H:i:s', $ts) : (string)$createDate;
            }
            $list[] = [
                'id' => (int)($row['id'] ?? 0),
                'create_date' => $timeText,
                'username' => (string)($row['username'] ?? ''),
                'follow_role' => (string)($row['follow_role'] ?? ''),
                'follow_role_text' => (string)($row['follow_role_text'] ?? ''),
                'reply_msg' => (string)($row['reply_msg'] ?? ''),
            ];
        }

        return $list;
    }

    /**
     * 校验单个客户是否可操作（重新查库，不信任前端）
     *
     * @return array{ok:bool,msg:string,client?:array}
     */
    public function assertCanOperateClientId($leadsId, $operatorId, $operatorName): array
    {
        $leadsId = (int)$leadsId;
        $operatorId = (int)$operatorId;
        $operatorName = trim((string)$operatorName);

        if ($leadsId <= 0) {
            return ['ok' => false, 'msg' => '缺少客户ID'];
        }
        if ($operatorId <= 0) {
            return ['ok' => false, 'msg' => '登录状态已失效，请重新登录'];
        }

        $client = Db::table('crm_leads')->where('id', $leadsId)->find();
        if (!$client) {
            return ['ok' => false, 'msg' => '客户不存在'];
        }

        if (!$this->canOperateClient($client, $operatorId, $operatorName)) {
            return ['ok' => false, 'msg' => '您没有权限操作该客户'];
        }

        return ['ok' => true, 'msg' => '', 'client' => $client];
    }

    /**
     * 批量预校验客户操作权限：整批原子，任一失败则整批拒绝
     *
     * @param array $leadsIds
     * @param int|string $operatorId
     * @param string $operatorName
     * @return array{ok:bool,msg:string,leads_ids?:int[]}
     */
    public function assertCanOperateAllClientIds(array $leadsIds, $operatorId, $operatorName): array
    {
        $operatorId = (int)$operatorId;
        $operatorName = trim((string)$operatorName);

        if ($operatorId <= 0) {
            return ['ok' => false, 'msg' => '登录状态已失效，请重新登录'];
        }

        $leadsIds = array_values(array_unique(array_filter(array_map('intval', $leadsIds), function ($v) {
            return $v > 0;
        })));
        if (empty($leadsIds)) {
            return ['ok' => false, 'msg' => '请先选择客户'];
        }

        $clients = Db::table('crm_leads')
            ->whereIn('id', $leadsIds)
            ->field('id,pr_user,joint_person')
            ->select();
        $clientMap = [];
        foreach ($clients as $client) {
            $clientMap[(int)$client['id']] = $client;
        }

        foreach ($leadsIds as $lid) {
            if (!isset($clientMap[$lid])) {
                return ['ok' => false, 'msg' => '客户不存在（ID:' . $lid . '）'];
            }
            if (!$this->canOperateClient($clientMap[$lid], $operatorId, $operatorName)) {
                return ['ok' => false, 'msg' => '您没有权限操作客户（ID:' . $lid . '），整批已拒绝'];
            }
        }

        return ['ok' => true, 'msg' => '', 'leads_ids' => $leadsIds];
    }

    /**
     * 判断是否协同人：兼容 JSON 数组和逗号分隔两种存储格式
     */
    private function isJointPerson(array $client, $operatorId)
    {
        $jointRaw = trim((string)($client['joint_person'] ?? ''));
        if ($jointRaw === '') {
            return false;
        }

        $jointIds = [];
        if (preg_match('/^\s*\[.*\]\s*$/', $jointRaw)) {
            $decoded = json_decode($jointRaw, true);
            if (is_array($decoded)) {
                $jointIds = $decoded;
            }
        } else {
            $jointIds = array_values(array_filter(explode(',', $jointRaw)));
        }

        return in_array((string)$operatorId, array_map('strval', $jointIds), true);
    }

    /**
     * 标准化 next_up_time：
     * - 有值：校验并格式化为 Y-m-d H:i:s
     * - 无值：按字段可空性写入 NULL 或空字符串
     */
    private function normalizeNextUpTimeValue($nextUpTime)
    {
        if ($nextUpTime !== '') {
            if (preg_match('/^(\d{4}-\d{2}-\d{2})$/', $nextUpTime, $dateOnlyMatch)) {
                return [true, $dateOnlyMatch[1] . ' ' . self::NEXT_UP_TIME_DEFAULT_CLOCK, ''];
            }
            if (preg_match('/^(\d{4}-\d{2}-\d{2})\s+00:00:00$/', $nextUpTime, $midnightMatch)) {
                return [true, $midnightMatch[1] . ' ' . self::NEXT_UP_TIME_DEFAULT_CLOCK, ''];
            }

            $timestamp = strtotime($nextUpTime);
            if ($timestamp === false) {
                return [false, null, '下次跟进时间格式不正确'];
            }

            $normalized = date('Y-m-d H:i:s', $timestamp);
            if (substr($normalized, 11, 8) === '00:00:00') {
                $normalized = substr($normalized, 0, 10) . ' ' . self::NEXT_UP_TIME_DEFAULT_CLOCK;
            }
            return [true, $normalized, ''];
        }

        return [true, $this->emptyNextUpTimeValue(), ''];
    }

    /**
     * next_up_time 置空值的兼容处理
     */
    private function emptyNextUpTimeValue()
    {
        try {
            $column = Db::query("SHOW COLUMNS FROM `crm_leads` LIKE 'next_up_time'");
            if (!empty($column) && isset($column[0]['Null']) && strtoupper((string)$column[0]['Null']) === 'YES') {
                return null;
            }
        } catch (Throwable $e) {
            // 忽略字段探测异常，默认回退为空字符串
        }

        return '';
    }

    /**
     * next_up_time 展示值格式化（仅用于返回前端展示）。
     */
    public function formatNextUpTimeForDisplay($nextUpTime)
    {
        if ($nextUpTime === null) {
            return '';
        }

        $raw = trim((string)$nextUpTime);
        if ($raw === '' || strtolower($raw) === 'null' || strtolower($raw) === 'undefined') {
            return '';
        }

        $timestamp = strtotime($raw);
        if ($timestamp === false) {
            return $raw;
        }

        return date('Y-m-d H:i:s', $timestamp);
    }

    /**
     * 跟进弹窗客户信息组装（控制器调度，service 统一组装展示字段）。
     *
     * @param array $operatorInfo ['admin_id'=>int,'username'=>string] 可选，传入时附加当前操作人身份
     */
    public function buildFollowClientDetailData(array $client, $clientId, array $operatorInfo = [])
    {
        if (!array_key_exists('next_up_time', $client)) {
            $client['next_up_time'] = '';
        }
        $client['next_up_time'] = $this->formatNextUpTimeForDisplay($client['next_up_time']);

        // 主/辅电话（1=主，3=辅）
        $mainPhone = '';
        $auxPhone = '';
        $contacts = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->where('leads_id', (int)$clientId)
            ->whereIn('contact_type', [1, 3])
            ->order('id', 'asc')
            ->field('contact_type, contact_value')
            ->select();
        foreach ($contacts as $c) {
            if ($c['contact_type'] == 1 && $mainPhone === '') {
                $mainPhone = $c['contact_value'];
            } elseif ($c['contact_type'] == 3 && $auxPhone === '') {
                $auxPhone = $c['contact_value'];
            }
        }
        $client['main_phone'] = $mainPhone;
        $client['aux_phone'] = $auxPhone;

        // 客户状态展示名
        $khStatusValue = $client['kh_status'] ?? '';
        $statusName = $khStatusValue;
        if (is_numeric($khStatusValue)) {
            $statusInfo = Db::table('crm_client_status')->where('id', $khStatusValue)->find();
            if ($statusInfo) {
                $statusName = $statusInfo['status_name'];
            }
        }
        $client['kh_status_name'] = $statusName;

        // 客户级别展示名（兼容新老数据）
        $rankMap = Db::table('crm_client_rank')->column('rank_code', 'id');
        $rankNameMap = [];
        foreach ($rankMap as $rankId => $rankName) {
            $rankNameMap[(string)$rankId] = trim((string)$rankName);
        }
        $rawKhRank = trim((string)($client['kh_rank'] ?? ''));
        if ($rawKhRank === '') {
            $client['kh_rank_name'] = '';
        } elseif (preg_match('/^\d+$/', $rawKhRank)) {
            $client['kh_rank_name'] = isset($rankNameMap[$rawKhRank]) && trim((string)$rankNameMap[$rawKhRank]) !== ''
                ? trim((string)$rankNameMap[$rawKhRank])
                : $rawKhRank;
        } else {
            $client['kh_rank_name'] = $rawKhRank;
        }

        // 所属渠道名称
        $inquiryValue = $client['inquiry_id'] ?? '';
        $inquiryName = $inquiryValue;
        if (is_numeric($inquiryValue)) {
            $inquiryInfo = Db::table('crm_inquiry')->where('id', $inquiryValue)->find();
            if ($inquiryInfo) {
                $inquiryName = $inquiryInfo['inquiry_name'];
            }
        }
        $client['inquiry_name'] = $inquiryName;

        // 运营端口名称
        $portValue = $client['port_id'] ?? '';
        $portName = $portValue;
        if (is_numeric($portValue)) {
            $portInfo = Db::table('crm_inquiry_port')->where('id', $portValue)->find();
            if ($portInfo) {
                $portName = $portInfo['port_name'];
            }
        }
        $client['port_name'] = $portName;

        // 产品名称
        $productValue = $client['product_name'] ?? '';
        $productName = $productValue;
        if (is_numeric($productValue) && !empty($productValue)) {
            $productInfo = Db::table('crm_products')->where('id', $productValue)->find();
            if ($productInfo) {
                $productName = $productInfo['product_name'];
            }
        }
        $client['product_name'] = $productName;

        // 协同人
        $jointPersonIds = [];
        $jointPersonNames = [];
        if (!empty($client['joint_person'])) {
            $jp = $client['joint_person'];
            if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                $tmp = json_decode($jp, true);
                if (is_array($tmp)) {
                    $jointPersonIds = $tmp;
                }
            } else {
                $jointPersonIds = array_values(array_filter(explode(',', $jp)));
            }

            if (!empty($jointPersonIds)) {
                $adminMap = Db::table('admin')
                    ->whereIn('admin_id', $jointPersonIds)
                    ->column('username', 'admin_id');
                foreach ($jointPersonIds as $uid) {
                    $jointPersonNames[] = $adminMap[$uid] ?? (string)$uid;
                }
            }
        }
        $client['joint_person_ids'] = $jointPersonIds;
        $client['joint_person_names'] = implode('、', $jointPersonNames);

        $operatorId = (int)($operatorInfo['admin_id'] ?? 0);
        $operatorName = trim((string)($operatorInfo['username'] ?? ''));
        if ($operatorId > 0) {
            $currentRole = $this->resolveFollowRole($client, $operatorId, $operatorName);
            $client['current_operator'] = $operatorName;
            $client['current_role'] = $currentRole;
            $client['current_role_text'] = $currentRole !== ''
                ? $this->getFollowRoleText($currentRole)
                : '';
            $client['can_write_follow'] = $currentRole !== '';
        }

        return $client;
    }

    /**
     * 获取并格式化跟进历史（统一时间格式）。
     */
    public function getFollowComments($clientId)
    {
        $comments = Db::table('crm_comment')
            ->alias('com')
            ->join('admin adm', 'com.user_id = adm.admin_id')
            ->where(['leads_id' => (int)$clientId, 'is_deleted' => 0])
            ->field('com.*, adm.username, adm.avatar')
            ->order('com.create_date desc')
            ->select();

        foreach ($comments as &$comment) {
            $comment['create_date'] = date('Y年m月d日 H:i', $comment['create_date']);
            $comment = $this->appendFollowRoleDisplay($comment);
        }
        unset($comment);

        return $comments;
    }

    /**
     * 批量快速跟进列表行组装（字段口径与“我的客户”保持一致）
     *
     * @param array $rows
     * @param array $markMap 行颜色标记：[leads_id => bg_color]，无标记则该行 bg_color 返回空字符串
     * @param array $remarkMap 行标记备注：[leads_id => remark]，无备注则该行 remark 返回空字符串（V2 新增，不影响原有 markMap 用法）
     */
    public function buildQuickFollowListRows(array $rows, array $markMap = [], array $remarkMap = [])
    {
        if (empty($rows)) {
            return [];
        }

        $leadIds = array_values(array_filter(array_map('intval', array_column($rows, 'id'))));
        if (empty($leadIds)) {
            return [];
        }

        $inquiryMap = Db::table('crm_inquiry')->column('inquiry_name', 'id');
        $portMap = Db::table('crm_inquiry_port')->column('port_name', 'id');
        $rankMap = Db::table('crm_client_rank')->column('rank_code', 'id');

        $productIds = array_values(array_unique(array_filter(array_map('intval', array_column($rows, 'product_name')))));
        $productNameMap = [];
        if (!empty($productIds)) {
            $productRows = Db::table('crm_products')->whereIn('id', $productIds)->select();
            $categoryIds = array_values(array_unique(array_filter(array_map('intval', array_column($productRows, 'category_id')))));
            $categoryNameMap = !empty($categoryIds)
                ? Db::table('crm_product_category')->whereIn('id', $categoryIds)->column('category_name', 'id')
                : [];
            foreach ($productRows as $prod) {
                $prodId = (int)($prod['id'] ?? 0);
                if ($prodId <= 0) {
                    continue;
                }
                $supplierName = isset($categoryNameMap[$prod['category_id']]) ? $categoryNameMap[$prod['category_id']] : '';
                $productNameMap[$prodId] = $prod['product_name'] . ($supplierName ? "({$supplierName})" : '');
            }
        }

        $phoneMap = [];
        $contacts = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->whereIn('leads_id', $leadIds)
            ->whereIn('contact_type', [1, 3])
            ->order('id', 'asc')
            ->field('leads_id, contact_type, contact_value')
            ->select();
        foreach ($contacts as $c) {
            $lid = (int)$c['leads_id'];
            if (!isset($phoneMap[$lid])) {
                $phoneMap[$lid] = ['main' => '', 'aux' => ''];
            }
            if ((int)$c['contact_type'] === 1 && $phoneMap[$lid]['main'] === '') {
                $phoneMap[$lid]['main'] = (string)$c['contact_value'];
            } elseif ((int)$c['contact_type'] === 3 && $phoneMap[$lid]['aux'] === '') {
                $phoneMap[$lid]['aux'] = (string)$c['contact_value'];
            }
        }

        $out = [];
        foreach ($rows as $row) {
            $id = (int)($row['id'] ?? 0);
            if ($id <= 0) {
                continue;
            }

            $productRaw = $row['product_name'] ?? '';
            $productDisplay = (string)$productRaw;
            if ($productRaw !== '' && is_numeric($productRaw)) {
                $productId = (int)$productRaw;
                $productDisplay = isset($productNameMap[$productId]) ? (string)$productNameMap[$productId] : (string)$productRaw;
            }

            $inquiryId = $row['inquiry_id'] ?? '';
            $portId = $row['port_id'] ?? '';
            $rawKhRank = trim((string)($row['kh_rank'] ?? ''));
            if ($rawKhRank === '') {
                $rankDisplay = '';
            } elseif (preg_match('/^\d+$/', $rawKhRank)) {
                $rankDisplay = isset($rankMap[$rawKhRank]) && trim((string)$rankMap[$rawKhRank]) !== ''
                    ? trim((string)$rankMap[$rawKhRank])
                    : $rawKhRank;
            } else {
                $rankDisplay = $rawKhRank;
            }

            $out[] = [
                'id' => $id,
                'kh_name' => (string)($row['kh_name'] ?? ''),
                'main_phone' => isset($phoneMap[$id]) ? (string)$phoneMap[$id]['main'] : '',
                'aux_phone' => isset($phoneMap[$id]) ? (string)$phoneMap[$id]['aux'] : '',
                'product_name' => $productDisplay,
                'inquiry_name' => isset($inquiryMap[$inquiryId]) ? (string)$inquiryMap[$inquiryId] : (string)$inquiryId,
                'port_name' => isset($portMap[$portId]) ? (string)$portMap[$portId] : (string)$portId,
                'kh_rank' => (string)($row['kh_rank'] ?? ''),
                'kh_rank_name' => $rankDisplay,
                'last_up_records' => (string)($row['last_up_records'] ?? ''),
                'last_up_time' => $this->formatLastUpTimeForDisplay($row['last_up_time'] ?? ''),
                'next_up_time' => $this->formatNextUpTimeForDisplay($row['next_up_time'] ?? ''),
                'pr_user' => (string)($row['pr_user'] ?? ''),
                'bg_color' => isset($markMap[$id]) ? (string)$markMap[$id] : '',
                'remark' => isset($remarkMap[$id]) ? (string)$remarkMap[$id] : '',
            ];
        }

        return $out;
    }

    /**
     * 删除客户跟进记录（逻辑删除）并回写客户最新跟进摘要。
     *
     * @param int|string $commentId
     * @param array $operatorInfo ['admin_id' => int, 'username' => string]
     * @return array
     */
    public function deleteFollowComment($commentId, $operatorInfo = [])
    {
        $commentId = (int)$commentId;
        $operatorId = (int)($operatorInfo['admin_id'] ?? 0);

        if ($commentId <= 0) {
            return $this->fail('缺少跟进记录ID');
        }
        if ($operatorId <= 0) {
            return $this->fail('登录状态已失效，请重新登录');
        }

        $comment = Db::table('crm_comment')
            ->where('id', $commentId)
            ->where('is_deleted', 0)
            ->find();
        if (!$comment) {
            return $this->fail('跟进记录不存在或已删除');
        }

        $deletePermission = $this->resolveDeleteFollowCommentPermission($comment, $operatorId);
        if (empty($deletePermission['allowed'])) {
            return $this->fail((string)($deletePermission['msg'] ?? '您无权删除该跟进记录'));
        }

        $leadsId = (int)$comment['leads_id'];
        $client = Db::table('crm_leads')->where('id', $leadsId)->find();
        if (!$client) {
            return $this->fail('客户不存在');
        }

        $nowTimestamp = time();
        $nowDateTime = date('Y-m-d H:i:s', $nowTimestamp);

        Db::startTrans();
        try {
            // 锁顺序与 saveFollow / updateFollowComment 一致：先 crm_leads，再 crm_comment，避免死锁
            $lockedClient = Db::table('crm_leads')
                ->where('id', $leadsId)
                ->lock(true)
                ->find();
            if (!$lockedClient) {
                throw new \RuntimeException('客户不存在');
            }

            $lockedComment = Db::table('crm_comment')
                ->where('id', $commentId)
                ->where('is_deleted', 0)
                ->lock(true)
                ->find();
            if (!$lockedComment) {
                throw new \RuntimeException('跟进记录已被删除，请刷新后重试');
            }

            // 加锁后再校验作者权限与7天限制，防止并发窗口绕过
            $lockedPermission = $this->resolveDeleteFollowCommentPermission($lockedComment, $operatorId);
            if (empty($lockedPermission['allowed'])) {
                throw new \RuntimeException((string)($lockedPermission['msg'] ?? '您无权删除该跟进记录'));
            }

            $affectedRows = Db::table('crm_comment')
                ->where('id', $commentId)
                ->where('is_deleted', 0)
                ->update([
                    'is_deleted' => 1,
                    'deleted_by' => $operatorId,
                    'deleted_at' => $nowTimestamp,
                ]);
            if ((int)$affectedRows <= 0) {
                throw new \RuntimeException('跟进记录已被删除，请刷新后重试');
            }

            $latestComment = Db::table('crm_comment')
                ->where('leads_id', $leadsId)
                ->where('is_deleted', 0)
                ->order('create_date desc,id desc')
                ->find();

            $leadUpdate = [
                'ut_time' => $nowDateTime,
            ];
            if ($latestComment) {
                $leadUpdate['last_up_records'] = $this->truncateLastUpRecords((string)$latestComment['reply_msg']);
                $leadUpdate['last_up_time'] = date('Y-m-d H:i:s', (int)$latestComment['create_date']);
            } else {
                $leadUpdate['last_up_records'] = '';
                $leadUpdate['last_up_time'] = null;
            }

            Db::table('crm_leads')->where('id', $leadsId)->update($leadUpdate);

            Db::commit();
            return ['code' => 0, 'msg' => '删除成功', 'data' => []];
        } catch (Throwable $e) {
            Db::rollback();
            $msg = $e->getMessage();
            if (in_array($msg, [
                '客户不存在',
                '跟进记录已被删除，请刷新后重试',
                '您无权删除该跟进记录',
                '该跟进记录已满7天，禁止删除',
                '该跟进记录创建时间异常，无法删除',
            ], true)) {
                return $this->fail($msg);
            }
            return $this->fail('删除失败：' . $msg);
        }
    }

    /**
     * 修改历史跟进记录（更新原 crm_comment，不新增）。
     *
     * @param int|string $commentId
     * @param string $content 新内容
     * @param string $originalContent 打开编辑时的原始内容（并发冲突检测）
     * @param array $operatorInfo ['admin_id' => int, 'username' => string]
     * @param array $adminContext 只读权限上下文（group_id / team_name 等）
     * @return array
     */
    public function updateFollowComment($commentId, $content, $originalContent, $operatorInfo = [], $adminContext = [])
    {
        $commentId = (int)$commentId;
        $content = trim((string)$content);
        $originalContent = (string)$originalContent;
        $operatorId = (int)($operatorInfo['admin_id'] ?? 0);
        $operatorName = trim((string)($operatorInfo['username'] ?? ''));

        if ($commentId <= 0) {
            return $this->fail('缺少跟进记录ID');
        }
        if ($operatorId <= 0) {
            return $this->fail('登录状态已失效，请重新登录');
        }
        if ($content === '') {
            return $this->fail('请输入跟进内容');
        }
        if (!$this->hasCommentAuditColumns()) {
            return $this->fail('数据库字段尚未迁移');
        }

        $comment = Db::table('crm_comment')->where('id', $commentId)->find();
        if (!$comment) {
            return $this->fail('跟进记录不存在或已删除');
        }
        if ((int)($comment['is_deleted'] ?? 0) !== 0) {
            return $this->fail('跟进记录不存在或已删除');
        }

        if (!$this->canEditFollowCommentRow($comment, $operatorId)) {
            return $this->fail('您无权修改该跟进记录');
        }

        $leadsId = (int)($comment['leads_id'] ?? 0);
        $client = Db::table('crm_leads')->where('id', $leadsId)->find();
        if (!$client) {
            return $this->fail('客户不存在');
        }

        $adminContext = array_merge([
            'admin_id' => $operatorId,
            'username' => $operatorName,
            'group_id' => (int)($adminContext['group_id'] ?? 0),
            'team_name' => (string)($adminContext['team_name'] ?? ''),
        ], is_array($adminContext) ? $adminContext : []);

        if (!$this->canReadClientFollow($client, $operatorId, $operatorName, $adminContext)) {
            return $this->fail('您没有权限查看该客户跟进');
        }

        $currentMsg = (string)($comment['reply_msg'] ?? '');
        // 兼容 Controller TrimStrings：原始内容可能被 trim，冲突比较按 trim 后语义一致
        if (trim($currentMsg) !== trim($originalContent)) {
            return $this->fail('记录已被其他人修改，请重新打开后编辑');
        }
        if ($content === trim($currentMsg)) {
            return [
                'code' => 0,
                'msg' => '内容未变化',
                'data' => [
                    'comment_id' => $commentId,
                    'leads_id' => $leadsId,
                    'unchanged' => 1,
                ],
            ];
        }

        $nowTimestamp = time();

        Db::startTrans();
        try {
            // 锁顺序与 saveFollow 一致：先 crm_leads，再 crm_comment，避免死锁
            $lockedClient = Db::table('crm_leads')
                ->where('id', $leadsId)
                ->lock(true)
                ->find();
            if (!$lockedClient) {
                throw new \RuntimeException('客户不存在');
            }

            $lockedComment = Db::table('crm_comment')
                ->where('id', $commentId)
                ->lock(true)
                ->find();
            if (!$lockedComment || (int)($lockedComment['is_deleted'] ?? 0) !== 0) {
                throw new \RuntimeException('跟进记录不存在或已删除');
            }
            if (!$this->canEditFollowCommentRow($lockedComment, $operatorId)) {
                throw new \RuntimeException('您无权修改该跟进记录');
            }
            if (!$this->canReadClientFollow($lockedClient, $operatorId, $operatorName, $adminContext)) {
                throw new \RuntimeException('您没有权限查看该客户跟进');
            }

            $lockedMsg = (string)($lockedComment['reply_msg'] ?? '');
            if (trim($lockedMsg) !== trim($originalContent)) {
                throw new \RuntimeException('记录已被其他人修改，请重新打开后编辑');
            }
            if ($content === trim($lockedMsg)) {
                Db::commit();
                return [
                    'code' => 0,
                    'msg' => '内容未变化',
                    'data' => [
                        'comment_id' => $commentId,
                        'leads_id' => $leadsId,
                        'unchanged' => 1,
                    ],
                ];
            }

            $affectedRows = Db::table('crm_comment')
                ->where('id', $commentId)
                ->where('is_deleted', 0)
                ->where('reply_msg', $lockedMsg)
                ->update([
                    'reply_msg' => $content,
                    'updated_at' => $nowTimestamp,
                    'updated_by' => $operatorId,
                ]);
            if ((int)$affectedRows <= 0) {
                throw new \RuntimeException('记录已被其他人修改，请重新打开后编辑');
            }

            $latestComment = Db::table('crm_comment')
                ->where('leads_id', $leadsId)
                ->where('is_deleted', 0)
                ->order('create_date desc,id desc')
                ->find();

            $syncedLatest = 0;
            if ($latestComment && (int)($latestComment['id'] ?? 0) === $commentId) {
                // 仅同步摘要，不改 last_up_time / next_up_time / ut_time
                Db::table('crm_leads')->where('id', $leadsId)->update([
                    'last_up_records' => $this->truncateLastUpRecords($content),
                ]);
                $syncedLatest = 1;
            }

            Db::commit();
            return [
                'code' => 0,
                'msg' => '修改成功',
                'data' => [
                    'comment_id' => $commentId,
                    'leads_id' => $leadsId,
                    'updated_at' => $nowTimestamp,
                    'updated_by' => $operatorId,
                    'synced_latest' => $syncedLatest,
                ],
            ];
        } catch (Throwable $e) {
            Db::rollback();
            $msg = $e->getMessage();
            if (in_array($msg, [
                '跟进记录不存在或已删除',
                '您无权修改该跟进记录',
                '您没有权限查看该客户跟进',
                '记录已被其他人修改，请重新打开后编辑',
                '客户不存在',
            ], true)) {
                return $this->fail($msg);
            }
            return $this->fail('修改失败：' . $msg);
        }
    }

    /**
     * 当前操作人是否可修改该跟进行（作者或超管；不含客户读权限）
     */
    public function canEditFollowCommentRow(array $comment, $operatorId)
    {
        $operatorId = (int)$operatorId;
        if ($operatorId <= 0) {
            return false;
        }
        if ((int)($comment['is_deleted'] ?? 0) !== 0) {
            return false;
        }
        if ($operatorId === 1) {
            return true;
        }
        return (int)($comment['user_id'] ?? 0) === $operatorId;
    }

    /**
     * 当前操作人是否可删除该跟进行（作者或超管；非超管另受 create_date 168 小时限制）
     *
     * @param array $comment 须含 user_id / is_deleted / create_date（Unix 秒级时间戳）
     * @param int|string $operatorId Session 中的 admin_id，勿信任前端传入
     * @return bool
     */
    public function canDeleteFollowCommentRow(array $comment, $operatorId)
    {
        $result = $this->resolveDeleteFollowCommentPermission($comment, $operatorId);
        return !empty($result['allowed']);
    }

    /**
     * 删除权限统一判定（列表 can_delete 与 deleteFollowComment 共用，口径一致）
     *
     * 规则：
     * - 操作人非法 / 已删除 / 非作者且非超管 → 无权
     * - admin_id=1 豁免 7 天时间限制
     * - 非超管：create_date<=0 或 create_date>time() → 时间异常
     * - 非超管：time()-create_date >= 604800 → 已满7天禁止删除
     *
     * @param array $comment
     * @param int|string $operatorId
     * @return array{allowed:bool, msg:string}
     */
    public function resolveDeleteFollowCommentPermission(array $comment, $operatorId)
    {
        $operatorId = (int)$operatorId;
        if ($operatorId <= 0) {
            return ['allowed' => false, 'msg' => '您无权删除该跟进记录'];
        }
        if ((int)($comment['is_deleted'] ?? 0) !== 0) {
            return ['allowed' => false, 'msg' => '您无权删除该跟进记录'];
        }
        // 保留原有作者或超级管理员权限，不扩大删除范围
        if ($operatorId !== 1 && (int)($comment['user_id'] ?? 0) !== $operatorId) {
            return ['allowed' => false, 'msg' => '您无权删除该跟进记录'];
        }
        // 超级管理员不受 7 天限制
        if ($operatorId === 1) {
            return ['allowed' => true, 'msg' => ''];
        }

        $createDate = (int)($comment['create_date'] ?? 0);
        $now = time();
        if ($createDate <= 0 || $createDate > $now) {
            return ['allowed' => false, 'msg' => '该跟进记录创建时间异常，无法删除'];
        }
        if (($now - $createDate) >= 604800) {
            return ['allowed' => false, 'msg' => '该跟进记录已满7天，禁止删除'];
        }

        return ['allowed' => true, 'msg' => ''];
    }

    /**
     * crm_leads.last_up_records 为 varchar(200)，按 UTF-8 字符（非字节）截取后写入
     */
    private function truncateLastUpRecords($content)
    {
        $content = (string)$content;
        if ($content === '') {
            return '';
        }
        if (function_exists('mb_substr')) {
            return (string)mb_substr($content, 0, 200, 'UTF-8');
        }

        // mbstring 不可用：按 Unicode 字符边界截取，避免 substr 切断多字节中文/emoji
        $chars = @preg_split('//u', $content, -1, PREG_SPLIT_NO_EMPTY);
        if (is_array($chars)) {
            if (count($chars) <= 200) {
                return $content;
            }
            return implode('', array_slice($chars, 0, 200));
        }

        // PCRE Unicode 失败时按 UTF-8 字节序列逐字截取，不切断多字节字符
        $result = '';
        $count = 0;
        $len = strlen($content);
        $i = 0;
        while ($i < $len && $count < 200) {
            $byte = ord($content[$i]);
            if ($byte < 0x80) {
                $charLen = 1;
            } elseif (($byte & 0xE0) === 0xC0) {
                $charLen = 2;
            } elseif (($byte & 0xF0) === 0xE0) {
                $charLen = 3;
            } elseif (($byte & 0xF8) === 0xF0) {
                $charLen = 4;
            } else {
                $i++;
                continue;
            }
            if ($i + $charLen > $len) {
                break;
            }
            $result .= substr($content, $i, $charLen);
            $i += $charLen;
            $count++;
        }
        return $result;
    }

    /**
     * 待办跟进管理表格数据（layui table）：Model 只负责分页查询，本方法负责全部展示层组装。
     *
     * @param int $page
     * @param int $limit
     * @param array $keyword 与 ClientFollow::buildTodoFollowBaseQuery 一致
     * @param array $currentAdmin 预留，透传 Model
     * @param string $scene todo_manage|team_todo
     * @return array{code:int,msg:string,data:array,count:int,rel:int}
     */
    public function getTodoFollowTableData($page, $limit, $keyword = [], $currentAdmin = [], $scene = 'todo_manage')
    {
        $page = max(1, (int)$page);
        $limit = max(1, (int)$limit);
        $keyword = $this->normalizeTodoSearchKeyword($keyword);

        $list = (new ClientFollow())->getTodoFollowList($page, $limit, $keyword, $currentAdmin, $scene);
        if ($list === null || empty($list['data'])) {
            return [
                'code' => 0,
                'msg' => '获取成功!',
                'data' => [],
                'count' => 0,
                'rel' => 1,
            ];
        }

        $rows = $list['data'];
        $total = (int)($list['total'] ?? 0);

        $inquiryIds = array_unique(array_filter(array_column($rows, 'inquiry_id')));
        $portIds = array_unique(array_filter(array_column($rows, 'port_id')));
        $productIds = [];
        foreach ($rows as $r) {
            $pv = $r['product_name'] ?? '';
            if ($pv !== '' && $pv !== null && is_numeric($pv)) {
                $productIds[] = (int)$pv;
            }
        }
        $productIds = array_unique(array_filter($productIds));

        $inquiryMap = [];
        if (!empty($inquiryIds)) {
            $inquiryMap = Db::table('crm_inquiry')->whereIn('id', $inquiryIds)->column('inquiry_name', 'id');
        }
        $portMap = [];
        if (!empty($portIds)) {
            $portMap = Db::table('crm_inquiry_port')->whereIn('id', $portIds)->column('port_name', 'id');
        }
        $productMap = [];
        if (!empty($productIds)) {
            $productMap = Db::table('crm_products')->whereIn('id', $productIds)->column('product_name', 'id');
        }

        $jointIdSet = [];
        foreach ($rows as $r) {
            foreach ($this->parseJointPersonIds($r['joint_person'] ?? '') as $jid) {
                if ($jid > 0) {
                    $jointIdSet[$jid] = true;
                }
            }
        }
        $jointAdminMap = [];
        if (!empty($jointIdSet)) {
            $jointAdminMap = Db::table('admin')
                ->whereIn('admin_id', array_keys($jointIdSet))
                ->column('username', 'admin_id');
        }

        $out = [];
        foreach ($rows as $row) {
            $out[] = $this->buildTodoFollowTableRow($row, $inquiryMap, $portMap, $productMap, $jointAdminMap);
        }
        $out = PhonePrivacyService::maskClientList($out);

        return [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => $out,
            'count' => $total,
            'rel' => 1,
        ];
    }

    /**
     * 待办跟进搜索条件标准化（Service 统一入口，Controller 只负责接收与转发）。
     *
     * @param mixed $keyword
     * @return array
     */
    private function normalizeTodoSearchKeyword($keyword)
    {
        $keyword = is_array($keyword) ? $keyword : [];
        $keyword = array_merge([
            'kh_name' => '',
            'phone' => '',
            'pr_user' => '',
            'next_up_start' => '',
            'next_up_end' => '',
            'inquiry_id' => '',
            'port_id' => '',
            'only_overdue' => '',
        ], $keyword);

        $keyword['kh_name'] = $this->normalizeSearchScalar($keyword['kh_name']);
        $keyword['phone'] = $this->normalizeSearchScalar($keyword['phone']);
        $keyword['pr_user'] = $this->normalizeSearchScalar($keyword['pr_user']);
        $keyword['next_up_start'] = $this->normalizeSearchDateTimeBound($keyword['next_up_start'], false);
        $keyword['next_up_end'] = $this->normalizeSearchDateTimeBound($keyword['next_up_end'], true);
        $keyword['inquiry_id'] = $this->normalizeSearchScalar($keyword['inquiry_id']);
        $keyword['port_id'] = $this->normalizeSearchScalar($keyword['port_id']);

        // 起止时间倒置时自动纠正，避免筛选结果异常为空。
        if ($keyword['next_up_start'] !== '' && $keyword['next_up_end'] !== '' && strcmp($keyword['next_up_start'], $keyword['next_up_end']) > 0) {
            $tmp = $keyword['next_up_start'];
            $keyword['next_up_start'] = $keyword['next_up_end'];
            $keyword['next_up_end'] = $tmp;
        }

        $onlyOverdueRaw = $keyword['only_overdue'];
        $keyword['only_overdue'] = $this->isTruthyFlag($onlyOverdueRaw) ? '1' : '';

        return $keyword;
    }

    /**
     * 搜索标量统一标准化：trim + 兜底 null/undefined。
     *
     * @param mixed $value
     * @return string
     */
    private function normalizeSearchScalar($value)
    {
        if ($value === null) {
            return '';
        }

        $s = trim((string)$value);
        $lower = strtolower($s);
        if ($lower === 'null' || $lower === 'undefined') {
            return '';
        }

        return $s;
    }

    /**
     * 搜索时间边界统一标准化：
     * - 支持 Y-m-d：起始补 00:00:00，结束补 23:59:59
     * - 支持可解析的日期时间：统一为 Y-m-d H:i:s
     * - 非法值回退为空字符串（相当于不加该条件）
     *
     * @param mixed $value
     * @param bool $isEndBound
     * @return string
     */
    private function normalizeSearchDateTimeBound($value, $isEndBound)
    {
        $v = $this->normalizeSearchScalar($value);
        if ($v === '') {
            return '';
        }

        if (preg_match('/^\d{4}-\d{2}-\d{2}$/', $v)) {
            return $v . ($isEndBound ? ' 23:59:59' : ' 00:00:00');
        }

        $ts = strtotime($v);
        if ($ts === false) {
            return '';
        }

        return date('Y-m-d H:i:s', $ts);
    }

    /**
     * 布尔型筛选统一识别（兼容 1/true/on/yes）。
     *
     * @param mixed $v
     * @return bool
     */
    private function isTruthyFlag($v)
    {
        if ($v === true || $v === 1 || $v === '1') {
            return true;
        }
        if (is_string($v)) {
            $s = strtolower(trim($v));
            return $s === 'true' || $s === 'yes' || $s === 'on';
        }
        return false;
    }

    /**
     * 单行待办列表展示数据（时间、电话、渠道、逾期与前端标签均在 Service 内完成）。
     *
     * @param array $row Model 行
     * @param array $inquiryMap id => inquiry_name
     * @param array $portMap id => port_name
     * @param array $productMap id => product_name
     * @param array $jointAdminMap admin_id => username
     * @return array
     */
    private function buildTodoFollowTableRow(array $row, array $inquiryMap, array $portMap, array $productMap, array $jointAdminMap)
    {
        $nextRaw = array_key_exists('next_up_time', $row) ? $row['next_up_time'] : null;
        $lastRaw = array_key_exists('last_up_time', $row) ? $row['last_up_time'] : null;

        $row['next_up_time_display'] = $this->formatNextUpTimeForDisplay($nextRaw);
        $row['last_up_time_display'] = $this->formatLastUpTimeForDisplay($lastRaw);

        $phones = $this->buildTodoFollowPhoneDisplay(
            $row['main_phone'] ?? null,
            $row['aux_phone'] ?? null
        );
        $row['main_phone_display'] = $phones['main_phone_display'];
        $row['aux_phone_display'] = $phones['aux_phone_display'];
        $row['phone_summary'] = $phones['phone_summary'];

        $iid = $row['inquiry_id'] ?? null;
        $row['inquiry_name'] = $this->mapInquiryName($iid, $inquiryMap);

        $pid = $row['port_id'] ?? null;
        $row['port_name'] = $this->mapPortName($pid, $portMap);

        $prodVal = $row['product_name'] ?? null;
        $row['product_name_display'] = $this->mapProductNameDisplay($prodVal, $productMap);

        $row['kh_name_display'] = $this->scalarToDisplay($row['kh_name'] ?? null, '-');
        $row['pr_user_display'] = $this->scalarToDisplay($row['pr_user'] ?? null, '-');
        $row['last_up_records_display'] = $this->scalarToDisplay($row['last_up_records'] ?? null, '-');

        $row['joint_person_display'] = $this->formatJointPersonNamesForTable($row['joint_person'] ?? '', $jointAdminMap);

        $row['overdue_days'] = $this->calcOverdueDays($nextRaw);
        $od = (int)$row['overdue_days'];
        $row['overdue_days_display'] = $od > 0 ? ($od . '天') : '—';

        $row['is_todo_follow'] = $this->isTodoFollow($nextRaw);

        $tag = $this->buildTodoFollowTag($nextRaw, (int)$row['overdue_days']);
        $row['todo_tag'] = $tag['todo_tag'];
        $row['todo_status_text'] = $tag['todo_status_text'];

        return $row;
    }

    /**
     * 解析 joint_person 为 admin_id 列表（JSON 数组或逗号分隔）。
     *
     * @param mixed $jointRaw
     * @return int[]
     */
    private function parseJointPersonIds($jointRaw)
    {
        $jointRaw = trim((string)$jointRaw);
        if ($jointRaw === '') {
            return [];
        }

        $jointIds = [];
        if (preg_match('/^\s*\[.*\]\s*$/', $jointRaw)) {
            $decoded = json_decode($jointRaw, true);
            if (is_array($decoded)) {
                $jointIds = $decoded;
            }
        } else {
            $jointIds = array_values(array_filter(explode(',', $jointRaw)));
        }

        $out = [];
        foreach ($jointIds as $id) {
            $n = (int)$id;
            if ($n > 0) {
                $out[] = $n;
            }
        }
        return $out;
    }

    /**
     * 协同人展示名（与 buildFollowClientDetailData 口径一致）。
     *
     * @param array $adminIdToName admin_id => username
     */
    private function formatJointPersonNamesForTable($jointRaw, array $adminIdToName)
    {
        $ids = $this->parseJointPersonIds($jointRaw);
        if (empty($ids)) {
            return '-';
        }
        $names = [];
        foreach ($ids as $id) {
            $name = isset($adminIdToName[$id]) ? $adminIdToName[$id] : (isset($adminIdToName[(string)$id]) ? $adminIdToName[(string)$id] : '');
            $name = trim((string)$name);
            $names[] = $name !== '' ? $name : (string)$id;
        }
        return empty($names) ? '-' : implode('、', $names);
    }

    /**
     * 上次跟进时间展示（与下次跟进时间同一套日期时间规范化）。
     *
     * @param mixed $lastUpTime
     * @return string
     */
    public function formatLastUpTimeForDisplay($lastUpTime)
    {
        return $this->formatNextUpTimeForDisplay($lastUpTime);
    }

    /**
     * 主电话 / 辅助电话：Model 已聚合为 main_phone、aux_phone，此处统一去空、去标签、供表格展示。
     *
     * @return array{main_phone_display:string,aux_phone_display:string,phone_summary:string}
     */
    private function buildTodoFollowPhoneDisplay($mainRaw, $auxRaw)
    {
        $main = $this->normalizePhoneChunk($mainRaw);
        $aux = $this->normalizePhoneChunk($auxRaw);
        if ($aux !== '') {
            $aux = str_replace(['<br>', '<br/>', '<br />'], '、', $aux);
            $aux = trim(preg_replace('/\s+/u', ' ', strip_tags($aux)));
        }

        $mainDisp = $main === '' ? '-' : $main;
        $auxDisp = $aux === '' ? '-' : $aux;

        $summary = $mainDisp;
        if ($auxDisp !== '-') {
            $summary = ($mainDisp === '-') ? $auxDisp : ($mainDisp . ' / ' . $auxDisp);
        }
        if ($summary === '-') {
            $summary = '-';
        }

        return [
            'main_phone_display' => $mainDisp,
            'aux_phone_display' => $auxDisp,
            'phone_summary' => $summary,
        ];
    }

    /**
     * @param mixed $chunk
     * @return string
     */
    private function normalizePhoneChunk($chunk)
    {
        if ($chunk === null) {
            return '';
        }
        $s = trim((string)$chunk);
        if ($s === '' || strtolower($s) === 'null' || strtolower($s) === 'undefined') {
            return '';
        }
        return $s;
    }

    /**
     * @param mixed $inquiryId
     * @param array $inquiryMap
     * @return string
     */
    private function mapInquiryName($inquiryId, array $inquiryMap)
    {
        if ($inquiryId === null || $inquiryId === '') {
            return '-';
        }
        if (is_numeric($inquiryId)) {
            $id = (int)$inquiryId;
            if (isset($inquiryMap[$id]) && trim((string)$inquiryMap[$id]) !== '') {
                return trim((string)$inquiryMap[$id]);
            }
            return '-';
        }
        $s = trim((string)$inquiryId);
        return $s === '' ? '-' : $s;
    }

    /**
     * @param mixed $portId
     * @param array $portMap
     * @return string
     */
    private function mapPortName($portId, array $portMap)
    {
        if ($portId === null || $portId === '') {
            return '-';
        }
        if (is_numeric($portId)) {
            $id = (int)$portId;
            if (isset($portMap[$id]) && trim((string)$portMap[$id]) !== '') {
                return trim((string)$portMap[$id]);
            }
            return '-';
        }
        $s = trim((string)$portId);
        return $s === '' ? '-' : $s;
    }

    /**
     * @param mixed $productVal
     * @param array $productMap
     * @return string
     */
    private function mapProductNameDisplay($productVal, array $productMap)
    {
        if ($productVal === null || $productVal === '') {
            return '-';
        }
        if (is_numeric($productVal)) {
            $id = (int)$productVal;
            if (isset($productMap[$id]) && trim((string)$productMap[$id]) !== '') {
                return trim((string)$productMap[$id]);
            }
            return '-';
        }
        $s = trim((string)$productVal);
        return $s === '' ? '-' : $s;
    }

    /**
     * 标量展示：空/null/伪空 统一为占位符。
     *
     * @param mixed $value
     * @param string $placeholder
     * @return string
     */
    private function scalarToDisplay($value, $placeholder = '-')
    {
        if ($value === null) {
            return $placeholder;
        }
        $s = trim((string)$value);
        if ($s === '' || strtolower($s) === 'null' || strtolower($s) === 'undefined') {
            return $placeholder;
        }
        return $s;
    }

    /**
     * 前端列表标签：逾期 N 天 / 今日待办 / 待跟进。
     *
     * @param mixed $nextUpTime
     * @param int $overdueDays
     * @return array{todo_tag:string,todo_status_text:string}
     */
    private function buildTodoFollowTag($nextUpTime, $overdueDays)
    {
        if ($overdueDays > 0) {
            return [
                'todo_tag' => 'overdue',
                'todo_status_text' => '逾期' . $overdueDays . '天',
            ];
        }
        $raw = $nextUpTime === null ? '' : trim((string)$nextUpTime);
        if ($raw === '' || strtolower($raw) === 'null') {
            return ['todo_tag' => 'unknown', 'todo_status_text' => '-'];
        }
        $ts = strtotime($raw);
        if ($ts !== false && date('Y-m-d', $ts) === date('Y-m-d')) {
            return [
                'todo_tag' => 'today',
                'todo_status_text' => '今日待办',
            ];
        }
        return [
            'todo_tag' => 'due',
            'todo_status_text' => '待跟进',
        ];
    }

    /**
     * 逾期天数：下次跟进日期的「日历日」早于「今天」时，返回相隔天数；否则 0。
     * 与「仅看逾期」口径一致：跨自然日才算逾期天数。
     *
     * @param mixed $nextUpTime
     * @return int
     */
    public function calcOverdueDays($nextUpTime)
    {
        if ($nextUpTime === null) {
            return 0;
        }
        $raw = trim((string)$nextUpTime);
        if ($raw === '' || strtolower($raw) === 'null') {
            return 0;
        }
        $ts = strtotime($raw);
        if ($ts === false) {
            return 0;
        }
        $dueDay = date('Y-m-d', $ts);
        $today = date('Y-m-d');
        if ($dueDay >= $today) {
            return 0;
        }
        $dueStart = strtotime($dueDay . ' 00:00:00');
        $todayStart = strtotime($today . ' 00:00:00');
        return (int)(($todayStart - $dueStart) / 86400);
    }

    /**
     * 是否满足「待办时间」语义：有下次跟进时间且已到期（<= 当前时刻）。
     * 不校验 status / issuccess（由列表查询保证）。
     *
     * @param mixed $nextUpTime
     * @return bool
     */
    public function isTodoFollow($nextUpTime)
    {
        if ($nextUpTime === null) {
            return false;
        }
        $raw = trim((string)$nextUpTime);
        if ($raw === '' || strtolower($raw) === 'null') {
            return false;
        }
        $ts = strtotime($raw);
        if ($ts === false) {
            return false;
        }
        return $ts <= time();
    }

    /**
     * crm_comment.follow_role 是否已就绪（带进程内缓存）
     */
    public function hasFollowRoleColumn()
    {
        if ($this->followRoleColumnExists !== null) {
            return $this->followRoleColumnExists;
        }

        try {
            $column = Db::query("SHOW COLUMNS FROM `crm_comment` LIKE 'follow_role'");
            $this->followRoleColumnExists = !empty($column);
        } catch (Throwable $e) {
            $this->followRoleColumnExists = false;
        }

        return $this->followRoleColumnExists;
    }

    /**
     * crm_comment.updated_at / updated_by 是否已就绪（带进程内缓存）
     */
    public function hasCommentAuditColumns()
    {
        if ($this->commentAuditColumnsExist !== null) {
            return $this->commentAuditColumnsExist;
        }

        try {
            $updatedAt = Db::query("SHOW COLUMNS FROM `crm_comment` LIKE 'updated_at'");
            $updatedBy = Db::query("SHOW COLUMNS FROM `crm_comment` LIKE 'updated_by'");
            $this->commentAuditColumnsExist = !empty($updatedAt) && !empty($updatedBy);
        } catch (Throwable $e) {
            $this->commentAuditColumnsExist = false;
        }

        return $this->commentAuditColumnsExist;
    }

    /**
     * 检查客户「全员查看」识别（与 Client 控制器既有名单保持一致）
     */
    private function isCheckClientFullViewer(array $adminContext)
    {
        $adminId = (int)($adminContext['admin_id'] ?? 0);
        $groupId = (int)($adminContext['group_id'] ?? 0);
        // 395李营 391范文清 405李鹏 392叶诗龙 407乔亚锋
        $specialAdminIds = [395, 391, 405, 392, 407];

        return (
            $adminId === 1
            || $groupId === 1
            || in_array($adminId, $specialAdminIds, true)
        );
    }

    /**
     * 检查客户可见业务员用户名（与 Client::getCheckClientAllowedUsernames 口径一致）
     *
     * @return string[]
     */
    private function resolveCheckClientVisibleUsernames(array $adminContext)
    {
        $currentAdminId = (int)($adminContext['admin_id'] ?? 0);
        $currentUsername = trim((string)($adminContext['username'] ?? ''));
        $currentGroupId = (int)($adminContext['group_id'] ?? 0);
        $currentTeamName = trim((string)($adminContext['team_name'] ?? ''));

        if ($currentAdminId <= 0 && $currentUsername === '') {
            return [];
        }

        if ($currentGroupId <= 0 || $currentTeamName === '' || $currentUsername === '') {
            if ($currentAdminId > 0) {
                $row = Db::name('admin')
                    ->where('admin_id', $currentAdminId)
                    ->field('admin_id,username,group_id,team_name')
                    ->find();
                if ($row) {
                    $currentUsername = trim((string)($row['username'] ?? $currentUsername));
                    $currentGroupId = (int)($row['group_id'] ?? $currentGroupId);
                    $currentTeamName = trim((string)($row['team_name'] ?? $currentTeamName));
                }
            }
        }

        $specialAdminIds = [1, 395, 391, 405, 407];
        $allVisibleGroupIds = [10, 11, 14, 17, 18, 19, 21, 22];
        $teamVisibleGroupIds = [17, 18];
        $selfVisibleGroupIds = [10, 11, 14, 19, 21, 22];

        $allowed = [];
        if (in_array($currentAdminId, $specialAdminIds, true)) {
            $allowed = Db::name('admin')
                ->where('group_id', 'in', $allVisibleGroupIds)
                ->where('username', '<>', '')
                ->column('username');
        } elseif (in_array($currentGroupId, $teamVisibleGroupIds, true) && $currentTeamName !== '') {
            $allowed = Db::name('admin')
                ->where('team_name', $currentTeamName)
                ->where('username', '<>', '')
                ->column('username');
        } elseif (in_array($currentGroupId, $selfVisibleGroupIds, true) && $currentUsername !== '') {
            $allowed = [$currentUsername];
        } elseif ($currentUsername !== '') {
            $allowed = [$currentUsername];
        }

        $allowed = array_values(array_unique(array_filter(array_map('trim', (array)$allowed))));
        if (empty($allowed) && $currentUsername !== '') {
            $allowed = [$currentUsername];
        }

        return $allowed;
    }

    private function fail($msg)
    {
        return ['code' => 1, 'msg' => $msg, 'data' => []];
    }
}
