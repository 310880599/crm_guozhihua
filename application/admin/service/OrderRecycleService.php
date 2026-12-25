<?php

namespace app\admin\service;

use think\Db;
use think\facade\Config;
use think\facade\Log;
use think\facade\Session;

/**
 * 内贸 CRM「仅审核通过订单软删除与订单回收」核心领域服务。
 *
 * 职责：
 * - 实时核验当前操作人身份（is_open=1 + 用户名一致）及操作专用白名单；
 * - 统一落实四类状态 + 历史遗留 status 冲突的从严分类（Fail-Closed）；
 * - 统一承载：审核通过单软删除、真正审核失败单物理删除、本人真正草稿物理删除、
 *   订单回收分页检索、只读详情、恢复、超级管理员永久删除、关联阻断检查与脱敏审计日志。
 *
 * 全局统一锁序（与 ShippingApplyService 兼容）：
 * 1. crm_client_order (id ASC, FOR UPDATE)
 * 2. crm_order_item (order_id, id ASC, FOR UPDATE)
 * 3. 关联子表检查 / 清理 / crm_operation_log 写入
 */
class OrderRecycleService
{
    /** 默认白名单兜底（仅在 config/order_recycle.php 未配置时生效，严禁按 group_id 回退） */
    const DEFAULT_APPROVED_DELETE_WHITELIST_IDS = [1, 393];

    /** 状态分类枚举 */
    const CLASS_ALREADY_DELETED  = 'already_deleted';
    const CLASS_APPROVED         = 'approved';
    const CLASS_PENDING          = 'pending';
    const CLASS_TRUE_DRAFT       = 'true_draft';
    const CLASS_TRUE_FAILED      = 'true_failed';
    const CLASS_UNKNOWN_CONFLICT = 'unknown_conflict';

    /** 独立 CSRF Session 键 */
    const CSRF_SESSION_KEY = 'order_recycle_csrf';

    /** 删除原因 / 恢复备注最大字符长度（与 crm_client_order.delete_reason VARCHAR(500) 对齐） */
    const MAX_REASON_LENGTH = 500;

    /** 死锁重试次数上限 */
    const DEADLOCK_MAX_RETRY = 2;

    /** @var array|null 仅 CLI 测试注入操作人身份 */
    private static $testOperator = null;

    /** @var array|null 请求内操作人身份缓存 */
    private static $operatorCache = null;

    /** @var string */
    private static $operatorCacheKey = '';

    /**
     * 仅 CLI 测试环境注入操作人身份（禁止在任何 Web 请求中调用）。
     *
     * @param array|null $operator
     * @return void
     */
    public static function useOperatorForTest($operator)
    {
        if (PHP_SAPI !== 'cli' && PHP_SAPI !== 'phpdbg') {
            throw new \RuntimeException('OrderRecycleService::useOperatorForTest() is only allowed in CLI test environment.');
        }
        self::$testOperator = $operator;
        self::$operatorCache = null;
        self::$operatorCacheKey = '';
    }

    /**
     * 清理请求内操作人身份缓存（仅 CLI 测试或切换会话时使用）。
     *
     * @return void
     */
    public static function clearOperatorCache()
    {
        self::$operatorCache = null;
        self::$operatorCacheKey = '';
    }

    /**
     * 实时从数据库核验当前登录操作人有效身份（Fail-Closed）。
     *
     * @return array{valid:bool,admin_id:int,username:string,group_id:int,is_open:int,team_name:string,org:string}
     */
    public static function resolveCurrentOperator(): array
    {
        if ((PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg') && self::$testOperator !== null) {
            return self::normalizeOperator(self::$testOperator);
        }

        $sessionAid = (int)Session::get('aid');
        $sessionUsername = trim((string)Session::get('username'));
        $cacheKey = (string)session_id() . '|' . $sessionAid . '|' . $sessionUsername;
        if (self::$operatorCache !== null && self::$operatorCacheKey === $cacheKey) {
            return self::$operatorCache;
        }

        $invalid = [
            'valid' => false,
            'admin_id' => 0,
            'username' => '',
            'group_id' => 0,
            'is_open' => 0,
            'team_name' => '',
            'org' => '',
        ];

        if ($sessionAid <= 0 || $sessionUsername === '') {
            self::$operatorCache = $invalid;
            self::$operatorCacheKey = $cacheKey;
            return $invalid;
        }

        try {
            $row = Db::name('admin')
                ->where('admin_id', $sessionAid)
                ->field('admin_id,username,group_id,is_open,team_name,org')
                ->find();
        } catch (\Throwable $e) {
            self::$operatorCache = $invalid;
            self::$operatorCacheKey = $cacheKey;
            return $invalid;
        }

        if (empty($row) || (int)($row['is_open'] ?? 0) !== 1) {
            self::$operatorCache = $invalid;
            self::$operatorCacheKey = $cacheKey;
            return $invalid;
        }

        $dbUsername = trim((string)($row['username'] ?? ''));
        if ($dbUsername === '' || $dbUsername !== $sessionUsername) {
            self::$operatorCache = $invalid;
            self::$operatorCacheKey = $cacheKey;
            return $invalid;
        }

        $op = [
            'valid' => true,
            'admin_id' => (int)$row['admin_id'],
            'username' => $dbUsername,
            'group_id' => (int)($row['group_id'] ?? 0),
            'is_open' => 1,
            'team_name' => trim((string)($row['team_name'] ?? '')),
            'org' => trim((string)($row['org'] ?? '')),
        ];
        self::$operatorCache = $op;
        self::$operatorCacheKey = $cacheKey;
        return $op;
    }

    /**
     * 获取允许删除审核通过/审核失败订单及访问订单回收的账号白名单 ID。
     * 严禁按 group_id（例如财务整组 group_id=15）兜底放行。
     *
     * 注意：当配置为空数组 [] 或非数组时，此方法会兜底返回 [1]（admin），因此 [] 不是禁用开关；
     * 仅配置 [1] 也只会移除郭海波权限，admin(1) 仍可操作；永久删除另由 canForceDeleteOrder() 独立校验。
     *
     * @return int[]
     */
    public static function getApprovedDeleteWhitelistIds(): array
    {
        $configured = Config::get('order_recycle.approved_delete_whitelist_ids');
        if ($configured === null) {
            $configured = self::DEFAULT_APPROVED_DELETE_WHITELIST_IDS;
        }
        if (!is_array($configured)) {
            return [1];
        }

        $ids = [];
        foreach ($configured as $rawId) {
            $id = CheckUserPermissionService::normalizePositiveAdminId($rawId);
            if ($id > 0) {
                $ids[$id] = $id;
            }
        }
        if (empty($ids)) {
            return [1];
        }
        return array_values($ids);
    }

    /**
     * 是否允许软删除审核通过订单（仅 admin 与白名单内指定账号，如郭海波）。
     *
     * @param array|null $op
     * @return bool
     */
    public static function canDeleteApprovedOrder(?array $op = null): bool
    {
        $op = $op === null ? self::resolveCurrentOperator() : self::normalizeOperator($op);
        if (empty($op['valid'])) {
            return false;
        }
        return in_array((int)$op['admin_id'], self::getApprovedDeleteWhitelistIds(), true);
    }

    /**
     * 是否允许物理删除真正审核失败订单（仅 admin 与白名单内指定账号，如郭海波）。
     *
     * @param array|null $op
     * @return bool
     */
    public static function canDeleteFailedOrder(?array $op = null): bool
    {
        return self::canDeleteApprovedOrder($op);
    }

    /**
     * 是否允许访问订单回收（菜单、列表、只读详情、回收单附件预览、恢复）。
     *
     * @param array|null $op
     * @return bool
     */
    public static function canAccessRecycleBin(?array $op = null): bool
    {
        return self::canDeleteApprovedOrder($op);
    }

    /**
     * 是否允许执行回收站永久删除（仅超级管理员 admin(1)，郭海波不可执行）。
     *
     * @param array|null $op
     * @return bool
     */
    public static function canForceDeleteOrder(?array $op = null): bool
    {
        $op = $op === null ? self::resolveCurrentOperator() : self::normalizeOperator($op);
        if (empty($op['valid'])) {
            return false;
        }
        $superAdminId = (int)Config::get('order_recycle.super_admin_id');
        if ($superAdminId <= 0) {
            $superAdminId = 1;
        }
        return (int)$op['admin_id'] === $superAdminId
            && (int)$op['admin_id'] === 1
            && (string)$op['username'] === 'admin';
    }

    /**
     * 生成或复用当前登录账号的订单删除/回收操作 CSRF Token。
     *
     * @param int|null $aid
     * @return string
     */
    public static function ensureCsrfToken(?int $aid = null): string
    {
        $aid = $aid === null ? (int)Session::get('aid') : (int)$aid;
        if ($aid <= 0) {
            return '';
        }

        $record = Session::get(self::CSRF_SESSION_KEY);
        if (is_array($record)
            && isset($record['aid'], $record['token'])
            && (int)$record['aid'] === $aid
            && CheckUserPermissionService::isValidCsrfToken($record['token'])
        ) {
            return (string)$record['token'];
        }

        try {
            $token = bin2hex(random_bytes(32));
        } catch (\Throwable $e) {
            return '';
        }
        if (!CheckUserPermissionService::isValidCsrfToken($token)) {
            return '';
        }

        Session::set(self::CSRF_SESSION_KEY, [
            'aid' => $aid,
            'token' => $token,
        ]);
        return $token;
    }

    /**
     * 校验订单删除/回收操作 CSRF Token。
     *
     * @param mixed $rawToken
     * @param int|null $aid
     * @return array{ok:bool,msg:string}
     */
    public static function validateCsrfToken($rawToken, ?int $aid = null): array
    {
        $aid = $aid === null ? (int)Session::get('aid') : (int)$aid;
        if ($aid <= 0) {
            return ['ok' => false, 'msg' => '登录状态已失效，请重新登录'];
        }
        if (!is_string($rawToken) || $rawToken === '') {
            return ['ok' => false, 'msg' => '安全校验失败，请刷新页面后重试'];
        }
        $record = Session::get(self::CSRF_SESSION_KEY);
        if (!is_array($record)
            || !isset($record['aid'], $record['token'])
            || (int)$record['aid'] !== $aid
            || !CheckUserPermissionService::csrfTokensMatch($record['token'], $rawToken)
        ) {
            return ['ok' => false, 'msg' => '安全校验已过期，请刷新页面后重试'];
        }
        return ['ok' => true, 'msg' => ''];
    }

    /**
     * 删除与清理侧从严状态分类（Fail-Closed，绝不猜测）：
     * 1. 先独立处理 is_deleted：缺失字段返回 unknown_conflict；is_deleted=1 返回 already_deleted（防遗留 status 令其再入普通分支）；
     * 2. check_status=2 或遗留 status∈{'审核通过','3'} 命中已审核特征 → CLASS_APPROVED，绝不能进入任何物理删除分支；
     * 3. check_status=1 → CLASS_PENDING（禁止删除）；
     * 4. check_status=0 且 status∈{'草稿',''} → CLASS_TRUE_DRAFT；其他 status 视为冲突拒绝；
     * 5. check_status=3 且 status∈{'待审核','审核不通过','1','2',''} → CLASS_TRUE_FAILED；其他 status 视为冲突拒绝；
     * 6. 任何未知或无法解释的组合 → CLASS_UNKNOWN_CONFLICT。
     *
     * @param array $order
     * @return string
     */
    public static function classifyOrderForDelete(array $order): string
    {
        if (!array_key_exists('is_deleted', $order)) {
            return self::CLASS_UNKNOWN_CONFLICT;
        }
        $isDeletedRaw = $order['is_deleted'];
        if ($isDeletedRaw === null || $isDeletedRaw === '' || !is_numeric($isDeletedRaw)) {
            return self::CLASS_UNKNOWN_CONFLICT;
        }
        $isDeleted = (int)$isDeletedRaw;
        if ($isDeleted === 1) {
            return self::CLASS_ALREADY_DELETED;
        }
        if ($isDeleted !== 0) {
            return self::CLASS_UNKNOWN_CONFLICT;
        }

        $status = trim((string)($order['status'] ?? ''));
        $hasLegacyApprovedStatus = ($status === '审核通过' || $status === '3');

        $hasValidCheckStatus = array_key_exists('check_status', $order)
            && $order['check_status'] !== null
            && $order['check_status'] !== ''
            && is_numeric($order['check_status'])
            && ((string)(int)$order['check_status'] === trim((string)$order['check_status']));
        $checkStatus = $hasValidCheckStatus ? (int)$order['check_status'] : -999;

        // 命中已审核特征：绝不允许进入任何物理删除分支
        if (($hasValidCheckStatus && $checkStatus === 2) || $hasLegacyApprovedStatus) {
            return self::CLASS_APPROVED;
        }

        if (!$hasValidCheckStatus) {
            return self::CLASS_UNKNOWN_CONFLICT;
        }

        if ($checkStatus === 1) {
            return self::CLASS_PENDING;
        }

        if ($checkStatus === 0) {
            if ($status === '草稿' || $status === '') {
                return self::CLASS_TRUE_DRAFT;
            }
            return self::CLASS_UNKNOWN_CONFLICT;
        }

        if ($checkStatus === 3) {
            if (in_array($status, ['待审核', '审核不通过', '1', '2', ''], true)) {
                return self::CLASS_TRUE_FAILED;
            }
            return self::CLASS_UNKNOWN_CONFLICT;
        }

        return self::CLASS_UNKNOWN_CONFLICT;
    }

    /**
     * 严格解析 Order::add() 传入的 draft_id 参数，区分：
     * - 未指定草稿（未传、null、空字符串、0 / '0'）→ ok=true, explicit=false, draft_id=0
     * - 显式指定有效正整数草稿（int > 0 或纯正整数字符串）→ ok=true, explicit=true, draft_id>0
     * - 非法非空参数（数组、负数、小数、含非数字字符、前导零等）→ ok=false
     *
     * @param mixed $raw
     * @param bool $hasParam
     * @return array{ok:bool,explicit:bool,draft_id:int,msg:string}
     */
    public static function parseDraftIdParam($raw, bool $hasParam): array
    {
        if (!$hasParam || $raw === null) {
            return ['ok' => true, 'explicit' => false, 'draft_id' => 0, 'msg' => ''];
        }
        if (is_array($raw) || is_object($raw) || is_bool($raw)) {
            return ['ok' => false, 'explicit' => false, 'draft_id' => 0, 'msg' => '草稿ID参数无效，请刷新页面后重试'];
        }
        if (is_int($raw)) {
            if ($raw === 0) {
                return ['ok' => true, 'explicit' => false, 'draft_id' => 0, 'msg' => ''];
            }
            if ($raw > 0) {
                return ['ok' => true, 'explicit' => true, 'draft_id' => $raw, 'msg' => ''];
            }
            return ['ok' => false, 'explicit' => false, 'draft_id' => 0, 'msg' => '草稿ID参数无效，请刷新页面后重试'];
        }
        if (is_string($raw)) {
            $trimmed = trim($raw);
            if ($trimmed === '' || $trimmed === '0') {
                return ['ok' => true, 'explicit' => false, 'draft_id' => 0, 'msg' => ''];
            }
            if (preg_match('/^[1-9]\d*$/', $trimmed) === 1) {
                $intVal = (int)$trimmed;
                if ($intVal > 0 && (string)$intVal === $trimmed) {
                    return ['ok' => true, 'explicit' => true, 'draft_id' => $intVal, 'msg' => ''];
                }
            }
            return ['ok' => false, 'explicit' => false, 'draft_id' => 0, 'msg' => '草稿ID参数无效，请刷新页面后重试'];
        }
        return ['ok' => false, 'explicit' => false, 'draft_id' => 0, 'msg' => '草稿ID参数无效，请刷新页面后重试'];
    }

    /**
     * 物理删除 / 永久删除前的关联阻断检查（须在事务锁住 crm_client_order 与 crm_order_item 后调用）。
     *
     * 规则：
     * - 任何发货关联均阻断，不按发货状态或发货软删除标记放行；
     * - 不把“没有外键”当成“没有关联”；
     * - 查询严格限定当前 order_id 与该订单自身的 order_item_id 集合，不受历史孤儿影响。
     *
     * @param int $orderId
     * @param int[]|null $lockedItemIds
     * @return array{blocked:bool,reasons:string[],counts:array<string,int>}
     */
    public static function checkPhysicalDeleteBlockers(int $orderId, ?array $lockedItemIds = null): array
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0) {
            return [
                'blocked' => true,
                'reasons' => ['订单ID无效'],
                'counts' => [],
            ];
        }

        if ($lockedItemIds === null) {
            $lockedItemIds = Db::name('crm_order_item')
                ->where('order_id', $orderId)
                ->order('id', 'asc')
                ->lock(true)
                ->column('id');
        }
        $itemIds = array_values(array_unique(array_filter(array_map('intval', (array)$lockedItemIds), function ($v) {
            return $v > 0;
        })));

        // 1. 发货申请主表（含已取消、已撤回、已驳回、已软删除的发货申请）
        $shippingApplyCount = (int)Db::name('crm_shipping_apply')
            ->where('order_id', $orderId)
            ->count('id');

        // 2. 发货申请明细表（按 order_id 或本单 order_item_id）
        $shippingItemByOrderCount = (int)Db::name('crm_shipping_apply_item')
            ->where('order_id', $orderId)
            ->count('id');
        $shippingItemByItemCount = 0;
        if (!empty($itemIds)) {
            $shippingItemByItemCount = (int)Db::name('crm_shipping_apply_item')
                ->whereIn('order_item_id', $itemIds)
                ->count('id');
        }

        // 3. 产品经理替代授权表（按本单 order_item_id）
        $pmSubstituteCount = 0;
        if (!empty($itemIds)) {
            $pmSubstituteCount = (int)Db::name('crm_shipping_pm_substitute')
                ->whereIn('order_item_id', $itemIds)
                ->count('id');
        }

        $reasons = [];
        if ($shippingApplyCount > 0) {
            $reasons[] = '存在 ' . $shippingApplyCount . ' 条关联发货申请记录（含已取消/已软删除）';
        }
        if ($shippingItemByOrderCount > 0 || $shippingItemByItemCount > 0) {
            $reasons[] = '存在关联发货申请产品明细记录';
        }
        if ($pmSubstituteCount > 0) {
            $reasons[] = '存在 ' . $pmSubstituteCount . ' 条关联发货替代授权记录';
        }

        $counts = [
            'shipping_apply' => $shippingApplyCount,
            'shipping_apply_item_by_order' => $shippingItemByOrderCount,
            'shipping_apply_item_by_item' => $shippingItemByItemCount,
            'shipping_pm_substitute' => $pmSubstituteCount,
        ];

        return [
            'blocked' => !empty($reasons),
            'reasons' => $reasons,
            'counts' => $counts,
        ];
    }

    /**
     * Order::del() 统一业务入口：
     * - 已审核（CLASS_APPROVED）→ 白名单校验 → 软删除进入订单回收（保留明细、附件、历史）
     * - 真正审核失败（CLASS_TRUE_FAILED）→ 白名单校验 + 关联阻断检查 → 物理删除（不进回收站）
     * - 待审核 / 草稿 / 已软删 / 未知冲突状态 → 拒绝
     *
     * @param int $orderId
     * @param string $reason
     * @return array{code:int,http_status:int,msg:string,action?:string,data?:array}
     */
    public static function deleteOrder(int $orderId, string $reason = ''): array
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0) {
            return ['code' => -200, 'http_status' => 400, 'msg' => '参数错误'];
        }

        $op = self::resolveCurrentOperator();
        if (empty($op['valid'])) {
            return ['code' => -200, 'http_status' => 401, 'msg' => '登录状态已失效，请重新登录'];
        }

        // 入口快速身份闸门：Order::del 仅处理审核通过软删或审核失败物理删，非白名单一律拒绝
        if (!self::canDeleteApprovedOrder($op)) {
            return ['code' => -200, 'http_status' => 403, 'msg' => '您无权限删除该订单'];
        }

        $cleanReason = self::sanitizeFreeTextReason($reason);

        return self::runWithDeadlockRetry(function () use ($orderId, $op, $cleanReason) {
            Db::startTrans();
            try {
                // 统一锁序第 1 步：先锁 crm_client_order
                $order = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->lock(true)
                    ->find();

                if (empty($order)) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 404, 'msg' => '订单不存在'];
                }

                $class = self::classifyOrderForDelete($order);

                if ($class === self::CLASS_ALREADY_DELETED) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 409, 'msg' => '该订单已在订单回收中，请勿重复删除'];
                }

                if ($class === self::CLASS_PENDING) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 403, 'msg' => '待审核订单不允许删除'];
                }

                if ($class === self::CLASS_TRUE_DRAFT) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 400, 'msg' => '草稿订单请前往「订单草稿」页面由本人删除'];
                }

                if ($class === self::CLASS_UNKNOWN_CONFLICT) {
                    Db::rollback();
                    self::logAbnormalStatus('OrderRecycleService::deleteOrder', $order, $op);
                    return ['code' => -200, 'http_status' => 409, 'msg' => '订单状态存在异常冲突，已拒绝删除，请联系管理员核查'];
                }

                $now = date('Y-m-d H:i:s');

                if ($class === self::CLASS_APPROVED) {
                    if (!self::canDeleteApprovedOrder($op)) {
                        Db::rollback();
                        return ['code' => -200, 'http_status' => 403, 'msg' => '您无权限删除审核通过订单'];
                    }

                    $affected = Db::name('crm_client_order')
                        ->where('id', $orderId)
                        ->where('is_deleted', 0)
                        ->update([
                            'is_deleted' => 1,
                            'deleted_by' => (int)$op['admin_id'],
                            'deleted_at' => $now,
                            'delete_reason' => $cleanReason !== '' ? $cleanReason : null,
                        ]);

                    if ($affected === false || (int)$affected !== 1) {
                        Db::rollback();
                        return ['code' => -200, 'http_status' => 409, 'msg' => '订单状态已变化，软删除未生效'];
                    }

                    self::insertAuditLog('订单软删除', $op, $order, [
                        'action' => 'soft_delete',
                        'classification' => $class,
                        'deleted_by' => (int)$op['admin_id'],
                        'deleted_by_name' => (string)$op['username'],
                        'deleted_at' => $now,
                        'reason' => $cleanReason,
                    ], $now);

                    Db::commit();
                    return [
                        'code' => 0,
                        'http_status' => 200,
                        'msg' => '已移入订单回收',
                        'action' => 'soft_delete',
                        'data' => [
                            'id' => $orderId,
                            'order_no' => (string)($order['order_no'] ?? ''),
                            'deleted_at' => $now,
                        ],
                    ];
                }

                if ($class === self::CLASS_TRUE_FAILED) {
                    if (!self::canDeleteFailedOrder($op)) {
                        Db::rollback();
                        return ['code' => -200, 'http_status' => 403, 'msg' => '您无权限删除审核失败订单'];
                    }

                    // 统一锁序第 2 步：按 id ASC 锁本单 crm_order_item
                    $itemIds = Db::name('crm_order_item')
                        ->where('order_id', $orderId)
                        ->order('id', 'asc')
                        ->lock(true)
                        ->column('id');
                    $itemIds = array_values(array_map('intval', (array)$itemIds));

                    // 统一锁序第 3 步：关联阻断检查
                    $blocker = self::checkPhysicalDeleteBlockers($orderId, $itemIds);
                    if (!empty($blocker['blocked'])) {
                        Db::rollback();
                        return [
                            'code' => -200,
                            'http_status' => 409,
                            'msg' => '无法删除该审核失败订单：' . implode('；', $blocker['reasons']),
                            'data' => ['blockers' => $blocker['counts']],
                        ];
                    }

                    $cleanupSummary = self::executePhysicalDeleteCleanup($orderId, $order, $itemIds, $now, false);

                    self::insertAuditLog('审核失败订单物理删除', $op, $order, [
                        'action' => 'physical_delete_failed',
                        'classification' => $class,
                        'reason' => $cleanReason,
                        'deleted_items_count' => $cleanupSummary['deleted_items_count'],
                        'soft_deleted_notifications_count' => $cleanupSummary['soft_deleted_notifications_count'],
                        'reject_history_summary' => $cleanupSummary['reject_history_summary'],
                    ], $now);

                    Db::commit();
                    return [
                        'code' => 0,
                        'http_status' => 200,
                        'msg' => '审核失败订单已彻底删除',
                        'action' => 'physical_delete_failed',
                        'data' => [
                            'id' => $orderId,
                            'order_no' => (string)($order['order_no'] ?? ''),
                        ],
                    ];
                }

                Db::rollback();
                return ['code' => -200, 'http_status' => 409, 'msg' => '订单状态不允许删除'];
            } catch (\Throwable $e) {
                self::safeRollback();
                throw $e;
            }
        }, '删除订单');
    }

    /**
     * Order::deleteDraft() 统一业务入口：
     * - 仅允许草稿本人（pr_user_id === $op['admin_id']）；
     * - 事务锁内二次确认 CLASS_TRUE_DRAFT 且 is_deleted = 0 且无异常业务关联后物理删除；
     * - 不进订单回收，不扩大权限。
     *
     * @param int $orderId
     * @return array{code:int,http_status:int,msg:string}
     */
    public static function deleteDraft(int $orderId): array
    {
        $orderId = (int)$orderId;
        $op = self::resolveCurrentOperator();
        if (empty($op['valid'])) {
            return ['code' => 1, 'http_status' => 401, 'msg' => '未登录或账号已禁用'];
        }
        if ($orderId <= 0) {
            return ['code' => 0, 'http_status' => 200, 'msg' => '已删除'];
        }

        $aid = (int)$op['admin_id'];

        return self::runWithDeadlockRetry(function () use ($orderId, $aid, $op) {
            Db::startTrans();
            try {
                // 统一锁序第 1 步：锁 crm_client_order
                $order = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->lock(true)
                    ->find();

                if (empty($order)) {
                    Db::rollback();
                    return ['code' => 1, 'http_status' => 404, 'msg' => '无权限操作该草稿'];
                }

                if ((int)($order['pr_user_id'] ?? 0) !== $aid) {
                    Db::rollback();
                    return ['code' => 1, 'http_status' => 403, 'msg' => '无权限操作该草稿'];
                }

                $class = self::classifyOrderForDelete($order);
                if ($class !== self::CLASS_TRUE_DRAFT) {
                    Db::rollback();
                    if ($class === self::CLASS_UNKNOWN_CONFLICT) {
                        self::logAbnormalStatus('OrderRecycleService::deleteDraft', $order, $op);
                        return ['code' => 1, 'http_status' => 409, 'msg' => '草稿状态异常，已拒绝删除'];
                    }
                    return ['code' => 1, 'http_status' => 409, 'msg' => '该订单已非草稿状态，无法删除'];
                }

                // 统一锁序第 2 步：锁本单 crm_order_item
                $itemIds = Db::name('crm_order_item')
                    ->where('order_id', $orderId)
                    ->order('id', 'asc')
                    ->lock(true)
                    ->column('id');
                $itemIds = array_values(array_map('intval', (array)$itemIds));

                // 统一锁序第 3 步：确认无异常发货业务关联
                $blocker = self::checkPhysicalDeleteBlockers($orderId, $itemIds);
                if (!empty($blocker['blocked'])) {
                    Db::rollback();
                    return ['code' => 1, 'http_status' => 409, 'msg' => '该草稿存在异常关联记录，无法删除：' . implode('；', $blocker['reasons'])];
                }

                Db::name('crm_order_item')->where('order_id', $orderId)->delete();
                $deleted = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->where('check_status', 0)
                    ->where('is_deleted', 0)
                    ->delete();

                if ((int)$deleted !== 1) {
                    Db::rollback();
                    return ['code' => 1, 'http_status' => 409, 'msg' => '草稿状态已变化，删除未生效'];
                }

                Db::commit();
                return ['code' => 0, 'http_status' => 200, 'msg' => '已删除'];
            } catch (\Throwable $e) {
                self::safeRollback();
                throw $e;
            }
        }, '删除草稿', 1);
    }

    /**
     * 订单回收分页列表检索（仅 admin 与郭海波可访问）。
     *
     * 隐私规则：
     * - contact 手机号搜索仅向完整手机号特权账号（PhonePrivacyService::hasFullPhonePrivilegeForIdentity）开放；
     *   非特权账号（含郭海波）即使手工传 contact 参数也直接拒绝，防止逐位反推；
     * - cname 搜索若包含数字或星号，非特权账号仅匹配当前账号“页面可见脱敏后名称”（本人订单匹配原名，他人订单匹配 maskCustomerName(cname)），
     *   彻底阻断利用客户名数字搜索做等效手机号反推。
     *
     * @param array $params
     * @return array{code:int,http_status:int,msg:string,count:int,data:array}
     */
    public static function searchRecycleList(array $params): array
    {
        $op = self::resolveCurrentOperator();
        if (empty($op['valid']) || !self::canAccessRecycleBin($op)) {
            return ['code' => 403, 'http_status' => 403, 'msg' => '您无权访问订单回收', 'count' => 0, 'data' => []];
        }

        $page = max(1, (int)($params['page'] ?? 1));
        $limit = (int)($params['limit'] ?? 20);
        if ($limit <= 0) {
            $limit = 20;
        }
        $limit = min(100, $limit);

        $keyword = isset($params['keyword']) && is_array($params['keyword']) ? $params['keyword'] : $params;
        $orderNo = trim((string)($keyword['order_no'] ?? ($params['order_no'] ?? '')));
        $cname = trim((string)($keyword['cname'] ?? ($params['cname'] ?? '')));
        $contact = trim((string)($keyword['contact'] ?? ($params['contact'] ?? '')));
        $cphone = trim((string)($keyword['cphone'] ?? ($params['cphone'] ?? '')));
        $prUser = trim((string)($keyword['pr_user'] ?? ($params['pr_user'] ?? '')));
        $teamName = trim((string)($keyword['team_name'] ?? ($params['team_name'] ?? '')));
        $deletedByName = trim((string)($keyword['deleted_by_name'] ?? ($params['deleted_by_name'] ?? '')));
        $deletedRange = trim((string)($keyword['deleted_at_range'] ?? ($keyword['deleted_time'] ?? ($params['deleted_at_range'] ?? ($params['deleted_time'] ?? '')))));

        $privacyIdentity = [
            'valid' => true,
            'admin_id' => (int)$op['admin_id'],
            'username' => (string)$op['username'],
            'is_open' => 1,
        ];
        $hasFullPhone = PhonePrivacyService::hasFullPhonePrivilegeForIdentity($privacyIdentity);

        // 非完整手机号特权账号（如郭海波）严禁传 contact / cphone 参数绕过
        if (($contact !== '' || $cphone !== '') && !$hasFullPhone) {
            return [
                'code' => 403,
                'http_status' => 403,
                'msg' => '您无权按手机号筛选订单回收记录',
                'count' => 0,
                'data' => [],
            ];
        }
        if ($contact === '' && $cphone !== '') {
            $contact = $cphone;
        }

        $query = Db::name('crm_client_order')->alias('o')
            ->where('o.is_deleted', 1);

        if ($orderNo !== '') {
            $query->where('o.order_no', 'like', '%' . $orderNo . '%');
        }
        if ($contact !== '' && $hasFullPhone) {
            $query->where('o.contact', 'like', '%' . $contact . '%');
        }
        if ($prUser !== '') {
            $query->where('o.pr_user', 'like', '%' . $prUser . '%');
        }
        if ($teamName !== '') {
            $query->where('o.team_name', '=', $teamName);
        }
        if ($deletedByName !== '') {
            $matchedAdminIds = Db::name('admin')
                ->where('username', 'like', '%' . $deletedByName . '%')
                ->column('admin_id');
            $matchedAdminIds = array_values(array_filter(array_map('intval', (array)$matchedAdminIds), function ($v) {
                return $v > 0;
            }));
            if (empty($matchedAdminIds)) {
                return ['code' => 0, 'http_status' => 200, 'msg' => '获取成功', 'count' => 0, 'data' => []];
            }
            $query->whereIn('o.deleted_by', $matchedAdminIds);
        }

        if ($deletedRange !== '') {
            $range = self::parseDateRange($deletedRange);
            if ($range !== null) {
                $query->where('o.deleted_at', '>=', $range[0])
                    ->where('o.deleted_at', '<=', $range[1]);
            }
        }

        // cname 隐私筛选：
        // - 拥有完整手机号特权，或关键词不含数字/星号 → 直接 SQL LIKE
        // - 非特权账号且关键词含数字（含全角数字）或星号 → 按当前账号可见脱敏名称匹配，避免反推隐藏第 4-7 位数字
        if ($cname !== '') {
            $hasDigitOrMask = (bool)preg_match('/[0-9０-９\*＊]/u', $cname);
            if ($hasFullPhone || !$hasDigitOrMask) {
                $query->where('o.cname', 'like', '%' . $cname . '%');
            } else {
                $matchedIds = self::filterRecycleOrderIdsByVisibleCname($query, $cname, $privacyIdentity);
                if (empty($matchedIds)) {
                    return ['code' => 0, 'http_status' => 200, 'msg' => '获取成功', 'count' => 0, 'data' => []];
                }
                $query->whereIn('o.id', $matchedIds);
            }
        }

        $total = (int)(clone $query)->count('o.id');
        if ($total <= 0) {
            return ['code' => 0, 'http_status' => 200, 'msg' => '获取成功', 'count' => 0, 'data' => []];
        }

        $rows = (clone $query)
            ->field('o.id,o.order_no,o.cname,o.contact,o.money,o.profit,o.margin_rate,o.order_time,o.create_time,o.pr_user,o.pr_user_id,o.at_user,o.at_user_id,o.joint_person,o.team_name,o.source,o.check_status,o.status,o.audit_time,o.is_deleted,o.deleted_by,o.deleted_at,o.delete_reason')
            ->order('o.deleted_at', 'desc')
            ->order('o.id', 'desc')
            ->page($page, $limit)
            ->select();
        $rows = is_array($rows) ? $rows : [];

        // 批量补齐删除人用户名与产品明细快照摘要
        $deletedByIds = [];
        $orderIds = [];
        foreach ($rows as $row) {
            $orderIds[] = (int)($row['id'] ?? 0);
            $dBy = (int)($row['deleted_by'] ?? 0);
            if ($dBy > 0) {
                $deletedByIds[$dBy] = $dBy;
            }
        }
        $adminNameMap = [];
        if (!empty($deletedByIds)) {
            $adminNameMap = Db::name('admin')
                ->whereIn('admin_id', array_values($deletedByIds))
                ->column('username', 'admin_id');
            if (!is_array($adminNameMap)) {
                $adminNameMap = [];
            }
        }

        $itemSummaryMap = [];
        if (!empty($orderIds)) {
            $items = Db::name('crm_order_item')
                ->whereIn('order_id', $orderIds)
                ->field('order_id,product_name,spec_model,qty')
                ->order('order_id', 'asc')
                ->order('id', 'asc')
                ->select();
            foreach ((array)$items as $item) {
                $oid = (int)($item['order_id'] ?? 0);
                if (!isset($itemSummaryMap[$oid])) {
                    $itemSummaryMap[$oid] = [];
                }
                $pname = trim((string)($item['product_name'] ?? ''));
                $spec = trim((string)($item['spec_model'] ?? ''));
                $qty = (int)($item['qty'] ?? 0);
                $label = $pname;
                if ($spec !== '') {
                    $label .= '(' . $spec . ')';
                }
                if ($qty > 0) {
                    $label .= 'x' . $qty;
                }
                if ($label !== '') {
                    $itemSummaryMap[$oid][] = $label;
                }
            }
        }

        // 先走 PhonePrivacyService 显式身份脱敏，保持与主订单列表完全一致的手机号/客户名数字脱敏规则
        $rows = PhonePrivacyService::maskOrderListForIdentity($rows, $privacyIdentity);

        foreach ($rows as &$row) {
            $oid = (int)($row['id'] ?? 0);
            $dBy = (int)($row['deleted_by'] ?? 0);
            $row['deleted_by_name'] = $dBy > 0 ? (string)($adminNameMap[$dBy] ?? ('ID:' . $dBy)) : '';
            $rawReason = trim((string)($row['delete_reason'] ?? ''));
            $row['delete_reason'] = $rawReason !== '' ? (string)PhonePrivacyService::maskStructuredText($rawReason) : '';
            $row['item_summary'] = !empty($itemSummaryMap[$oid]) ? implode('；', $itemSummaryMap[$oid]) : '';
            $row['status_text'] = self::formatOrderStatusLabel($row);
        }
        unset($row);

        return [
            'code' => 0,
            'http_status' => 200,
            'msg' => '获取成功',
            'count' => $total,
            'data' => $rows,
        ];
    }

    /**
     * 获取单条回收站订单（严格要求 is_deleted = 1 且仅白名单可访问），供只读详情页展示。
     *
     * @param int $orderId
     * @return array{ok:bool,http_status:int,msg:string,order?:array,meta?:array}
     */
    public static function getRecycleOrderForReadonlyDetail(int $orderId): array
    {
        $orderId = (int)$orderId;
        $op = self::resolveCurrentOperator();
        if (empty($op['valid']) || !self::canAccessRecycleBin($op)) {
            return ['ok' => false, 'http_status' => 403, 'msg' => '您无权查看订单回收详情'];
        }
        if ($orderId <= 0) {
            return ['ok' => false, 'http_status' => 400, 'msg' => '参数错误'];
        }

        $order = Db::name('crm_client_order')
            ->where('id', $orderId)
            ->where('is_deleted', 1)
            ->find();

        if (empty($order)) {
            return ['ok' => false, 'http_status' => 404, 'msg' => '回收站中不存在该订单或订单已被恢复'];
        }

        $deletedBy = (int)($order['deleted_by'] ?? 0);
        $deletedByName = '';
        if ($deletedBy > 0) {
            $deletedByName = (string)Db::name('admin')->where('admin_id', $deletedBy)->value('username');
            if ($deletedByName === '') {
                $deletedByName = 'ID:' . $deletedBy;
            }
        }
        $maskedReason = trim((string)($order['delete_reason'] ?? ''));
        if ($maskedReason !== '') {
            $maskedReason = (string)PhonePrivacyService::maskStructuredText($maskedReason);
        }

        return [
            'ok' => true,
            'http_status' => 200,
            'msg' => 'ok',
            'order' => $order,
            'meta' => [
                'deleted_by' => $deletedBy,
                'deleted_by_name' => $deletedByName,
                'deleted_at' => (string)($order['deleted_at'] ?? ''),
                'delete_reason' => $maskedReason,
            ],
        ];
    }

    /**
     * 恢复已软删除订单（仅 admin 与郭海波）：
     * - 仅允许恢复 is_deleted = 1 的订单；
     * - 先在事务锁内留存原 deleted_by / deleted_at / delete_reason，再清空删除字段；
     * - 原样保留原订单状态（check_status/status）、编号、负责人、明细、附件与审核历史；
     * - 不重新审核、不重发通知；
     * - 业务恢复与审计日志同事务提交或回滚。
     *
     * @param int $orderId
     * @param string $restoreNote
     * @return array{code:int,http_status:int,msg:string,data?:array}
     */
    public static function restoreOrder(int $orderId, string $restoreNote = ''): array
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0) {
            return ['code' => -200, 'http_status' => 400, 'msg' => '参数错误'];
        }

        $op = self::resolveCurrentOperator();
        if (empty($op['valid']) || !self::canAccessRecycleBin($op)) {
            return ['code' => -200, 'http_status' => 403, 'msg' => '您无权恢复订单'];
        }

        $cleanNote = self::sanitizeFreeTextReason($restoreNote);

        return self::runWithDeadlockRetry(function () use ($orderId, $op, $cleanNote) {
            Db::startTrans();
            try {
                // 统一锁序第 1 步：先锁 crm_client_order
                $order = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->lock(true)
                    ->find();

                if (empty($order)) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 404, 'msg' => '订单不存在'];
                }

                if ((int)($order['is_deleted'] ?? 0) !== 1) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 409, 'msg' => '该订单未在订单回收中，无需重复恢复'];
                }

                // 恢复前必须先完整保存原删除元数据，再清空软删除字段
                $prevDeletedBy = (int)($order['deleted_by'] ?? 0);
                $prevDeletedByName = '';
                if ($prevDeletedBy > 0) {
                    $prevDeletedByName = (string)Db::name('admin')->where('admin_id', $prevDeletedBy)->value('username');
                }
                $prevDeletedAt = (string)($order['deleted_at'] ?? '');
                $prevDeleteReason = self::sanitizeFreeTextReason((string)($order['delete_reason'] ?? ''));

                $now = date('Y-m-d H:i:s');

                $affected = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->where('is_deleted', 1)
                    ->update([
                        'is_deleted' => 0,
                        'deleted_by' => null,
                        'deleted_at' => null,
                        'delete_reason' => null,
                    ]);

                if ($affected === false || (int)$affected !== 1) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 409, 'msg' => '订单状态已变化，恢复未生效'];
                }

                self::insertAuditLog('订单恢复', $op, $order, [
                    'action' => 'restore',
                    'restore_note' => $cleanNote,
                    'prev_deleted_by' => $prevDeletedBy,
                    'prev_deleted_by_name' => $prevDeletedByName,
                    'prev_deleted_at' => $prevDeletedAt,
                    'prev_delete_reason' => $prevDeleteReason,
                    'restored_at' => $now,
                ], $now);

                Db::commit();
                return [
                    'code' => 0,
                    'http_status' => 200,
                    'msg' => '订单已恢复至原状态',
                    'data' => [
                        'id' => $orderId,
                        'order_no' => (string)($order['order_no'] ?? ''),
                        'check_status' => (int)($order['check_status'] ?? 0),
                    ],
                ];
            } catch (\Throwable $e) {
                self::safeRollback();
                throw $e;
            }
        }, '恢复订单');
    }

    /**
     * 回收站永久删除（仅超级管理员 admin(1) 可执行）：
     * - 额外强制校验 canForceDeleteOrder()（郭海波被拒绝）；
     * - 仅允许对已在回收站（is_deleted = 1）的订单执行；
     * - 必须精确输入完整订单号（confirm_order_no === order_no）二次确认；
     * - 必须通过关联阻断检查（任何发货关联均硬阻断，包括取消/软删除的发货申请）；
     * - 首期不删除磁盘附件文件，仅同事务清理目标订单、明细、拒绝历史（留摘要）、通知（软删）并写脱敏审计日志。
     *
     * @param int $orderId
     * @param string $confirmOrderNo
     * @param string $note
     * @return array{code:int,http_status:int,msg:string,data?:array}
     */
    public static function forceDeleteOrder(int $orderId, string $confirmOrderNo, string $note = ''): array
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0) {
            return ['code' => -200, 'http_status' => 400, 'msg' => '参数错误'];
        }

        $op = self::resolveCurrentOperator();
        if (empty($op['valid']) || !self::canForceDeleteOrder($op)) {
            return ['code' => -200, 'http_status' => 403, 'msg' => '仅超级管理员可执行永久删除操作'];
        }

        $confirmOrderNo = trim((string)$confirmOrderNo);
        if ($confirmOrderNo === '') {
            return ['code' => -200, 'http_status' => 400, 'msg' => '请输入完整订单编号进行二次确认'];
        }

        $cleanNote = self::sanitizeFreeTextReason($note);

        return self::runWithDeadlockRetry(function () use ($orderId, $op, $confirmOrderNo, $cleanNote) {
            Db::startTrans();
            try {
                // 统一锁序第 1 步：先锁 crm_client_order
                $order = Db::name('crm_client_order')
                    ->where('id', $orderId)
                    ->lock(true)
                    ->find();

                if (empty($order)) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 404, 'msg' => '订单不存在或已被永久删除'];
                }

                if ((int)($order['is_deleted'] ?? 0) !== 1) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 409, 'msg' => '仅允许对已在订单回收中的订单执行永久删除'];
                }

                $actualOrderNo = trim((string)($order['order_no'] ?? ''));
                if ($actualOrderNo === '' || $confirmOrderNo !== $actualOrderNo) {
                    Db::rollback();
                    return ['code' => -200, 'http_status' => 400, 'msg' => '输入的订单编号与目标订单不一致，永久删除已取消'];
                }

                // 统一锁序第 2 步：按 id ASC 锁本单 crm_order_item
                $itemIds = Db::name('crm_order_item')
                    ->where('order_id', $orderId)
                    ->order('id', 'asc')
                    ->lock(true)
                    ->column('id');
                $itemIds = array_values(array_map('intval', (array)$itemIds));

                // 统一锁序第 3 步：发货及必须保留业务关联硬阻断
                $blocker = self::checkPhysicalDeleteBlockers($orderId, $itemIds);
                if (!empty($blocker['blocked'])) {
                    Db::rollback();
                    return [
                        'code' => -200,
                        'http_status' => 409,
                        'msg' => '无法永久删除该订单：' . implode('；', $blocker['reasons']),
                        'data' => ['blockers' => $blocker['counts']],
                    ];
                }

                $prevDeletedBy = (int)($order['deleted_by'] ?? 0);
                $prevDeletedByName = '';
                if ($prevDeletedBy > 0) {
                    $prevDeletedByName = (string)Db::name('admin')->where('admin_id', $prevDeletedBy)->value('username');
                }
                $prevDeletedAt = (string)($order['deleted_at'] ?? '');
                $prevDeleteReason = self::sanitizeFreeTextReason((string)($order['delete_reason'] ?? ''));

                $now = date('Y-m-d H:i:s');
                $cleanupSummary = self::executePhysicalDeleteCleanup($orderId, $order, $itemIds, $now, true);

                self::insertAuditLog('订单永久删除', $op, $order, [
                    'action' => 'force_delete',
                    'confirm_order_no' => $actualOrderNo,
                    'note' => $cleanNote,
                    'prev_deleted_by' => $prevDeletedBy,
                    'prev_deleted_by_name' => $prevDeletedByName,
                    'prev_deleted_at' => $prevDeletedAt,
                    'prev_delete_reason' => $prevDeleteReason,
                    'deleted_items_count' => $cleanupSummary['deleted_items_count'],
                    'soft_deleted_notifications_count' => $cleanupSummary['soft_deleted_notifications_count'],
                    'reject_history_summary' => $cleanupSummary['reject_history_summary'],
                    'disk_files_retained' => true,
                ], $now);

                Db::commit();
                return [
                    'code' => 0,
                    'http_status' => 200,
                    'msg' => '订单已永久删除',
                    'data' => [
                        'id' => $orderId,
                        'order_no' => $actualOrderNo,
                    ],
                ];
            } catch (\Throwable $e) {
                self::safeRollback();
                throw $e;
            }
        }, '永久删除订单');
    }

    /**
     * 统计存在状态冲突（check_status=0 但 status 非草稿/空，或命中遗留已审核特征）的过期记录数，仅告警不删除。
     *
     * @param string $cutoff
     * @return int
     */
    public static function countAbnormalExpiredDraftCandidates(string $cutoff): int
    {
        return (int)Db::name('crm_client_order')
            ->where('check_status', 0)
            ->where('is_deleted', 0)
            ->whereRaw("TRIM(IFNULL(status, '')) NOT IN ('草稿', '')")
            ->whereRaw('COALESCE(ut_time, create_time) < ?', [$cutoff])
            ->count('id');
    }

    /**
     * 定时清理过期草稿单批执行（供 public/cron/clear_order_drafts.php 与隔离测试共用）：
     * - 采用主键游标 id > $lastId 升序推进，确保任何被跳过的记录都不会引发死循环；
     * - 候选查询与事务行锁内均双重校验：真正草稿（CLASS_TRUE_DRAFT）、is_deleted=0、过期时间 < $cutoff 及无发货关联；
     * - 候选 ID 绝不直接作为最终删除名单，仅删除锁内复核通过的 $safeIds。
     *
     * @param string $cutoff Y-m-d H:i:s
     * @param int $batchSize
     * @param int $lastId 上一批最大 ID
     * @param array|null $overrideCandidateIds 仅用于并发测试注入预先查出的候选 ID 列表
     * @return array{has_more:bool,next_last_id:int,candidate_ids:int[],deleted_ids:int[],skipped:array<int,string>}
     */
    public static function cleanExpiredDraftsBatch(
        string $cutoff,
        int $batchSize = 500,
        int $lastId = 0,
        ?array $overrideCandidateIds = null
    ): array {
        $batchSize = max(1, min(1000, (int)$batchSize));
        $lastId = max(0, (int)$lastId);

        if ($overrideCandidateIds !== null) {
            $candidateIds = array_values(array_unique(array_filter(array_map('intval', $overrideCandidateIds), function ($v) {
                return $v > 0;
            })));
            sort($candidateIds, SORT_NUMERIC);
        } else {
            $candidateIds = Db::name('crm_client_order')
                ->where('id', '>', $lastId)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->whereRaw("TRIM(IFNULL(status, '')) IN ('草稿', '')")
                ->whereRaw('COALESCE(ut_time, create_time) < ?', [$cutoff])
                ->order('id', 'asc')
                ->limit($batchSize)
                ->column('id');
            $candidateIds = array_values(array_unique(array_filter(array_map('intval', (array)$candidateIds), function ($v) {
                return $v > 0;
            })));
            sort($candidateIds, SORT_NUMERIC);
        }

        if (empty($candidateIds)) {
            return [
                'has_more' => false,
                'next_last_id' => $lastId,
                'candidate_ids' => [],
                'deleted_ids' => [],
                'skipped' => [],
            ];
        }

        $nextLastId = max($candidateIds);
        $hasMore = ($overrideCandidateIds === null) && (count($candidateIds) >= $batchSize) && ($nextLastId > $lastId);

        $attempt = 0;
        while (true) {
            $attempt++;
            Db::startTrans();
            try {
                // 统一锁序第 1 步：按 id ASC 锁定本批候选主单，重新读取最新状态与时间
                $lockedRows = Db::name('crm_client_order')
                    ->whereIn('id', $candidateIds)
                    ->order('id', 'asc')
                    ->lock(true)
                    ->select();

                $lockedMap = [];
                foreach ((array)$lockedRows as $row) {
                    $lockedMap[(int)($row['id'] ?? 0)] = $row;
                }

                $eligibleIds = [];
                $skipped = [];

                foreach ($candidateIds as $cid) {
                    if (!isset($lockedMap[$cid])) {
                        $skipped[$cid] = '已不存在';
                        continue;
                    }
                    $row = $lockedMap[$cid];
                    $class = self::classifyOrderForDelete($row);
                    if ($class !== self::CLASS_TRUE_DRAFT) {
                        $skipped[$cid] = '状态已变化或存在冲突(' . $class . ')';
                        continue;
                    }
                    $effectiveTime = trim((string)($row['ut_time'] ?? ''));
                    if ($effectiveTime === '') {
                        $effectiveTime = trim((string)($row['create_time'] ?? ''));
                    }
                    if ($effectiveTime === '' || $effectiveTime >= $cutoff) {
                        $skipped[$cid] = '草稿刚更新未过期(' . $effectiveTime . ')';
                        continue;
                    }
                    $eligibleIds[] = $cid;
                }

                $safeIds = [];
                if (!empty($eligibleIds)) {
                    // 统一锁序第 2 步：按 order_id, id ASC 锁定相关产品明细
                    $lockedItems = Db::name('crm_order_item')
                        ->whereIn('order_id', $eligibleIds)
                        ->order('order_id', 'asc')
                        ->order('id', 'asc')
                        ->lock(true)
                        ->field('id,order_id')
                        ->select();
                    $itemsByOrder = [];
                    foreach ((array)$lockedItems as $item) {
                        $oid = (int)($item['order_id'] ?? 0);
                        $iid = (int)($item['id'] ?? 0);
                        if ($oid > 0 && $iid > 0) {
                            $itemsByOrder[$oid][] = $iid;
                        }
                    }

                    // 统一锁序第 3 步：逐单校验无异常发货业务关联
                    foreach ($eligibleIds as $oid) {
                        $blocker = self::checkPhysicalDeleteBlockers($oid, $itemsByOrder[$oid] ?? []);
                        if (!empty($blocker['blocked'])) {
                            $skipped[$oid] = '存在业务关联阻断(' . implode(';', $blocker['reasons']) . ')';
                            continue;
                        }
                        $safeIds[] = $oid;
                    }
                }

                if (!empty($safeIds)) {
                    Db::name('crm_order_item')->whereIn('order_id', $safeIds)->delete();
                    Db::name('crm_client_order')
                        ->whereIn('id', $safeIds)
                        ->where('check_status', 0)
                        ->where('is_deleted', 0)
                        ->delete();
                }

                Db::commit();
                return [
                    'has_more' => $hasMore,
                    'next_last_id' => $nextLastId,
                    'candidate_ids' => $candidateIds,
                    'deleted_ids' => $safeIds,
                    'skipped' => $skipped,
                ];
            } catch (\Throwable $e) {
                self::safeRollback();
                $lockInfo = self::detectLockException($e);
                if ($lockInfo['deadlock'] && $attempt <= self::DEADLOCK_MAX_RETRY) {
                    usleep(50000 * $attempt);
                    continue;
                }
                throw $e;
            }
        }
    }

    /**
     * 同事务内执行物理删除清理（严格限定目标 order_id，不动客户成交态、不清理历史孤儿、不删磁盘附件）。
     *
     * @param int $orderId
     * @param array $order
     * @param int[] $itemIds
     * @param string $now
     * @param bool $mustBeRecycled
     * @return array{deleted_items_count:int,soft_deleted_notifications_count:int,reject_history_summary:array}
     */
    private static function executePhysicalDeleteCleanup(
        int $orderId,
        array $order,
        array $itemIds,
        string $now,
        bool $mustBeRecycled
    ): array {
        // 1. 先提取审核拒绝历史脱敏摘要，再清理目标订单拒绝历史
        $rejectRows = Db::name('crm_order_reject_history')
            ->where('order_id', $orderId)
            ->order('id', 'asc')
            ->select();
        $rejectSummary = [];
        foreach ((array)$rejectRows as $r) {
            $rejectSummary[] = [
                'id' => (int)($r['id'] ?? 0),
                'audit_user_id' => (int)($r['audit_user_id'] ?? 0),
                'audit_time' => (string)($r['audit_time'] ?? ''),
                'reject_reason' => (string)PhonePrivacyService::maskStructuredText((string)($r['reject_reason'] ?? '')),
            ];
        }
        if (!empty($rejectRows)) {
            Db::name('crm_order_reject_history')->where('order_id', $orderId)->delete();
        }

        // 2. 关联订单通知按现有字段软删隐藏，避免产生新的悬空未读提醒
        $softDeletedNotices = (int)Db::name('crm_order_notifications')
            ->where('order_id', $orderId)
            ->where('is_deleted', 0)
            ->update([
                'is_deleted' => 1,
                'deleted_time' => $now,
            ]);

        // 3. 显式删除目标订单明细行
        $deletedItems = (int)Db::name('crm_order_item')
            ->where('order_id', $orderId)
            ->delete();

        // 4. 条件删除目标订单主记录
        $delQuery = Db::name('crm_client_order')->where('id', $orderId);
        if ($mustBeRecycled) {
            $delQuery->where('is_deleted', 1);
        } else {
            $delQuery->where('is_deleted', 0)->where('check_status', 3);
        }
        $deletedMain = (int)$delQuery->delete();
        if ($deletedMain !== 1) {
            throw new \RuntimeException('目标订单状态已变化，物理删除未生效');
        }

        return [
            'deleted_items_count' => $deletedItems,
            'soft_deleted_notifications_count' => $softDeletedNotices,
            'reject_history_summary' => $rejectSummary,
        ];
    }

    /**
     * 同事务写入脱敏审计日志（crm_operation_log）：
     * - main_phone 强制 NULL，严禁写入明文手机号；
     * - cname 使用 PhonePrivacyService::maskCustomerName() 脱敏；
     * - 自由文本 reason / note 经 PhonePrivacyService::maskStructuredText() 脱敏；
     * - 写入失败抛异常，保证与业务变更同事务回滚。
     *
     * @param string $operType
     * @param array $op
     * @param array $order
     * @param array $extra
     * @param string $now
     * @return void
     */
    private static function insertAuditLog(string $operType, array $op, array $order, array $extra, string $now): void
    {
        $payload = array_merge([
            'order_id' => (int)($order['id'] ?? 0),
            'order_no' => (string)($order['order_no'] ?? ''),
            'check_status' => isset($order['check_status']) ? (int)$order['check_status'] : null,
            'status' => (string)($order['status'] ?? ''),
            'pr_user' => (string)($order['pr_user'] ?? ''),
            'pr_user_id' => (int)($order['pr_user_id'] ?? 0),
            'team_name' => (string)($order['team_name'] ?? ''),
            'money' => (string)($order['money'] ?? '0'),
            'profit' => (string)($order['profit'] ?? '0'),
            'order_time' => (string)($order['order_time'] ?? ''),
            'cname_masked' => (string)PhonePrivacyService::maskCustomerName((string)($order['cname'] ?? '')),
            'contact_masked' => (string)PhonePrivacyService::maskPhoneListValue((string)($order['contact'] ?? '')),
            'operator_id' => (int)($op['admin_id'] ?? 0),
            'operator_name' => (string)($op['username'] ?? ''),
            'oper_time' => $now,
        ], $extra);

        $encoded = json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        if (!is_string($encoded)) {
            throw new \RuntimeException('审计日志序列化失败');
        }
        // 二次兜底脱敏，防止任何自由文本字段携带明文手机号
        $maskedDescription = (string)PhonePrivacyService::maskStructuredText($encoded);

        $logId = Db::name('crm_operation_log')->insertGetId([
            'leads_id' => 0,
            'main_phone' => null,
            'oper_type' => $operType,
            'description' => $maskedDescription,
            'failure_reason' => null,
            'user_id' => (int)($op['admin_id'] ?? 0),
            'oper_user' => (string)($op['username'] ?? ''),
            'created_at' => $now,
        ]);
        if (empty($logId)) {
            throw new \RuntimeException('审计日志写入失败');
        }
    }

    /**
     * 非完整手机号特权账号按含数字/星号的 cname 搜索时，仅匹配其当前页面可见的脱敏后名称。
     *
     * @param \think\db\Query $baseQuery
     * @param string $cnameKeyword
     * @param array $privacyIdentity
     * @return int[]
     */
    private static function filterRecycleOrderIdsByVisibleCname($baseQuery, string $cnameKeyword, array $privacyIdentity): array
    {
        $matchedIds = [];
        $lastId = PHP_INT_MAX;
        $batchSize = 1000;

        while (true) {
            $batch = (clone $baseQuery)
                ->where('o.id', '<', $lastId)
                ->field('o.id,o.cname,o.pr_user_id,o.pr_user,o.at_user_id,o.at_user,o.joint_person,o.contact')
                ->order('o.id', 'desc')
                ->limit($batchSize)
                ->select();
            if (empty($batch) || !is_array($batch)) {
                break;
            }
            foreach ($batch as $row) {
                $id = (int)($row['id'] ?? 0);
                if ($id <= 0) {
                    continue;
                }
                if ($id < $lastId) {
                    $lastId = $id;
                }
                $rawName = (string)($row['cname'] ?? '');
                if ($rawName === '') {
                    continue;
                }
                $canViewFull = PhonePrivacyService::canViewFullOrderPhoneForIdentity($row, $privacyIdentity);
                $visibleName = $canViewFull ? $rawName : (string)PhonePrivacyService::maskCustomerName($rawName);
                if (mb_stripos($visibleName, $cnameKeyword, 0, 'UTF-8') !== false) {
                    $matchedIds[] = $id;
                }
            }
            if (count($batch) < $batchSize) {
                break;
            }
        }

        return $matchedIds;
    }

    /**
     * 规范化并脱敏自由文本原因（长度截断 500 字符 + 手机号码脱敏）。
     *
     * @param string $reason
     * @return string
     */
    public static function sanitizeFreeTextReason(string $reason): string
    {
        $text = trim($reason);
        if ($text === '') {
            return '';
        }
        $text = (string)PhonePrivacyService::maskStructuredText($text);
        if (function_exists('mb_substr')) {
            if (mb_strlen($text, 'UTF-8') > self::MAX_REASON_LENGTH) {
                $text = mb_substr($text, 0, self::MAX_REASON_LENGTH, 'UTF-8');
            }
        } elseif (strlen($text) > self::MAX_REASON_LENGTH) {
            $text = substr($text, 0, self::MAX_REASON_LENGTH);
        }
        return trim($text);
    }

    /**
     * 解析日期时间区间（如 "2026-12-01 - 2026-12-25" 或单日 "2026-12-25"）。
     *
     * @param string $rangeStr
     * @return array{0:string,1:string}|null
     */
    private static function parseDateRange(string $rangeStr): ?array
    {
        $raw = trim($rangeStr);
        if ($raw === '') {
            return null;
        }
        if (strpos($raw, ' - ') !== false) {
            list($s, $e) = explode(' - ', $raw, 2);
            $sTs = strtotime(trim($s));
            $eTs = strtotime(trim($e));
            if ($sTs === false || $eTs === false) {
                return null;
            }
            $start = strlen(trim($s)) <= 10 ? date('Y-m-d 00:00:00', $sTs) : date('Y-m-d H:i:s', $sTs);
            $end = strlen(trim($e)) <= 10 ? date('Y-m-d 23:59:59', $eTs) : date('Y-m-d H:i:s', $eTs);
            return [$start, $end];
        }
        $ts = strtotime($raw);
        if ($ts === false) {
            return null;
        }
        return [date('Y-m-d 00:00:00', $ts), date('Y-m-d 23:59:59', $ts)];
    }

    /**
     * 识别 MySQL 死锁(1213)与锁等待超时(1205)。
     *
     * @param \Throwable $e
     * @return array{deadlock:bool,lock_timeout:bool}
     */
    public static function detectLockException(\Throwable $e): array
    {
        $msg = (string)$e->getMessage();
        $code = (string)$e->getCode();
        $isDeadlock = (strpos($msg, '1213') !== false || stripos($msg, 'Deadlock found') !== false || $code === '40001');
        $isLockTimeout = (strpos($msg, '1205') !== false || stripos($msg, 'Lock wait timeout exceeded') !== false);
        return [
            'deadlock' => $isDeadlock,
            'lock_timeout' => $isLockTimeout,
        ];
    }

    /**
     * 对瞬态死锁执行有限重试，并对锁超时返回友好并发提示。
     *
     * @param callable $fn
     * @param string $actionLabel
     * @param int $errorCode
     * @return array
     */
    private static function runWithDeadlockRetry(callable $fn, string $actionLabel, int $errorCode = -200): array
    {
        $attempt = 0;
        while (true) {
            $attempt++;
            try {
                return $fn();
            } catch (\Throwable $e) {
                $lockInfo = self::detectLockException($e);
                if ($lockInfo['deadlock'] && $attempt <= self::DEADLOCK_MAX_RETRY) {
                    usleep(50000 * $attempt);
                    continue;
                }
                if ($lockInfo['deadlock'] || $lockInfo['lock_timeout']) {
                    Log::warning('[OrderRecycleService] ' . $actionLabel . ' 并发锁冲突: ' . $e->getMessage());
                    return [
                        'code' => $errorCode,
                        'http_status' => 409,
                        'msg' => '当前订单正被其他操作处理中，请稍后重试',
                    ];
                }
                Log::error('[OrderRecycleService] ' . $actionLabel . ' 异常: ' . $e->getMessage());
                return [
                    'code' => $errorCode,
                    'http_status' => 500,
                    'msg' => $actionLabel . '失败，请稍后重试',
                ];
            }
        }
    }

    /**
     * 记录状态冲突异常告警日志（不泄露明文手机号）。
     *
     * @param string $scene
     * @param array $order
     * @param array $op
     * @return void
     */
    private static function logAbnormalStatus(string $scene, array $order, array $op): void
    {
        Log::warning(sprintf(
            '[%s] 拒绝异常/冲突状态订单删除: order_id=%d, order_no=%s, check_status=%s, status=%s, is_deleted=%s, operator_id=%d',
            $scene,
            (int)($order['id'] ?? 0),
            (string)($order['order_no'] ?? ''),
            var_export($order['check_status'] ?? null, true),
            (string)($order['status'] ?? ''),
            var_export($order['is_deleted'] ?? null, true),
            (int)($op['admin_id'] ?? 0)
        ));
    }

    /**
     * 展示订单审核状态标签。
     *
     * @param array $row
     * @return string
     */
    private static function formatOrderStatusLabel(array $row): string
    {
        $cs = isset($row['check_status']) ? (int)$row['check_status'] : -1;
        if ($cs === 2) {
            return '审核通过';
        }
        $legacyStatus = trim((string)($row['status'] ?? ''));
        if ($legacyStatus === '审核通过' || $legacyStatus === '3') {
            return '审核通过(遗留)';
        }
        $map = [
            0 => '草稿',
            1 => '待审核',
            3 => '审核失败',
        ];
        return $map[$cs] ?? ('未知(' . $cs . ')');
    }

    /**
     * @param array $op
     * @return array{valid:bool,admin_id:int,username:string,group_id:int,is_open:int,team_name:string,org:string}
     */
    private static function normalizeOperator(array $op): array
    {
        $adminId = (int)($op['admin_id'] ?? 0);
        $username = trim((string)($op['username'] ?? ''));
        $isOpen = (int)($op['is_open'] ?? 0);
        $valid = !empty($op['valid']) && $adminId > 0 && $username !== '' && $isOpen === 1;
        return [
            'valid' => $valid,
            'admin_id' => $valid ? $adminId : 0,
            'username' => $valid ? $username : '',
            'group_id' => $valid ? (int)($op['group_id'] ?? 0) : 0,
            'is_open' => $valid ? 1 : 0,
            'team_name' => $valid ? trim((string)($op['team_name'] ?? '')) : '',
            'org' => $valid ? trim((string)($op['org'] ?? '')) : '',
        ];
    }

    private static function safeRollback(): void
    {
        try {
            Db::rollback();
        } catch (\Throwable $e) {
            // ignore rollback error
        }
    }
}
