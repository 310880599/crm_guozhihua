<?php

namespace app\admin\service;

use think\Db;
use think\facade\Env;

/**
 * 业绩订单 → 导出订单 核心领域 Service（无 HTTP / Session 副作用）。
 *
 * 设计要点：
 * 1. 实时查库校验操作者状态（is_open=1）、菜单权限（Order/exportindex）与订单可见范围（canManageAllOrders / team_name / org）；
 * 2. 构造与 Order::clientSearch 完全一致的筛选条件与排序（create_time DESC, id DESC），消除前端提交数千 order_ids 触发 max_input_vars 截断问题；
 * 3. 采用 (create_time, id) 复合键集游标分批读取（默认 500 单/批），不漏单、不重复、不查 mediumtext 凭证大字段，消除收款账户 N+1 查询；
 * 4. 每批强制经 PhonePrivacyService::maskOrderListForIdentity() 完成联系方式与客户名称数字脱敏后，复用 StreamingXlsxWriter 流式生成单个 .xlsx；
 * 5. 同时提供 filterVisibleOrderIdsForAdmin() 与 buildOrderItemsSnapshotMap() 供 Order::getOrderItems() 复用，彻底封堵 IDOR 越权。
 */
class OrderExportService
{
    const DEFAULT_BATCH_SIZE = 500;
    const MIN_BATCH_SIZE = 100;
    const MAX_BATCH_SIZE = 1000;

    /**
     * 同步 HTTP 导出安全行上限（不静默截断：超过时明确中止、清理临时文件并提示缩小条件或启用后续异步队列方案）。
     */
    const DEFAULT_MAX_SYNC_ROWS = 200000;

    /** Order/getOrderItems 单次查询订单 ID 上限 */
    const MAX_GET_ORDER_ITEMS_IDS = 500;

    /** 遗留孤儿临时文件自动清理阈值（秒） */
    const ORPHAN_TTL_SECONDS = 3600;

    /**
     * 38 列导出定义（与原 exportindex.html generateBeautifiedExcel 顺序、表头、列宽、类型、合并范围 100% 一致）。
     */
    const EXPORT_COLUMNS = [
        ['field' => 'order_no', 'title' => '订单编号', 'width' => 20, 'type' => 'text', 'merge' => true],
        ['field' => 'team_name', 'title' => '团队', 'width' => 12, 'type' => 'text', 'merge' => true],
        ['field' => 'at_user', 'title' => '提交人', 'width' => 12, 'type' => 'text', 'merge' => true],
        ['field' => 'order_time', 'title' => '成交日期', 'width' => 15, 'type' => 'date', 'merge' => true],
        ['field' => 'country', 'title' => '发货详细地址', 'width' => 18, 'type' => 'text', 'merge' => true],
        ['field' => 'cname', 'title' => '客户姓名', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'contact', 'title' => '联系方式', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'product_manager', 'title' => '产品经理', 'width' => 12, 'type' => 'text', 'merge' => false],
        ['field' => 'product_name', 'title' => '产品名称', 'width' => 20, 'type' => 'text', 'merge' => false],
        ['field' => 'spec_model', 'title' => '规格型号', 'width' => 15, 'type' => 'text', 'merge' => false],
        ['field' => 'supplier', 'title' => '供应商', 'width' => 18, 'type' => 'text', 'merge' => false],
        ['field' => 'unit', 'title' => '单位', 'width' => 8, 'type' => 'text', 'merge' => false],
        ['field' => 'qty', 'title' => '数量', 'width' => 8, 'type' => 'number', 'merge' => false],
        ['field' => 'unit_price', 'title' => '销售单价', 'width' => 12, 'type' => 'number', 'merge' => false],
        ['field' => 'total_price', 'title' => '售价合计', 'width' => 12, 'type' => 'number', 'merge' => false],
        ['field' => 'purchase_price', 'title' => '进价合计', 'width' => 12, 'type' => 'number', 'merge' => false],
        ['field' => 'shipping_cost', 'title' => '估算运费', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'invoice_type', 'title' => '票种', 'width' => 10, 'type' => 'text', 'merge' => true],
        ['field' => 'invoice_amount', 'title' => '开票金额', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'tax_amount', 'title' => '税费金额', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'debugging_cost', 'title' => '调试费', 'width' => 10, 'type' => 'number', 'merge' => true],
        ['field' => 'sales_commission', 'title' => '佣金', 'width' => 10, 'type' => 'number', 'merge' => true],
        ['field' => 'split_remarks', 'title' => '分成备注', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'owner_profit_rate', 'title' => '负责人占比', 'width' => 14, 'type' => 'percent', 'merge' => true],
        ['field' => 'collaborator_profit_rate', 'title' => '协同人占比', 'width' => 14, 'type' => 'percent', 'merge' => true],
        ['field' => 'bank_account', 'title' => '收款账户手动录入', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'source_port', 'title' => '客户来源', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'amount_received', 'title' => '已收款金额', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'profit', 'title' => '预估毛利润', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'margin_rate', 'title' => '预估利润率', 'width' => 12, 'type' => 'number', 'merge' => true],
        ['field' => 'joint_person', 'title' => '协同人', 'width' => 15, 'type' => 'text', 'merge' => true],
        ['field' => 'client_company', 'title' => '客户公司全称', 'width' => 20, 'type' => 'text', 'merge' => true],
        ['field' => 'product_name_summary', 'title' => '咨询产品', 'width' => 20, 'type' => 'text', 'merge' => true],
        ['field' => 'create_time_original', 'title' => '原创建时间', 'width' => 20, 'type' => 'date', 'merge' => true],
        ['field' => 'ut_time_original', 'title' => '原修改时间', 'width' => 20, 'type' => 'date', 'merge' => true],
        ['field' => 'old_crm_data', 'title' => '老crm转移数据', 'width' => 20, 'type' => 'text', 'merge' => true],
        ['field' => 'create_time', 'title' => '创建时间', 'width' => 20, 'type' => 'date', 'merge' => true],
        ['field' => 'ut_time', 'title' => '修改时间', 'width' => 20, 'type' => 'date', 'merge' => true],
    ];

    /** 支持的筛选字段（覆盖 Order::clientSearch 全部筛选条件） */
    const ALLOWED_KEYWORD_FIELDS = [
        'order_no',
        'contact',
        'order_timebucket',
        'order_time',
        'timebucket',
        'at_time',
        'create_timebucket',
        'create_time',
        'min_money',
        'max_money',
        'min_profit',
        'max_profit',
        'min_margin_rate',
        'max_margin_rate',
        'cname',
        'customer_type',
        'customer_type_flag',
        'product_name',
        'supplier_name',
        'team_name',
        'org',
        'source',
        'pr_user',
    ];

    /** @var array<string, string[]> 表字段列表进程内缓存 */
    private static $tableColumnsCache = [];

    /**
     * 获取订单导出隔离临时目录（严格位于 public/ Web 根目录之外）。
     */
    public static function getExportTmpDir(): string
    {
        $runtimePath = rtrim((string)Env::get('runtime_path'), "\\/");
        if ($runtimePath === '') {
            $runtimePath = dirname(dirname(dirname(__DIR__))) . DIRECTORY_SEPARATOR . 'runtime';
        }
        return $runtimePath . DIRECTORY_SEPARATOR . 'exports' . DIRECTORY_SEPARATOR . 'order_export';
    }

    /**
     * 解析导出临时文件归属的 admin_id。
     * 仅认可本服务生成的 .xlsx 及其流式中间文件（.sheet.tmp / .zip.tmp / .merge.tmp）；
     * 锁文件、未知命名或解析失败返回 null（清理时保守保留，绝不误删）。
     *
     * @param string $filename 仅文件名（不含目录）
     * @return int|null
     */
    public static function parseExportTempFileOwnerAdminId(string $filename): ?int
    {
        if ($filename === '' || strpos($filename, '/') !== false || strpos($filename, '\\') !== false) {
            return null;
        }
        if (substr($filename, -5) === '.lock') {
            return null;
        }
        if (!preg_match('/^order_export_([1-9]\d*)_[A-Za-z0-9._-]+\.(?:xlsx|sheet\.tmp|zip\.tmp|merge\.tmp)$/', $filename, $matches)) {
            return null;
        }
        $adminId = (int)$matches[1];
        return $adminId > 0 ? $adminId : null;
    }

    /**
     * 获取指定用户的导出锁文件路径。
     *
     * @param int    $adminId
     * @param string $dir
     * @return string
     */
    public static function getUserExportLockFilePath(int $adminId, string $dir): string
    {
        return rtrim($dir, "\\/") . DIRECTORY_SEPARATOR . 'user_' . $adminId . '.lock';
    }

    /**
     * 清理超过指定时间的遗留孤儿临时文件，并结合按用户 flock 保护活动任务文件：
     * - 锁文件（*.lock）永不删除；
     * - 文件名无法解析出归属 admin_id 的文件一律保留；
     * - 归属用户的导出锁仍被占用（或锁检查失败）时，该用户的 .xlsx / .sheet.tmp / .zip.tmp / .merge.tmp 均不得删除；
     * - 非当前持锁用户清理前先以非阻塞排他锁短暂占锁，防止清理与新任务并发竞争，并二次复核文件存在性与 mtime 后再删除；
     * - 若调用方已持有某用户锁且尚未创建本次任务文件，可通过 $heldLockAdminId 传入该 admin_id，使其自身的历史孤儿也可被正常清理。
     *
     * @param string   $dir
     * @param int      $ttlSeconds
     * @param int|null $heldLockAdminId 调用方当前已持有导出锁的 admin_id（仅应在创建本次任务文件前传入）
     * @return int 清理文件数
     */
    public static function cleanupOrphanTempFiles(
        string $dir,
        int $ttlSeconds = self::ORPHAN_TTL_SECONDS,
        ?int $heldLockAdminId = null
    ): int {
        if (!is_dir($dir)) {
            return 0;
        }
        $now = time();
        $ttlSeconds = max(60, $ttlSeconds);
        $removed = 0;

        $entries = @scandir($dir);
        if (!is_array($entries)) {
            return 0;
        }

        // 第一阶段：筛选超过 TTL 且可解析出归属用户的候选孤儿文件，按归属用户分组
        $candidatesByOwner = [];
        foreach ($entries as $entry) {
            if ($entry === '.' || $entry === '..') {
                continue;
            }
            if (substr($entry, -5) === '.lock') {
                continue;
            }
            $ownerAdminId = self::parseExportTempFileOwnerAdminId($entry);
            if ($ownerAdminId === null) {
                continue;
            }
            $fullPath = $dir . DIRECTORY_SEPARATOR . $entry;
            if (!is_file($fullPath)) {
                continue;
            }
            @clearstatcache(true, $fullPath);
            $mtime = @filemtime($fullPath);
            if ($mtime === false || ($now - $mtime) < $ttlSeconds) {
                continue;
            }
            $candidatesByOwner[$ownerAdminId][] = $fullPath;
        }

        if (empty($candidatesByOwner)) {
            return 0;
        }

        // 第二阶段：逐用户检查导出锁状态；活动用户或锁检查失败一律保留文件
        foreach ($candidatesByOwner as $ownerAdminId => $files) {
            $ownerAdminId = (int)$ownerAdminId;
            if ($heldLockAdminId !== null && $heldLockAdminId > 0 && $ownerAdminId === $heldLockAdminId) {
                $recheckNow = time();
                foreach ($files as $fullPath) {
                    @clearstatcache(true, $fullPath);
                    if (!is_file($fullPath)) {
                        continue;
                    }
                    $mtime = @filemtime($fullPath);
                    if ($mtime !== false && ($recheckNow - $mtime) >= $ttlSeconds) {
                        if (@unlink($fullPath)) {
                            $removed++;
                        }
                    }
                }
                continue;
            }

            $lockFile = self::getUserExportLockFilePath($ownerAdminId, $dir);
            $probeFp = @fopen($lockFile, 'c+');
            if ($probeFp === false) {
                // 锁文件无法打开，锁检查失败时优先保留文件
                continue;
            }

            try {
                if (!@flock($probeFp, LOCK_EX | LOCK_NB)) {
                    // 该用户导出锁仍被占用（任务仍在生成或下载中），禁止删除其任何临时/结果文件
                    continue;
                }

                // 持锁期间该用户无法并发启动新任务；二次复核存在性与 mtime 后再清理
                $recheckNow = time();
                foreach ($files as $fullPath) {
                    @clearstatcache(true, $fullPath);
                    if (!is_file($fullPath)) {
                        continue;
                    }
                    $mtime = @filemtime($fullPath);
                    if ($mtime !== false && ($recheckNow - $mtime) >= $ttlSeconds) {
                        if (@unlink($fullPath)) {
                            $removed++;
                        }
                    }
                }
            } finally {
                @flock($probeFp, LOCK_UN);
                @fclose($probeFp);
            }
        }

        return $removed;
    }

    /**
     * 获取按用户隔离的非阻塞文件锁，防止同一用户连续点击触发并发重复导出（无需 Redis）。
     *
     * @param int    $adminId
     * @param string $dir
     * @return resource|null 成功返回文件句柄，已被占用返回 null
     */
    public static function acquireUserExportLock(int $adminId, string $dir)
    {
        if ($adminId <= 0) {
            return null;
        }
        if (!is_dir($dir)) {
            if (!@mkdir($dir, 0750, true) && !is_dir($dir)) {
                throw new \RuntimeException('EXPORT_DIR_UNWRITABLE');
            }
        }
        $lockFile = self::getUserExportLockFilePath($adminId, $dir);
        $fp = @fopen($lockFile, 'c+');
        if ($fp === false) {
            throw new \RuntimeException('EXPORT_LOCK_UNAVAILABLE');
        }
        if (!@flock($fp, LOCK_EX | LOCK_NB)) {
            @fclose($fp);
            return null;
        }
        @ftruncate($fp, 0);
        @fwrite($fp, (string)getmypid() . '|' . date('Y-m-d H:i:s'));
        @fflush($fp);
        return $fp;
    }

    /**
     * 释放按用户隔离的非阻塞文件锁。
     *
     * @param mixed $lockHandle
     * @return void
     */
    public static function releaseUserExportLock($lockHandle): void
    {
        if (is_resource($lockHandle)) {
            @flock($lockHandle, LOCK_UN);
            @fclose($lockHandle);
        }
    }

    /**
     * 从请求参数提取并标准化 keyword（兼容数组、扁平 keyword[field] 与 JSON 请求体）。
     *
     * @param array       $allParams
     * @param string|null $rawBody
     * @return array
     */
    public static function extractKeywordFromRequest(array $allParams, ?string $rawBody = null): array
    {
        $raw = [];
        if (isset($allParams['keyword']) && is_array($allParams['keyword'])) {
            $raw = $allParams['keyword'];
        } else {
            foreach ($allParams as $key => $value) {
                if (is_string($key) && strpos($key, 'keyword[') === 0 && substr($key, -1) === ']') {
                    $field = substr($key, 8, -1);
                    $raw[$field] = $value;
                }
            }
        }

        if (empty($raw) && is_string($rawBody) && trim($rawBody) !== '') {
            $decoded = json_decode($rawBody, true);
            if (json_last_error() === JSON_ERROR_NONE && is_array($decoded)) {
                if (isset($decoded['keyword']) && is_array($decoded['keyword'])) {
                    $raw = $decoded['keyword'];
                }
            }
        }

        return self::normalizeKeyword($raw);
    }

    /**
     * 标准化订单导出筛选参数，严格对齐 Order::clientSearch() 语义。
     *
     * @param array $rawKeyword
     * @return array
     */
    public static function normalizeKeyword(array $rawKeyword): array
    {
        $normalized = [];
        foreach (self::ALLOWED_KEYWORD_FIELDS as $field) {
            if (!array_key_exists($field, $rawKeyword)) {
                continue;
            }
            $val = $rawKeyword[$field];
            if ($val === null || is_array($val) || is_object($val) || is_bool($val)) {
                continue;
            }
            $strVal = trim((string)$val);
            if ($strVal === '') {
                continue;
            }
            $normalized[$field] = $strVal;
        }

        // 兼容旧的时间查询字段（timebucket/at_time），优先使用新字段 order_timebucket/order_time
        if (isset($normalized['timebucket']) || isset($normalized['at_time'])) {
            if (!isset($normalized['order_timebucket']) && !isset($normalized['order_time'])) {
                $normalized['order_timebucket'] = isset($normalized['timebucket'])
                    ? $normalized['timebucket']
                    : $normalized['at_time'];
            }
        }

        // 时间快捷项与自定义区间互斥，与前端表单一致
        if (isset($normalized['order_timebucket'])) {
            unset($normalized['order_time']);
        }
        if (isset($normalized['create_timebucket'])) {
            unset($normalized['create_time']);
        }

        return $normalized;
    }

    /**
     * 实时校验指定 admin_id 是否有效且拥有「业绩订单 → 导出订单」(Order/exportindex) 菜单权限。
     *
     * @param int $adminId
     * @return bool
     */
    public static function hasExportMenuPermission(int $adminId): bool
    {
        $ctx = self::resolveOrderUserContext($adminId);
        return !empty($ctx['valid']) && !empty($ctx['has_export_menu_permission']);
    }

    /**
     * 实时从数据库解析操作者上下文（身份有效性 + 订单相关菜单权限 + team_name/org 可见范围）。
     * 严格 fail-closed：账号不存在、停用(is_open!=1)或异常时均返回 valid=false。
     *
     * @param int $adminId
     * @return array
     */
    public static function resolveOrderUserContext(int $adminId): array
    {
        $invalid = [
            'valid' => false,
            'admin_id' => 0,
            'username' => '',
            'is_open' => 0,
            'group_id' => 0,
            'team_name' => '',
            'org' => '',
            'can_manage_all_orders' => false,
            'has_export_menu_permission' => false,
            'has_order_list_permission' => false,
            'has_any_order_menu_permission' => false,
        ];

        if ($adminId <= 0) {
            return $invalid;
        }

        $row = Db::table('admin')
            ->where('admin_id', $adminId)
            ->field('admin_id,username,is_open,group_id,team_name,org')
            ->find();

        if (empty($row)) {
            return $invalid;
        }

        $username = trim((string)($row['username'] ?? ''));
        $isOpen = (int)($row['is_open'] ?? 0);
        if ($isOpen !== 1 || $username === '') {
            return $invalid;
        }

        $groupId = (int)($row['group_id'] ?? 0);
        $resolvedAid = (int)$row['admin_id'];
        $canManageAll = OrderService::canManageAllOrders([
            'admin_id' => $resolvedAid,
            'group_id' => $groupId,
            'username' => $username,
        ]);

        $hasExportPerm = false;
        $hasOrderListPerm = false;
        $hasAnyOrderPerm = false;

        if ($resolvedAid === 1) {
            $hasExportPerm = true;
            $hasOrderListPerm = true;
            $hasAnyOrderPerm = true;
        } else {
            $rulesRaw = Db::name('auth_group')
                ->where('group_id', $groupId)
                ->value('rules');
            $ruleList = [];
            if (is_string($rulesRaw) && trim($rulesRaw) !== '') {
                $ruleList = array_values(array_filter(array_map('trim', explode(',', $rulesRaw)), function ($item) {
                    return $item !== '';
                }));
            }

            if (!empty($ruleList)) {
                $orderRuleRows = Db::name('auth_rule')
                    ->whereRaw("LOWER(href) LIKE 'order/%'")
                    ->field('id,href')
                    ->select();
                foreach ((array)$orderRuleRows as $ruleRow) {
                    $rid = (string)(int)($ruleRow['id'] ?? 0);
                    if ($rid === '0' || !in_array($rid, $ruleList, true)) {
                        continue;
                    }
                    $hrefLower = strtolower(trim((string)($ruleRow['href'] ?? '')));
                    $hasAnyOrderPerm = true;
                    if ($hrefLower === 'order/exportindex') {
                        $hasExportPerm = true;
                        $hasOrderListPerm = true;
                    } elseif ($hrefLower === 'order/index') {
                        $hasOrderListPerm = true;
                    }
                }
            }
        }

        return [
            'valid' => true,
            'admin_id' => $resolvedAid,
            'username' => $username,
            'is_open' => 1,
            'group_id' => $groupId,
            'team_name' => trim((string)($row['team_name'] ?? '')),
            'org' => (string)($row['org'] ?? ''),
            'can_manage_all_orders' => $canManageAll,
            'has_export_menu_permission' => $hasExportPerm,
            'has_order_list_permission' => $hasOrderListPerm,
            'has_any_order_menu_permission' => $hasAnyOrderPerm,
        ];
    }

    /**
     * 校验并过滤 Order::getOrderItems() 请求的订单 ID，彻底封堵任意 order_ids 越权读取。
     *
     * 权限口径：
     * 1. 账号必须有效（is_open=1）且拥有至少一个订单模块菜单权限（否则 403）；
     * 2. 参数必须为非空正整数数组且单次 <= MAX_GET_ORDER_ITEMS_IDS（否则 400）；
     * 3. 订单可见范围：
     *    - can_manage_all_orders（aid=1 / admin / gid 13,15）：可见全部存在订单；
     *    - 拥有 Order/index 或 Order/exportindex 菜单权限（如团队主管）：可见本人团队+组织范围内的 check_status=2 订单，以及本人负责/创建/协同的订单；
     *    - 仅拥有个人/待审/失败/协同/草稿订单菜单的普通员工：仅可见本人负责/创建/协同的订单；
     * 4. 若请求中包含任一“库中存在但当前用户无权查看”的订单 ID，一律 403 拒绝（防止混合探测越权）。
     *
     * @param int    $adminId
     * @param array  $rawOrderIds
     * @param string $ordersTable
     * @return array{ok:bool,http_status:int,code:int,msg:string,visible_ids:int[],existing_ids:int[]}
     */
    public static function filterVisibleOrderIdsForAdmin(
        int $adminId,
        array $rawOrderIds,
        string $ordersTable = 'crm_client_order'
    ): array {
        $ordersTable = self::assertSafeTableName($ordersTable, 'crm_client_order');
        $ctx = self::resolveOrderUserContext($adminId);

        if (empty($ctx['valid'])) {
            return [
                'ok' => false,
                'http_status' => 403,
                'code' => 403,
                'msg' => '登录状态已失效或账号已停用',
                'visible_ids' => [],
                'existing_ids' => [],
            ];
        }

        if (empty($ctx['has_any_order_menu_permission'])) {
            return [
                'ok' => false,
                'http_status' => 403,
                'code' => 403,
                'msg' => '您无权查看订单产品明细',
                'visible_ids' => [],
                'existing_ids' => [],
            ];
        }

        $cleanIds = [];
        foreach ($rawOrderIds as $id) {
            if (is_int($id) || (is_string($id) && ctype_digit(trim($id)))) {
                $intId = (int)$id;
                if ($intId > 0) {
                    $cleanIds[$intId] = $intId;
                }
            }
        }
        $cleanIds = array_values($cleanIds);

        if (empty($cleanIds)) {
            return [
                'ok' => false,
                'http_status' => 400,
                'code' => 1,
                'msg' => '参数错误：缺少有效的订单ID',
                'visible_ids' => [],
                'existing_ids' => [],
            ];
        }

        if (count($cleanIds) > self::MAX_GET_ORDER_ITEMS_IDS) {
            return [
                'ok' => false,
                'http_status' => 400,
                'code' => 1,
                'msg' => '单次最多查询 ' . self::MAX_GET_ORDER_ITEMS_IDS . ' 个订单的产品明细',
                'visible_ids' => [],
                'existing_ids' => [],
            ];
        }

        $existingRows = Db::table($ordersTable)
            ->whereIn('id', $cleanIds)
            ->where('is_deleted', 0)
            ->column('id');
        $existingIds = array_values(array_unique(array_map('intval', (array)$existingRows)));

        if (empty($existingIds)) {
            return [
                'ok' => true,
                'http_status' => 200,
                'code' => 0,
                'msg' => '获取成功',
                'visible_ids' => [],
                'existing_ids' => [],
            ];
        }

        if (!empty($ctx['can_manage_all_orders'])) {
            return [
                'ok' => true,
                'http_status' => 200,
                'code' => 0,
                'msg' => '获取成功',
                'visible_ids' => $existingIds,
                'existing_ids' => $existingIds,
            ];
        }

        $aid = (int)$ctx['admin_id'];
        $username = (string)$ctx['username'];
        $hasListScope = !empty($ctx['has_order_list_permission']);

        // 预计算团队/组织范围内的合法用户名集合（仅对具备 Order/index 或 Order/exportindex 权限的非全量角色生效）
        $scopeTeamName = '';
        $scopeUsernames = null; // null 表示无团队/组织列表权限；array 表示允许的 pr_user 列表
        if ($hasListScope) {
            $scopeTeamName = trim((string)$ctx['team_name']);
            $orgWhere = [];
            if (trim((string)$ctx['org']) !== '') {
                $orgWhere[] = OrgWhereHelper::getOrgWhere((string)$ctx['org']);
            }
            if ($scopeTeamName !== '') {
                $scopeUsernames = Db::table('admin')
                    ->where('team_name', $scopeTeamName)
                    ->where($orgWhere)
                    ->column('username');
                $scopeUsernames = is_array($scopeUsernames) ? $scopeUsernames : [];
            } elseif (!empty($orgWhere)) {
                $scopeUsernames = Db::table('admin')
                    ->where($orgWhere)
                    ->column('username');
                $scopeUsernames = is_array($scopeUsernames) ? $scopeUsernames : [];
            } else {
                // fail-closed：非全量管理员且未配置团队与组织，不扩大到全库
                $scopeUsernames = [$username];
            }
        }

        $visibleQuery = Db::table($ordersTable)
            ->alias('o')
            ->whereIn('o.id', $existingIds)
            ->where(function ($q) use ($aid, $username, $hasListScope, $scopeTeamName, $scopeUsernames) {
                // 本人负责 / 创建 / 协同的订单
                $q->where('o.pr_user_id', '=', $aid)
                    ->whereOr('o.pr_user', '=', $username)
                    ->whereOr('o.at_user_id', '=', $aid)
                    ->whereOr('o.at_user', '=', $username)
                    ->whereOrRaw("FIND_IN_SET(" . (int)$aid . ", IFNULL(o.joint_person, '')) > 0");

                // 拥有订单列表/导出权限的团队主管：额外可见本团队+本组织范围内的已审核订单
                if ($hasListScope && is_array($scopeUsernames) && !empty($scopeUsernames)) {
                    $q->whereOr(function ($sub) use ($scopeTeamName, $scopeUsernames) {
                        $sub->where('o.check_status', '=', 2);
                        if ($scopeTeamName !== '') {
                            $sub->where('o.team_name', '=', $scopeTeamName);
                        }
                        $sub->whereIn('o.pr_user', $scopeUsernames);
                    });
                }
            });

        $visibleRows = $visibleQuery->column('o.id');
        $visibleIds = array_values(array_unique(array_map('intval', (array)$visibleRows)));

        if (count($visibleIds) < count($existingIds)) {
            return [
                'ok' => false,
                'http_status' => 403,
                'code' => 403,
                'msg' => '您无权查看所选订单的产品明细',
                'visible_ids' => [],
                'existing_ids' => $existingIds,
            ];
        }

        return [
            'ok' => true,
            'http_status' => 200,
            'code' => 0,
            'msg' => '获取成功',
            'visible_ids' => $visibleIds,
            'existing_ids' => $existingIds,
        ];
    }

    /**
     * 构造与 Order::clientSearch() 100% 等价的基础查询（不含分页、不查无关统计、不读大字段）。
     *
     * @param array    $keyword
     * @param array    $userCtx     resolveOrderUserContext() 返回值
     * @param int|null $nowTs       时间锚点
     * @param string   $ordersTable 主表名（测试可隔离传入临时表）
     * @param string   $itemsTable  明细表名（测试可隔离传入临时表）
     * @return \think\db\Query
     */
    public static function buildBaseQuery(
        array $keyword,
        array $userCtx,
        ?int $nowTs = null,
        string $ordersTable = 'crm_client_order',
        string $itemsTable = 'crm_order_item'
    ) {
        $ordersTable = self::assertSafeTableName($ordersTable, 'crm_client_order');
        $itemsTable = self::assertSafeTableName($itemsTable, 'crm_order_item');
        $keyword = self::normalizeKeyword($keyword);

        $query = Db::table($ordersTable)->alias('o');

        if (empty($userCtx['valid'])) {
            $query->where('1=0');
            return $query;
        }

        $canManageAllOrders = !empty($userCtx['can_manage_all_orders']);
        $forcedTeamName = $canManageAllOrders ? '' : trim((string)($userCtx['team_name'] ?? ''));
        $effectiveTeamName = $forcedTeamName;

        if ($forcedTeamName !== '') {
            $query->where('o.team_name', '=', $forcedTeamName);
        }

        // 仅导出审核通过且未软删除订单（与 clientSearch 一致）
        $query->where('o.check_status', '=', 2)
            ->where('o.is_deleted', '=', 0);

        if (isset($keyword['order_no'])) {
            $query->where('o.order_no', 'like', '%' . $keyword['order_no'] . '%');
        }

        // 成交时间查询（快捷或自定义）
        if (isset($keyword['order_timebucket'])) {
            $query->where([OperatorInquiryExportService::buildTimeWhere($keyword['order_timebucket'], 'o.order_time', $nowTs)]);
        } elseif (isset($keyword['order_time'])) {
            $query->where([OperatorInquiryExportService::buildTimeWhere($keyword['order_time'], 'o.order_time', $nowTs)]);
        }

        // 创建时间查询（快捷或自定义）
        if (isset($keyword['create_timebucket'])) {
            $query->where([OperatorInquiryExportService::buildTimeWhere($keyword['create_timebucket'], 'o.create_time', $nowTs)]);
        } elseif (isset($keyword['create_time'])) {
            $query->where([OperatorInquiryExportService::buildTimeWhere($keyword['create_time'], 'o.create_time', $nowTs)]);
        }

        if (isset($keyword['min_money'])) {
            $query->where('o.money', '>', $keyword['min_money']);
        }
        if (isset($keyword['max_money'])) {
            $query->where('o.money', '<', $keyword['max_money']);
        }
        if (isset($keyword['min_profit'])) {
            $query->where('o.profit', '>', $keyword['min_profit']);
        }
        if (isset($keyword['max_profit'])) {
            $query->where('o.profit', '<', $keyword['max_profit']);
        }
        if (isset($keyword['min_margin_rate'])) {
            $query->where('o.margin_rate', '>', $keyword['min_margin_rate']);
        }
        if (isset($keyword['max_margin_rate'])) {
            $query->where('o.margin_rate', '<', $keyword['max_margin_rate']);
        }
        if (isset($keyword['cname'])) {
            $query->where('o.cname', 'like', '%' . $keyword['cname'] . '%');
        }
        if (isset($keyword['contact'])) {
            $query->where('o.contact', 'like', '%' . $keyword['contact'] . '%');
        }
        if (isset($keyword['customer_type'])) {
            $query->where('o.customer_type', '=', $keyword['customer_type']);
        }
        if (isset($keyword['customer_type_flag'])) {
            $query->where('o.customer_type_flag', '=', $keyword['customer_type_flag']);
        }

        // 团队筛选：非全量用户若已限定本团队，不得被前端参数越权覆盖
        if ($forcedTeamName === '' && isset($keyword['team_name'])) {
            $query->where('o.team_name', '=', $keyword['team_name']);
            $effectiveTeamName = $keyword['team_name'];
        }

        // 组织 + 团队映射到 admin.username 集合（严格沿用 clientSearch 口径）
        $orgWhere = [];
        $userOrg = trim((string)($userCtx['org'] ?? ''));
        if (!$canManageAllOrders && $userOrg !== '') {
            $orgWhere[] = OrgWhereHelper::getOrgWhere($userOrg);
        }
        if (isset($keyword['org'])) {
            $orgWhere[] = OrgWhereHelper::getOrgWhere($keyword['org']);
        }

        $usernames = null;
        if ($effectiveTeamName !== '') {
            $usernames = Db::table('admin')
                ->where('team_name', $effectiveTeamName)
                ->where($orgWhere)
                ->column('username');
        } elseif (!empty($orgWhere)) {
            $usernames = Db::table('admin')
                ->where($orgWhere)
                ->column('username');
        } elseif (!$canManageAllOrders) {
            // fail-closed：非全量管理员且未配置团队和组织，仅限本人负责订单
            $usernames = [(string)$userCtx['username']];
        }

        if ($usernames !== null) {
            if (empty($usernames)) {
                $query->where('1=0');
            } else {
                $query->whereIn('o.pr_user', $usernames);
            }
        }

        if (isset($keyword['source'])) {
            $query->where('o.source', '=', $keyword['source']);
        }
        if (isset($keyword['pr_user'])) {
            $query->where('o.pr_user', '=', $keyword['pr_user']);
        }

        // 产品名称 / 供应商快照 EXISTS 筛选（与 Order::applyOrderItemSnapshotSearch 完全一致）
        $productName = isset($keyword['product_name']) ? trim((string)$keyword['product_name']) : '';
        $supplierName = isset($keyword['supplier_name']) ? trim((string)$keyword['supplier_name']) : '';
        if ($productName !== '' || $supplierName !== '') {
            $conditions = [];
            $bind = [];
            if ($productName !== '') {
                $conditions[] = 'oi.product_name LIKE :exp_item_product_name';
                $bind['exp_item_product_name'] = '%' . $productName . '%';
            }
            if ($supplierName !== '') {
                $conditions[] = 'oi.supplier_name LIKE :exp_item_supplier_name';
                $bind['exp_item_supplier_name'] = '%' . $supplierName . '%';
            }
            $sql = 'EXISTS (SELECT 1 FROM `' . $itemsTable . '` oi WHERE oi.order_id = o.id AND '
                . implode(' AND ', $conditions)
                . ')';
            $query->whereRaw($sql, $bind);
        }

        return $query;
    }

    /**
     * 批量查询订单产品明细快照（供导出分批循环与 Order::getOrderItems 共享）。
     *
     * @param int[]  $orderIds
     * @param string $itemsTable
     * @param array  $preloadedAdminMap 可选：已预载的 admin_id => username 映射
     * @return array<int, array<int, array>>
     */
    public static function buildOrderItemsSnapshotMap(
        array $orderIds,
        string $itemsTable = 'crm_order_item',
        array $preloadedAdminMap = []
    ): array {
        $cleanIds = [];
        foreach ($orderIds as $id) {
            $intId = (int)$id;
            if ($intId > 0) {
                $cleanIds[$intId] = $intId;
            }
        }
        $cleanIds = array_values($cleanIds);
        if (empty($cleanIds)) {
            return [];
        }

        $itemsTable = self::assertSafeTableName($itemsTable, 'crm_order_item');
        $items = Db::table($itemsTable)
            ->whereIn('order_id', $cleanIds)
            ->order('order_id asc, line_no asc, id asc')
            ->field('order_id, product_name, supplier_name, spec_model, unit, qty, unit_price, total_price, purchase_price, remark, manager_id, line_no')
            ->select();

        if (is_object($items) && method_exists($items, 'toArray')) {
            $items = $items->toArray();
        }
        if (empty($items) || !is_array($items)) {
            return [];
        }

        $managerMap = $preloadedAdminMap;
        $missingManagerIds = [];
        foreach ($items as $item) {
            $midRaw = trim((string)($item['manager_id'] ?? ''));
            if ($midRaw !== '' && is_numeric($midRaw)) {
                $mid = (int)$midRaw;
                if ($mid > 0 && !array_key_exists($mid, $managerMap)) {
                    $missingManagerIds[$mid] = $mid;
                }
            }
        }

        if (!empty($missingManagerIds)) {
            $managers = Db::table('admin')
                ->whereIn('admin_id', array_values($missingManagerIds))
                ->field('admin_id, username')
                ->select();
            foreach ((array)$managers as $manager) {
                $managerMap[(int)$manager['admin_id']] = (string)($manager['username'] ?? '');
            }
        }

        $orderItemsMap = [];
        foreach ($items as $item) {
            $midRaw = trim((string)($item['manager_id'] ?? ''));
            $mid = ($midRaw !== '' && is_numeric($midRaw)) ? (int)$midRaw : 0;
            $item['manager_name'] = ($mid > 0 && isset($managerMap[$mid])) ? $managerMap[$mid] : '';
            $item['supplier'] = $item['supplier_name'] ?? '';
            $oid = (int)($item['order_id'] ?? 0);
            if ($oid > 0) {
                $orderItemsMap[$oid][] = $item;
            }
        }

        return $orderItemsMap;
    }

    /**
     * 执行复合游标分批查询与流式 XLSX 生成。
     *
     * @param int    $adminId    操作者 ID
     * @param array  $keyword    筛选参数
     * @param string $targetFile 目标临时 .xlsx 路径（Web 根目录外）
     * @param array  $options    可选配置：
     *                           - batch_size (int): 默认 500
     *                           - allow_small_batch (bool): 允许测试用小批次（>=1）
     *                           - max_rows (int): 同步导出安全行上限（默认 200000；超出时中止并报错，绝不截断）
     *                           - max_orders (int|null): 可选同步订单数上限（超出时中止并报错，绝不截断）
     *                           - now_ts (int): 时间锚点
     *                           - orders_table (string): 隔离测试主表名
     *                           - items_table (string): 隔离测试明细表名
     *                           - allow_overwrite (bool): 默认 false
     *                           - on_before_batch (callable): 测试/监控钩子 function(int $batchNo)
     *                           - on_after_batch (callable): 测试/监控钩子 function(int $batchNo, int $exportedOrders, int $exportedRows)
     * @return array
     */
    public static function exportToXlsxFile(
        int $adminId,
        array $keyword,
        string $targetFile,
        array $options = []
    ): array {
        $startTime = microtime(true);
        $nowTs = isset($options['now_ts']) && is_int($options['now_ts']) ? $options['now_ts'] : time();
        $ordersTable = self::assertSafeTableName((string)($options['orders_table'] ?? 'crm_client_order'), 'crm_client_order');
        $itemsTable = self::assertSafeTableName((string)($options['items_table'] ?? 'crm_order_item'), 'crm_order_item');

        $batchSize = isset($options['batch_size']) ? (int)$options['batch_size'] : self::DEFAULT_BATCH_SIZE;
        if (!empty($options['allow_small_batch'])) {
            $batchSize = max(1, min(self::MAX_BATCH_SIZE, $batchSize));
        } else {
            $batchSize = max(self::MIN_BATCH_SIZE, min(self::MAX_BATCH_SIZE, $batchSize));
        }

        $maxRows = isset($options['max_rows']) ? max(1, (int)$options['max_rows']) : self::DEFAULT_MAX_SYNC_ROWS;
        $maxOrders = (isset($options['max_orders']) && (int)$options['max_orders'] > 0) ? (int)$options['max_orders'] : null;
        $allowOverwrite = !empty($options['allow_overwrite']);
        $onBeforeBatch = (isset($options['on_before_batch']) && is_callable($options['on_before_batch'])) ? $options['on_before_batch'] : null;
        $onAfterBatch = (isset($options['on_after_batch']) && is_callable($options['on_after_batch'])) ? $options['on_after_batch'] : null;

        // 1. 实时核验操作者有效性与「导出订单」菜单权限（不信任前端按钮或旧 Session 缓存）
        $userCtx = self::resolveOrderUserContext($adminId);
        if (empty($userCtx['valid']) || empty($userCtx['has_export_menu_permission'])) {
            throw new \RuntimeException('PERMISSION_DENIED');
        }

        $privacyIdentity = [
            'valid' => true,
            'admin_id' => (int)$userCtx['admin_id'],
            'username' => (string)$userCtx['username'],
            'is_open' => 1,
        ];

        $dateStr = date('Ymd', $nowTs);
        $fileName = '订单导出_' . $dateStr . '.xlsx';
        $asciiFileName = 'order_export_' . $dateStr . '.xlsx';

        // 2. 构建基础查询并锚定排序上界 (create_time DESC, id DESC)
        $baseQuery = self::buildBaseQuery($keyword, $userCtx, $nowTs, $ordersTable, $itemsTable);
        $anchorRow = (clone $baseQuery)
            ->field('o.id, o.create_time')
            ->order('o.create_time desc, o.id desc')
            ->limit(1)
            ->find();

        if (empty($anchorRow) || (int)($anchorRow['id'] ?? 0) <= 0) {
            return [
                'exported_orders' => 0,
                'exported_rows' => 0,
                'zero_item_orders' => 0,
                'multi_item_orders' => 0,
                'batch_count' => 0,
                'has_file' => false,
                'file_size' => 0,
                'file_name' => $fileName,
                'ascii_file_name' => $asciiFileName,
                'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                'peak_memory_bytes' => memory_get_peak_usage(true),
            ];
        }

        $boundCreateTime = (string)($anchorRow['create_time'] ?? '');
        $boundId = (int)$anchorRow['id'];

        $selectFields = self::buildOrderSelectFields($ordersTable);
        $headers = self::getExportHeaders();
        $columnWidths = self::getExportColumnWidths();
        $mergeColumnIndices = self::getMergeColumnIndices();

        $writer = new StreamingXlsxWriter($targetFile, '订单数据', $allowOverwrite);
        $exportedOrders = 0;
        $exportedRows = 0;
        $zeroItemOrders = 0;
        $multiItemOrders = 0;
        $batchCount = 0;
        $cursorCreateTime = null;
        $cursorId = null;

        try {
            $writer->open($headers, $columnWidths, [
                'header_style' => 'financial',
                'header_height' => 25.0,
            ]);

            while (true) {
                $batchCount++;
                if ($onBeforeBatch !== null) {
                    $onBeforeBatch($batchCount);
                }

                $batchQuery = clone $baseQuery;
                if ($cursorId === null) {
                    $batchQuery->whereRaw(
                        '(o.create_time < :exp_bound_ct_lt OR (o.create_time = :exp_bound_ct_eq AND o.id <= :exp_bound_id))',
                        [
                            'exp_bound_ct_lt' => $boundCreateTime,
                            'exp_bound_ct_eq' => $boundCreateTime,
                            'exp_bound_id' => $boundId,
                        ]
                    );
                } else {
                    $batchQuery->whereRaw(
                        '(o.create_time < :exp_cur_ct_lt OR (o.create_time = :exp_cur_ct_eq AND o.id < :exp_cur_id))',
                        [
                            'exp_cur_ct_lt' => $cursorCreateTime,
                            'exp_cur_ct_eq' => $cursorCreateTime,
                            'exp_cur_id' => $cursorId,
                        ]
                    );
                }

                $batchOrders = $batchQuery
                    ->field($selectFields)
                    ->order('o.create_time desc, o.id desc')
                    ->limit($batchSize)
                    ->select();

                if (is_object($batchOrders) && method_exists($batchOrders, 'toArray')) {
                    $batchOrders = $batchOrders->toArray();
                }
                if (empty($batchOrders) || !is_array($batchOrders)) {
                    break;
                }

                $batchRowCount = count($batchOrders);
                $lastRow = end($batchOrders);
                $nextCreateTime = (string)($lastRow['create_time'] ?? '');
                $nextId = (int)($lastRow['id'] ?? 0);

                // 防御性游标单调递减断言，杜绝死循环与重复单
                if ($nextId <= 0) {
                    break;
                }
                if ($cursorId !== null) {
                    $strictlyMoved = ($nextCreateTime < $cursorCreateTime)
                        || ($nextCreateTime === $cursorCreateTime && $nextId < $cursorId);
                    if (!$strictlyMoved) {
                        throw new \RuntimeException('EXPORT_CURSOR_STALLED');
                    }
                }
                $cursorCreateTime = $nextCreateTime;
                $cursorId = $nextId;

                // 批量装配：本批订单明细、协同人用户名、产品经理用户名、收款账户名称（零 N+1）
                $batchOrderIds = [];
                $jointAdminIds = [];
                $needBankAccountIds = [];
                foreach ($batchOrders as $order) {
                    $oid = (int)($order['id'] ?? 0);
                    if ($oid > 0) {
                        $batchOrderIds[] = $oid;
                    }
                    if (!empty($order['joint_person'])) {
                        foreach (explode(',', (string)$order['joint_person']) as $jid) {
                            $jid = trim($jid);
                            if ($jid !== '' && is_numeric($jid) && (int)$jid > 0) {
                                $jointAdminIds[(int)$jid] = (int)$jid;
                            }
                        }
                    }
                    if (!empty($order['bank_account']) && empty($order['bank_account_name'])) {
                        $baRaw = trim((string)$order['bank_account']);
                        if ($baRaw !== '' && ctype_digit($baRaw) && (int)$baRaw > 0) {
                            $needBankAccountIds[(int)$baRaw] = (int)$baRaw;
                        }
                    }
                }

                $adminMap = [];
                if (!empty($jointAdminIds)) {
                    $admins = Db::table('admin')
                        ->whereIn('admin_id', array_values($jointAdminIds))
                        ->column('username', 'admin_id');
                    foreach ((array)$admins as $aidKey => $uname) {
                        $adminMap[(int)$aidKey] = (string)$uname;
                    }
                }

                $bankAccountMap = [];
                if (!empty($needBankAccountIds)) {
                    $accounts = Db::table('crm_receive_account')
                        ->whereIn('id', array_values($needBankAccountIds))
                        ->column('account', 'id');
                    foreach ((array)$accounts as $accId => $accName) {
                        $bankAccountMap[(int)$accId] = (string)$accName;
                    }
                }

                $orderItemsMap = self::buildOrderItemsSnapshotMap($batchOrderIds, $itemsTable, $adminMap);

                // 补齐订单级派生展示字段（与 clientSearch 100% 一致）
                foreach ($batchOrders as &$order) {
                    $oid = (int)($order['id'] ?? 0);
                    if (!array_key_exists('owner_profit_rate', $order) || $order['owner_profit_rate'] === null || $order['owner_profit_rate'] === '') {
                        $order['owner_profit_rate'] = 100;
                    }
                    if (!array_key_exists('collaborator_profit_rate', $order) || $order['collaborator_profit_rate'] === null || $order['collaborator_profit_rate'] === '') {
                        $order['collaborator_profit_rate'] = 0;
                    }
                    if (!empty($order['bank_account']) && empty($order['bank_account_name'])) {
                        $baRaw = trim((string)$order['bank_account']);
                        if ($baRaw !== '' && ctype_digit($baRaw) && isset($bankAccountMap[(int)$baRaw]) && $bankAccountMap[(int)$baRaw] !== '') {
                            $order['bank_account_name'] = $bankAccountMap[(int)$baRaw];
                        }
                    }
                    if (!empty($order['joint_person'])) {
                        $names = [];
                        foreach (explode(',', (string)$order['joint_person']) as $jid) {
                            $jid = trim($jid);
                            if ($jid !== '' && is_numeric($jid) && isset($adminMap[(int)$jid])) {
                                $names[] = $adminMap[(int)$jid];
                            }
                        }
                        if (!empty($names)) {
                            $order['joint_person_names'] = implode(',', $names);
                        }
                    }
                    $items = isset($orderItemsMap[$oid]) ? $orderItemsMap[$oid] : [];
                    $order['order_items'] = $items;
                    if (empty($order['product_name']) && !empty($items)) {
                        $order['product_name'] = $items[0]['product_name'] ?? '';
                    }
                }
                unset($order);

                // 强制脱敏（联系方式 + 客户名称数字），严禁在临时 XLSX 写入无权查看的明文
                $maskedOrders = PhonePrivacyService::maskOrderListForIdentity($batchOrders, $privacyIdentity);

                foreach ($maskedOrders as $order) {
                    if ($maxOrders !== null && $exportedOrders >= $maxOrders) {
                        throw new \RuntimeException('SYNC_CAPACITY_EXCEEDED');
                    }

                    $items = (isset($order['order_items']) && is_array($order['order_items'])) ? $order['order_items'] : [];
                    $itemCount = count($items);

                    if ($itemCount > 0) {
                        if (($exportedRows + $itemCount) > $maxRows) {
                            throw new \RuntimeException('SYNC_CAPACITY_EXCEEDED');
                        }
                        $startExcelRow = $writer->getTotalRowCount() + 1;
                        $endExcelRow = $startExcelRow + $itemCount - 1;

                        if ($itemCount > 1) {
                            $multiItemOrders++;
                            foreach ($mergeColumnIndices as $colIdx) {
                                $writer->addMergeRange($startExcelRow, $colIdx, $endExcelRow, $colIdx);
                            }
                        }

                        foreach ($items as $itemIndex => $itemDetail) {
                            $rowCells = self::formatOrderRowCells($order, $itemDetail, $itemIndex === 0);
                            $writer->writeTypedRow($rowCells);
                            $exportedRows++;
                        }
                    } else {
                        // 真实 0 产品明细的历史订单：仅输出 1 行主表数据，9 个产品明细列保持真正空白
                        if (($exportedRows + 1) > $maxRows) {
                            throw new \RuntimeException('SYNC_CAPACITY_EXCEEDED');
                        }
                        $zeroItemOrders++;
                        $rowCells = self::formatOrderRowCells($order, null, true);
                        $writer->writeTypedRow($rowCells);
                        $exportedRows++;
                    }

                    $exportedOrders++;
                }

                unset($batchOrders, $maskedOrders, $orderItemsMap, $batchOrderIds, $adminMap, $bankAccountMap);

                if ($onAfterBatch !== null) {
                    $onAfterBatch($batchCount, $exportedOrders, $exportedRows);
                }

                if ($batchRowCount < $batchSize) {
                    break;
                }
            }

            if ($exportedOrders === 0) {
                $writer->abort();
                return [
                    'exported_orders' => 0,
                    'exported_rows' => 0,
                    'zero_item_orders' => 0,
                    'multi_item_orders' => 0,
                    'batch_count' => $batchCount,
                    'has_file' => false,
                    'file_size' => 0,
                    'file_name' => $fileName,
                    'ascii_file_name' => $asciiFileName,
                    'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                    'peak_memory_bytes' => memory_get_peak_usage(true),
                ];
            }

            // 打包前复核操作者状态与菜单权限（防止长导出期间账号被停用/撤权）
            $recheckCtx = self::resolveOrderUserContext($adminId);
            if (empty($recheckCtx['valid']) || empty($recheckCtx['has_export_menu_permission'])) {
                throw new \RuntimeException('PERMISSION_DENIED');
            }

            $fileResult = $writer->finish();

            return [
                'exported_orders' => $exportedOrders,
                'exported_rows' => $exportedRows,
                'zero_item_orders' => $zeroItemOrders,
                'multi_item_orders' => $multiItemOrders,
                'batch_count' => $batchCount,
                'has_file' => true,
                'file_size' => (int)$fileResult['file_size'],
                'file_name' => $fileName,
                'ascii_file_name' => $asciiFileName,
                'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                'peak_memory_bytes' => memory_get_peak_usage(true),
            ];
        } catch (\Throwable $e) {
            $writer->abort();
            throw $e;
        }
    }

    /**
     * 按 38 列财务格式基线构造单行单元格描述符数组。
     *
     * @param array      $order           已经过 PhonePrivacyService 脱敏的订单主表数据
     * @param array|null $itemDetail      当前产品明细行（真实 0 明细订单时为 null）
     * @param bool       $isFirstItemRow  是否为该订单的首行（多产品续行时 29 个订单级列输出 null 真正空白）
     * @return array
     */
    public static function formatOrderRowCells(array $order, ?array $itemDetail, bool $isFirstItemRow): array
    {
        $cells = [];
        foreach (self::EXPORT_COLUMNS as $col) {
            $field = $col['field'];
            $type = $col['type'];
            $isOrderLevel = !empty($col['merge']);

            $rawValue = null;
            $preserveEmpty = false;

            if ($isOrderLevel) {
                if (!$isFirstItemRow) {
                    $rawValue = null;
                    $preserveEmpty = true;
                } else {
                    $rawValue = self::resolveOrderFieldValue($order, $field);
                }
            } else {
                if ($itemDetail !== null) {
                    $rawValue = self::resolveItemFieldValue($itemDetail, $field);
                } else {
                    $rawValue = null;
                    $preserveEmpty = true;
                }
            }

            if ($type === 'number') {
                if ($preserveEmpty) {
                    $cells[] = null;
                } else {
                    $parsed = self::parseExportNumber($rawValue);
                    if ($parsed['ok']) {
                        $cells[] = ['type' => 'number', 'value' => $parsed['num']];
                    } elseif ($parsed['empty']) {
                        $cells[] = null;
                    } else {
                        // 非法非空文本原样保留，绝不静默转 0
                        $cells[] = ['type' => 'text', 'value' => $parsed['raw'], 'align' => 'right'];
                    }
                }
                continue;
            }

            if ($type === 'percent') {
                if ($preserveEmpty) {
                    $cells[] = null;
                } else {
                    $defaultPercent = ($field === 'owner_profit_rate') ? 100.0 : 0.0;
                    $cells[] = [
                        'type' => 'percent',
                        'value' => self::toExportPercentNumber($rawValue, $defaultPercent),
                    ];
                }
                continue;
            }

            if ($type === 'date') {
                if ($preserveEmpty || self::isEmptyExportValue($rawValue)) {
                    $cells[] = null;
                } else {
                    $dateText = (string)$rawValue;
                    $len = ($field === 'order_time') ? 10 : 19;
                    $formattedDate = function_exists('mb_substr')
                        ? mb_substr($dateText, 0, $len, 'UTF-8')
                        : substr($dateText, 0, $len);
                    $cells[] = ($formattedDate === '') ? null : ['type' => 'text', 'value' => $formattedDate, 'align' => 'left'];
                }
                continue;
            }

            // 文本列
            if ($preserveEmpty || self::isEmptyExportValue($rawValue)) {
                $cells[] = null;
            } else {
                $cells[] = ['type' => 'text', 'value' => (string)$rawValue, 'align' => 'left'];
            }
        }

        return $cells;
    }

    /**
     * 判断导出值是否为空（仅 null 与空串 '' 视为空，严禁把数字 0 或 '0' 当空）。
     *
     * @param mixed $value
     * @return bool
     */
    public static function isEmptyExportValue($value): bool
    {
        return $value === null || $value === '';
    }

    /**
     * 解析金额/数量为数值（与原前端 parseExportNumber 口径 100% 一致）：
     * - null / '' / 全空白 → empty=true（输出真正空白）
     * - 合法数字（含 0 与千分位 1,200.00）→ ok=true, num=float
     * - 无法识别的非空文本（如 "待定"）→ ok=false, empty=false, raw=原值（绝不转 0）
     *
     * @param mixed $value
     * @return array{ok:bool,empty:bool,num?:float,raw?:mixed}
     */
    public static function parseExportNumber($value): array
    {
        if (self::isEmptyExportValue($value)) {
            return ['ok' => false, 'empty' => true];
        }
        if (is_int($value) || is_float($value)) {
            if (is_float($value) && !is_finite($value)) {
                return ['ok' => false, 'empty' => true];
            }
            return ['ok' => true, 'empty' => false, 'num' => (float)$value];
        }
        $text = trim((string)$value);
        if ($text === '') {
            return ['ok' => false, 'empty' => true];
        }
        $cleaned = preg_replace('/[,\s]+/', '', $text);
        if (!is_string($cleaned) || !preg_match('/^[-+]?\d+(\.\d+)?$/', $cleaned)) {
            return ['ok' => false, 'empty' => false, 'raw' => $value];
        }
        $num = (float)$cleaned;
        if (!is_finite($num)) {
            return ['ok' => false, 'empty' => false, 'raw' => $value];
        }
        return ['ok' => true, 'empty' => false, 'num' => $num];
    }

    /**
     * 解析占比数值（库内存百分数口径 100=100%，与原前端 toExportPercentNumber 一致）。
     *
     * @param mixed $value
     * @param float $defaultValue
     * @return float
     */
    public static function toExportPercentNumber($value, float $defaultValue): float
    {
        $raw = $value;
        if (self::isEmptyExportValue($raw)) {
            return $defaultValue;
        }
        if (is_string($raw)) {
            $raw = trim(str_replace('%', '', $raw));
            if ($raw === '') {
                return $defaultValue;
            }
        }
        if (is_numeric($raw)) {
            $num = (float)$raw;
            return is_finite($num) ? $num : $defaultValue;
        }
        return $defaultValue;
    }

    /**
     * @return string[]
     */
    public static function getExportHeaders(): array
    {
        return array_column(self::EXPORT_COLUMNS, 'title');
    }

    /**
     * @return float[]
     */
    public static function getExportColumnWidths(): array
    {
        return array_map('floatval', array_column(self::EXPORT_COLUMNS, 'width'));
    }

    /**
     * @return int[]
     */
    public static function getMergeColumnIndices(): array
    {
        $indices = [];
        foreach (self::EXPORT_COLUMNS as $idx => $col) {
            if (!empty($col['merge'])) {
                $indices[] = $idx;
            }
        }
        return $indices;
    }

    /**
     * 将内部错误码映射为面向用户的安全中文提示及 HTTP 状态码。
     *
     * @param \Throwable $e
     * @return array{http_status:int,code:int,msg:string}
     */
    public static function mapExportException(\Throwable $e): array
    {
        $codeMsg = $e->getMessage();
        if ($codeMsg === 'PERMISSION_DENIED') {
            return [
                'http_status' => 403,
                'code' => 403,
                'msg' => '您无导出订单权限，请联系管理员授权',
            ];
        }
        if ($codeMsg === 'SYNC_CAPACITY_EXCEEDED' || strpos($codeMsg, 'Exceeded maximum Excel worksheet row limit') !== false) {
            return [
                'http_status' => 422,
                'code' => 422,
                'msg' => '本次筛选结果超出单次同步导出容量上限，已中止导出（未生成残缺文件）。请缩小时间或筛选条件后重试；如业务常态需要导出超大数据量，请联系技术启用后台异步队列导出方案。',
            ];
        }
        return [
            'http_status' => 500,
            'code' => 500,
            'msg' => '订单导出失败（数据查询或文件生成异常），已清理临时文件，请稍后重试',
        ];
    }

    /**
     * 提取单个订单级字段值（保留数字 0，空值返回 null）。
     *
     * @param array  $order
     * @param string $field
     * @return mixed
     */
    private static function resolveOrderFieldValue(array $order, string $field)
    {
        if ($field === 'bank_account') {
            $val = self::getFieldOrNull($order, 'bank_account_name');
            return $val !== null ? $val : self::getFieldOrNull($order, 'bank_account');
        }
        if ($field === 'joint_person') {
            $val = self::getFieldOrNull($order, 'joint_person_names');
            return $val !== null ? $val : self::getFieldOrNull($order, 'joint_person');
        }
        if ($field === 'product_name_summary') {
            return self::getFieldOrNull($order, 'product_name');
        }
        if ($field === 'create_time_original') {
            return self::getFieldOrNull($order, 'original_creation_time');
        }
        if ($field === 'ut_time_original') {
            return self::getFieldOrNull($order, 'original_modification_time');
        }
        return self::getFieldOrNull($order, $field);
    }

    /**
     * 提取单个产品明细字段值（保留数字 0，空值返回 null）。
     *
     * @param array  $itemDetail
     * @param string $field
     * @return mixed
     */
    private static function resolveItemFieldValue(array $itemDetail, string $field)
    {
        if ($field === 'product_manager') {
            return self::getFieldOrNull($itemDetail, 'manager_name');
        }
        if ($field === 'supplier') {
            $val = self::getFieldOrNull($itemDetail, 'supplier');
            return $val !== null ? $val : self::getFieldOrNull($itemDetail, 'supplier_name');
        }
        return self::getFieldOrNull($itemDetail, $field);
    }

    /**
     * @param array  $source
     * @param string $key
     * @return mixed
     */
    private static function getFieldOrNull(array $source, string $key)
    {
        if (!array_key_exists($key, $source)) {
            return null;
        }
        $val = $source[$key];
        return self::isEmptyExportValue($val) ? null : $val;
    }

    /**
     * 构造主表查询字段列表（剔除 mediumtext 图片/附件大字段，按表结构动态兼容可选历史迁移列）。
     *
     * @param string $ordersTable
     * @return string[]
     */
    private static function buildOrderSelectFields(string $ordersTable): array
    {
        $baseColumns = [
            'id',
            'pr_user_id',
            'pr_user',
            'order_no',
            'team_name',
            'at_user',
            'order_time',
            'country',
            'cname',
            'contact',
            'shipping_cost',
            'invoice_type',
            'invoice_amount',
            'tax_amount',
            'debugging_cost',
            'sales_commission',
            'split_remarks',
            'owner_profit_rate',
            'collaborator_profit_rate',
            'bank_account',
            'bank_account_name',
            'source_port',
            'amount_received',
            'profit',
            'margin_rate',
            'joint_person',
            'client_company',
            'product_name',
            'create_time',
            'ut_time',
        ];

        $optionalColumns = [
            'original_creation_time',
            'original_modification_time',
            'old_crm_data',
        ];

        $existingColumns = self::getTableColumns($ordersTable);
        $selected = [];
        foreach ($baseColumns as $col) {
            if (empty($existingColumns) || in_array($col, $existingColumns, true)) {
                $selected[] = 'o.' . $col;
            }
        }
        foreach ($optionalColumns as $col) {
            if (in_array($col, $existingColumns, true)) {
                $selected[] = 'o.' . $col;
            }
        }

        return $selected;
    }

    /**
     * @param string $table
     * @return string[]
     */
    private static function getTableColumns(string $table): array
    {
        if (isset(self::$tableColumnsCache[$table])) {
            return self::$tableColumnsCache[$table];
        }
        $fields = [];
        try {
            $cols = Db::query('SHOW COLUMNS FROM `' . $table . '`');
            foreach ((array)$cols as $col) {
                if (!empty($col['Field'])) {
                    $fields[] = (string)$col['Field'];
                }
            }
        } catch (\Throwable $e) {
            $fields = [];
        }
        $fields = array_values(array_unique($fields));
        if (!empty($fields)) {
            self::$tableColumnsCache[$table] = $fields;
        }
        return $fields;
    }

    private static function assertSafeTableName(string $name, string $default): string
    {
        $name = trim($name);
        if ($name === '' || !preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/', $name)) {
            return $default;
        }
        return $name;
    }
}
