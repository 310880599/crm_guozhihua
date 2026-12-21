<?php

namespace app\admin\service;

use app\admin\controller\Client as ControllerClient;
use think\Db;

/**
 * 运营管理 → 我的询盘 → 全量导出核心领域 Service（无 HTTP / Session 副作用）。
 *
 * 职责：
 * 1. 参数提取、标准化与权限/运营数据范围实时校验（inquiry_id / port_id / org / Operator/perList 菜单权限）；
 * 2. 构造与 Operator::perSearch 完全等价的查询条件（返单排除、8 项筛选、参数化 EXISTS、安全绑定）；
 * 3. 按 crm_leads.id DESC 主键游标分批读取（默认 1000 条/批），每批仅取导出必要字段并单次批量查询 crm_contacts；
 * 4. 每批数据经 PhonePrivacyService::maskClientListForIdentity() 脱敏后，通过 StreamingXlsxWriter 按行流式写入 XLSX。
 *
 * 一致性口径说明：
 * - 任务启动前先查询当前条件下的最大主键 id（$maxId），整个导出过程仅扫描 id <= $maxId 的记录，
 *   因此任务启动后新写入的询盘不会混入本次导出，且严格递减游标保证结果集无重复 ID。
 * - 为避免长事务阻塞业务写入与放大 InnoDB Undo，本导出不持有全过程数据库快照事务；
 *   若导出进行期间某条尚未扫描到的历史记录（id < 当前游标）被删除或修改，则按该批次读取时的最新已提交数据为准。
 */
class OperatorInquiryExportService
{
    const DEFAULT_BATCH_SIZE = 1000;
    const MIN_BATCH_SIZE = 500;
    const MAX_BATCH_SIZE = 1000;
    const DEFAULT_MAX_EXPORT_ROWS = 500000;

    /** 与原 Operator::exportToExcel 完全一致的 12 列标题与顺序 */
    const EXPORT_HEADERS = [
        '团队名称',
        '客户名称',
        '产品',
        '地区',
        '联系方式',
        '客户级别',
        '客户来源',
        '客户状态',
        '成交状态',
        '最新跟进记录',
        '负责人',
        '创建时间',
    ];

    /** 12 列固定合理宽度（取消 setAutoSize 全表宽度计算） */
    const EXPORT_COLUMN_WIDTHS = [
        16.0, // 团队名称
        24.0, // 客户名称
        18.0, // 产品
        16.0, // 地区
        28.0, // 联系方式
        14.0, // 客户级别
        16.0, // 客户来源
        14.0, // 客户状态
        12.0, // 成交状态
        40.0, // 最新跟进记录
        14.0, // 负责人
        22.0, // 创建时间
    ];

    const ALLOWED_KEYWORD_FIELDS = [
        'team_name',
        'status',
        'contact',
        'product_name',
        'kh_name',
        'pr_user',
        'timebucket',
        'at_time',
    ];

    /**
     * 从请求参数提取并标准化 keyword（兼容数组结构和扁平 keyword[field] 结构）。
     *
     * @param array $allParams
     * @return array
     */
    public static function extractKeywordFromRequest(array $allParams): array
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
        return self::normalizeKeyword($raw);
    }

    /**
     * 标准化 8 项筛选参数。
     * 注意：保持与原 Operator::exportAll / perSearch 完全一致的时间规则：
     * - 当 timebucket 非空时清空 at_time；
     * - 当 timebucket 与 at_time 同时为空时，不自动回退 today（保持原“导出全部历史”行为）。
     *
     * @param array $rawKeyword
     * @return array
     */
    public static function normalizeKeyword(array $rawKeyword): array
    {
        $normalized = [];
        foreach (self::ALLOWED_KEYWORD_FIELDS as $field) {
            $val = isset($rawKeyword[$field]) ? $rawKeyword[$field] : '';
            if (is_array($val) || is_object($val)) {
                $val = '';
            }
            $normalized[$field] = trim((string)$val);
        }

        if ($normalized['timebucket'] !== '') {
            $normalized['at_time'] = '';
        }

        return $normalized;
    }

    /**
     * 实时校验指定 admin_id 是否有效且拥有「运营管理 → 我的询盘」(Operator/perList) 菜单权限。
     * 不依赖浏览器 Session，可供 Web Controller 与后台 Worker 共用。
     *
     * @param int $adminId
     * @return bool
     */
    public static function hasPerListMenuPermission(int $adminId): bool
    {
        $ctx = self::resolveOperatorContext($adminId);
        return !empty($ctx['valid']) && !empty($ctx['has_menu_permission']);
    }

    /**
     * 实时从数据库解析操作者上下文（身份有效性 + 菜单权限 + org/inquiry_id/port_id 数据范围）。
     *
     * @param int $adminId
     * @return array
     */
    public static function resolveOperatorContext(int $adminId): array
    {
        $invalid = [
            'valid' => false,
            'has_menu_permission' => false,
            'admin_id' => 0,
            'username' => '',
            'is_open' => 0,
            'group_id' => 0,
            'org' => '',
            'inquiry_id' => '',
            'port_id' => '',
        ];
        if ($adminId <= 0) {
            return $invalid;
        }

        $row = Db::table('admin')
            ->where('admin_id', $adminId)
            ->field('admin_id,username,is_open,group_id,org,inquiry_id,port_id')
            ->find();

        if (empty($row)) {
            return $invalid;
        }

        $username = trim((string)($row['username'] ?? ''));
        $isOpen = (int)($row['is_open'] ?? 0);
        if ($isOpen !== 1 || $username === '') {
            return $invalid;
        }

        $hasMenuPerm = false;
        if ((int)$row['admin_id'] === 1) {
            $hasMenuPerm = true;
        } else {
            $ruleId = (int)Db::name('auth_rule')
                ->whereRaw("LOWER(href) = 'operator/perlist'")
                ->value('id');
            if ($ruleId > 0) {
                $rules = Db::name('auth_group')
                    ->where('group_id', (int)($row['group_id'] ?? 0))
                    ->value('rules');
                if (is_string($rules) && trim($rules) !== '') {
                    $ruleList = array_values(array_filter(array_map('trim', explode(',', $rules)), function ($item) {
                        return $item !== '';
                    }));
                    $hasMenuPerm = in_array((string)$ruleId, $ruleList, true);
                }
            }
        }

        return [
            'valid' => true,
            'has_menu_permission' => $hasMenuPerm,
            'admin_id' => (int)$row['admin_id'],
            'username' => $username,
            'is_open' => 1,
            'group_id' => (int)($row['group_id'] ?? 0),
            'org' => (string)($row['org'] ?? ''),
            'inquiry_id' => trim((string)($row['inquiry_id'] ?? '')),
            'port_id' => trim((string)($row['port_id'] ?? '')),
        ];
    }

    /**
     * 构造与 Operator::perSearch 完全等价的基础查询（纯 Db::table，不实例化 ORM 模型，不 JOIN admin）。
     *
     * @param array    $keyword
     * @param array    $operatorCtx resolveOperatorContext() 返回值
     * @param int|null $nowTs       时间锚点（用于确定 today / -2 hours 等相对时间边界）
     * @param string   $leadsTable  主表名（默认 crm_leads，测试可隔离传入临时表）
     * @param string   $contactsTable 联系方式表名（默认 crm_contacts）
     * @return \think\db\Query
     */
    public static function buildBaseQuery(
        array $keyword,
        array $operatorCtx,
        ?int $nowTs = null,
        string $leadsTable = 'crm_leads',
        string $contactsTable = 'crm_contacts'
    ) {
        $leadsTable = self::assertSafeTableName($leadsTable, 'crm_leads');
        $contactsTable = self::assertSafeTableName($contactsTable, 'crm_contacts');
        $keyword = self::normalizeKeyword($keyword);

        $query = Db::table($leadsTable)->alias('c');

        // 1. 排除返单客户（与 Operator::applyInquirySummaryExcludeRepeatLead 完全一致）
        self::applyRepeatLeadExclusion($query, 'c', $leadsTable);

        // 2. 联系方式筛选：改写为参数绑定 EXISTS，与原 leads_id IN (...) 严格等价且消除超大 IN 与 SQL 拼接风险
        if ($keyword['contact'] !== '') {
            $con = $keyword['contact'];
            $cleaned = preg_replace('/\D+/', '', $con);
            $likeCon = '%' . $con . '%';
            $bind = [
                'exp_contact_val' => $likeCon,
                'exp_contact_concat' => $likeCon,
            ];
            $orParts = [
                'cc.contact_value LIKE :exp_contact_val',
                'CONCAT(cc.contact_extra, cc.contact_value) LIKE :exp_contact_concat',
            ];
            if ($cleaned !== '' && $cleaned !== $con) {
                $orParts[] = 'cc.vdigits LIKE :exp_contact_vdigits';
                $bind['exp_contact_vdigits'] = '%' . $cleaned . '%';
            }
            $existsSql = 'EXISTS (SELECT 1 FROM `' . $contactsTable . '` cc'
                . ' WHERE cc.leads_id = c.id AND cc.is_delete = 0 AND ('
                . implode(' OR ', $orParts)
                . '))';
            $query->whereRaw($existsSql, $bind);
        }

        // 3. 客户状态
        if ($keyword['status'] !== '') {
            $query->where('c.status', '=', $keyword['status']);
        }

        // 4. 客户名称
        if ($keyword['kh_name'] !== '') {
            $query->where('c.kh_name', 'like', '%' . $keyword['kh_name'] . '%');
        }

        // 5. 负责人
        if ($keyword['pr_user'] !== '') {
            $query->where('c.pr_user', '=', $keyword['pr_user']);
        }

        // 6. 产品名称（兼容产品 ID 与历史纯文本两种存法）
        if ($keyword['product_name'] !== '') {
            $prod = $keyword['product_name'];
            $productIds = Db::table('crm_products')
                ->where('product_name', 'like', '%' . $prod . '%')
                ->column('id');
            if (!empty($productIds)) {
                $productIdStrs = array_values(array_unique(array_map('strval', $productIds)));
                $query->where(function ($q) use ($prod, $productIdStrs) {
                    $q->whereIn('c.product_name', $productIdStrs)
                        ->whereOr('c.product_name', 'like', '%' . $prod . '%');
                });
            } else {
                $query->where('c.product_name', 'like', '%' . $prod . '%');
            }
        }

        // 7. 日期筛选（at_time OR to_kh_time 双字段口径，与 Common::getClientimeWhere 一致）
        if ($keyword['timebucket'] !== '') {
            $query->where(self::getClientTimeWhere($keyword['timebucket'], 'c', $nowTs));
        } elseif ($keyword['at_time'] !== '') {
            $query->where(self::getClientTimeWhere($keyword['at_time'], 'c', $nowTs));
        }

        // 8. 团队筛选（按操作者最新 org 范围从 admin 映射 username）
        if ($keyword['team_name'] !== '') {
            $usernames = Db::name('admin')
                ->where('team_name', $keyword['team_name'])
                ->where(OrgWhereHelper::getOrgWhere((string)($operatorCtx['org'] ?? '')))
                ->column('username');
            if (!empty($usernames)) {
                $query->whereIn('c.pr_user', $usernames);
            } else {
                $query->where('1=0');
            }
        }

        // 9. 运营人员强约束：必须实时按数据库最新 inquiry_id 与 port_id 过滤
        $inquiryId = trim((string)($operatorCtx['inquiry_id'] ?? ''));
        $portIdRaw = trim((string)($operatorCtx['port_id'] ?? ''));
        if ($inquiryId !== '') {
            $query->where('c.inquiry_id', '=', $inquiryId);
            if ($portIdRaw !== '') {
                $adminPortIds = array_filter(array_map('trim', explode(',', $portIdRaw)), function ($v) {
                    return $v !== '';
                });
                $portConditions = [];
                $portBinds = [];
                $idx = 0;
                foreach ($adminPortIds as $pid) {
                    $bindKey = 'exp_port_' . $idx;
                    $portConditions[] = "FIND_IN_SET(:{$bindKey}, c.port_id) > 0";
                    $portBinds[$bindKey] = $pid;
                    $idx++;
                }
                if (!empty($portConditions)) {
                    $query->whereRaw('(' . implode(' OR ', $portConditions) . ')', $portBinds);
                }
            }
        } else {
            // 未配置 inquiry_id 的账号（含未配渠道的超管）严格返回 0 条
            $query->where('1=0');
        }

        return $query;
    }

    /**
     * 执行分批键集游标导出并流式生成 XLSX 文件。
     *
     * @param int           $adminId    任务归属操作者 ID
     * @param array         $keyword    筛选参数
     * @param string        $targetFile 最终目标 XLSX 文件路径（Web 根目录外）
     * @param callable|null $onProgress 每批回调 function(int $exportedRows, int $batchCount): bool|void（返回 false 或抛异常时立即中止）
     * @param array         $options    可选参数：batch_size, max_rows, now_ts, leads_table, contacts_table, on_before_batch, on_before_zip, on_before_publish, allow_overwrite
     * @return array{exported_rows:int,batch_count:int,max_id:int,has_file:bool,file_size:int,file_name:string,elapsed_ms:float,peak_memory_bytes:int}
     */
    public static function exportToXlsxFile(
        int $adminId,
        array $keyword,
        string $targetFile,
        ?callable $onProgress = null,
        array $options = []
    ): array {
        $startTime = microtime(true);
        $nowTs = isset($options['now_ts']) && is_int($options['now_ts']) ? $options['now_ts'] : time();
        $leadsTable = isset($options['leads_table']) ? (string)$options['leads_table'] : 'crm_leads';
        $contactsTable = isset($options['contacts_table']) ? (string)$options['contacts_table'] : 'crm_contacts';
        $leadsTable = self::assertSafeTableName($leadsTable, 'crm_leads');
        $contactsTable = self::assertSafeTableName($contactsTable, 'crm_contacts');

        $batchSize = isset($options['batch_size']) ? (int)$options['batch_size'] : self::DEFAULT_BATCH_SIZE;
        if (!empty($options['allow_small_batch'])) {
            $batchSize = max(1, min(self::MAX_BATCH_SIZE, $batchSize));
        } else {
            $batchSize = max(self::MIN_BATCH_SIZE, min(self::MAX_BATCH_SIZE, $batchSize));
        }

        $maxRows = isset($options['max_rows']) ? max(1, (int)$options['max_rows']) : self::DEFAULT_MAX_EXPORT_ROWS;
        $onBeforeBatch = (isset($options['on_before_batch']) && is_callable($options['on_before_batch']))
            ? $options['on_before_batch']
            : null;
        $onBeforeZip = (isset($options['on_before_zip']) && is_callable($options['on_before_zip']))
            ? $options['on_before_zip']
            : null;
        $onBeforePublish = (isset($options['on_before_publish']) && is_callable($options['on_before_publish']))
            ? $options['on_before_publish']
            : null;
        $allowOverwrite = !empty($options['allow_overwrite']);

        // 1. 实时核验操作者有效性与“我的询盘”菜单权限（不信任创建时缓存，权限失效时安全失败）
        $operatorCtx = self::resolveOperatorContext($adminId);
        if (empty($operatorCtx['valid']) || empty($operatorCtx['has_menu_permission'])) {
            throw new \RuntimeException('PERMISSION_DENIED');
        }

        $privacyIdentity = [
            'valid' => true,
            'admin_id' => (int)$operatorCtx['admin_id'],
            'username' => (string)$operatorCtx['username'],
            'is_open' => 1,
        ];

        $fileName = '客户列表_' . date('Ymd', $nowTs) . '.xlsx';

        // 2. 构造基础查询，先定位最大主键 id（避免任务启动后新增记录混入，且 0 条场景无需建空文件）
        $baseQuery = self::buildBaseQuery($keyword, $operatorCtx, $nowTs, $leadsTable, $contactsTable);
        $maxId = (int)(clone $baseQuery)
            ->field('c.id')
            ->order('c.id', 'desc')
            ->limit(1)
            ->value('c.id');

        if ($maxId <= 0) {
            return [
                'exported_rows' => 0,
                'batch_count' => 0,
                'max_id' => 0,
                'has_file' => false,
                'file_size' => 0,
                'file_name' => $fileName,
                'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                'peak_memory_bytes' => memory_get_peak_usage(true),
            ];
        }

        // 3. 一次性预载轻量维表映射（admin.username -> team_name 与 crm_products.id -> product_name）
        $teamMaps = self::loadAdminTeamMaps();
        $productMap = self::loadProductNameMap();
        $contactTypeMap = array_flip(ControllerClient::CONTACT_MAP);

        // 4. 开启流式 XLSX 写入器
        $writer = new StreamingXlsxWriter($targetFile, '客户列表', $allowOverwrite);
        $exportedRows = 0;
        $batchCount = 0;
        $cursorId = null;

        try {
            $writer->open(self::EXPORT_HEADERS, self::EXPORT_COLUMN_WIDTHS);

            while (true) {
                $batchCount++;
                if ($onBeforeBatch !== null) {
                    $onBeforeBatch($batchCount, $cursorId, $maxId);
                }

                $batchQuery = clone $baseQuery;
                if ($cursorId === null) {
                    $batchQuery->where('c.id', '<=', $maxId);
                } else {
                    $batchQuery->where('c.id', '<', $cursorId);
                }

                $batchRows = $batchQuery
                    ->field([
                        'c.id',
                        'c.kh_name',
                        'c.product_name',
                        'c.xs_area',
                        'c.kh_rank',
                        'c.kh_status',
                        'c.status',
                        'c.to_kh_time',
                        'c.issuccess',
                        'c.last_up_records',
                        'c.pr_user',
                        'c.pr_user_id',
                        'c.at_time',
                    ])
                    ->order('c.id', 'desc')
                    ->limit($batchSize)
                    ->select();

                if (is_object($batchRows) && method_exists($batchRows, 'toArray')) {
                    $batchRows = $batchRows->toArray();
                }
                if (empty($batchRows) || !is_array($batchRows)) {
                    break;
                }

                // 推进主键游标（严格递减，保证无重复 ID）
                $lastRow = end($batchRows);
                $nextCursorId = (int)($lastRow['id'] ?? 0);
                if ($nextCursorId <= 0 || ($cursorId !== null && $nextCursorId >= $cursorId)) {
                    break;
                }
                $cursorId = $nextCursorId;

                // 批量查询本批 leads 的全部有效联系方式（单次 IN <= 1000，无 N+1）
                $batchLeadIds = [];
                foreach ($batchRows as $r) {
                    $lid = (int)($r['id'] ?? 0);
                    if ($lid > 0) {
                        $batchLeadIds[] = $lid;
                    }
                }
                $contactsByLead = self::loadContactsBatch($batchLeadIds, $contactsTable, $contactTypeMap);

                // 为本批每行装配 contact 数组，保留 id / pr_user_id / status 供 PhonePrivacyService 鉴权
                foreach ($batchRows as &$row) {
                    $lid = (int)($row['id'] ?? 0);
                    $row['contact'] = isset($contactsByLead[$lid]) ? $contactsByLead[$lid] : [];
                }
                unset($row);

                // 强制通过现有 PhonePrivacyService 完整逻辑执行本批脱敏，确保临时 XLSX 无越权明文手机号
                $maskedRows = PhonePrivacyService::maskClientListForIdentity($batchRows, $privacyIdentity);

                foreach ($maskedRows as $item) {
                    if ($exportedRows >= $maxRows) {
                        throw new \RuntimeException('ROW_LIMIT_EXCEEDED');
                    }
                    $writer->writeRow(self::formatExportRow($item, $teamMaps, $productMap));
                    $exportedRows++;
                }

                // 及时释放本批数组内存
                unset($batchRows, $maskedRows, $contactsByLead, $batchLeadIds);

                if ($onProgress !== null) {
                    $progressOk = $onProgress($exportedRows, $batchCount);
                    if ($progressOk === false) {
                        throw new \RuntimeException('LEASE_LOST');
                    }
                }

                if ($cursorId <= 1) {
                    break;
                }
            }

            // 边界情况：扫描期间全部命中行均被并发删除导致实际写入 0 行
            if ($exportedRows === 0) {
                $writer->abort();
                return [
                    'exported_rows' => 0,
                    'batch_count' => $batchCount,
                    'max_id' => $maxId,
                    'has_file' => false,
                    'file_size' => 0,
                    'file_name' => $fileName,
                    'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                    'peak_memory_bytes' => memory_get_peak_usage(true),
                ];
            }

            // 最终打包落盘前复核操作者是否仍有效且拥有菜单权限（防止长任务执行期间账号被停用/撤权）
            $recheckCtx = self::resolveOperatorContext($adminId);
            if (empty($recheckCtx['valid']) || empty($recheckCtx['has_menu_permission'])) {
                throw new \RuntimeException('PERMISSION_DENIED');
            }

            $fileResult = $writer->finish($onBeforeZip, $onBeforePublish);

            return [
                'exported_rows' => $exportedRows,
                'batch_count' => $batchCount,
                'max_id' => $maxId,
                'has_file' => true,
                'file_size' => (int)$fileResult['file_size'],
                'file_name' => $fileName,
                'elapsed_ms' => round((microtime(true) - $startTime) * 1000, 2),
                'peak_memory_bytes' => memory_get_peak_usage(true),
            ];
        } catch (\Throwable $e) {
            $writer->abort();
            throw $e;
        }
    }

    /**
     * 按原 Operator::exportToExcel 口径格式化单行 12 列输出。
     *
     * @param array $item       已经过 PhonePrivacyService 脱敏的单行客户数据
     * @param array $teamMaps   loadAdminTeamMaps() 返回值
     * @param array $productMap crm_products id => product_name
     * @return string[]
     */
    public static function formatExportRow(array $item, array $teamMaps, array $productMap): array
    {
        $teamName = self::resolveTeamName($item['pr_user'] ?? null, $teamMaps);

        // 产品名称转换（与 Operator::perSearch 256-264 行一致：数字 ID 转名称，找不到或非数字保持原值）
        $productVal = $item['product_name'] ?? '';
        if ($productVal !== '' && $productVal !== null && is_numeric($productVal)) {
            $pidKey = (string)$productVal;
            if (isset($productMap[$pidKey])) {
                $productVal = $productMap[$pidKey];
            } elseif (isset($productMap[(int)$productVal])) {
                $productVal = $productMap[(int)$productVal];
            }
        }

        // 联系方式显示（与 Operator::exportToExcel 411-413 行一致）
        $contact = is_array($item['contact'] ?? null)
            ? implode(',', $item['contact'])
            : (string)($item['contact'] ?? '');

        // 客户状态文字（与 Operator::exportToExcel 420-425 行一致）
        if (isset($item['status']) && $item['status'] == 1) {
            $statusText = !empty($item['to_kh_time']) ? '公海提取' : '正常';
        } else {
            $statusText = '在公海';
        }

        // 成交状态文字（与 Operator::exportToExcel 429 行一致）
        $dealText = (isset($item['issuccess']) && $item['issuccess'] == 1) ? '已成交' : '未成交';

        return [
            $teamName,
            (string)($item['kh_name'] ?? ''),
            (string)$productVal,
            (string)($item['xs_area'] ?? ''),
            $contact,
            (string)($item['kh_rank'] ?? ''),
            (string)($item['kh_status'] ?? ''),
            $statusText,
            $dealText,
            (string)($item['last_up_records'] ?? ''),
            (string)($item['pr_user'] ?? ''),
            (string)($item['at_time'] ?? ''),
        ];
    }

    /**
     * 格式化「运营管理 → 我的询盘」单条联系方式显示标签（供列表接口与队列 XLSX 导出共用）。
     *
     * 口径说明：
     * - contact_type = 1：内贸 CRM 固定为主电话，展示为“主电话：{号码}”；
     * - contact_type = 3：内贸 CRM 表单与导入均将辅助电话写入 contact_type=3（无国家区号 extra 且为 11 位数字），
     *   仅当符合国内辅助电话形态（extra 为空且号码为 11 位纯数字或对应 3+4*+4 脱敏形态）时展示为“辅助电话：{号码}”；
     *   若历史数据存在带国际区号或非 11 位形态的真正 WhatsApp，则保留原 whatsapp:{值} 标签，避免误标；
     * - 其他类型（如 email / wechat / ali_id 等）保持原“{typeName}:{值}”格式不变。
     *
     * @param int    $contactType
     * @param string $contactExtra
     * @param string $contactValue
     * @param array  $contactTypeMap contact_type(int) => english_key(string)
     * @return string
     */
    public static function formatInquiryContactItem(
        int $contactType,
        string $contactExtra,
        string $contactValue,
        array $contactTypeMap = []
    ): string {
        $fullValue = $contactExtra . $contactValue;
        if ($contactType === 1) {
            return '主电话：' . $fullValue;
        }
        if ($contactType === 3 && self::isDomesticAuxPhoneValue($contactExtra, $contactValue)) {
            return '辅助电话：' . $fullValue;
        }
        if (empty($contactTypeMap)) {
            $contactTypeMap = array_flip(ControllerClient::CONTACT_MAP);
        }
        $typeName = isset($contactTypeMap[$contactType]) ? (string)$contactTypeMap[$contactType] : '';
        return $typeName . ':' . $fullValue;
    }

    /**
     * 将「我的询盘」行内由 Client::getContactAttr 生成的联系方式字符串数组，
     * 统一转换为面向员工的中文显示标签（保留原有顺序与非主/辅电话条目）。
     *
     * @param mixed $contacts
     * @return mixed
     */
    public static function formatInquiryContactList($contacts)
    {
        if (!is_array($contacts)) {
            return $contacts;
        }
        $contactTypeMap = array_flip(ControllerClient::CONTACT_MAP);
        $formatted = [];
        foreach ($contacts as $entry) {
            if (!is_string($entry)) {
                $formatted[] = $entry;
                continue;
            }
            if (strpos($entry, 'phone:') === 0) {
                $formatted[] = self::formatInquiryContactItem(1, '', substr($entry, 6), $contactTypeMap);
            } elseif (strpos($entry, 'whatsapp:') === 0) {
                $formatted[] = self::formatInquiryContactItem(3, '', substr($entry, 9), $contactTypeMap);
            } else {
                $formatted[] = $entry;
            }
        }
        return $formatted;
    }

    /**
     * 判断 contact_type=3 的值是否符合内贸 CRM 辅助电话形态（无国家区号 extra，且为 11 位数字或已脱敏 11 位形态）。
     */
    private static function isDomesticAuxPhoneValue(string $contactExtra, string $contactValue): bool
    {
        if (trim($contactExtra) !== '') {
            return false;
        }
        $trimmed = trim($contactValue);
        if ($trimmed === '') {
            return false;
        }
        return (bool)preg_match('/^(?:\d{11}|\d{3}\*{4}\d{4})$/', $trimmed);
    }

    /**
     * 批量加载本批 leads 的联系方式并按「我的询盘」面向员工标签格式化为字符串数组。
     *
     * @param int[]  $leadIds
     * @param string $contactsTable
     * @param array  $contactTypeMap
     * @return array<int, string[]>
     */
    private static function loadContactsBatch(array $leadIds, string $contactsTable, array $contactTypeMap): array
    {
        if (empty($leadIds)) {
            return [];
        }
        $rows = Db::table($contactsTable)
            ->where('is_delete', 0)
            ->whereIn('leads_id', $leadIds)
            ->order('id', 'asc')
            ->field('leads_id,contact_type,contact_extra,contact_value')
            ->select();

        $grouped = [];
        foreach ((array)$rows as $c) {
            $lid = (int)($c['leads_id'] ?? 0);
            if ($lid <= 0) {
                continue;
            }
            $typeKey = isset($c['contact_type']) ? (int)$c['contact_type'] : 0;
            $extra = isset($c['contact_extra']) ? (string)$c['contact_extra'] : '';
            $val = isset($c['contact_value']) ? (string)$c['contact_value'] : '';
            $grouped[$lid][] = self::formatInquiryContactItem($typeKey, $extra, $val, $contactTypeMap);
        }
        return $grouped;
    }

    /**
     * 预载 admin.username -> team_name 映射（不按 is_open 过滤，兼容离职/停用账号的历史客户，
     * 同时构建精确映射与 MySQL utf8_general_ci 语义的忽略大小写+尾空格映射）。
     *
     * @return array{exact:array<string,string>,normalized:array<string,string>}
     */
    public static function loadAdminTeamMaps(): array
    {
        $rows = Db::table('admin')
            ->field('admin_id,username,team_name')
            ->order('admin_id', 'asc')
            ->select();

        $exact = [];
        $normalized = [];
        foreach ((array)$rows as $r) {
            if (!isset($r['username'])) {
                continue;
            }
            $u = (string)$r['username'];
            $team = isset($r['team_name']) ? (string)$r['team_name'] : '';
            if (!array_key_exists($u, $exact)) {
                $exact[$u] = $team;
            }
            $normKey = self::normalizeMysqlCiKey($u);
            if (!array_key_exists($normKey, $normalized)) {
                $normalized[$normKey] = $team;
            }
        }

        return [
            'exact' => $exact,
            'normalized' => $normalized,
        ];
    }

    /**
     * 根据 pr_user 查找团队名称（严格对齐 MySQL LEFT JOIN admin a ON c.pr_user = a.username 行为）。
     *
     * @param mixed $prUser
     * @param array $teamMaps
     * @return string
     */
    public static function resolveTeamName($prUser, array $teamMaps): string
    {
        if ($prUser === null) {
            return '';
        }
        $key = (string)$prUser;
        if (isset($teamMaps['exact'][$key])) {
            return (string)$teamMaps['exact'][$key];
        }
        $normKey = self::normalizeMysqlCiKey($key);
        if (isset($teamMaps['normalized'][$normKey])) {
            return (string)$teamMaps['normalized'][$normKey];
        }
        return '';
    }

    /**
     * 模拟 MySQL utf8_general_ci / utf8mb4_general_ci PAD SPACE 相等比较键：
     * 忽略尾部 ASCII 空格，且大小写不敏感。
     */
    private static function normalizeMysqlCiKey(string $str): string
    {
        $trimmed = rtrim($str, ' ');
        if (function_exists('mb_strtolower')) {
            return mb_strtolower($trimmed, 'UTF-8');
        }
        return strtolower($trimmed);
    }

    /**
     * 预载产品 ID => 产品名称映射。
     *
     * @return array<string, string>
     */
    private static function loadProductNameMap(): array
    {
        $rows = Db::table('crm_products')->column('product_name', 'id');
        $map = [];
        foreach ((array)$rows as $id => $name) {
            $map[(string)$id] = (string)$name;
        }
        return $map;
    }

    /**
     * 排除“返单”客户（与 Operator::applyInquirySummaryExcludeRepeatLead 保持 100% 等价）。
     */
    public static function applyRepeatLeadExclusion($query, string $leadAlias = 'c', string $leadsTable = 'crm_leads')
    {
        $leadAlias = trim($leadAlias);
        if ($leadAlias === '' || !preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $leadAlias)) {
            $leadAlias = 'c';
        }
        $leadsTable = self::assertSafeTableName($leadsTable, 'crm_leads');

        $columns = self::getTableColumns($leadsTable);

        foreach (['source', 'xs_source'] as $field) {
            if (in_array($field, $columns, true)) {
                $col = $leadAlias . '.' . $field;
                $query->where(function ($q) use ($col) {
                    $q->whereNull($col)
                        ->whereOrRaw("TRIM(IFNULL({$col}, '')) <> '返单'");
                });
            }
        }

        if (in_array('inquiry_id', $columns, true)) {
            $repeatInquiryIds = self::getRepeatInquiryIds();
            if (!empty($repeatInquiryIds)) {
                $inquiryCol = $leadAlias . '.inquiry_id';
                $query->where(function ($q) use ($inquiryCol, $repeatInquiryIds) {
                    $q->whereNull($inquiryCol)
                        ->whereOr($inquiryCol, 'not in', $repeatInquiryIds);
                });
            }
        }

        return $query;
    }

    /**
     * 构建单字段时间条件（与 Common::buildTimeWhere 语义一致，无 Controller 副作用）。
     *
     * @param string   $timebucket
     * @param string   $field
     * @param int|null $nowTs
     * @return array
     */
    public static function buildTimeWhere(string $timebucket, string $field = 'create_time', ?int $nowTs = null): array
    {
        $now = $nowTs !== null ? $nowTs : time();
        $raw = trim($timebucket);
        if ($raw === '') {
            return ['1', '=', '1'];
        }

        $lower = strtolower($raw);
        $lower = preg_replace('/\s+/', ' ', $lower);
        if (preg_match('/^\-\d+/', $lower)) {
            $bucket = $lower;
        } else {
            $bucket = str_replace(' ', '_', $lower);
        }

        $timeRanges = [
            'today' => ['today', 'today'],
            'yesterday' => ['yesterday', 'yesterday'],
            'week' => ['monday this week', 'sunday this week'],
            'last_week' => ['monday last week', 'sunday last week'],
            'month' => ['first day of this month', 'last day of this month'],
            'last_month' => ['first day of last month', 'last day of last month'],
            'year' => ['first day of january this year', 'last day of december this year'],
            'last_year' => ['first day of january last year', 'last day of december last year'],
            '-2 hours' => [date('Y-m-d H:i:s', strtotime('-2 hours', $now)), null],
        ];

        if (isset($timeRanges[$bucket])) {
            list($start, $end) = $timeRanges[$bucket];
            if ($bucket === '-2 hours') {
                return [$field, '>=', $start];
            }
            return [
                $field,
                'between time',
                [
                    date('Y-m-d 00:00:00', strtotime($start, $now)),
                    date('Y-m-d 23:59:59', strtotime($end, $now)),
                ],
            ];
        }

        if (preg_match('/^\-\d+/', $bucket)) {
            $ts = strtotime($bucket, $now);
            if ($ts === false) {
                return ['1', '=', '0'];
            }
            return [$field, '>=', date('Y-m-d H:i:s', $ts)];
        }

        if (strpos($lower, ' - ') !== false) {
            list($start, $end) = explode(' - ', $lower, 2);
            $startTs = strtotime(trim($start), $now);
            $endTs = strtotime(trim($end), $now);
            if ($startTs === false || $endTs === false) {
                return ['1', '=', '0'];
            }
            return [
                $field,
                'between time',
                [
                    date('Y-m-d 00:00:00', $startTs),
                    date('Y-m-d 23:59:59', $endTs),
                ],
            ];
        }

        $singleStart = strtotime($lower, $now);
        $singleEnd = strtotime($lower . '+1 day', $now);
        if ($singleStart === false || $singleEnd === false) {
            return ['1', '=', '0'];
        }
        return [
            $field,
            'between time',
            [
                date('Y-m-d 00:00:00', $singleStart),
                date('Y-m-d 23:59:59', $singleEnd),
            ],
        ];
    }

    /**
     * 双时间字段（at_time OR to_kh_time）筛选闭包，与 Common::getClientimeWhere 保持一致。
     *
     * @param string   $timebucket
     * @param string   $alias
     * @param int|null $nowTs
     * @return \Closure
     */
    public static function getClientTimeWhere(string $timebucket, string $alias = '', ?int $nowTs = null): \Closure
    {
        $prefix = $alias !== '' ? $alias . '.' : '';
        return function ($query) use ($timebucket, $prefix, $nowTs) {
            $query->where([self::buildTimeWhere($timebucket, $prefix . 'at_time', $nowTs)])
                ->whereOr([self::buildTimeWhere($timebucket, $prefix . 'to_kh_time', $nowTs)]);
        };
    }

    /**
     * @param string $table
     * @return string[]
     */
    private static function getTableColumns(string $table): array
    {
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
        return array_values(array_unique($fields));
    }

    /**
     * @return int[]
     */
    private static function getRepeatInquiryIds(): array
    {
        try {
            $ids = Db::table('crm_inquiry')
                ->whereRaw("TRIM(IFNULL(inquiry_name, '')) = '返单'")
                ->column('id');
        } catch (\Throwable $e) {
            $ids = [];
        }
        $normalized = [];
        foreach ((array)$ids as $id) {
            $iid = (int)$id;
            if ($iid > 0) {
                $normalized[$iid] = $iid;
            }
        }
        return array_values($normalized);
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
