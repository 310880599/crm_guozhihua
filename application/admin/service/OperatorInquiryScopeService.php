<?php

namespace app\admin\service;

use think\Db;

/**
 * 运营人员询盘范围统一判定 Service（无 HTTP / Session 副作用）。
 *
 * 业务规则：
 * 1. 刘彪（admin_id=317）为明确确认的 C 端运营管理人员特例：
 *    仅当 admin_id=317、group_id=12（运营组）、is_open=1（启用）且 inquiry_id=12（C端）同时成立时，
 *    允许按整个 C 端渠道（inquiry_id=12）查询，不添加端口条件；绝不依赖姓名判断身份。
 * 2. 其他未配置 port_id 的运营账号：不得自动获得整渠道或全组织查看权限，统一返回空结果（1=0）。
 * 3. 已配置 inquiry_id 与 port_id 的运营人员：按本人渠道与端口交集查询（安全参数绑定）。
 */
class OperatorInquiryScopeService
{
    /** 运营角色组 ID（与 Common::$yygid 一致） */
    const OPERATOR_GROUP_ID = 12;

    /** 明确确认的 C 端运营管理人员特例账号 ID */
    const C_END_MANAGER_ADMIN_ID = 317;

    /** C 端渠道 ID（crm_inquiry.id=12, inquiry_name='C端'） */
    const C_END_INQUIRY_ID = 12;

    /** 刘彪左侧业务汇总中非 10/11 启用业务员跟进记录的归类标签 */
    const OTHER_FOLLOWER_LABEL = '其他角色/历史跟进人';

    /**
     * 判断给定账号记录是否满足“刘彪 C 端整渠道管理特例”。
     * 严格校验 admin_id=317、运营组(12)、启用状态(1)和 C 端 inquiry_id(12)，不依赖姓名。
     *
     * @param array $adminInfo
     * @return bool
     */
    public static function isCEndWholeChannelManager(array $adminInfo): bool
    {
        if (empty($adminInfo)) {
            return false;
        }
        $adminId = (int)($adminInfo['admin_id'] ?? 0);
        $groupId = (int)($adminInfo['group_id'] ?? 0);
        $isOpen = (int)($adminInfo['is_open'] ?? 0);
        $inquiryIdRaw = trim((string)($adminInfo['inquiry_id'] ?? ''));

        if ($adminId !== self::C_END_MANAGER_ADMIN_ID) {
            return false;
        }
        if ($groupId !== self::OPERATOR_GROUP_ID) {
            return false;
        }
        if ($isOpen !== 1) {
            return false;
        }
        if ($inquiryIdRaw === '' || !ctype_digit($inquiryIdRaw)) {
            return false;
        }

        return (int)$inquiryIdRaw === self::C_END_INQUIRY_ID;
    }

    /**
     * 解析账号的多分隔符端口 ID 列表（去空、trim、去重、仅保留规范正整数字符串，与 parseLeadPortIds 口径完全一致）。
     * 过滤空值、非正整数、含内部空格（如 "1 2"）及前导零（如 "012"）等无效值，防止无效配置扩大或扭曲权限。
     *
     * @param mixed $rawPortId
     * @return string[]
     */
    public static function parsePortIds($rawPortId): array
    {
        return array_map('strval', self::parseLeadPortIds($rawPortId));
    }

    /**
     * 构建兼容 MySQL 5.7 的标准化端口列表 SQL 表达式：
     * - 将中文逗号（，）、中文顿号（、）、英文分号（;）、中文分号（；）统一归一化为英文逗号（,）
     * - 将全角空格（　）归一化为半角空格，但不删除数字内部空格（防止 "1 2" 被误合并为 "12"）
     *
     * @param string $portCol 合法字段名或 alias.column（如 port_id / l.port_id）
     * @return string
     */
    public static function buildNormalizedPortColumnSql(string $portCol): string
    {
        $col = trim($portCol);
        if (!preg_match('/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/', $col)) {
            $col = 'port_id';
        }
        return "REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(IFNULL({$col}, ''), '，', ','), '、', ','), ';', ','), '；', ','), '　', ' ')";
    }

    /**
     * 构建与 PHP parseLeadPortIds() 判定完全一致的 MySQL 5.7 端口交集 WHERE SQL 片段。
     * 规则：
     * - 仅接受规范正整数端口 ID（/^[1-9]\d*$/），无合法端口返回 '1=0'
     * - 支持 , / ， / 、 / ; / ； 多分隔符及前后空白字符（空格、制表符、换行、全角空格）
     * - 严格按独立端口 ID 精确匹配：12 不会误匹配 112/120/212，也不会把 "1 2" 或 "012" 当作合法端口 12
     * - 兼容 MySQL 5.7（不使用 MySQL 8.0 REGEXP_REPLACE），按 50 个端口分片避免超大正则
     *
     * @param string      $portCol    字段名（如 l.port_id）
     * @param array       $portIds    端口 ID 数组
     * @param array|null  $binds      传入数组时采用命名参数绑定；传 null 时直接拼入经严格校验的正整数模式
     * @param string      $bindPrefix 参数绑定前缀（需配合 $binds 使用）
     * @return string
     */
    public static function buildPortIntersectSqlWhere(string $portCol, array $portIds, ?array &$binds = null, string $bindPrefix = ''): string
    {
        $cleanIds = [];
        foreach ($portIds as $pid) {
            if (is_int($pid)) {
                if ($pid > 0) {
                    $cleanIds[$pid] = (string)$pid;
                }
                continue;
            }
            $s = trim(str_replace('　', ' ', (string)$pid), " \t\n\r\v\f");
            if ($s !== '' && preg_match('/^[1-9]\d*$/', $s)) {
                $idInt = (int)$s;
                $cleanIds[$idInt] = (string)$idInt;
            }
        }
        if (empty($cleanIds)) {
            return '1=0';
        }

        $normExpr = self::buildNormalizedPortColumnSql($portCol);
        $chunks = array_chunk(array_values($cleanIds), 50);
        $useBinds = ($binds !== null && $bindPrefix !== '' && preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $bindPrefix));
        $conditions = [];
        foreach ($chunks as $idx => $chunk) {
            $pattern = ',[[:space:]]*(' . implode('|', $chunk) . ')[[:space:]]*,';
            if ($useBinds) {
                $bindKey = sprintf('%s_rgx%04d', $bindPrefix, $idx);
                $conditions[] = "CONCAT(',', {$normExpr}, ',') REGEXP :{$bindKey}";
                $binds[$bindKey] = $pattern;
            } else {
                $conditions[] = "CONCAT(',', {$normExpr}, ',') REGEXP '{$pattern}'";
            }
        }

        return count($conditions) === 1 ? $conditions[0] : '(' . implode(' OR ', $conditions) . ')';
    }

    /**
     * 统一解析运营人员询盘范围。
     *
     * 返回结构：
     * - mode: 'whole_channel' | 'channel_ports' | 'empty'
     * - inquiry_id: int
     * - port_ids: string[]
     * - is_c_end_manager: bool
     *
     * @param array $adminInfo 数据库 admin 表实时记录（或 resolveOperatorContext 返回值）
     * @return array{mode:string,inquiry_id:int,port_ids:string[],is_c_end_manager:bool}
     */
    public static function resolveScope(array $adminInfo): array
    {
        $empty = [
            'mode' => 'empty',
            'inquiry_id' => 0,
            'port_ids' => [],
            'is_c_end_manager' => false,
        ];

        if (empty($adminInfo)) {
            return $empty;
        }

        if ((int)($adminInfo['is_open'] ?? 0) !== 1) {
            return $empty;
        }

        if (self::isCEndWholeChannelManager($adminInfo)) {
            return [
                'mode' => 'whole_channel',
                'inquiry_id' => self::C_END_INQUIRY_ID,
                'port_ids' => [],
                'is_c_end_manager' => true,
            ];
        }

        $inquiryIdRaw = trim((string)($adminInfo['inquiry_id'] ?? ''));
        if ($inquiryIdRaw === '' || !ctype_digit($inquiryIdRaw) || (int)$inquiryIdRaw <= 0) {
            return $empty;
        }

        $portIds = self::parsePortIds($adminInfo['port_id'] ?? '');
        if (empty($portIds)) {
            // 非刘彪特例且未配置端口的运营账号，一律返回空集，不得放开整渠道
            return $empty;
        }

        return [
            'mode' => 'channel_ports',
            'inquiry_id' => (int)$inquiryIdRaw,
            'port_ids' => $portIds,
            'is_c_end_manager' => false,
        ];
    }

    /**
     * 将 resolveScope() 解析出的范围条件以安全参数绑定方式施加到 ThinkPHP Query。
     *
     * @param \think\db\Query $query
     * @param array           $scope
     * @param string          $alias      crm_leads 表别名（无别名传空串）
     * @param string          $bindPrefix 参数绑定前缀（避免同一查询多次调用冲突）
     * @return \think\db\Query
     */
    public static function applyScopeToQuery($query, array $scope, string $alias = '', string $bindPrefix = 'op_scope')
    {
        $mode = (string)($scope['mode'] ?? 'empty');
        $alias = trim($alias);
        if ($alias !== '' && !preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $alias)) {
            $alias = '';
        }
        if (!preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $bindPrefix)) {
            $bindPrefix = 'op_scope';
        }

        $prefix = $alias !== '' ? ($alias . '.') : '';
        $inquiryCol = $prefix . 'inquiry_id';
        $portCol = $prefix . 'port_id';

        if ($mode === 'whole_channel') {
            $inquiryId = (int)($scope['inquiry_id'] ?? 0);
            if ($inquiryId <= 0) {
                $query->whereRaw('1 = 0');
                return $query;
            }
            $query->where($inquiryCol, '=', $inquiryId);
            return $query;
        }

        if ($mode === 'channel_ports') {
            $inquiryId = (int)($scope['inquiry_id'] ?? 0);
            $portIds = isset($scope['port_ids']) && is_array($scope['port_ids']) ? $scope['port_ids'] : [];
            if ($inquiryId <= 0 || empty($portIds)) {
                $query->whereRaw('1 = 0');
                return $query;
            }

            $query->where($inquiryCol, '=', $inquiryId);

            $portBinds = [];
            $portSql = self::buildPortIntersectSqlWhere($portCol, $portIds, $portBinds, $bindPrefix);
            if ($portSql === '1=0') {
                $query->whereRaw('1 = 0');
                return $query;
            }

            $query->whereRaw($portSql, $portBinds);
            return $query;
        }

        $query->whereRaw('1 = 0');
        return $query;
    }

    /**
     * 为刘彪 C 端管理特例在 Operator/perPanel 左侧汇总中补充“其他角色/历史跟进人”统计：
     * 将属于同一 C 端范围 + 同一时间 + status=1，但跟进人不在本组织启用业务员(group_id IN 10,11)集合内的有效询盘
     * 合并到业务员汇总与团队汇总，确保左侧总数不丢失非 10/11 组或已禁用历史跟进人的有效询盘。
     *
     * @param array  $ywData              原有启用业务员汇总列表
     * @param array  $ywDataTotal         原有启用业务员团队汇总列表
     * @param array  $leadWhere           主查询条件（带 l. 别名，含 status=1、范围条件与时间条件）
     * @param string $org                 当前账号组织字符串
     * @param array  $activeSalesGroupIds 常规业务员角色组 ID（[10, 11]）
     * @return array{list:array,total:array}
     */
    public static function appendOtherFollowerRowsForCEndManager(
        array $ywData,
        array $ywDataTotal,
        array $leadWhere,
        string $org,
        array $activeSalesGroupIds = [10, 11],
        ?array $scope = null
    ): array {
        $activeSalesUsernames = Db::table('admin')
            ->where(OrgWhereHelper::getOrgWhere($org))
            ->where('is_open', '=', 1)
            ->where('group_id', 'in', $activeSalesGroupIds)
            ->column('username');
        $activeSalesUsernames = array_values(array_unique(array_filter(array_map('strval', (array)$activeSalesUsernames), function ($v) {
            return trim($v) !== '';
        })));

        $otherQuery = Db::table('crm_leads')
            ->alias('l')
            ->where($leadWhere);

        if (is_array($scope)) {
            self::applyScopeToQuery($otherQuery, $scope, 'l', 'per_panel_other');
        }

        if (!empty($activeSalesUsernames)) {
            $otherQuery->where(function ($q) use ($activeSalesUsernames) {
                $q->whereNull('l.pr_user')
                    ->whereOr('l.pr_user', '=', '')
                    ->whereOr('l.pr_user', 'not in', $activeSalesUsernames);
            });
        }

        $otherUserExpr = "CASE WHEN l.pr_user IS NULL OR TRIM(l.pr_user) = '' THEN '未分配跟进人' ELSE TRIM(l.pr_user) END";
        $otherRows = $otherQuery
            ->group($otherUserExpr)
            ->field($otherUserExpr . ' as username, count(l.id) as yw_num')
            ->order('yw_num', 'desc')
            ->order('username', 'asc')
            ->select();

        if (is_object($otherRows) && method_exists($otherRows, 'toArray')) {
            $otherRows = $otherRows->toArray();
        }
        $otherRows = is_array($otherRows) ? $otherRows : [];

        if (empty($otherRows)) {
            return [
                'list' => $ywData,
                'total' => $ywDataTotal,
            ];
        }

        $otherTotalCount = 0;
        foreach ($otherRows as $row) {
            $cnt = (int)($row['yw_num'] ?? 0);
            if ($cnt <= 0) {
                continue;
            }
            $otherTotalCount += $cnt;
            $ywData[] = [
                'username' => (string)($row['username'] ?? '未分配跟进人'),
                'team_name' => self::OTHER_FOLLOWER_LABEL,
                'yw_num' => $cnt,
            ];
        }

        if ($otherTotalCount > 0) {
            $ywDataTotal[] = [
                'team_name' => self::OTHER_FOLLOWER_LABEL,
                'yw_num' => $otherTotalCount,
            ];

            usort($ywData, function ($a, $b) {
                $cmp = (int)($b['yw_num'] ?? 0) <=> (int)($a['yw_num'] ?? 0);
                if ($cmp !== 0) {
                    return $cmp;
                }
                $cmpTeam = strcmp((string)($a['team_name'] ?? ''), (string)($b['team_name'] ?? ''));
                if ($cmpTeam !== 0) {
                    return $cmpTeam;
                }
                return strcmp((string)($a['username'] ?? ''), (string)($b['username'] ?? ''));
            });

            usort($ywDataTotal, function ($a, $b) {
                $cmp = (int)($b['yw_num'] ?? 0) <=> (int)($a['yw_num'] ?? 0);
                if ($cmp !== 0) {
                    return $cmp;
                }
                return strcmp((string)($a['team_name'] ?? ''), (string)($b['team_name'] ?? ''));
            });
        }

        return [
            'list' => $ywData,
            'total' => $ywDataTotal,
        ];
    }

    /**
     * 解析 crm_leads.port_id / admin.port_id 中的全部规范正整数端口 ID：
     * - 支持英文逗号(,)、中文逗号(，)、中文顿号(、)、英文分号(;)、中文分号(；)及混合分隔符
     * - 支持前后半角/全角空格、制表符、换行，但不合并内部空格（"1 2" 视为无效）
     * - 仅接受规范正整数（/^[1-9]\d*$/），拒绝 0、负数、前导零（如 "012"）及非数字字符，与 SQL 判定 100% 一致
     *
     * @param mixed $rawPortId
     * @return int[]
     */
    public static function parseLeadPortIds($rawPortId): array
    {
        $raw = str_replace('　', ' ', (string)($rawPortId ?? ''));
        $raw = trim($raw, " \t\n\r\v\f");
        if ($raw === '') {
            return [];
        }
        $normalized = str_replace(['，', '、', ';', '；'], ',', $raw);
        $parts = explode(',', $normalized);
        $result = [];
        foreach ($parts as $item) {
            $token = trim($item, " \t\n\r\v\f");
            if ($token === '' || !preg_match('/^[1-9]\d*$/', $token)) {
                continue;
            }
            $pid = (int)$token;
            $result[$pid] = $pid;
        }
        return array_values($result);
    }

    /**
     * 加载指定来源（或全部来源）端口元数据映射：port_id => ['id' => int, 'inquiry_id' => int, 'port_name' => string, 'status' => int]。
     *
     * @param int|null $inquiryId 传 null 或 <=0 表示加载全部端口表记录
     * @return array<int, array{id:int,inquiry_id:int,port_name:string,status:int}>
     */
    public static function fetchPortMetaMap(?int $inquiryId = null): array
    {
        $query = Db::table('crm_inquiry_port')->field('id,inquiry_id,port_name,status');
        if ($inquiryId !== null && $inquiryId > 0) {
            $query->where('inquiry_id', '=', $inquiryId);
        }
        $rows = $query->select();
        $map = [];
        foreach ((array)$rows as $row) {
            $pid = (int)($row['id'] ?? 0);
            if ($pid <= 0) {
                continue;
            }
            $map[$pid] = [
                'id' => $pid,
                'inquiry_id' => (int)($row['inquiry_id'] ?? 0),
                'port_name' => trim((string)($row['port_name'] ?? '')),
                'status' => (int)($row['status'] ?? 0),
            ];
        }
        return $map;
    }

    /**
     * 规范化单个端口的展示名称，明确区分：
     * - 空端口：未指定端口
     * - 端口记录已缺失（crm_inquiry_port 中无记录）：端口记录已缺失(ID:X)
     * - 已停用端口（status != 0）：名称（已停用）
     * - 有效但未绑定当前活跃运营的端口：保留端口名（在虚拟分组下可按需标记未分配）
     */
    public static function formatSinglePortDisplayName(int $portId, array $portMetaMap, bool $markUnassignedValid = false, string $fallbackName = '未指定端口'): string
    {
        if ($portId <= 0) {
            return $fallbackName;
        }
        if (!isset($portMetaMap[$portId])) {
            return '端口记录已缺失(ID:' . $portId . ')';
        }
        $meta = $portMetaMap[$portId];
        $name = trim((string)($meta['port_name'] ?? ''));
        if ($name === '') {
            $name = 'ID:' . $portId;
        }
        if ((int)($meta['status'] ?? 0) !== 0) {
            if (mb_strpos($name, '已停用') === false) {
                $name .= '（已停用）';
            }
            return $name;
        }
        if ($markUnassignedValid && mb_strpos($name, '未分配') === false) {
            $name .= '（未分配）';
        }
        return $name;
    }

    /**
     * 格式化单条询盘的原始多端口展示字符串（供 Excel Sheet4 等原始明细展示，绝不因逗号多值丢弃后续端口）。
     * - 当 $allowedPortSet === null（超管/全局权限/刘彪整 C 端）时，保留该询盘完整真实端口关联展示；
     * - 当 $allowedPortSet !== null（普通运营人员端口级权限）时，仅展示其合法授权端口集合内的端口，避免泄露他人或未授权端口元数据。
     *
     * @param mixed                 $rawPortId
     * @param array                 $portMetaMap
     * @param array<int, bool>|null $allowedPortSet
     * @return string
     */
    public static function formatLeadMultiPortDisplay($rawPortId, array $portMetaMap, ?array $allowedPortSet = null): string
    {
        $portIds = self::parseLeadPortIds($rawPortId);
        if (empty($portIds)) {
            return '';
        }
        $labels = [];
        foreach ($portIds as $pid) {
            if ($allowedPortSet !== null && !isset($allowedPortSet[$pid])) {
                continue;
            }
            $labels[] = self::formatSinglePortDisplayName($pid, $portMetaMap, false, '');
        }
        return implode(' / ', $labels);
    }

    /**
     * 判断一条询盘是否命中虚拟分组「历史已停用／未分配端口」：
     * - 无任何有效正整数端口（空字符串 / NULL / 仅无效值）
     * - 或包含至少一个不在当前活跃运营已分配端口集合内的端口（包括已停用端口、有效未绑定端口、记录缺失端口）
     * 从而避免单条混合端口询盘（如 正常端口 + 停用端口）在虚拟分组中被无声丢弃。
     *
     * @param mixed              $rawPortId
     * @param array<int, bool>   $assignedPortSet
     * @param array<int, bool>|null $allowedPortSet 当前登录人允许查看的端口集合（null 表示无端口级限制，如超管/管理层/刘彪整C端）
     */
    public static function leadMatchesUnassignedVirtualGroup($rawPortId, array $assignedPortSet, ?array $allowedPortSet = null): bool
    {
        $leadPorts = self::parseLeadPortIds($rawPortId);
        if (empty($leadPorts)) {
            // 普通运营有端口白名单限制时，不得通过空端口越权查看未分配询盘
            return $allowedPortSet === null;
        }
        foreach ($leadPorts as $pid) {
            if ($allowedPortSet !== null && !isset($allowedPortSet[$pid])) {
                continue;
            }
            if (!isset($assignedPortSet[$pid])) {
                return true;
            }
        }
        return false;
    }

    /**
     * 构建多端口场景下的精确端口归属汇总（第三屏及导出 Sheet3 共享核心算法）：
     * - 严格按 lead.id 去重计算唯一询盘数 summary.total_count / unique_lead_count；
     * - 同步返回 port_attribution_total（端口归属次数，多端口询盘可能 > unique_lead_count）；
     * - mode='staff' 时，严格仅统计落在 (staff_port_ids ∩ allowed_port_ids) 内的端口，不再取第一有效端口导致跨运营错归！
     * - mode='unassigned' 时，保留空端口、记录缺失端口、已停用端口、未绑定有效端口，且保留混合端口中的历史未分配部分！
     *
     * @param array $leadRows     [['id' => int, 'port_id' => string|null], ...]
     * @param array $portMetaMap  fetchPortMetaMap() 返回值
     * @param array $options      mode('all'|'staff'|'unassigned'), staff_port_ids(int[]), allowed_port_ids(int[]|null), assigned_port_ids(int[]), fallback_name(string)
     * @return array{data:array,summary:array}
     */
    public static function summarizeLeadPortAttributions(array $leadRows, array $portMetaMap, array $options = []): array
    {
        $mode = (string)($options['mode'] ?? 'all');
        $fallbackName = (string)($options['fallback_name'] ?? '未指定端口');

        $allowedPortSet = null;
        if (array_key_exists('allowed_port_ids', $options) && is_array($options['allowed_port_ids'])) {
            $allowedPortSet = [];
            foreach ($options['allowed_port_ids'] as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $allowedPortSet[$pidInt] = true;
                }
            }
        }

        $staffPortSet = [];
        if (isset($options['staff_port_ids']) && is_array($options['staff_port_ids'])) {
            foreach ($options['staff_port_ids'] as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $staffPortSet[$pidInt] = true;
                }
            }
        }

        $assignedPortSet = [];
        if (isset($options['assigned_port_ids']) && is_array($options['assigned_port_ids'])) {
            foreach ($options['assigned_port_ids'] as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $assignedPortSet[$pidInt] = true;
                }
            }
        }

        // 先按 lead.id 去重（无 id 时按行序兜底），确保唯一询盘数绝不被上游重复行放大
        $dedupRows = [];
        $fallbackSeq = 0;
        foreach ($leadRows as $row) {
            $lid = (int)($row['id'] ?? ($row['leads_id'] ?? 0));
            $rowKey = $lid > 0 ? ('id_' . $lid) : ('row_' . (++$fallbackSeq));
            if (!isset($dedupRows[$rowKey])) {
                $dedupRows[$rowKey] = $row;
            }
        }

        $groups = [];
        $matchedLeadCount = 0;
        $portAttributionTotal = 0;

        foreach ($dedupRows as $row) {
            $leadPorts = self::parseLeadPortIds($row['port_id'] ?? '');
            $matchedBuckets = [];

            if ($mode === 'staff') {
                // 下钻具体运营人员：仅统计属于 (该运营合法端口 ∩ 当前登录人权限端口) 的真实归属端口
                foreach ($leadPorts as $pid) {
                    if (!isset($staffPortSet[$pid])) {
                        continue;
                    }
                    if ($allowedPortSet !== null && !isset($allowedPortSet[$pid])) {
                        continue;
                    }
                    $matchedBuckets['p_' . $pid] = [
                        'port_id' => $pid,
                        'port_name' => self::formatSinglePortDisplayName($pid, $portMetaMap, false, $fallbackName),
                    ];
                }
            } elseif ($mode === 'unassigned') {
                if (empty($leadPorts)) {
                    if ($allowedPortSet === null) {
                        $matchedBuckets['p_0'] = [
                            'port_id' => 0,
                            'port_name' => $fallbackName,
                        ];
                    }
                } else {
                    foreach ($leadPorts as $pid) {
                        if ($allowedPortSet !== null && !isset($allowedPortSet[$pid])) {
                            continue;
                        }
                        if (isset($assignedPortSet[$pid])) {
                            // 已分配给当前活跃运营的端口归于对应运营人员，不放入未分配虚拟分组端口明细
                            continue;
                        }
                        $matchedBuckets['p_' . $pid] = [
                            'port_id' => $pid,
                            'port_name' => self::formatSinglePortDisplayName($pid, $portMetaMap, true, $fallbackName),
                        ];
                    }
                }
            } else {
                // 全渠道端口汇总模式
                if (empty($leadPorts)) {
                    if ($allowedPortSet === null) {
                        $matchedBuckets['p_0'] = [
                            'port_id' => 0,
                            'port_name' => $fallbackName,
                        ];
                    }
                } else {
                    foreach ($leadPorts as $pid) {
                        if ($allowedPortSet !== null && !isset($allowedPortSet[$pid])) {
                            continue;
                        }
                        $matchedBuckets['p_' . $pid] = [
                            'port_id' => $pid,
                            'port_name' => self::formatSinglePortDisplayName($pid, $portMetaMap, false, $fallbackName),
                        ];
                    }
                }
            }

            if (empty($matchedBuckets)) {
                continue;
            }

            $matchedLeadCount++;
            foreach ($matchedBuckets as $bKey => $bMeta) {
                if (!isset($groups[$bKey])) {
                    $groups[$bKey] = [
                        'port_id' => (int)$bMeta['port_id'],
                        'port_name' => (string)$bMeta['port_name'],
                        'yw_num' => 0,
                    ];
                }
                $groups[$bKey]['yw_num']++;
                $portAttributionTotal++;
            }
        }

        $result = array_values($groups);
        usort($result, function ($a, $b) {
            if ((int)$a['yw_num'] !== (int)$b['yw_num']) {
                return (int)$b['yw_num'] <=> (int)$a['yw_num'];
            }
            return strcmp((string)$a['port_name'], (string)$b['port_name']);
        });
        foreach ($result as $i => &$r) {
            $r['rank'] = $i + 1;
        }
        unset($r);

        return [
            'data' => $result,
            'summary' => [
                'total_count' => $matchedLeadCount,
                'unique_lead_count' => $matchedLeadCount,
                'port_attribution_total' => $portAttributionTotal,
                'has_multi_port' => $portAttributionTotal > $matchedLeadCount,
            ],
        ];
    }
}
