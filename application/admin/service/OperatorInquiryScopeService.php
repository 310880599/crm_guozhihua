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
     * 解析账号的逗号分隔端口 ID 列表（去空、trim、去重）。
     *
     * @param mixed $rawPortId
     * @return string[]
     */
    public static function parsePortIds($rawPortId): array
    {
        $raw = trim((string)($rawPortId ?? ''));
        if ($raw === '') {
            return [];
        }
        $parts = explode(',', $raw);
        $result = [];
        foreach ($parts as $item) {
            $pid = trim($item);
            if ($pid !== '') {
                $result[$pid] = $pid;
            }
        }
        return array_values($result);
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

            $portConditions = [];
            $portBinds = [];
            $idx = 0;
            foreach ($portIds as $pid) {
                $pidStr = trim((string)$pid);
                if ($pidStr === '') {
                    continue;
                }
                // 使用定长零填充参数名（p0000..p9999），避免 ThinkPHP 5.1 getRealSql() 替换 :key_1 时误命中 :key_10
                $bindKey = sprintf('%s_p%04d', $bindPrefix, $idx);
                $portConditions[] = "FIND_IN_SET(:{$bindKey}, {$portCol}) > 0";
                $portBinds[$bindKey] = $pidStr;
                $idx++;
            }

            if (empty($portConditions)) {
                $query->whereRaw('1 = 0');
                return $query;
            }

            $query->whereRaw('(' . implode(' OR ', $portConditions) . ')', $portBinds);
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
}
