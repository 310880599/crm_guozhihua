<?php
namespace app\admin\controller;

use think\Db;
use think\facade\Request;
use app\admin\model\Admin;
use app\admin\model\CrmInquiry;
use app\admin\model\CrmInquiryPort;
use app\admin\service\BusinessPerformanceSplitService;
use app\admin\service\OperatorInquiryScopeService;
use app\admin\service\OrderProductProfitAllocationService;
use app\admin\service\PhonePrivacyService;

class DataStatistics extends Common
{
    /**
     * 虚拟分组名称：历史已停用／未分配端口（非真实员工账号，与真实 admin_id 隔离）
     */
    const VIRTUAL_UNASSIGNED_OPERATOR_GROUP = '历史已停用／未分配端口';

    /**
     * 单次同步 Excel 导出原始明细 Sheet 安全上限（超过时明确报错提示分批导出，禁止静默截断返回不完整文件）
     */
    const EXPORT_MAX_RAW_DETAIL_ROWS = 100000;

    /**
     * 主键游标分批扫描默认批次大小（可在隔离测试中调小以验证跨批游标）
     * @var int
     */
    protected $performanceCursorBatchSize = 2000;

    /**
     * 单次同步 Excel 导出原始明细安全上限（生产默认 100000，仅允许隔离测试经反射注入小阈值，绝不由外部 HTTP 控制）
     * @var int
     */
    private $exportMaxRawDetailRows = self::EXPORT_MAX_RAW_DETAIL_ROWS;

    /**
     * 运营询盘原始明细游标分批读取批次大小（默认 2000，可在隔离测试经反射调整）
     * @var int
     */
    private $operationExportBatchSize = 2000;
    /**
     * 权限边界约定：
     * 1) 保留菜单层权限（本文件不实现）与 initialize() 模块访问权限判断；
     * 2) 业务数据统一按公开统计口径查询，不做“按当前登录人数据范围收口”。
     */
    public function initialize()
    {
        parent::initialize();
        $currentAdmin = Admin::getMyInfo();
        // [权限边界-A] 模块访问权限：允许保留（本模块唯一后端访问权限判断）
        if ($currentAdmin['group_id'] != 1
            && $currentAdmin['group_id'] != 11
            && $currentAdmin['group_id'] != 12
            && $currentAdmin['group_id'] != 13
            && $currentAdmin['group_id'] != 19
            && $currentAdmin['group_id'] != 21
            && $currentAdmin['group_id'] != 22
            && $currentAdmin['username'] != 'admin') {
            $this->error('您无权限访问该模块');
        }
    }

    public function index()
    {
        return $this->fetch();
    }

    /**
     * 业务人员业绩表 - 页面入口
     */
    public function performanceTable()
    {
        return $this->fetch('performance_table');
    }

    /**
     * 团队业绩表 - 页面入口
     */
    public function teamPerformanceTable()
    {
        return $this->fetch('team_performance_table');
    }

    /**
     * 业务询盘汇总表 - 页面入口
     */
    public function inquirySummaryTable()
    {
        return $this->fetch('inquiry_summary_table');
    }

    // =========================================================
    // 业务人员业绩表
    // =========================================================

    /**
     * 获取业务人员业绩数据
     * 合计与分组均以「订单列表」同一套 where 为口径；补零成员仅增加展示行，不改变 summary。
     */
    public function getPerformanceData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $filter_username = Request::param('username', '');

        $empty_summary = [
            'total_profit' => number_format(0, 2),
            'total_money'  => number_format(0, 2),
            'profit_rate'  => number_format(0, 2),
            'total_inquiry_count' => 0,
            'total_order_count' => 0,
            'total_non_repeat_order_count' => 0,
            'conversion_rate' => number_format(0, 2),
        ];

        try {

        // 需要从业绩表中隐藏的业务员（仅影响表格展示行，不影响访问权限/接口权限）
        // 后续只需要在这里增删名字即可控制“展示隐藏”范围
        // 业务人员业绩表展示排除名单（仅影响统计展示行和 summary，不影响账号权限）
        // 统一由 Common::getPerformanceExcludeUsernames() 维护，如需调整请修改 Common.php
        $hiddenUsernameMap = $this->getPerformanceExcludeUsernameMap();
        $service = new BusinessPerformanceSplitService();

        $where = $this->buildOrderListAlignedOrderWhere($timebucket, $at_time, $filter_username, $month_keys);

        $adminRows = Db::table('admin')
            ->field('admin_id,username,team_name')
            ->select();
        $adminMapById = [];
        $adminMapByUsername = [];
        foreach ((array)$adminRows as $adminRow) {
            $adminId = (int)($adminRow['admin_id'] ?? 0);
            $adminName = trim((string)($adminRow['username'] ?? ''));
            if ($adminId > 0) {
                $adminMapById[$adminId] = $adminRow;
            }
            if ($adminName !== '') {
                $adminMapByUsername[$adminName] = $adminRow;
            }
        }

        $perfState = $service->createPerformanceAccumulator();
        $nonRepeatMap = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($where) {
                $q = Db::table('crm_client_order');
                $this->applyPerformanceWhereToQuery($q, $where);
                return $q->field('id,order_time,pr_user,pr_user_id,joint_person,owner_profit_rate,collaborator_profit_rate,money,profit,team_name,source,order_type');
            },
            function (array $batchOrders) use ($service, &$perfState, &$nonRepeatMap, $adminMapById) {
                foreach ($batchOrders as $ord) {
                    $ordArr = (array)$ord;
                    $service->accumulateOrderPerformance($perfState, $ordArr, $adminMapById);
                    if (!$this->isPerformanceRepeatOrder($ordArr)) {
                        $u = trim((string)($ordArr['pr_user'] ?? ''));
                        if ($u !== '') {
                            $nonRepeatMap[$u] = (int)($nonRepeatMap[$u] ?? 0) + 1;
                        }
                    }
                }
            },
            $this->performanceCursorBatchSize
        );
        $aggregate = $service->finalizePerformanceAccumulator($perfState);
        $agg_map = $aggregate['agg_map'];

        $inquiryMap = $this->buildPerformanceInquiryCountByUserMap($timebucket, $at_time, $month_keys, $filter_username);

        // 3) 补零：仅展示用（启用 + 业务组），不参与上面的 SUM
        $business_users_query = Db::table('admin')
            ->where('group_id', 'in', [$this->ywgid, $this->ywzgid, $this->pdgid, 14])
            ->where('is_open', '=', 1)
            ->where('username', '<>', '')
            ->whereNotNull('username');
        if ($filter_username !== '') {
            $business_users_query->where('username', '=', $filter_username);
        }
        $business_users = $business_users_query
            ->field('admin_id,username,team_name')
            ->order('team_name,username')
            ->select();

        foreach ((array)$business_users as $u) {
            $un = trim((string)($u['username'] ?? ''));
            if ($un === '') {
                continue;
            }
            if (!isset($agg_map[$un])) {
                $agg_map[$un] = [
                    'username' => $un,
                    'order_count' => 0,
                    'total_profit' => 0.0,
                    'total_money' => 0.0,
                    'snap_team_name' => '',
                ];
            }
        }

        $this->mergePerformanceInquiryMetricsIntoAggMap($agg_map, $inquiryMap, $nonRepeatMap);

        $sum_inquiry_visible = 0;
        $sum_order_visible = 0;
        $sum_non_repeat_visible = 0;
        $sum_profit_visible = 0.0;
        $sum_money_visible = 0.0;

        $result = [];
        foreach ($agg_map as $bucket => $row) {
            $displayUsername = trim((string)($row['username'] ?? ''));
            // 统一在输出前过滤，确保有订单/补零人员都能正确排除
            if ($displayUsername !== '' && isset($hiddenUsernameMap[$displayUsername])) {
                continue;
            }

            $inquiry_count = (int)($row['inquiry_count'] ?? 0);
            $order_count = (int)($row['order_count'] ?? 0);
            $non_repeat_order_count = (int)($row['non_repeat_order_count'] ?? 0);
            $conversion_rate_raw = $inquiry_count > 0
                ? round(($non_repeat_order_count / $inquiry_count) * 100, 2)
                : 0;

            $sum_inquiry_visible += $inquiry_count;
            $sum_order_visible += $order_count;
            $sum_non_repeat_visible += $non_repeat_order_count;

            $total_profit = (float)($row['total_profit'] ?? 0);
            $total_money = (float)($row['total_money'] ?? 0);
            $sum_profit_visible = round($sum_profit_visible + $total_profit, 2);
            $sum_money_visible = round($sum_money_visible + $total_money, 2);
            if ($total_money > 0) {
                $profit_rate = round(($total_profit / $total_money) * 100, 2);
                $profit_rate_display = number_format($profit_rate, 2);
            } elseif ($total_profit > 0) {
                $profit_rate = null;
                $profit_rate_display = '--';
            } else {
                $profit_rate = 0;
                $profit_rate_display = number_format(0, 2);
            }

            $snap = trim((string)($row['snap_team_name'] ?? ''));
            $admin_team = '';
            if ($displayUsername !== '' && isset($adminMapByUsername[$displayUsername])) {
                $admin_team = trim((string)($adminMapByUsername[$displayUsername]['team_name'] ?? ''));
            }
            if ($snap !== '') {
                $team_display = $snap;
            } elseif ($admin_team !== '') {
                $team_display = $admin_team;
            } else {
                $team_display = '未分组';
            }

            $result[] = [
                'username' => (string)($row['username'] ?? $bucket),
                'team_name' => $team_display,
                'inquiry_count' => $inquiry_count,
                'order_count' => $order_count,
                'non_repeat_order_count' => $non_repeat_order_count,
                'conversion_rate_raw' => $conversion_rate_raw,
                'conversion_rate' => number_format($conversion_rate_raw, 2),
                'profit_raw' => $total_profit,
                'profit' => number_format($total_profit, 2),
                'total_money_raw' => $total_money,
                'total_money' => number_format($total_money, 2),
                'profit_rate_raw' => $profit_rate,
                'profit_rate' => $profit_rate_display,
            ];
        }

        $sum_conversion_visible = $sum_inquiry_visible > 0
            ? round(($sum_non_repeat_visible / $sum_inquiry_visible) * 100, 2)
            : 0;
        $sum_rate_visible = $sum_money_visible > 0
            ? round(($sum_profit_visible / $sum_money_visible) * 100, 2)
            : 0;

        usort($result, function ($a, $b) {
            return ((float)$b['profit_raw']) <=> ((float)$a['profit_raw']);
        });

        $rank = 1;
        foreach ($result as &$item) {
            $item['rank'] = $rank++;
        }
        unset($item);

        return json([
            'code' => 0,
            'msg' => '获取成功',
            'data' => $result,
            'summary' => [
                'total_profit' => number_format($sum_profit_visible, 2),
                'total_money' => number_format($sum_money_visible, 2),
                'profit_rate' => number_format($sum_rate_visible, 2),
                'total_inquiry_count' => $sum_inquiry_visible,
                'total_order_count' => $sum_order_visible,
                'total_non_repeat_order_count' => $sum_non_repeat_visible,
                'conversion_rate' => number_format($sum_conversion_visible, 2),
            ],
        ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[Performance] getPerformanceData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取业务人员业绩数据失败：' . $e->getMessage(),
                'data' => [],
                'summary' => $empty_summary,
            ]);
        }
    }

    /**
     * 临时调试：对比「订单列表口径」与「旧业绩表口径」命中订单差集，用于核对利润差额来源。
     * 调用示例：POST admin/data_statistics/debugPerformanceDiff 参数 timebucket、at_time 与业绩表一致。
     */
    public function debugPerformanceDiff()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        $where_new = $this->buildOrderListAlignedOrderWhere($timebucket, $at_time, '', $month_keys);

        $effective_timebucket = $timebucket;
        if ($at_time === '' && $effective_timebucket === '') {
            $effective_timebucket = 'month';
        }

        $old_usernames = Db::table('admin')
            ->where('group_id', 'in', [$this->ywgid, $this->ywzgid, $this->pdgid, 14])
            ->where('is_open', '=', 1)
            ->where('username', '<>', '')
            ->whereNotNull('username')
            ->limit(500)
            ->column('username');
        $old_usernames = $old_usernames ? array_values(array_filter($old_usernames)) : [];

        $cols = 'id,order_no,pr_user,team_name,order_time,money,profit,check_status';

        $ordersNewQuery = Db::table('crm_client_order');
        $this->applyPerformanceWhereToQuery($ordersNewQuery, $where_new);
        $orders_new = $ordersNewQuery->field($cols)->select();
        $ids_new = array_column($orders_new ?: [], 'id');

        if ($old_usernames === []) {
            $orders_old = [];
            $ids_old = [];
        } else {
            $orders_old = $this->buildPerformanceOrderQuery($effective_timebucket, $at_time, [], '', $month_keys)
                ->where('pr_user', 'in', $old_usernames)
                ->field($cols)
                ->select();
            $ids_old = array_column($orders_old ?: [], 'id');
        }

        $set_new = array_fill_keys($ids_new, true);
        $set_old = array_fill_keys($ids_old, true);

        $only_new = array_values(array_diff($ids_new, $ids_old));
        $only_old = array_values(array_diff($ids_old, $ids_new));

        $only_new_rows = [];
        $diff_profit = 0.0;
        foreach ($orders_new ?: [] as $o) {
            if (isset($set_old[$o['id']])) {
                continue;
            }
            $only_new_rows[] = $o;
            $diff_profit += (float)($o['profit'] ?? 0);
        }
        $diff_profit = round($diff_profit, 2);

        $sumNewQuery = Db::table('crm_client_order');
        $this->applyPerformanceWhereToQuery($sumNewQuery, $where_new);
        $sum_new = round((float)$sumNewQuery->sum('profit'), 2);
        $sum_old = $old_usernames === []
            ? 0.0
            : round((float)$this->buildPerformanceOrderQuery($effective_timebucket, $at_time, [], '', $month_keys)
                ->where('pr_user', 'in', $old_usernames)
                ->sum('profit'), 2);

        return json([
            'code' => 0,
            'msg' => '调试数据：only_new 为旧业绩表漏掉的订单（其利润合计应接近列表与旧表差额）',
            'criteria' => [
                'new_where_note' => '统一公开口径：check_status=2 + order_time',
                'old_where_note' => '历史口径：同时间 + pr_user in (启用且业务组 admin)',
            ],
            'counts' => [
                'new_orders' => count($ids_new),
                'old_orders' => count($ids_old),
                'only_in_new' => count($only_new),
                'only_in_old' => count($only_old),
            ],
            'sums' => [
                'profit_new_aligned' => $sum_new,
                'profit_old_legacy' => $sum_old,
                'delta_legacy_minus_new' => round($sum_old - $sum_new, 2),
            ],
            'diff_only_in_new_profit_sum' => $diff_profit,
            'orders_in_new_criteria' => $orders_new,
            'orders_in_old_criteria' => $orders_old,
            'order_ids_only_in_new' => $only_new,
            'order_ids_only_in_old' => $only_old,
            'orders_only_in_new_detail' => $only_new_rows,
        ]);
    }

    /**
     * 导出：业务人员业绩表（多 Sheet）。
     */
    public function exportBusinessPerformance()
    {
        try {
            if (!$this->isSpreadsheetExportReady()) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $username = trim((string)Request::param('username', ''));

            $exportData = $this->collectBusinessPerformanceExportData($timebucket, $at_time, $month_keys, $username);
            $totalRows = count($exportData['summary_rows']) + count($exportData['detail_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title' => '业务员业绩汇总',
                    'headers' => ['排名', '业务员', '团队', '询盘量', '订单量', '成交率(%)', '利润', '总金额', '利润率(%)'],
                    'rows' => $exportData['summary_rows'],
                ],
                [
                    'title' => '业务员明细数据',
                    'headers' => ['业务员', '团队', '询盘量', '订单量', '成交率(%)', '利润', '总金额', '利润率(%)'],
                    'rows' => $exportData['detail_rows'],
                ],
                [
                    'title' => '原始订单明细',
                    'headers' => ['订单ID', '订单号', '下单时间', '客户名称', '业务员', '团队', '订单金额', '利润', '审核状态', '负责人占比', '协同人占比', '协同人', '分摊说明'],
                    'rows' => $exportData['raw_rows'],
                ],
            ]);

            $this->outputSpreadsheet($spreadsheet, '业务人员业绩表', 'business_performance');
        } catch (\Throwable $e) {
            \think\facade\Log::error('[BusinessPerformance] exportBusinessPerformance failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    // =========================================================
    // 团队业绩表
    // =========================================================

    /**
     * 获取【团队】业绩数据
     * 统计口径：统一订单口径（crm_client_order，check_status=2，order_time）
     * 团队名称：只使用订单表 crm_client_order.team_name（订单快照团队）
     * 人员范围：全量订单数据（不按当前登录人收口）
     */
    public function getTeamPerformanceData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $emptySummary = [
            'total_profit' => '0.00',
            'total_money' => '0.00',
            'profit_rate' => '0.00',
            'total_inquiry_count' => 0,
            'total_order_count' => 0,
            'total_non_repeat_order_count' => 0,
            'conversion_rate' => '0.00',
        ];

        try {
            $collected = $this->collectTeamPerformanceData($timebucket, $at_time, $month_keys);
            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $collected['rows'],
                'summary' => $collected['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[Performance] getTeamPerformanceData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取团队业绩数据失败：' . $e->getMessage(),
                'data' => [],
                'summary' => $emptySummary
            ]);
        }
    }

    /**
     * 团队成员业绩排行页面
     */
    public function teamMemberPerformancePage()
    {
        $team_name  = Request::param('team_name', '');
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        $this->assign('team_name',  $team_name);
        $this->assign('timebucket', $timebucket);
        $this->assign('at_time',    $at_time);
        $this->assign('month_keys', $month_keys);

        return $this->fetch('team_member_performance_table');
    }

    /**
     * 获取团队成员业绩数据
     * 返回指定团队下业务员的业绩排行数据
     */
    public function getTeamMemberPerformanceData()
    {
        $team_name_raw = Request::param('team_name', '');
        $team_name  = trim((string)$team_name_raw);
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $emptySummary = ['total_profit' => '0.00', 'total_money' => '0.00', 'profit_rate' => '0.00'];

        try {
            $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
            \think\facade\Log::info('[TeamPerformanceDebug] controller=' . __CLASS__ . ' method=' . __FUNCTION__ . ' team_name=' . $team_name . ' excludedUsers=' . json_encode($excludedUsers, JSON_UNESCAPED_UNICODE));

            $service = new BusinessPerformanceSplitService();
            $isUngrouped = ($team_name === '' || $team_name === '未分组');
            $normalizedTeamName = $isUngrouped ? '未分组' : $team_name;

            $adminRows = Db::table('admin')->field('admin_id,username,team_name')->select();
            $adminMapById = [];
            $teamUsernames = [];
            foreach ((array)$adminRows as $adminRow) {
                $adminId = (int)($adminRow['admin_id'] ?? 0);
                $username = trim((string)($adminRow['username'] ?? ''));
                $adminTeam = trim((string)($adminRow['team_name'] ?? ''));
                $adminTeam = $adminTeam === '' ? '未分组' : $adminTeam;
                if ($adminId > 0) {
                    $adminMapById[$adminId] = $adminRow;
                }
                if ($username === '' || in_array($username, $excludedUsers, true)) {
                    continue;
                }
                if ($adminTeam === $normalizedTeamName) {
                    $teamUsernames[$username] = $username;
                }
            }

            $memberAggCents = [];
            $sumProfitCents = 0;
            $sumMoneyCents = 0;
            $seenOrderIds = [];
            BusinessPerformanceSplitService::iterateQueryByIdCursor(
                function () use ($timebucket, $at_time, $month_keys) {
                    return $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                        ->field('id,order_no,order_time,cname,pr_user,pr_user_id,team_name,money,profit,joint_person,owner_profit_rate,collaborator_profit_rate');
                },
                function (array $batchOrders) use ($service, $adminMapById, $excludedUsers, $normalizedTeamName, &$memberAggCents, &$sumProfitCents, &$sumMoneyCents, &$teamUsernames, &$seenOrderIds) {
                    foreach ($batchOrders as $order) {
                        $orderArr = (array)$order;
                        $oid = (int)($orderArr['id'] ?? 0);
                        if ($oid > 0) {
                            if (isset($seenOrderIds[$oid])) {
                                continue;
                            }
                            $seenOrderIds[$oid] = true;
                        }
                        $splitRows = $service->splitOrderProfit($orderArr, $adminMapById);
                        foreach ($splitRows as $splitRow) {
                            $username = trim((string)($splitRow['username'] ?? ''));
                            if ($username === '' || in_array($username, $excludedUsers, true)) {
                                continue;
                            }
                            $splitAdminId = (int)($splitRow['admin_id'] ?? 0);
                            $splitTeam = '';
                            if ($splitAdminId > 0 && isset($adminMapById[$splitAdminId])) {
                                $splitTeam = trim((string)($adminMapById[$splitAdminId]['team_name'] ?? ''));
                            }
                            if ($splitTeam === '') {
                                $splitTeam = trim((string)($splitRow['team_name'] ?? ''));
                            }
                            $splitTeam = $splitTeam === '' ? '未分组' : $splitTeam;
                            if ($splitTeam !== $normalizedTeamName) {
                                continue;
                            }

                            if (!isset($memberAggCents[$username])) {
                                $memberAggCents[$username] = [
                                    'username' => $username,
                                    'profit_cents' => 0,
                                    'money_cents' => 0,
                                ];
                            }

                            $splitProfitCents = BusinessPerformanceSplitService::toCents($splitRow['profit'] ?? 0);
                            $splitMoneyCents = BusinessPerformanceSplitService::toCents($splitRow['money'] ?? 0);
                            $memberAggCents[$username]['profit_cents'] += $splitProfitCents;
                            $memberAggCents[$username]['money_cents'] += $splitMoneyCents;
                            $sumProfitCents += $splitProfitCents;
                            $sumMoneyCents += $splitMoneyCents;

                            $teamUsernames[$username] = $username;
                        }
                    }
                },
                $this->performanceCursorBatchSize
            );

            $memberAgg = [];
            foreach ($memberAggCents as $uname => $bucket) {
                $memberAgg[$uname] = [
                    'username' => $uname,
                    'profit_raw' => BusinessPerformanceSplitService::fromCents((int)$bucket['profit_cents']),
                    'total_money_raw' => BusinessPerformanceSplitService::fromCents((int)$bucket['money_cents']),
                ];
            }
            $sum_profit = BusinessPerformanceSplitService::fromCents($sumProfitCents);
            $sum_money = BusinessPerformanceSplitService::fromCents($sumMoneyCents);

            if (empty($teamUsernames)) {
                return json([
                    'code' => 200,
                    'msg' => 'ok',
                    'data' => [],
                    'summary' => $emptySummary
                ]);
            }

            $result = [];
            foreach ($memberAgg as $stat) {
                $u = (string)($stat['username'] ?? '');
                $profit = (float)($stat['profit_raw'] ?? 0);
                $money = (float)($stat['total_money_raw'] ?? 0);
                if ($money > 0) {
                    $rate = round($profit / $money * 100, 2);
                    $rateDisplay = number_format($rate, 2);
                } elseif ($profit > 0) {
                    $rate = null;
                    $rateDisplay = '--';
                } else {
                    $rate = 0.0;
                    $rateDisplay = number_format(0, 2);
                }
                $result[] = [
                    'username'    => $u,
                    'profit_raw'  => $profit,
                    'profit'      => number_format($profit, 2),
                    'total_money_raw' => $money,
                    'total_money' => number_format($money, 2),
                    'profit_rate_raw' => $rate,
                    'profit_rate' => $rateDisplay,
                ];
            }

            foreach ($teamUsernames as $u) {
                if ($u === '' || isset($memberAgg[$u])) {
                    continue;
                }
                $result[] = [
                    'username'    => $u,
                    'profit_raw'  => 0.0,
                    'profit'      => number_format(0, 2),
                    'total_money_raw' => 0.0,
                    'total_money' => number_format(0, 2),
                    'profit_rate_raw' => 0.0,
                    'profit_rate' => number_format(0, 2),
                ];
            }

            usort($result, function ($a, $b) {
                $profit_a = floatval(str_replace(',', '', $a['profit']));
                $profit_b = floatval(str_replace(',', '', $b['profit']));
                return $profit_b <=> $profit_a;
            });

            $rank = 1;
            foreach ($result as &$item) {
                $item['rank'] = $rank++;
            }
            unset($item);

            $sum_rate = $sum_money > 0 ? round($sum_profit / $sum_money * 100, 2) : 0;
            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => $result,
                'summary' => [
                    'total_profit' => number_format($sum_profit, 2),
                    'total_money'  => number_format($sum_money, 2),
                    'profit_rate'  => number_format($sum_rate, 2),
                ]
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[Performance] getTeamMemberPerformanceData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取团队成员业绩数据失败：' . $e->getMessage(),
                'data' => [],
                'summary' => $emptySummary
            ]);
        }
    }

    /**
     * 获取指定业务员的订单明细（个人业绩清单）
     */
    public function getMemberPerformanceDetail()
    {
        $username   = Request::param('username', '');
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
        \think\facade\Log::info('[TeamPerformanceDebug] controller=' . __CLASS__ . ' method=' . __FUNCTION__ . ' username=' . $username . ' excludedUsers=' . json_encode($excludedUsers, JSON_UNESCAPED_UNICODE));

        if (empty($username)) {
            return json([
                'code' => 200,
                'msg'  => 'ok',
                'data' => [],
                'summary' => ['total_split_profit' => '0.00', 'total_records' => 0, 'total_money' => '0.00', 'total_profit' => '0.00']
            ]);
        }

        // 如果传入的业务员在排除名单里，直接返回空数据，不再查询订单
        if (in_array(trim((string)$username), $excludedUsers, true)) {
            return json([
                'code' => 200,
                'msg'  => 'ok',
                'data' => [],
                'summary' => ['total_split_profit' => '0.00', 'total_records' => 0]
            ]);
        }

        $service = new BusinessPerformanceSplitService();
        $adminRows = Db::table('admin')->field('admin_id,username,team_name')->select();
        $adminMapById = [];
        $targetAdminId = 0;
        foreach ((array)$adminRows as $adminRow) {
            $adminId = (int)($adminRow['admin_id'] ?? 0);
            if ($adminId > 0) {
                $adminMapById[$adminId] = $adminRow;
            }
            if ($targetAdminId === 0 && trim((string)($adminRow['username'] ?? '')) === trim((string)$username)) {
                $targetAdminId = $adminId;
            }
        }

        $result = [];
        $sumSplitProfitCents = 0;
        $orderHeaderProductMap = [];
        $seenOrderIds = [];
        $targetUsername = trim((string)$username);
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($timebucket, $at_time, $month_keys) {
                return $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                    ->field('id,order_no,order_time,cname,money,profit,pr_user,pr_user_id,team_name,joint_person,owner_profit_rate,collaborator_profit_rate,product_name');
            },
            function (array $batchOrders) use ($service, $adminMapById, $excludedUsers, $targetUsername, $targetAdminId, &$result, &$sumSplitProfitCents, &$orderHeaderProductMap, &$seenOrderIds) {
                foreach ($batchOrders as $order) {
                    $orderArr = (array)$order;
                    $orderId = (int)($orderArr['id'] ?? 0);
                    if ($orderId > 0) {
                        if (isset($seenOrderIds[$orderId])) {
                            continue;
                        }
                        $seenOrderIds[$orderId] = true;
                    }
                    $splitRows = $service->splitOrderProfit($orderArr, $adminMapById);
                    foreach ($splitRows as $splitRow) {
                        $splitUsername = trim((string)($splitRow['username'] ?? ''));
                        if ($splitUsername !== '' && in_array($splitUsername, $excludedUsers, true)) {
                            continue;
                        }
                        $splitAdminId = (int)($splitRow['admin_id'] ?? 0);
                        $isMatched = $splitUsername === $targetUsername;
                        if (!$isMatched && $targetAdminId > 0 && $splitAdminId > 0) {
                            $isMatched = ($splitAdminId === $targetAdminId);
                        }
                        if (!$isMatched) {
                            continue;
                        }

                        $role = (string)($splitRow['role'] ?? '') === 'collaborator' ? '协同人' : '负责人';
                        $rateVal = isset($splitRow['rate']) ? (float)$splitRow['rate'] : 0.0;
                        if (!isset($splitRow['rate'])) {
                            $rates = $service->normalizeProfitRates($orderArr['owner_profit_rate'] ?? null, $orderArr['collaborator_profit_rate'] ?? null);
                            $rateVal = $role === '协同人' ? (float)$rates['collaborator_rate'] : (float)$rates['owner_rate'];
                            $hasCollaborator = (float)$rates['collaborator_rate'] > 0 && !empty($service->parseJointPersonIds($orderArr['joint_person'] ?? ''));
                            if ($role === '负责人' && !$hasCollaborator) {
                                $rateVal = 100.0;
                            }
                        }

                        $splitProfitCents = BusinessPerformanceSplitService::toCents($splitRow['profit'] ?? 0);
                        $splitProfit = BusinessPerformanceSplitService::fromCents($splitProfitCents);
                        $sumSplitProfitCents += $splitProfitCents;

                        if ($orderId > 0 && !isset($orderHeaderProductMap[$orderId])) {
                            $orderHeaderProductMap[$orderId] = trim((string)($orderArr['product_name'] ?? ''));
                        }

                        $result[] = [
                            'order_id' => $orderId,
                            'order_no' => (string)($orderArr['order_no'] ?? ''),
                            'deal_time' => (string)($orderArr['order_time'] ?? ''),
                            'order_time' => (string)($orderArr['order_time'] ?? ''),
                            'cname' => (string)PhonePrivacyService::maskCustomerNameForOrder((string)($orderArr['cname'] ?? ''), $orderArr),
                            'role_type' => $role,
                            'rate' => number_format($rateVal, 2, '.', ''),
                            'rate_display' => number_format($rateVal, 2, '.', '') . '%',
                            'split_profit' => number_format($splitProfit, 2),
                            'profit' => number_format($splitProfit, 2),
                        ];
                    }
                }
            },
            $this->performanceCursorBatchSize
        );
        $sumSplitProfit = BusinessPerformanceSplitService::fromCents($sumSplitProfitCents);
        usort($result, function ($a, $b) {
            $tCmp = strcmp((string)($b['order_time'] ?? ''), (string)($a['order_time'] ?? ''));
            if ($tCmp !== 0) {
                return $tCmp;
            }
            return ((int)($b['order_id'] ?? 0)) <=> ((int)($a['order_id'] ?? 0));
        });

        // 仅针对第三屏最终展示的订单，批量查询产品明细（避免 N+1）
        $orderIds = [];
        foreach ($result as $row) {
            $oid = (int)($row['order_id'] ?? 0);
            if ($oid > 0) {
                $orderIds[] = $oid;
            }
        }
        $orderIds = array_values(array_unique($orderIds));

        $productMap = [];
        if (!empty($orderIds)) {
            $itemRows = Db::table('crm_order_item')
                ->whereIn('order_id', $orderIds)
                ->field('id,order_id,line_no,product_name')
                ->order('order_id asc,line_no asc,id asc')
                ->select();
            foreach ((array)$itemRows as $itemRow) {
                $oid = (int)($itemRow['order_id'] ?? 0);
                $pname = trim((string)($itemRow['product_name'] ?? ''));
                if ($oid <= 0 || $pname === '') {
                    continue;
                }
                if (!isset($productMap[$oid])) {
                    $productMap[$oid] = [];
                }
                $productMap[$oid][] = $pname;
            }
        }

        foreach ($result as &$row) {
            $orderId = (int)($row['order_id'] ?? 0);
            if (!empty($productMap[$orderId])) {
                $row['product_names'] = $productMap[$orderId];
            } else {
                $headerName = isset($orderHeaderProductMap[$orderId])
                    ? trim((string)$orderHeaderProductMap[$orderId])
                    : '';
                $row['product_names'] = $headerName !== '' ? [$headerName] : [];
            }
        }
        unset($row);

        return json([
            'code' => 200,
            'msg'  => 'ok',
            'data' => $result,
            'summary' => [
                'total_split_profit' => number_format($sumSplitProfit, 2),
                'total_records' => count($result),
                // 兼容旧前端 summary 字段
                'total_money' => '0.00',
                'total_profit' => number_format($sumSplitProfit, 2),
            ]
        ]);
    }

    /**
     * 导出：团队业绩表（多 Sheet）。
     */
    public function exportTeamPerformanceSummary()
    {
        try {
            if (!$this->isSpreadsheetExportReady()) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time    = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name  = trim((string)Request::param('team_name', ''));
            $username   = trim((string)Request::param('username', ''));

            $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
            \think\facade\Log::info('[TeamPerformanceDebug] controller=' . __CLASS__ . ' method=' . __FUNCTION__ . ' excludedUsers=' . json_encode($excludedUsers, JSON_UNESCAPED_UNICODE));

            $exportData = $this->collectTeamPerformanceExportData($timebucket, $at_time, $month_keys, $team_name, $username);
            $totalRows  = count($exportData['team_rows']) + count($exportData['member_rows']) + count($exportData['detail_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title'   => '团队业绩汇总',
                    'headers' => ['排名', '团队名称', '询盘量', '订单量', '成单率(%)', '总利润', '总金额', '利润率(%)'],
                    'rows'    => $exportData['team_rows'],
                ],
                [
                    'title'   => '团队成员业绩汇总',
                    'headers' => ['团队名称', '排名', '成员', '订单数', '总利润', '总金额', '利润率(%)'],
                    'rows'    => $exportData['member_rows'],
                ],
                [
                    'title'   => '个人业绩明细',
                    'headers' => ['团队', '成员', '订单数', '总利润', '总金额', '利润率(%)', '最近下单时间'],
                    'rows'    => $exportData['detail_rows'],
                ],
                [
                    'title'   => '原始订单明细',
                    'headers' => ['订单ID', '订单号', '下单时间', '客户名称', '业务员', '团队', '订单金额', '利润', '审核状态'],
                    'rows'    => $exportData['raw_rows'],
                ],
            ]);

            $this->outputSpreadsheet($spreadsheet, '团队业绩表', 'team_performance');
        } catch (\Throwable $e) {
            \think\facade\Log::error('[TeamPerformance] exportTeamPerformanceSummary failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    // =========================================================
    // 业务人员业绩表 —— 私有辅助方法
    // =========================================================

    private function buildOrderListAlignedOrderWhere(string $timebucket, string $at_time, string $filterPrUser = '', string $month_keys = ''): array
    {
        $where = [];
        $where[] = ['check_status', '=', 2];
        $where[] = ['is_deleted', '=', 0];

        // 时间优先级统一：month_keys > at_time > timebucket > month
        $where[] = function ($query) use ($timebucket, $at_time, $month_keys) {
            $this->applyMonthShortcutTimeFilterSafe($query, 'order_time', $timebucket, $at_time, $month_keys);
        };

        if ($filterPrUser !== '') {
            $where[] = ['pr_user', '=', $filterPrUser];
        }

        return $where;
    }

    private function applyPerformanceWhereToQuery($query, array $where)
    {
        foreach ($where as $condition) {
            if (is_callable($condition)) {
                $query->where($condition);
                continue;
            }

            if (!is_array($condition)) {
                continue;
            }

            // 兼容 buildTimeWhere 可能返回的嵌套数组格式
            if (isset($condition[0]) && is_array($condition[0]) && isset($condition[0][0])) {
                foreach ($condition as $sub) {
                    if (is_array($sub) && isset($sub[0])) {
                        $query->where($sub[0], $sub[1] ?? '=', $sub[2] ?? null);
                    }
                }
                continue;
            }

            if (isset($condition[0])) {
                $query->where($condition[0], $condition[1] ?? '=', $condition[2] ?? null);
            }
        }

        return $query;
    }

    private function buildPerformanceOrderWhere(string $timebucket = '', string $at_time = '', array $extra = [], string $fieldPrefix = '', string $month_keys = ''): array
    {
        $prefix = $fieldPrefix ? rtrim($fieldPrefix, '.') . '.' : '';
        $where = [];
        $where[] = [$prefix . 'check_status', '=', 2];
        $where[] = [$prefix . 'is_deleted', '=', 0];
        // 时间优先级统一：month_keys > at_time > timebucket > month
        $where[] = function ($query) use ($prefix, $timebucket, $at_time, $month_keys) {
            $this->applyMonthShortcutTimeFilterSafe($query, $prefix . 'order_time', $timebucket, $at_time, $month_keys);
        };

        foreach ($extra as $k => $v) {
            if (is_int($k) && is_array($v)) {
                $where[] = $v;
            } else {
                $where[] = [$prefix . $k, '=', $v];
            }
        }

        return $where;
    }

    private function buildPerformanceOrderQuery(string $timebucket = '', string $at_time = '', array $extra = [], string $alias = '', string $month_keys = '')
    {
        $query = $alias === '' ? Db::table('crm_client_order') : Db::table('crm_client_order')->alias($alias);
        $where = $this->buildPerformanceOrderWhere($timebucket, $at_time, $extra, $alias, $month_keys);
        return $this->applyPerformanceWhereToQuery($query, $where);
    }

    private function parseMonthKeysToRanges(string $month_keys = ''): array
    {
        $month_keys = trim($month_keys);
        if ($month_keys === '') {
            return [];
        }

        $items = explode(',', $month_keys);
        $ranges = [];
        $seen = [];
        foreach ($items as $item) {
            $monthKey = trim((string)$item);
            if ($monthKey === '' || isset($seen[$monthKey])) {
                continue;
            }
            if (!preg_match('/^\d{4}-(0[1-9]|1[0-2])$/', $monthKey)) {
                continue;
            }
            $monthStartTs = strtotime($monthKey . '-01 00:00:00');
            if ($monthStartTs === false) {
                continue;
            }
            $ranges[] = [
                'key' => $monthKey,
                'start' => date('Y-m-01 00:00:00', $monthStartTs),
                'end' => date('Y-m-t 23:59:59', $monthStartTs),
            ];
            $seen[$monthKey] = true;
        }

        return $ranges;
    }

    /**
     * 通用：解析 at_time 为 [startDate, endDate]，支持 "YYYY-MM-DD,YYYY-MM-DD" 与 "YYYY-MM-DD - YYYY-MM-DD"。
     */
    private function parseCustomDateRange(string $at_time = ''): array
    {
        $at_time = trim((string)$at_time);
        if ($at_time === '') {
            return [];
        }

        $startDate = '';
        $endDate = '';
        if (strpos($at_time, ',') !== false) {
            $dateParts = explode(',', $at_time, 2);
            $startDate = trim((string)($dateParts[0] ?? ''));
            $endDate = trim((string)($dateParts[1] ?? ''));
        } elseif (strpos($at_time, ' - ') !== false) {
            $dateParts = explode(' - ', $at_time, 2);
            $startDate = trim((string)($dateParts[0] ?? ''));
            $endDate = trim((string)($dateParts[1] ?? ''));
        }

        $isValidDate = function ($date) {
            $dt = \DateTime::createFromFormat('Y-m-d', (string)$date);
            return $dt && $dt->format('Y-m-d') === $date;
        };

        if ($startDate === '' || $endDate === '' || !$isValidDate($startDate) || !$isValidDate($endDate)) {
            return [];
        }
        if ($startDate > $endDate) {
            $tmp = $startDate;
            $startDate = $endDate;
            $endDate = $tmp;
        }

        return [$startDate, $endDate];
    }

    /**
     * 统一格式化可安全拼接到 whereRaw 的日期字段表达式。
     * 仅允许 `field` 或 `alias.field` 形态，避免触发框架字段元数据解析（如 SHOW COLUMNS FROM o）。
     */
    private function normalizeSafeDateFieldExpression(string $dateField, string $fallbackField = 'order_time'): string
    {
        $dateField = trim((string)$dateField);
        if (preg_match('/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/', $dateField)) {
            return $dateField;
        }
        return $fallbackField;
    }

    /**
     * 安全追加单段时间范围过滤（包含边界）。
     */
    private function applySafeDateRangeWhereRaw($query, string $fieldExpr, string $startAt, string $endAt)
    {
        // 避免 whereRaw 占位符绑定错位，统一走构造器参数绑定
        $query->where($fieldExpr, '>=', $startAt)->where($fieldExpr, '<=', $endAt);
        return $query;
    }

    /**
     * timebucket 转换为 [startDatetime, endDatetime]，统一补齐 00:00:00 / 23:59:59。
     */
    private function resolveTimebucketDateRange(string $timebucket = ''): array
    {
        $bucket = strtolower(trim((string)$timebucket));
        if ($bucket === '' || $bucket === 'custom') {
            $bucket = 'month';
        }

        switch ($bucket) {
            case 'today':
                $startTs = strtotime(date('Y-m-d') . ' 00:00:00');
                $endTs = strtotime(date('Y-m-d') . ' 23:59:59');
                break;
            case 'yesterday':
                $startTs = strtotime(date('Y-m-d', strtotime('-1 day')) . ' 00:00:00');
                $endTs = strtotime(date('Y-m-d', strtotime('-1 day')) . ' 23:59:59');
                break;
            case 'week':
                $startTs = strtotime('monday this week');
                $endTs = strtotime('sunday this week');
                if ($startTs !== false) {
                    $startTs = strtotime(date('Y-m-d', $startTs) . ' 00:00:00');
                }
                if ($endTs !== false) {
                    $endTs = strtotime(date('Y-m-d', $endTs) . ' 23:59:59');
                }
                break;
            case 'year':
                $year = date('Y');
                $startTs = strtotime($year . '-01-01 00:00:00');
                $endTs = strtotime($year . '-12-31 23:59:59');
                break;
            case 'last month':
            case 'last_month':
                $monthTs = strtotime(date('Y-m-01', strtotime('-1 month')) . ' 00:00:00');
                $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
                $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
                break;
            case 'month':
            default:
                $monthTs = strtotime(date('Y-m-01') . ' 00:00:00');
                $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
                $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
                break;
        }

        if ($startTs === false || $endTs === false) {
            $monthTs = strtotime(date('Y-m-01') . ' 00:00:00');
            $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
            $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
        }

        return [
            'start' => date('Y-m-d H:i:s', $startTs),
            'end' => date('Y-m-d H:i:s', $endTs),
        ];
    }

    /**
     * 通用：时间筛选优先级 month_keys > at_time > timebucket > month。
     * 仅使用 whereRaw + 参数绑定，兼容带表别名字段（order_time/o.order_time/l.at_time/src.at_time...）。
     */
    private function applyMonthShortcutTimeFilterSafe($query, string $dateField, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $fieldExpr = $this->normalizeSafeDateFieldExpression($dateField, 'order_time');

        $monthRanges = $this->parseMonthKeysToRanges($month_keys);
        if (!empty($monthRanges)) {
            $query->where(function ($monthOrQuery) use ($monthRanges, $fieldExpr) {
                foreach ($monthRanges as $idx => $range) {
                    if ($idx === 0) {
                        $monthOrQuery->where(function ($subQuery) use ($fieldExpr, $range) {
                            $subQuery->where($fieldExpr, '>=', $range['start'])->where($fieldExpr, '<=', $range['end']);
                        });
                    } else {
                        $monthOrQuery->whereOr(function ($subQuery) use ($fieldExpr, $range) {
                            $subQuery->where($fieldExpr, '>=', $range['start'])->where($fieldExpr, '<=', $range['end']);
                        });
                    }
                }
            });
            return $query;
        }

        $dateRange = $this->parseCustomDateRange($at_time);
        if (!empty($dateRange)) {
            return $this->applySafeDateRangeWhereRaw($query, $fieldExpr, $dateRange[0] . ' 00:00:00', $dateRange[1] . ' 23:59:59');
        }

        $bucketRange = $this->resolveTimebucketDateRange($timebucket);
        return $this->applySafeDateRangeWhereRaw($query, $fieldExpr, $bucketRange['start'], $bucketRange['end']);
    }

    /**
     * 通用 Sheet 写入（首行为表头）。
     */
    private function fillExportSheet($sheet, array $headers, array $rows): void
    {
        foreach ($headers as $colIdx => $header) {
            $sheet->setCellValueByColumnAndRow($colIdx + 1, 1, (string)$header);
        }

        $rowNum = 2;
        foreach ($rows as $row) {
            $colNum = 1;
            foreach ((array)$row as $cellVal) {
                if (is_int($cellVal) || is_float($cellVal)) {
                    $sheet->setCellValueByColumnAndRow($colNum, $rowNum, $cellVal);
                } else {
                    $sheet->setCellValueByColumnAndRow($colNum, $rowNum, (string)$cellVal);
                }
                $colNum++;
            }
            $rowNum++;
        }

        $colCount = count($headers);
        for ($i = 1; $i <= $colCount; $i++) {
            $colLetter = \PhpOffice\PhpSpreadsheet\Cell\Coordinate::stringFromColumnIndex($i);
            $sheet->getColumnDimension($colLetter)->setAutoSize(true);
        }
    }

    /**
     * 检查 PhpSpreadsheet 依赖。
     */
    private function isSpreadsheetExportReady(): bool
    {
        return class_exists('\PhpOffice\PhpSpreadsheet\Spreadsheet')
            && class_exists('\PhpOffice\PhpSpreadsheet\Writer\Xlsx');
    }

    /**
     * 统一按多 Sheet 结构创建 Spreadsheet。
     *
     * @param array $sheets
     */
    private function buildMultiSheetSpreadsheet(array $sheets)
    {
        $spreadsheet = new \PhpOffice\PhpSpreadsheet\Spreadsheet();
        $sheetIndex = 0;
        foreach ($sheets as $sheetDef) {
            $sheet = $sheetIndex === 0 ? $spreadsheet->getActiveSheet() : $spreadsheet->createSheet();
            $title = isset($sheetDef['title']) ? trim((string)$sheetDef['title']) : ('Sheet' . ($sheetIndex + 1));
            if ($title === '') {
                $title = 'Sheet' . ($sheetIndex + 1);
            }
            $sheet->setTitle(mb_substr($title, 0, 31));
            $headers = isset($sheetDef['headers']) && is_array($sheetDef['headers']) ? $sheetDef['headers'] : [];
            $rows = isset($sheetDef['rows']) && is_array($sheetDef['rows']) ? $sheetDef['rows'] : [];
            $this->fillExportSheet($sheet, $headers, $rows);
            $sheetIndex++;
        }
        $spreadsheet->setActiveSheetIndex(0);
        return $spreadsheet;
    }

    /**
     * 统一输出 Excel 下载流。
     */
    private function outputSpreadsheet($spreadsheet, string $displayNamePrefix, string $asciiPrefix = 'export'): void
    {
        $fileName = $displayNamePrefix . '_' . date('Ymd_His') . '.xlsx';
        $safeAsciiPrefix = preg_replace('/[^a-zA-Z0-9_]+/', '_', $asciiPrefix);
        $safeAsciiPrefix = trim((string)$safeAsciiPrefix, '_');
        if ($safeAsciiPrefix === '') {
            $safeAsciiPrefix = 'export';
        }
        $asciiFileName = $safeAsciiPrefix . '_' . date('Ymd_His') . '.xlsx';
        $encodedFileName = rawurlencode($fileName);

        while (ob_get_level() > 0) {
            @ob_end_clean();
        }

        header('Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        header("Content-Disposition: attachment; filename=\"{$asciiFileName}\"; filename*=UTF-8''{$encodedFileName}");
        header('Cache-Control: max-age=0');
        header('Pragma: public');

        $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
        $writer->save('php://output');
        exit;
    }

    /**
     * 组装导出数据：团队业绩表。
     */
    private function collectTeamPerformanceExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $teamName     = trim((string)$team_name);
        $username     = trim((string)$username);
        $teamExpr     = "IFNULL(NULLIF(TRIM(team_name), ''), '未分组')";
        $excludedUsers = $this->getExcludedTeamPerformanceUsernames();

        // 团队汇总 Sheet：与页面 getTeamPerformanceData 共用同一套组装逻辑（含询盘/订单量/成单率/分摊利润）
        $collected = $this->collectTeamPerformanceData($timebucket, $at_time, $month_keys);
        $teamRows = [];
        foreach ((array)($collected['rows'] ?? []) as $row) {
            $rowTeam = trim((string)($row['team_name'] ?? ''));
            $rowTeam = $rowTeam === '' ? '未分组' : $rowTeam;
            if ($teamName !== '') {
                $normTeam = $teamName === '未分组' ? '未分组' : $teamName;
                if ($rowTeam !== $normTeam) {
                    continue;
                }
            }
            $teamRows[] = [
                (int)($row['rank'] ?? 0),
                $rowTeam,
                (int)($row['inquiry_count'] ?? 0),
                (int)($row['order_count'] ?? 0),
                (string)($row['conversion_rate'] ?? '0.00'),
                number_format((float)($row['profit_raw'] ?? 0), 2, '.', ''),
                number_format((float)($row['total_money_raw'] ?? 0), 2, '.', ''),
                number_format((float)($row['profit_rate_raw'] ?? 0), 2, '.', ''),
            ];
        }

        $adminRows = Db::table('admin')->field('admin_id,username,team_name')->select();
        $adminMapById = [];
        foreach ((array)$adminRows as $adminRow) {
            $aid = (int)($adminRow['admin_id'] ?? 0);
            if ($aid > 0) {
                $adminMapById[$aid] = $adminRow;
            }
        }

        $excludedUserMap = [];
        foreach ((array)$excludedUsers as $eu) {
            $eu = trim((string)$eu);
            if ($eu !== '') {
                $excludedUserMap[$eu] = true;
            }
        }

        $service = new BusinessPerformanceSplitService();
        $memberAggCents = [];
        $matchedOrderRows = [];
        $matchedOrderIds = [];
        $seenOrderIds = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($timebucket, $at_time, $month_keys, $teamExpr) {
                return $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                    ->fieldRaw("id,order_no,order_time,cname,TRIM(pr_user) as pr_user,pr_user_id,{$teamExpr} as team_name,money,profit,check_status,joint_person,owner_profit_rate,collaborator_profit_rate");
            },
            function (array $batchOrders) use ($service, $adminMapById, $excludedUserMap, $teamName, $username, &$memberAggCents, &$matchedOrderRows, &$matchedOrderIds, &$seenOrderIds) {
                foreach ($batchOrders as $order) {
                    $orderArr = (array)$order;
                    $oid = (int)($orderArr['id'] ?? 0);
                    if ($oid > 0) {
                        if (isset($seenOrderIds[$oid])) {
                            continue;
                        }
                        $seenOrderIds[$oid] = true;
                    }
                    $splitRows = $service->splitOrderProfit($orderArr, $adminMapById);
                    $orderMatched = false;
                    $orderTime = (string)($orderArr['order_time'] ?? '');

                    foreach ($splitRows as $splitRow) {
                        $uname = trim((string)($splitRow['username'] ?? ''));
                        if ($uname === '' || isset($excludedUserMap[$uname])) {
                            continue;
                        }
                        $splitAdminId = (int)($splitRow['admin_id'] ?? 0);
                        $splitTeam = '';
                        if ($splitAdminId > 0 && isset($adminMapById[$splitAdminId])) {
                            $splitTeam = trim((string)($adminMapById[$splitAdminId]['team_name'] ?? ''));
                        }
                        if ($splitTeam === '') {
                            $splitTeam = trim((string)($splitRow['team_name'] ?? ''));
                        }
                        if ($splitTeam === '') {
                            $splitTeam = '未分组';
                        }

                        if ($teamName !== '' && $splitTeam !== $teamName) {
                            continue;
                        }
                        if ($username !== '' && $uname !== $username) {
                            continue;
                        }

                        $orderMatched = true;
                        $key = $splitTeam . '||' . $uname;
                        if (!isset($memberAggCents[$key])) {
                            $memberAggCents[$key] = [
                                'team_name' => $splitTeam,
                                'username' => $uname,
                                'order_count' => 0,
                                'total_profit_cents' => 0,
                                'total_money_cents' => 0,
                                'latest_order_time' => '',
                            ];
                        }
                        $memberAggCents[$key]['order_count']++;
                        $memberAggCents[$key]['total_profit_cents'] += BusinessPerformanceSplitService::toCents($splitRow['profit'] ?? 0);
                        $memberAggCents[$key]['total_money_cents'] += BusinessPerformanceSplitService::toCents($splitRow['money'] ?? 0);
                        if ($orderTime !== '' && ($memberAggCents[$key]['latest_order_time'] === '' || strcmp($orderTime, $memberAggCents[$key]['latest_order_time']) > 0)) {
                            $memberAggCents[$key]['latest_order_time'] = $orderTime;
                        }
                    }

                    if ($orderMatched) {
                        if ($oid <= 0 || !isset($matchedOrderIds[$oid])) {
                            if ($oid > 0) {
                                $matchedOrderIds[$oid] = true;
                            }
                            if (count($matchedOrderRows) >= self::EXPORT_MAX_RAW_DETAIL_ROWS) {
                                throw new \RuntimeException('当前筛选条件命中原始订单明细超过单次同步 Excel 导出安全上限（' . self::EXPORT_MAX_RAW_DETAIL_ROWS . '条），为避免导出统计不完整，请缩小时间范围或按团队/成员分批导出。');
                            }
                            $matchedOrderRows[] = $orderArr;
                        }
                    }
                }
            },
            $this->performanceCursorBatchSize
        );

        usort($matchedOrderRows, function ($a, $b) {
            $tCmp = strcmp((string)($b['order_time'] ?? ''), (string)($a['order_time'] ?? ''));
            if ($tCmp !== 0) {
                return $tCmp;
            }
            return ((int)($b['id'] ?? 0)) <=> ((int)($a['id'] ?? 0));
        });

        $memberAggList = [];
        foreach ($memberAggCents as $bucket) {
            $memberAggList[] = [
                'team_name' => $bucket['team_name'],
                'username' => $bucket['username'],
                'order_count' => (int)$bucket['order_count'],
                'total_profit' => BusinessPerformanceSplitService::fromCents((int)$bucket['total_profit_cents']),
                'total_money' => BusinessPerformanceSplitService::fromCents((int)$bucket['total_money_cents']),
                'latest_order_time' => $bucket['latest_order_time'],
            ];
        }
        usort($memberAggList, function ($a, $b) {
            $teamCmp = strcmp((string)$a['team_name'], (string)$b['team_name']);
            if ($teamCmp !== 0) {
                return $teamCmp;
            }
            $profitCmp = ((float)$b['total_profit']) <=> ((float)$a['total_profit']);
            if ($profitCmp !== 0) {
                return $profitCmp;
            }
            return strcmp((string)$a['username'], (string)$b['username']);
        });

        $memberRows       = [];
        $memberDetailRows = [];
        $rankByTeam       = [];
        foreach ($memberAggList as $row) {
            $team = (string)($row['team_name'] ?? '未分组');
            if (!isset($rankByTeam[$team])) {
                $rankByTeam[$team] = 0;
            }
            $rankByTeam[$team]++;
            $profit = (float)($row['total_profit'] ?? 0);
            $money  = (float)($row['total_money'] ?? 0);
            $rate   = $money > 0 ? round(($profit / $money) * 100, 2) : 0.0;
            $memberRows[] = [
                $team,
                $rankByTeam[$team],
                (string)($row['username'] ?? ''),
                (int)($row['order_count'] ?? 0),
                number_format($profit, 2, '.', ''),
                number_format($money, 2, '.', ''),
                number_format($rate, 2, '.', ''),
            ];
            $memberDetailRows[] = [
                $team,
                (string)($row['username'] ?? ''),
                (int)($row['order_count'] ?? 0),
                number_format($profit, 2, '.', ''),
                number_format($money, 2, '.', ''),
                number_format($rate, 2, '.', ''),
                (string)($row['latest_order_time'] ?? ''),
            ];
        }

        $rawOrderRows = PhonePrivacyService::maskOrderList($matchedOrderRows);
        $rawRows = [];
        foreach ((array)$rawOrderRows as $row) {
            $rawRows[] = [
                (int)($row['id'] ?? 0),
                (string)($row['order_no'] ?? ''),
                (string)($row['order_time'] ?? ''),
                (string)($row['cname'] ?? ''),
                (string)($row['pr_user'] ?? ''),
                (string)($row['team_name'] ?? '未分组'),
                number_format((float)($row['money'] ?? 0), 2, '.', ''),
                number_format((float)($row['profit'] ?? 0), 2, '.', ''),
                (int)($row['check_status'] ?? 0),
            ];
        }

        return [
            'team_rows'   => $teamRows,
            'member_rows' => $memberRows,
            'detail_rows' => $memberDetailRows,
            'raw_rows'    => $rawRows,
        ];
    }

    // =========================================================
    // 业务询盘汇总表（三连屏）
    // =========================================================

    /**
     * 第一屏：团队询盘汇总（复用业务询盘口径）。
     */
    public function getInquiryTeamSummaryData()
    {
        try {
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
            $baseTotal = (int)(clone $baseQuery)->count();

            \think\facade\Log::info('[InquirySummaryDebug] params=' . json_encode([
                'timebucket' => $timebucket,
                'at_time' => $at_time,
                'excludedTeams' => [],
                'excludedUsers' => [],
            ], JSON_UNESCAPED_UNICODE));
            \think\facade\Log::info('[InquirySummaryDebug] base_total=' . $baseTotal);

            $query = (clone $baseQuery)->leftJoin('admin a', 'l.pr_user = a.username');
            $rawTotal = (int)(clone $query)->count();
            \think\facade\Log::info('[InquirySummaryDebug] raw_total_before_excludes=' . $rawTotal);
            \think\facade\Log::info('[InquirySummaryDebug] after_exclude_team_total=' . $rawTotal);
            \think\facade\Log::info('[InquirySummaryDebug] after_excludes_total=' . $rawTotal);

            $rows = $query
                ->group($normalizedTeamExpr)
                ->field($normalizedTeamExpr . ' as team_name,count(*) as yw_num')
                ->order('yw_num desc')
                ->order('team_name')
                ->select();

            $result = [];
            $total = 0;
            foreach ($rows as $idx => $row) {
                $count = (int)($row['yw_num'] ?? 0);
                $total += $count;
                $result[] = [
                    'rank' => $idx + 1,
                    'team_name' => trim((string)($row['team_name'] ?? '')) !== '' ? $row['team_name'] : '未分组',
                    'yw_num' => $count,
                ];
            }
            \think\facade\Log::info('[InquirySummaryDebug] grouped_total=' . $total);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => ['total_count' => $total],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquirySummary] getInquiryTeamSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0],
            ]);
        }
    }

    /**
     * 第二屏顶部：团队来源汇总（复用第一屏团队询盘统计口径）。
     */
    public function getInquiryTeamSourceSummaryData()
    {
        try {
            $team_name = trim((string)Request::param('team_name', ''));
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            if ($team_name === '') {
                return json([
                    'code' => 0,
                    'msg' => '获取成功',
                    'data' => [],
                    'summary' => [
                        'team_name' => '',
                        'total_count' => 0,
                    ],
                ]);
            }

            $sourceSummary = $this->buildInquiryTeamSourceSummaryRows($timebucket, $at_time, $month_keys, $team_name);
            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $sourceSummary['rows'],
                'summary' => $sourceSummary['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquirySummary] getInquiryTeamSourceSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队来源汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => [
                    'team_name' => trim((string)Request::param('team_name', '')),
                    'total_count' => 0,
                ],
            ]);
        }
    }

    /**
     * 临时调试接口：对比"客户列表真实总数"与"询盘汇总基础集总数"，并给出 id 差异样本（最多20条）
     */
    public function debugInquirySummaryCompare()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');

        $keyword = [];
        if ($timebucket !== '') {
            $keyword['timebucket'] = $this->buildTimeWhere($timebucket, 'at_time');
        }
        if ($at_time !== '') {
            $keyword['timebucket'] = $this->buildTimeWhere($at_time, 'at_time');
        }

        $clientList = model('Client')->getClientSearchListAll(1, 1, $keyword);
        $clientTotal = (int)($clientList['total'] ?? 0);

        $inquiryBaseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time);
        $inquiryBaseTotal = (int)(clone $inquiryBaseQuery)->count();

        $clientFinalIdSql = model('Client')->buildClientSearchListAllFinalIdQuery($keyword)->field('l.id')->buildSql();
        $inquiryFinalIdSql = (clone $inquiryBaseQuery)->field('l.id')->buildSql();

        $onlyInClient = Db::table([$clientFinalIdSql => 'c'])
            ->leftJoin([$inquiryFinalIdSql => 'i'], 'c.id = i.id')
            ->whereNull('i.id')
            ->limit(20)
            ->column('c.id');

        $onlyInInquiry = Db::table([$inquiryFinalIdSql => 'i'])
            ->leftJoin([$clientFinalIdSql => 'c'], 'i.id = c.id')
            ->whereNull('c.id')
            ->limit(20)
            ->column('i.id');

        return json([
            'code' => 0,
            'msg' => 'ok',
            'data' => [
                'params' => ['timebucket' => $timebucket, 'at_time' => $at_time],
                'client_total' => $clientTotal,
                'inquiry_base_total' => $inquiryBaseTotal,
                'only_in_client_ids' => array_values(array_map('intval', (array)$onlyInClient)),
                'only_in_inquiry_ids' => array_values(array_map('intval', (array)$onlyInInquiry)),
            ],
        ]);
    }

    /**
     * 第二屏：团队下个人询盘汇总（复用业务询盘口径）。
     */
    public function getInquiryMemberSummaryData()
    {
        try {
            $team_name = trim((string)Request::param('team_name', ''));
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            if ($team_name === '') {
                return json([
                    'code' => 0,
                    'msg' => '获取成功',
                    'data' => [],
                    'summary' => ['total_count' => 0],
                ]);
            }

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
            $query = (clone $baseQuery)
                ->leftJoin('admin a', 'l.pr_user = a.username');

            if ($team_name === '未分组') {
                $query->whereRaw("(a.username IS NULL OR a.team_name IS NULL OR TRIM(a.team_name) = '')");
            } else {
                $query->whereRaw("TRIM(a.team_name) = :team_name", ['team_name' => $team_name]);
            }

            $rows = $query
                ->group('l.pr_user')
                ->field('l.pr_user as username,count(distinct l.id) as yw_num')
                ->order('yw_num desc')
                ->order('username')
                ->select();

            $result = [];
            $total = 0;
            foreach ($rows as $idx => $row) {
                $count = (int)($row['yw_num'] ?? 0);
                $total += $count;
                $result[] = [
                    'rank' => $idx + 1,
                    'username' => (string)($row['username'] ?? ''),
                    'team_name' => $team_name,
                    'yw_num' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => ['total_count' => $total],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquirySummary] getInquiryMemberSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '成员汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0],
            ]);
        }
    }

    /**
     * 第三屏：个人询盘渠道分类汇总（优先 inquiry_id 关联渠道名）。
     */
    public function getInquiryChannelSummaryData()
    {
        try {
            $username = trim((string)Request::param('username', ''));
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            if ($username === '') {
                return json([
                    'code' => 0,
                    'msg' => '获取成功',
                    'data' => [],
                    'summary' => ['total_count' => 0],
                ]);
            }

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
            $rows = (clone $baseQuery)
                ->where('l.pr_user', '=', $username)
                ->group('l.inquiry_id')
                ->field('l.inquiry_id,count(distinct l.id) as yw_num')
                ->order('yw_num desc')
                ->select();

            $inquiry_ids = [];
            foreach ($rows as $row) {
                $iid = (int)($row['inquiry_id'] ?? 0);
                if ($iid > 0) {
                    $inquiry_ids[] = $iid;
                }
            }
            $inquiry_ids = array_values(array_unique($inquiry_ids));
            $inquiry_map = [];
            if (!empty($inquiry_ids)) {
                $inquiry_map = CrmInquiry::getDisplayNameMapByIds($inquiry_ids);
            }

            $result = [];
            $total = 0;
            foreach ($rows as $idx => $row) {
                $count = (int)($row['yw_num'] ?? 0);
                $total += $count;
                $iid = (int)($row['inquiry_id'] ?? 0);
                if ($iid > 0 && !empty($inquiry_map[$iid])) {
                    $channel_name = $inquiry_map[$iid];
                } elseif ($iid <= 0) {
                    $channel_name = '未分类';
                } else {
                    $channel_name = '其他';
                }
                $result[] = [
                    'rank' => $idx + 1,
                    'channel_name' => $channel_name,
                    'yw_num' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => ['total_count' => $total],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquirySummary] getInquiryChannelSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '渠道汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0],
            ]);
        }
    }

    /**
     * 导出：业务询盘汇总表三连屏完整数据（多 Sheet）。
     */
    public function exportInquirySummary()
    {
        try {
            if (!class_exists('\PhpOffice\PhpSpreadsheet\Spreadsheet') || !class_exists('\PhpOffice\PhpSpreadsheet\Writer\Xlsx')) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name = trim((string)Request::param('team_name', ''));

            $exportData = $this->collectInquirySummaryExportData($timebucket, $at_time, $month_keys, $team_name);
            $exportData['raw_rows'] = PhonePrivacyService::maskInquiryExportRows($exportData['raw_rows'] ?? []);
            $totalRows = count($exportData['team_rows']) + count($exportData['member_rows']) + count($exportData['channel_rows']) + count($exportData['raw_rows']) + count($exportData['team_source_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = new \PhpOffice\PhpSpreadsheet\Spreadsheet();

            $teamSheet = $spreadsheet->getActiveSheet();
            $teamSheet->setTitle('团队询盘汇总');
            $teamMatrix = [];
            foreach ($exportData['team_rows'] as $row) {
                $teamMatrix[] = [
                    (int)($row['rank'] ?? 0),
                    (string)($row['team_name'] ?? ''),
                    (int)($row['yw_num'] ?? 0),
                ];
            }
            $this->fillInquirySummaryExportSheet($teamSheet, ['排名', '团队名称', '询盘数量'], $teamMatrix);

            $memberSheet = $spreadsheet->createSheet();
            $memberSheet->setTitle('成员询盘汇总');
            $memberMatrix = [];
            foreach ($exportData['member_rows'] as $row) {
                $memberMatrix[] = [
                    (string)($row['team_name'] ?? ''),
                    (int)($row['rank'] ?? 0),
                    (string)($row['username'] ?? ''),
                    (int)($row['yw_num'] ?? 0),
                ];
            }
            $this->fillInquirySummaryExportSheet($memberSheet, ['团队名称', '排名', '业务员名称', '询盘数量'], $memberMatrix);

            $channelSheet = $spreadsheet->createSheet();
            $channelSheet->setTitle('渠道分类明细');
            $channelMatrix = [];
            foreach ($exportData['channel_rows'] as $row) {
                $channelMatrix[] = [
                    (string)($row['team_name'] ?? ''),
                    (string)($row['username'] ?? ''),
                    (int)($row['rank'] ?? 0),
                    (string)($row['channel_name'] ?? ''),
                    (int)($row['yw_num'] ?? 0),
                ];
            }
            $this->fillInquirySummaryExportSheet($channelSheet, ['团队名称', '业务员名称', '排名', '渠道名称', '询盘数量'], $channelMatrix);

            $rawSheet = $spreadsheet->createSheet();
            $rawSheet->setTitle('原始明细数据');
            $rawMatrix = [];
            foreach ($exportData['raw_rows'] as $row) {
                $rawMatrix[] = [
                    (int)($row['lead_id'] ?? 0),
                    (string)($row['kh_name'] ?? ''),
                    (string)($row['contact_text'] ?? ''),
                    (string)($row['username'] ?? ''),
                    (string)($row['team_name'] ?? ''),
                    (string)($row['channel_name'] ?? ''),
                    (string)($row['port_name'] ?? ''),
                    (string)($row['product_name'] ?? ''),
                    (string)($row['at_time'] ?? ''),
                    (string)($row['to_kh_time'] ?? ''),
                ];
            }
            $this->fillInquirySummaryExportSheet($rawSheet, ['客户ID', '客户名称', '手机号/电话', '负责人/业务员', '团队名称', '询盘来源', '运营端口', '产品名称', '录入时间', '转客户时间'], $rawMatrix);

            $teamSourceSheet = $spreadsheet->createSheet();
            $teamSourceSheet->setTitle('团队来源汇总');
            $teamSourceMatrix = [];
            foreach ($exportData['team_source_rows'] as $row) {
                $teamSourceMatrix[] = [
                    (string)($row['team_name'] ?? ''),
                    (string)($row['inquiry_name'] ?? '未知来源'),
                    (int)($row['yw_num'] ?? 0),
                ];
            }
            $this->fillInquirySummaryExportSheet($teamSourceSheet, ['团队名称', '渠道名称', '询盘数量'], $teamSourceMatrix);

            $spreadsheet->setActiveSheetIndex(0);

            $fileName = '业务询盘汇总_' . date('Ymd_His') . '.xlsx';
            $asciiFileName = 'inquiry_summary_' . date('Ymd_His') . '.xlsx';
            $encodedFileName = rawurlencode($fileName);

            while (ob_get_level() > 0) {
                @ob_end_clean();
            }

            header('Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
            header("Content-Disposition: attachment; filename=\"{$asciiFileName}\"; filename*=UTF-8''{$encodedFileName}");
            header('Cache-Control: max-age=0');
            header('Pragma: public');

            $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
            $writer->save('php://output');
            exit;
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquirySummary] exportInquirySummary failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    // =========================================================
    // 业务询盘汇总表 —— 私有辅助方法
    // =========================================================

    /**
     * 统一解析时间参数：与 buildPerformanceOrderWhere 保持同一规则。
     */
    private function resolveInquirySummaryTimeParams(string $timebucket = '', string $at_time = '', string $month_keys = ''): array
    {
        $month_ranges = $this->parseMonthKeysToRanges($month_keys);
        if (!empty($month_ranges)) {
            return [
                'is_month_keys' => true,
                'month_ranges' => $month_ranges,
                'is_custom' => false,
                'start_date' => '',
                'end_date' => '',
                'timebucket' => '',
            ];
        }

        $date_range = $this->parseCustomDateRange($at_time);
        if (!empty($date_range)) {
            return [
                'is_month_keys' => false,
                'month_ranges' => [],
                'is_custom' => true,
                'start_date' => $date_range[0],
                'end_date' => $date_range[1],
                'timebucket' => '',
            ];
        }

        return [
            'is_month_keys' => false,
            'month_ranges' => [],
            'is_custom' => false,
            'start_date' => '',
            'end_date' => '',
            'timebucket' => $timebucket !== '' ? $timebucket : 'month',
        ];
    }

    /**
     * 获取 crm_leads 字段列表（缓存）。
     */
    private function getInquirySummaryLeadsColumns(): array
    {
        static $cached = null;
        if ($cached !== null) {
            return $cached;
        }

        $fields = [];
        try {
            $columns = Db::query('SHOW COLUMNS FROM `crm_leads`');
            foreach ((array)$columns as $col) {
                if (!empty($col['Field'])) {
                    $fields[] = (string)$col['Field'];
                }
            }
        } catch (\Throwable $e) {
            $fields = [];
        }

        $cached = array_values(array_unique($fields));
        return $cached;
    }

    /**
     * 向后兼容：返回首选来源字段（source 优先，其次 xs_source）。
     */
    private function getInquirySummarySourceField(): string
    {
        $fields = $this->getInquirySummaryLeadsColumns();
        if (in_array('source', $fields, true)) {
            return 'source';
        }
        if (in_array('xs_source', $fields, true)) {
            return 'xs_source';
        }
        return '';
    }

    /**
     * 获取可用于"返单"过滤的来源字段集合（同时支持 source + xs_source）。
     */
    private function getInquirySummaryRepeatSourceFields(): array
    {
        $fields = $this->getInquirySummaryLeadsColumns();
        $out = [];
        if (in_array('source', $fields, true)) {
            $out[] = 'source';
        }
        if (in_array('xs_source', $fields, true)) {
            $out[] = 'xs_source';
        }
        return $out;
    }

    /**
     * 动态查询"返单"渠道 ID（crm_inquiry.inquiry_name='返单'）。
     */
    private function getInquirySummaryRepeatInquiryIds(): array
    {
        static $cached = null;
        if ($cached !== null) {
            return $cached;
        }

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
        $cached = array_values($normalized);
        return $cached;
    }

    /**
     * 统一应用单字段"排除返单"过滤（source/xs_source 可复用）。
     */
    private function applyInquirySummarySourceExclude($query, string $field, string $alias = '')
    {
        $field = trim($field);
        if ($field === '' || !preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $field)) {
            return $query;
        }

        $column = $field;
        $alias = trim($alias);
        if ($alias !== '' && preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $alias)) {
            $column = $alias . '.' . $field;
        }

        $query->where(function ($q) use ($column) {
            $q->whereNull($column)
                ->whereOrRaw("TRIM(IFNULL({$column}, '')) <> '返单'");
        });

        return $query;
    }

    /**
     * 统一排除"返单"客户（三列统计共用）。
     */
    private function applyInquirySummaryExcludeRepeatLead($query, string $leadAlias = 'l')
    {
        $leadAlias = trim($leadAlias);
        if ($leadAlias === '' || !preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $leadAlias)) {
            $leadAlias = 'l';
        }

        $sourceFields = $this->getInquirySummaryRepeatSourceFields();
        foreach ($sourceFields as $field) {
            $this->applyInquirySummarySourceExclude($query, $field, $leadAlias);
        }

        $columns = $this->getInquirySummaryLeadsColumns();
        $repeatInquiryIds = $this->getInquirySummaryRepeatInquiryIds();
        if (in_array('inquiry_id', $columns, true) && !empty($repeatInquiryIds)) {
            $inquiryColumn = $leadAlias . '.inquiry_id';
            $query->where(function ($q) use ($inquiryColumn, $repeatInquiryIds) {
                $q->whereNull($inquiryColumn)
                    ->whereOr($inquiryColumn, 'not in', $repeatInquiryIds);
            });
        }

        return $query;
    }

    /**
     * 业务询盘汇总三连屏：复用客户列表真实口径基础查询。
     * 公开口径：直接基于 crm_leads 构建，不再继承登录人数据权限。
     */
    private function buildInquirySummaryClientBaseQuery(string $timebucket = '', string $at_time = '', bool $excludeRepeatSource = true, string $month_keys = '')
    {
        $clientBaseQuery = Db::table('crm_leads')->alias('l')
            ->where('l.status', '=', 1);
        $leadColumns = $this->getInquirySummaryLeadsColumns();
        if (in_array('is_delete', $leadColumns, true)) {
            $clientBaseQuery->where('l.is_delete', '=', 0);
        }
        $this->applyMonthShortcutTimeFilterSafe($clientBaseQuery, 'l.at_time', $timebucket, $at_time, $month_keys);
        if ($excludeRepeatSource) {
            $this->applyInquirySummaryExcludeRepeatLead($clientBaseQuery, 'l');
        }

        $finalIdQuerySql = (clone $clientBaseQuery)
            ->leftJoin('crm_contacts c', "c.leads_id = l.id AND c.is_delete = 0 AND c.contact_type IN (1,3)")
            ->field(array_merge([
                'l.id',
                'l.pr_user',
                'l.inquiry_id',
                'l.port_id',
            ], in_array('oper_user', $leadColumns, true) ? ['l.oper_user'] : []))
            ->group('l.id')
            ->buildSql();

        $query = Db::table([$finalIdQuerySql => 'l']);
        return $query;
    }

    /**
     * 团队业绩排行榜：统一组装 rows + summary（页面接口与 Excel 团队汇总 Sheet 共用）。
     * 利润继续 splitOrderProfit 跨团队分摊；订单量/非返单订单量仅按负责人团队计数。
     *
     * @return array{rows: array, summary: array}
     */
    private function collectTeamPerformanceData(string $timebucket = '', string $at_time = '', string $month_keys = ''): array
    {
        $emptySummary = [
            'total_profit' => '0.00',
            'total_money' => '0.00',
            'profit_rate' => '0.00',
            'total_inquiry_count' => 0,
            'total_order_count' => 0,
            'total_non_repeat_order_count' => 0,
            'conversion_rate' => '0.00',
        ];

        $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
        $service = new BusinessPerformanceSplitService();

        $adminRows = Db::table('admin')->field('admin_id,username,team_name')->select();
        $adminMapById = [];
        $adminMapByUsername = [];
        foreach ((array)$adminRows as $adminRow) {
            $adminId = (int)($adminRow['admin_id'] ?? 0);
            $adminName = trim((string)($adminRow['username'] ?? ''));
            if ($adminId > 0) {
                $adminMapById[$adminId] = $adminRow;
            }
            if ($adminName !== '') {
                $adminMapByUsername[$adminName] = $adminRow;
            }
        }

        $teamAgg = [];
        $teamProfitCents = [];
        $teamMoneyCents = [];
        $seenOrderIds = [];

        // 基于稳定主键游标全量分批处理订单（消除 limit(20000) 截断，整型分累计确保利润分摊绝对守恒）
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($timebucket, $at_time, $month_keys) {
                return $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                    ->field('id,order_no,order_time,cname,pr_user,pr_user_id,team_name,money,profit,joint_person,owner_profit_rate,collaborator_profit_rate,source,order_type');
            },
            function (array $batchOrders) use ($service, $adminMapById, $adminMapByUsername, $excludedUsers, &$teamAgg, &$teamProfitCents, &$teamMoneyCents, &$seenOrderIds) {
                foreach ($batchOrders as $order) {
                    $orderArr = (array)$order;
                    $oid = (int)($orderArr['id'] ?? 0);
                    if ($oid > 0) {
                        if (isset($seenOrderIds[$oid])) {
                            continue;
                        }
                        $seenOrderIds[$oid] = true;
                    }

                    // 1) 利润：保持原协同分摊（可跨团队）
                    $splitRows = $service->splitOrderProfit($orderArr, $adminMapById);
                    foreach ($splitRows as $splitRow) {
                        $username = trim((string)($splitRow['username'] ?? ''));
                        if ($username !== '' && in_array($username, $excludedUsers, true)) {
                            continue;
                        }

                        $splitAdminId = (int)($splitRow['admin_id'] ?? 0);
                        $teamName = '';
                        if ($splitAdminId > 0 && isset($adminMapById[$splitAdminId])) {
                            $teamName = trim((string)($adminMapById[$splitAdminId]['team_name'] ?? ''));
                        }
                        if ($teamName === '') {
                            $teamName = trim((string)($splitRow['team_name'] ?? ''));
                        }
                        if ($teamName === '') {
                            $teamName = '未分组';
                        }

                        $this->ensureTeamPerformanceAggBucket($teamAgg, $teamName);
                        $teamProfitCents[$teamName] = (int)($teamProfitCents[$teamName] ?? 0) + BusinessPerformanceSplitService::toCents($splitRow['profit'] ?? 0);
                        $teamMoneyCents[$teamName] = (int)($teamMoneyCents[$teamName] ?? 0) + BusinessPerformanceSplitService::toCents($splitRow['money'] ?? 0);
                    }

                    // 2) 订单量 / 非返单订单量：仅负责人团队，一单一团队，协同不加量
                    $prUser = trim((string)($orderArr['pr_user'] ?? ''));
                    if ($prUser !== '' && in_array($prUser, $excludedUsers, true)) {
                        continue;
                    }

                    $ownerTeam = $this->resolveTeamPerformanceOwnerTeamName($orderArr, $adminMapById, $adminMapByUsername);
                    $this->ensureTeamPerformanceAggBucket($teamAgg, $ownerTeam);
                    $teamAgg[$ownerTeam]['order_count']++;
                    if (!$this->isPerformanceRepeatOrder($orderArr)) {
                        $teamAgg[$ownerTeam]['non_repeat_order_count']++;
                    }
                }
            },
            $this->performanceCursorBatchSize
        );

        foreach ($teamAgg as $tName => &$bucketRef) {
            $bucketRef['profit_raw'] = BusinessPerformanceSplitService::fromCents((int)($teamProfitCents[$tName] ?? 0));
            $bucketRef['total_money_raw'] = BusinessPerformanceSplitService::fromCents((int)($teamMoneyCents[$tName] ?? 0));
        }
        unset($bucketRef);

        // 3) 询盘量：status=1 + pr_user→admin.team_name + at_time OR to_kh_time + 含返单
        $inquiryMap = $this->buildTeamPerformanceInquiryCountMap($timebucket, $at_time, $month_keys, $excludedUsers);
        foreach ($inquiryMap as $teamName => $inquiryCount) {
            $teamName = trim((string)$teamName);
            if ($teamName === '') {
                $teamName = '未分组';
            }
            $this->ensureTeamPerformanceAggBucket($teamAgg, $teamName);
            $teamAgg[$teamName]['inquiry_count'] = (int)$inquiryCount;
        }

        $result = [];
        $sum_profit = 0.0;
        $sum_money = 0.0;
        $sum_inquiry = 0;
        $sum_order = 0;
        $sum_non_repeat = 0;

        foreach ($teamAgg as $agg) {
            $inquiryCount = (int)($agg['inquiry_count'] ?? 0);
            $orderCount = (int)($agg['order_count'] ?? 0);
            $nonRepeatOrderCount = (int)($agg['non_repeat_order_count'] ?? 0);
            $profit = (float)($agg['profit_raw'] ?? 0);
            $money = (float)($agg['total_money_raw'] ?? 0);

            // 禁止展示纯零团队（询盘0 + 订单0 + 利润0）
            if ($inquiryCount === 0 && $orderCount === 0 && abs($profit) < 0.00001) {
                continue;
            }

            $conversionRate = $inquiryCount > 0
                ? round(($nonRepeatOrderCount / $inquiryCount) * 100, 2)
                : 0.0;
            $rate = $money > 0 ? round(($profit / $money) * 100, 2) : 0.0;

            $sum_profit = round($sum_profit + $profit, 2);
            $sum_money = round($sum_money + $money, 2);
            $sum_inquiry += $inquiryCount;
            $sum_order += $orderCount;
            $sum_non_repeat += $nonRepeatOrderCount;

            $result[] = [
                'team_name' => (string)$agg['team_name'],
                'inquiry_count' => $inquiryCount,
                'order_count' => $orderCount,
                'non_repeat_order_count' => $nonRepeatOrderCount,
                'conversion_rate_raw' => $conversionRate,
                'conversion_rate' => number_format($conversionRate, 2),
                'profit_raw' => $profit,
                'profit' => number_format($profit, 2),
                'total_money_raw' => $money,
                'total_money' => number_format($money, 2),
                'profit_rate_raw' => $rate,
                'profit_rate' => number_format($rate, 2),
            ];
        }

        usort($result, function ($a, $b) {
            return ((float)$b['profit_raw']) <=> ((float)$a['profit_raw']);
        });

        $rank = 1;
        foreach ($result as &$item) {
            $item['rank'] = $rank++;
        }
        unset($item);

        if (empty($result)) {
            return [
                'rows' => [],
                'summary' => $emptySummary,
            ];
        }

        $sum_rate = $sum_money > 0 ? round(($sum_profit / $sum_money) * 100, 2) : 0.0;
        $sum_conversion = $sum_inquiry > 0
            ? round(($sum_non_repeat / $sum_inquiry) * 100, 2)
            : 0.0;

        return [
            'rows' => $result,
            'summary' => [
                'total_profit' => number_format($sum_profit, 2),
                'total_money' => number_format($sum_money, 2),
                'profit_rate' => number_format($sum_rate, 2),
                'total_inquiry_count' => $sum_inquiry,
                'total_order_count' => $sum_order,
                'total_non_repeat_order_count' => $sum_non_repeat,
                'conversion_rate' => number_format($sum_conversion, 2),
            ],
        ];
    }

    /**
     * 团队业绩：初始化统一聚合桶。
     */
    private function ensureTeamPerformanceAggBucket(array &$teamAgg, string $teamName): void
    {
        if ($teamName === '') {
            $teamName = '未分组';
        }
        if (!isset($teamAgg[$teamName])) {
            $teamAgg[$teamName] = [
                'team_name' => $teamName,
                'inquiry_count' => 0,
                'order_count' => 0,
                'non_repeat_order_count' => 0,
                'profit_raw' => 0.0,
                'total_money_raw' => 0.0,
            ];
        }
    }

    /**
     * 团队业绩：解析订单负责人所属团队（订单量归属）。
     * 优先 pr_user_id→admin，其次 pr_user→admin，再回退订单快照 team_name，最后「未分组」。
     */
    private function resolveTeamPerformanceOwnerTeamName(array $order, array $adminMapById, array $adminMapByUsername): string
    {
        $teamName = '';
        $prUserId = (int)($order['pr_user_id'] ?? 0);
        if ($prUserId > 0 && isset($adminMapById[$prUserId])) {
            $teamName = trim((string)($adminMapById[$prUserId]['team_name'] ?? ''));
        }
        if ($teamName === '') {
            $prUser = trim((string)($order['pr_user'] ?? ''));
            if ($prUser !== '' && isset($adminMapByUsername[$prUser])) {
                $teamName = trim((string)($adminMapByUsername[$prUser]['team_name'] ?? ''));
            }
        }
        if ($teamName === '') {
            $teamName = trim((string)($order['team_name'] ?? ''));
        }
        if ($teamName === '') {
            $teamName = '未分组';
        }
        return $teamName;
    }

    /**
     * 团队业绩：批量统计各团队询盘量。
     * status=1 + pr_user 非空 + at_time OR to_kh_time + 含返单 + COUNT(*)，不 JOIN contacts。
     *
     * @return array team_name => inquiry_count
     */
    private function buildTeamPerformanceInquiryCountMap(string $timebucket = '', string $at_time = '', string $month_keys = '', array $excludedUsers = []): array
    {
        $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";

        $query = Db::table('crm_leads')->alias('l')
            ->leftJoin('admin a', 'TRIM(l.pr_user) = TRIM(a.username)');
        $query->where('l.status', 1);
        $query->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''");
        $this->applyOrderListInquiryTimeWhere($query, $timebucket, $at_time, $month_keys);
        if (!empty($excludedUsers)) {
            $query->where('l.pr_user', 'not in', $excludedUsers);
        }

        $rows = $query
            ->field($normalizedTeamExpr . ' as team_name, COUNT(*) as inquiry_count')
            ->group($normalizedTeamExpr)
            ->select();

        $map = [];
        foreach ((array)$rows as $row) {
            $teamName = trim((string)($row['team_name'] ?? ''));
            if ($teamName === '') {
                $teamName = '未分组';
            }
            $map[$teamName] = (int)($row['inquiry_count'] ?? 0);
        }
        return $map;
    }

    /**
     * 业务人员业绩表：判断订单是否为返单（成交率分子排除）。
     */
    private function isPerformanceRepeatOrder(array $order): bool
    {
        $orderType = (int)($order['order_type'] ?? 0);
        $source = trim((string)($order['source'] ?? ''));
        return $orderType === 2 || $source === '返单';
    }

    /**
     * 业务人员业绩表：基于已查询订单，按负责人统计非返单订单量（内存聚合，不增加 SQL）。
     */
    private function buildPerformanceNonRepeatOrderCountByUserMap(array $orders): array
    {
        $map = [];
        foreach ($orders as $order) {
            if (!is_array($order) || $this->isPerformanceRepeatOrder($order)) {
                continue;
            }
            $prUser = trim((string)($order['pr_user'] ?? ''));
            if ($prUser === '') {
                continue;
            }
            if (!isset($map[$prUser])) {
                $map[$prUser] = 0;
            }
            $map[$prUser]++;
        }
        return $map;
    }

    /**
     * 业务人员业绩表询盘量：对齐订单列表 totalInquiries 的时间条件（at_time OR to_kh_time）。
     * month_keys 复用现有月份快捷；普通 timebucket/custom 复用订单列表 buildTimeWhere。
     */
    private function applyOrderListInquiryTimeWhere($query, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $monthRanges = $this->parseMonthKeysToRanges($month_keys);
        if (!empty($monthRanges)) {
            $query->where(function ($orQuery) use ($timebucket, $at_time, $month_keys) {
                $orQuery->where(function ($atQuery) use ($timebucket, $at_time, $month_keys) {
                    $this->applyMonthShortcutTimeFilterSafe($atQuery, 'at_time', $timebucket, $at_time, $month_keys);
                });
                $orQuery->whereOr(function ($khQuery) use ($timebucket, $at_time, $month_keys) {
                    $this->applyMonthShortcutTimeFilterSafe($khQuery, 'to_kh_time', $timebucket, $at_time, $month_keys);
                });
            });
            return $query;
        }

        $dateRange = $this->parseCustomDateRange($at_time);
        if (!empty($dateRange)) {
            $timeCondition = $dateRange[0] . ' - ' . $dateRange[1];
        } else {
            $timeCondition = trim($timebucket);
            if ($timeCondition === '' || strtolower($timeCondition) === 'custom') {
                $timeCondition = 'month';
            }
        }

        $timeWhereAt = $this->buildTimeWhere($timeCondition, 'at_time');
        $timeWhereKh = $this->buildTimeWhere($timeCondition, 'to_kh_time');
        $query->where(function ($orQuery) use ($timeWhereAt, $timeWhereKh) {
            $orQuery->where(...$timeWhereAt);
            $orQuery->whereOr(...$timeWhereKh);
        });

        return $query;
    }

    /**
     * 业务人员业绩表：批量统计业务员询盘量（对齐订单列表 totalInquiries 基础口径）。
     * status=1 + pr_user 非空 + at_time OR to_kh_time + 包含返单 + COUNT(*)，不 JOIN contacts。
     */
    private function buildPerformanceInquiryCountByUserMap(string $timebucket = '', string $at_time = '', string $month_keys = '', string $filter_username = ''): array
    {
        $query = Db::table('crm_leads');
        $query->where('status', 1);
        $query->whereRaw("TRIM(IFNULL(pr_user, '')) <> ''");
        $this->applyOrderListInquiryTimeWhere($query, $timebucket, $at_time, $month_keys);
        if ($filter_username !== '') {
            $query->where('pr_user', '=', $filter_username);
        }

        $rows = $query
            ->field("TRIM(pr_user) as username, COUNT(*) as inquiry_count")
            ->group("TRIM(pr_user)")
            ->select();

        $map = [];
        foreach ((array)$rows as $row) {
            $username = trim((string)($row['username'] ?? ''));
            if ($username !== '') {
                $map[$username] = (int)($row['inquiry_count'] ?? 0);
            }
        }
        return $map;
    }

    /**
     * 业务人员业绩表：将询盘量/非返单订单量合并到合法业务员集合（禁止从 inquiryMap 扩容人员）。
     */
    private function mergePerformanceInquiryMetricsIntoAggMap(array &$agg_map, array $inquiryMap, array $nonRepeatMap): void
    {
        foreach ($agg_map as $bucket => &$row) {
            $username = trim((string)($row['username'] ?? $bucket));
            $row['inquiry_count'] = (int)($inquiryMap[$username] ?? 0);
            $row['non_repeat_order_count'] = (int)($nonRepeatMap[$username] ?? 0);
        }
        unset($row);
    }

    /**
     * 需要从「团队询盘汇总」排除的团队名称（第一屏/联动查询均生效）。
     */
    private function getExcludedInquiryTeamNames(): array
    {
        $items = [
            // '测试团队',
        ];

        $items = array_map(function ($v) {
            return trim((string)$v);
        }, $items);
        $items = array_filter($items, function ($v) {
            return $v !== '';
        });
        return array_values(array_unique($items));
    }

    /**
     * 需要从「团队询盘汇总」排除的业务员名称（第二屏/第三屏均生效，并且从第一屏统计口径扣除）。
     */
    private function getExcludedInquiryUsernames(): array
    {
        $items = [
            // '测试账号',
        ];

        $items = array_map(function ($v) {
            return trim((string)$v);
        }, $items);
        $items = array_filter($items, function ($v) {
            return $v !== '';
        });
        return array_values(array_unique($items));
    }

    /**
     * 统一应用团队/业务员排除条件（优先 SQL 层过滤）。
     */
    private function applyInquirySummaryExcludes($query, array $excludedTeams = [], array $excludedUsers = [], string $normalizedTeamExpr = '')
    {
        // 团队/成员排除用于固定业务口径筛选，不依赖当前登录人身份
        if (!empty($excludedTeams)) {
            if ($normalizedTeamExpr !== '') {
                $escaped = array_map(function ($v) {
                    return "'" . addslashes((string)$v) . "'";
                }, $excludedTeams);
                $inSql = implode(',', $escaped);
                $query->whereRaw("({$normalizedTeamExpr}) NOT IN ({$inSql})");
            } else {
                $query->where('a.team_name', 'not in', $excludedTeams);
            }
        }
        if (!empty($excludedUsers)) {
            $query->where('l.pr_user', 'not in', $excludedUsers);
        }
        return $query;
    }

    /**
     * 统一构建"团队来源汇总"数据（第二屏展示 + 导出第5个sheet共用）。
     */
    private function buildInquiryTeamSourceSummaryRows(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = ''): array
    {
        $team_name = trim($team_name);

        $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
        $inquiryNameExpr = "CASE WHEN ci.inquiry_name IS NULL OR TRIM(ci.inquiry_name) = '' THEN '未知来源' WHEN ci.status <> 0 THEN CONCAT(TRIM(ci.inquiry_name), '（已停用）') ELSE TRIM(ci.inquiry_name) END";

        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
        $query = (clone $baseQuery)
            ->leftJoin('admin a', 'l.pr_user = a.username')
            ->leftJoin('crm_inquiry ci', 'l.inquiry_id = ci.id');
        if ($team_name !== '') {
            $query->whereRaw("{$normalizedTeamExpr} = :team_name", ['team_name' => $team_name]);
        }

        $rows = $query
            ->group($normalizedTeamExpr . ',l.inquiry_id,' . $inquiryNameExpr)
            ->field([
                $normalizedTeamExpr . ' as team_name',
                'l.inquiry_id',
                $inquiryNameExpr . ' as inquiry_name',
                'count(*) as yw_num',
            ])
            ->order('team_name asc')
            ->order('yw_num desc')
            ->order('inquiry_name asc')
            ->select();

        $result = [];
        $total = 0;
        $rankByTeam = [];
        foreach ($rows as $row) {
            $teamName = trim((string)($row['team_name'] ?? ''));
            if ($teamName === '') {
                $teamName = '未分组';
            }
            if (!isset($rankByTeam[$teamName])) {
                $rankByTeam[$teamName] = 0;
            }
            $rankByTeam[$teamName]++;

            $count = (int)($row['yw_num'] ?? 0);
            $total += $count;
            $result[] = [
                'team_name' => $teamName,
                'inquiry_id' => (int)($row['inquiry_id'] ?? 0),
                'inquiry_name' => trim((string)($row['inquiry_name'] ?? '')) !== '' ? (string)$row['inquiry_name'] : '未知来源',
                'yw_num' => $count,
                'rank' => $rankByTeam[$teamName],
            ];
        }

        return [
            'rows' => $result,
            'summary' => [
                'team_name' => $team_name,
                'total_count' => $total,
            ],
        ];
    }

    /**
     * 组装导出数据：业务询盘汇总表。
     */
    private function collectInquirySummaryExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = ''): array
    {
        $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";

        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
        $baseJoinAdmin = (clone $baseQuery)->leftJoin('admin a', 'l.pr_user = a.username');

        $teamRowsRaw = (clone $baseJoinAdmin)
            ->group($normalizedTeamExpr)
            ->field($normalizedTeamExpr . ' as team_name,count(*) as yw_num')
            ->order('yw_num desc')
            ->order('team_name asc')
            ->select();
        $teamRows = [];
        foreach ($teamRowsRaw as $idx => $row) {
            $teamRows[] = [
                'rank' => $idx + 1,
                'team_name' => trim((string)($row['team_name'] ?? '')) !== '' ? (string)$row['team_name'] : '未分组',
                'yw_num' => (int)($row['yw_num'] ?? 0),
            ];
        }

        $memberRowsRaw = (clone $baseJoinAdmin)
            ->group($normalizedTeamExpr . ',l.pr_user')
            ->field($normalizedTeamExpr . ' as team_name,l.pr_user as username,count(distinct l.id) as yw_num')
            ->order('team_name asc')
            ->order('yw_num desc')
            ->order('username asc')
            ->select();
        $memberRows = [];
        $memberRankByTeam = [];
        foreach ($memberRowsRaw as $row) {
            $teamName = trim((string)($row['team_name'] ?? ''));
            if ($teamName === '') {
                $teamName = '未分组';
            }
            if (!isset($memberRankByTeam[$teamName])) {
                $memberRankByTeam[$teamName] = 0;
            }
            $memberRankByTeam[$teamName]++;
            $memberRows[] = [
                'team_name' => $teamName,
                'rank' => $memberRankByTeam[$teamName],
                'username' => (string)($row['username'] ?? ''),
                'yw_num' => (int)($row['yw_num'] ?? 0),
            ];
        }

        $channelGroupRows = (clone $baseJoinAdmin)
            ->group($normalizedTeamExpr . ',l.pr_user,l.inquiry_id')
            ->field($normalizedTeamExpr . ' as team_name,l.pr_user as username,l.inquiry_id,count(distinct l.id) as yw_num')
            ->order('team_name asc')
            ->order('username asc')
            ->order('yw_num desc')
            ->order('l.inquiry_id asc')
            ->select();
        $inquiryIds = [];
        foreach ($channelGroupRows as $row) {
            $iid = (int)($row['inquiry_id'] ?? 0);
            if ($iid > 0) {
                $inquiryIds[$iid] = $iid;
            }
        }
        $inquiryMap = [];
        if (!empty($inquiryIds)) {
            $inquiryMap = CrmInquiry::getDisplayNameMapByIds(array_values($inquiryIds));
        }
        $channelRows = [];
        $channelRankByMember = [];
        foreach ($channelGroupRows as $row) {
            $teamName = trim((string)($row['team_name'] ?? ''));
            if ($teamName === '') {
                $teamName = '未分组';
            }
            $username = (string)($row['username'] ?? '');
            $iid = (int)($row['inquiry_id'] ?? 0);
            if ($iid > 0 && !empty($inquiryMap[$iid])) {
                $channelName = (string)$inquiryMap[$iid];
            } elseif ($iid <= 0) {
                $channelName = '未分类';
            } else {
                $channelName = '其他';
            }

            $rankKey = $teamName . '||' . $username;
            if (!isset($channelRankByMember[$rankKey])) {
                $channelRankByMember[$rankKey] = 0;
            }
            $channelRankByMember[$rankKey]++;

            $channelRows[] = [
                'team_name' => $teamName,
                'username' => $username,
                'rank' => $channelRankByMember[$rankKey],
                'channel_name' => $channelName,
                'yw_num' => (int)($row['yw_num'] ?? 0),
            ];
        }

        $leadColumns = $this->getInquirySummaryLeadsColumns();
        $hasKhName = in_array('kh_name', $leadColumns, true);
        $hasAtTime = in_array('at_time', $leadColumns, true);
        $hasToKhTime = in_array('to_kh_time', $leadColumns, true);
        $hasSource = in_array('source', $leadColumns, true);
        $hasXsSource = in_array('xs_source', $leadColumns, true);
        $hasProductName = in_array('product_name', $leadColumns, true);
        $hasMobile = in_array('mobile', $leadColumns, true);
        $hasPhone = in_array('phone', $leadColumns, true);
        $hasTel = in_array('tel', $leadColumns, true);

        $contactSubSql = Db::table('crm_contacts')
            ->where('is_delete', '=', 0)
            ->field("leads_id, GROUP_CONCAT(CONCAT(IFNULL(contact_extra,''),IFNULL(contact_value,'')) SEPARATOR ' / ') as contact_text")
            ->group('leads_id')
            ->buildSql();

        $detailQuery = (clone $baseJoinAdmin)
            ->leftJoin('crm_leads cl', 'cl.id = l.id')
            ->leftJoin('crm_inquiry ci', 'l.inquiry_id = ci.id')
            ->leftJoin('crm_inquiry_port cp', 'l.port_id = cp.id')
            ->leftJoin([$contactSubSql => 'ct'], 'ct.leads_id = l.id');

        if ($hasProductName) {
            $detailQuery->leftJoin('crm_products p', 'cl.product_name = p.id');
        }

        $detailFields = [
            'l.id as lead_id',
            $normalizedTeamExpr . ' as team_name',
            'l.pr_user as username',
            "CASE WHEN ci.inquiry_name IS NULL OR TRIM(ci.inquiry_name) = '' THEN '' WHEN ci.status <> 0 THEN CONCAT(TRIM(ci.inquiry_name), '（已停用）') ELSE TRIM(ci.inquiry_name) END as inquiry_name",
            "CASE WHEN cp.port_name IS NULL OR TRIM(cp.port_name) = '' THEN '' WHEN cp.status <> 0 THEN CONCAT(TRIM(cp.port_name), '（已停用）') ELSE TRIM(cp.port_name) END as port_name",
            "IFNULL(ct.contact_text, '') as contact_text",
            $hasKhName ? 'cl.kh_name as kh_name' : "'' as kh_name",
            $hasAtTime ? 'cl.at_time as at_time' : "'' as at_time",
            $hasToKhTime ? 'cl.to_kh_time as to_kh_time' : "'' as to_kh_time",
            $hasSource ? 'cl.source as source' : "'' as source",
            $hasXsSource ? 'cl.xs_source as xs_source' : "'' as xs_source",
            $hasMobile ? 'cl.mobile as mobile' : "'' as mobile",
            $hasPhone ? 'cl.phone as phone' : "'' as phone",
            $hasTel ? 'cl.tel as tel' : "'' as tel",
        ];
        if ($hasProductName) {
            $detailFields[] = 'cl.product_name as product_raw';
            $detailFields[] = "IFNULL(p.product_name, '') as product_name";
        } else {
            $detailFields[] = "'' as product_raw";
            $detailFields[] = "'' as product_name";
        }

        $rawRowsRaw = $detailQuery
            ->field($detailFields)
            ->order('l.id desc')
            ->select();

        $rawRows = [];
        foreach ($rawRowsRaw as $row) {
            $teamName = trim((string)($row['team_name'] ?? ''));
            if ($teamName === '') {
                $teamName = '未分组';
            }

            $channelName = trim((string)($row['inquiry_name'] ?? ''));
            if ($channelName === '') {
                $channelName = trim((string)($row['source'] ?? ''));
            }
            if ($channelName === '') {
                $channelName = trim((string)($row['xs_source'] ?? ''));
            }
            if ($channelName === '') {
                $channelName = '未分类';
            }

            $contact = trim((string)($row['contact_text'] ?? ''));
            if ($contact === '') {
                $contact = trim((string)($row['mobile'] ?? ''));
            }
            if ($contact === '') {
                $contact = trim((string)($row['phone'] ?? ''));
            }
            if ($contact === '') {
                $contact = trim((string)($row['tel'] ?? ''));
            }

            $productName = trim((string)($row['product_name'] ?? ''));
            if ($productName === '') {
                $productName = trim((string)($row['product_raw'] ?? ''));
            }

            $rawRows[] = [
                'lead_id' => (int)($row['lead_id'] ?? 0),
                'kh_name' => (string)($row['kh_name'] ?? ''),
                'contact_text' => $contact,
                'username' => (string)($row['username'] ?? ''),
                'team_name' => $teamName,
                'channel_name' => $channelName,
                'port_name' => (string)($row['port_name'] ?? ''),
                'product_name' => $productName,
                'at_time' => (string)($row['at_time'] ?? ''),
                'to_kh_time' => (string)($row['to_kh_time'] ?? ''),
            ];
        }

        $teamSourceSummary = $this->buildInquiryTeamSourceSummaryRows($timebucket, $at_time, $month_keys, '');

        return [
            'team_rows' => $teamRows,
            'member_rows' => $memberRows,
            'channel_rows' => $channelRows,
            'raw_rows' => $rawRows,
            'team_source_rows' => $teamSourceSummary['rows'],
        ];
    }

    /**
     * 写入导出 Sheet（首行为表头）。
     */
    private function fillInquirySummaryExportSheet($sheet, array $headers, array $rows): void
    {
        $this->fillExportSheet($sheet, $headers, $rows);
    }

    // =========================================================
    // 运营询盘汇总表
    // =========================================================

    /**
     * 运营询盘汇总表 - 页面入口
     */
    public function operationInquirySummaryTable()
    {
        return $this->fetch('operation_inquiry_summary_table');
    }

    /**
     * 第一屏：按询盘来源汇总。
     */
    public function getOperationInquirySummarySourceData()
    {
        try {
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_src');

            $bucketExpr = 'CASE WHEN l.inquiry_id IS NULL OR l.inquiry_id = 0 OR TRIM(IFNULL(CAST(l.inquiry_id AS CHAR), \'\')) = \'\' THEN 0 ELSE CAST(l.inquiry_id AS UNSIGNED) END';

            $rows = (clone $baseQuery)
                ->field($bucketExpr . ' AS inquiry_bucket, COUNT(*) AS yw_num')
                ->group([$bucketExpr])
                ->order('yw_num', 'desc')
                ->order('inquiry_bucket', 'asc')
                ->select();

            $buckets = [];
            foreach ($rows as $row) {
                $buckets[] = (int)($row['inquiry_bucket'] ?? 0);
            }
            $buckets = array_values(array_unique(array_filter($buckets, function ($v) {
                return $v > 0;
            })));
            $inquiry_map = [];
            if (!empty($buckets)) {
                $inquiry_map = CrmInquiry::getDisplayNameMapByIds($buckets);
            }

            $result = [];
            $total = 0;
            $idx = 0;
            foreach ($rows as $row) {
                $bucket = (int)($row['inquiry_bucket'] ?? 0);
                $count = (int)($row['yw_num'] ?? 0);
                $total += $count;
                if ($bucket <= 0) {
                    $name = '未知来源';
                    $iid = 0;
                } else {
                    $name = $inquiry_map[$bucket] ?? ('ID:' . $bucket);
                    $iid = $bucket;
                }
                $idx++;
                $result[] = [
                    'rank' => $idx,
                    'inquiry_id' => $iid,
                    'inquiry_name' => $name,
                    'yw_num' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => ['total_count' => $total],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OperationInquirySummary] getOperationInquirySummarySourceData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '询盘来源汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0],
            ]);
        }
    }

    /**
     * 解析当前登录人在运营询盘汇总中的端口级权限集合：
     * - 超管 / 非运营管理角色 / 刘彪整 C 端特例：返回 null（不按单端口白名单收口）
     * - 普通运营：返回本人合法端口整型数组
     * - 空范围/停用账号：返回 []（fail-closed）
     */
    private function resolveCurrentOperatorAllowedPortIdsForSummary(): ?array
    {
        $currentAdmin = Admin::getMyInfo();
        $aid = (int)($currentAdmin['admin_id'] ?? session('aid') ?? 0);
        $adminRow = $aid > 0 ? Db::table('admin')->where('admin_id', $aid)->find() : null;
        if (!is_array($adminRow) || empty($adminRow) || (int)($adminRow['is_open'] ?? 0) !== 1) {
            return [];
        }
        $groupId = (int)($adminRow['group_id'] ?? 0);
        $username = trim((string)($adminRow['username'] ?? ''));
        $isSuper = ($aid === 1 || $groupId === 1 || $username === 'admin');
        if ($isSuper || $groupId !== (int)$this->yygid) {
            return null;
        }
        $scope = OperatorInquiryScopeService::resolveScope($adminRow);
        if (($scope['mode'] ?? 'empty') === 'whole_channel') {
            return null;
        }
        if (($scope['mode'] ?? 'empty') === 'channel_ports') {
            $ids = [];
            foreach ((array)($scope['port_ids'] ?? []) as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $ids[$pidInt] = $pidInt;
                }
            }
            return array_values($ids);
        }
        return [];
    }

    /**
     * 第二屏：指定来源下各运营人员询盘数（正确区分渠道唯一询盘总数与多端口人员归属次数）。
     */
    public function getOperationInquirySummaryStaffData()
    {
        try {
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_staff');
            $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiry_id);

            $allowedPortIds = $this->resolveCurrentOperatorAllowedPortIdsForSummary();
            $allowedPortSet = null;
            if ($allowedPortIds !== null) {
                $allowedPortSet = [];
                foreach ($allowedPortIds as $pid) {
                    $allowedPortSet[(int)$pid] = true;
                }
            }

            // 渠道真实唯一询盘总数（按 l.id 去重，严禁将跨运营多端口人员明细直接累加冒充唯一询盘总数）
            $leadRows = (clone $baseQuery)->field('l.id,l.port_id')->select();
            $leadRowsArr = is_array($leadRows)
                ? $leadRows
                : ((is_object($leadRows) && method_exists($leadRows, 'toArray')) ? $leadRows->toArray() : iterator_to_array($leadRows));

            $dedupLeads = [];
            foreach ($leadRowsArr as $lr) {
                $lid = (int)($lr['id'] ?? 0);
                if ($lid > 0 && !isset($dedupLeads[$lid])) {
                    $dedupLeads[$lid] = $lr;
                }
            }
            $uniqueTotalCount = count($dedupLeads);

            // 按当前组织下、运营组、启用、负责当前 inquiry_id 的真实运营账号统计其真实关联询盘数
            $staffRows = $this->fetchOperationStaffRowsForInquirySummary($inquiry_id);
            $allAssignedPortIds = $this->collectAssignedPortIdsForInquiryStaff($staffRows);
            $assignedPortSet = [];
            foreach ($allAssignedPortIds as $pid) {
                $assignedPortSet[(int)$pid] = true;
            }

            $result = [];
            $staffAttributionTotal = 0;
            foreach ((array)$staffRows as $op) {
                $uname = trim((string)($op['username'] ?? ''));
                if ($uname === '') {
                    continue;
                }
                $staffPorts = OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '');
                $staffPortSet = [];
                foreach ($staffPorts as $sp) {
                    if ($allowedPortSet !== null && !isset($allowedPortSet[$sp])) {
                        continue;
                    }
                    $staffPortSet[$sp] = true;
                }

                $cnt = 0;
                if (!empty($staffPortSet)) {
                    foreach ($dedupLeads as $leadRow) {
                        $lPorts = OperatorInquiryScopeService::parseLeadPortIds($leadRow['port_id'] ?? '');
                        foreach ($lPorts as $lp) {
                            if (isset($staffPortSet[$lp])) {
                                $cnt++;
                                break; // 同一询盘命中同一运营人员多个端口时，在该运营人员下只计 1 条唯一询盘
                            }
                        }
                    }
                }
                $staffAttributionTotal += $cnt;
                $result[] = [
                    'username' => $uname,
                    'yw_num' => $cnt,
                    'is_virtual_group' => 0,
                ];
            }

            usort($result, function ($a, $b) {
                if ($a['yw_num'] !== $b['yw_num']) {
                    return $b['yw_num'] <=> $a['yw_num'];
                }
                return strcmp($a['username'], $b['username']);
            });

            // 历史已停用／未分配端口分组：保留空端口、记录缺失端口、已停用端口、未绑定端口及混合端口中的未分配部分
            $unassignedCount = 0;
            foreach ($dedupLeads as $leadRow) {
                if (OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup($leadRow['port_id'] ?? '', $assignedPortSet, $allowedPortSet)) {
                    $unassignedCount++;
                }
            }
            if ($unassignedCount > 0) {
                $result[] = [
                    'username' => self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP,
                    'yw_num' => $unassignedCount,
                    'is_virtual_group' => 1,
                ];
            }

            foreach ($result as $i => &$r) {
                $r['rank'] = $i + 1;
            }
            unset($r);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => [
                    'total_count' => $uniqueTotalCount,
                    'unique_lead_count' => $uniqueTotalCount,
                    'staff_attribution_total' => $staffAttributionTotal,
                    'unassigned_count' => $unassignedCount,
                    'has_multi_attribution' => ($staffAttributionTotal + $unassignedCount) > $uniqueTotalCount,
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OperationInquirySummary] getOperationInquirySummaryStaffData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '运营人员汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0, 'unique_lead_count' => 0, 'staff_attribution_total' => 0],
            ]);
        }
    }

    /**
     * 第三屏：端口询盘明细（严格按当前运营人员端口与当前登录人权限端口交集统计，修复多端口首端口错归问题）。
     */
    public function getOperationInquirySummaryPortData()
    {
        try {
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $username = trim((string)Request::param('username', ''));
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_port');
            $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiry_id);

            $allowedPortIds = $this->resolveCurrentOperatorAllowedPortIdsForSummary();
            $portMetaMap = OperatorInquiryScopeService::fetchPortMetaMap(null);
            $leadScopeQuery = clone $baseQuery;
            $options = [
                'mode' => 'all',
                'allowed_port_ids' => $allowedPortIds,
                'fallback_name' => '未指定端口',
            ];

            if ($username === self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP) {
                $staffRows = $this->fetchOperationStaffRowsForInquirySummary($inquiry_id);
                $allAssignedPortIds = $this->collectAssignedPortIdsForInquiryStaff($staffRows);
                $options['mode'] = 'unassigned';
                $options['assigned_port_ids'] = $allAssignedPortIds;
            } elseif ($username !== '') {
                $op = $this->findOperationStaffForPortSummary($username, $inquiry_id);
                if ($op === null) {
                    return json([
                        'code' => 0,
                        'msg' => '获取成功',
                        'data' => [],
                        'summary' => ['total_count' => 0, 'unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false],
                    ]);
                }

                $staffPortIds = OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '');
                $effectivePortIds = ($allowedPortIds !== null)
                    ? array_values(array_intersect($staffPortIds, $allowedPortIds))
                    : $staffPortIds;
                if (empty($effectivePortIds)) {
                    return json([
                        'code' => 0,
                        'msg' => '获取成功',
                        'data' => [],
                        'summary' => ['total_count' => 0, 'unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false],
                    ]);
                }

                $portWhere = $this->buildLeadPortIntersectAdminPortsWhere($effectivePortIds);
                $leadScopeQuery->whereRaw($portWhere);
                $options['mode'] = 'staff';
                $options['staff_port_ids'] = $effectivePortIds;
            }

            $leadRows = $leadScopeQuery->field('l.id,l.port_id')->select();
            if (is_array($leadRows)) {
                $leadRowsArr = $leadRows;
            } elseif (is_object($leadRows) && method_exists($leadRows, 'toArray')) {
                $leadRowsArr = $leadRows->toArray();
            } else {
                $leadRowsArr = iterator_to_array($leadRows);
            }
            $portSummary = OperatorInquiryScopeService::summarizeLeadPortAttributions($leadRowsArr, $portMetaMap, $options);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $portSummary['data'],
                'summary' => $portSummary['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OperationInquirySummary] getOperationInquirySummaryPortData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '运营端口汇总获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0, 'unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false],
            ]);
        }
    }

    /**
     * 未知来源第三屏：异常原因明细。
     */
    public function getOperationInquiryUnknownSourceDetailData()
    {
        try {
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_unknown');
            $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiry_id);

            $leadsColumns = $this->getInquirySummaryLeadsColumns();
            $selectFields = [
                'src.id AS leads_id',
                'src.pr_user',
                'src.inquiry_id',
                'src.port_id',
            ];
            foreach (['kh_name', 'source_port', 'oper_user'] as $field) {
                if (in_array($field, $leadsColumns, true)) {
                    $selectFields[] = 'src.' . $field;
                }
            }

            $leadRows = (clone $baseQuery)
                ->leftJoin('crm_leads src', 'src.id = l.id')
                ->field($selectFields)
                ->select();

            $reasonDefs = [
                'inquiry_null' => 'inquiry_id 为 NULL',
                'inquiry_empty' => 'inquiry_id 为空字符串',
                'inquiry_zero' => 'inquiry_id 为 0',
                'inquiry_not_exists' => 'inquiry_id 在 crm_inquiry 表中不存在',
                'no_staff' => 'inquiry_id 正常但没有匹配到运营人员',
                'no_port' => 'inquiry_id 正常但没有匹配到运营端口',
                'other' => '其他异常',
            ];
            $groups = [];
            foreach ($reasonDefs as $reasonKey => $reasonType) {
                $groups[$reasonKey] = [
                    'reason_key' => $reasonKey,
                    'reason_type' => $reasonType,
                    'count' => 0,
                    'samples' => [],
                ];
            }

            $inquiryIds = [];
            foreach ($leadRows as $row) {
                $raw = isset($row['inquiry_id']) ? trim((string)$row['inquiry_id']) : '';
                if ($raw === '' || !preg_match('/^-?\d+$/', $raw)) {
                    continue;
                }
                $iid = (int)$raw;
                if ($iid > 0) {
                    $inquiryIds[$iid] = $iid;
                }
            }
            $inquiryIds = array_values($inquiryIds);

            $inquiryExistsMap = [];
            if (!empty($inquiryIds)) {
                $existsIds = Db::table('crm_inquiry')->where('id', 'in', $inquiryIds)->column('id');
                foreach ((array)$existsIds as $eid) {
                    $eid = (int)$eid;
                    if ($eid > 0) {
                        $inquiryExistsMap[$eid] = true;
                    }
                }
            }

            $staffInquiryMap = [];
            $staffRows = Db::table('admin')
                ->where('group_id', '=', $this->yygid)
                ->where('is_open', '=', 1)
                ->field('inquiry_id')
                ->select();
            foreach ((array)$staffRows as $srow) {
                $sid = isset($srow['inquiry_id']) ? (int)$srow['inquiry_id'] : 0;
                if ($sid > 0) {
                    $staffInquiryMap[$sid] = true;
                }
            }

            $portInquiryMap = [];
            $portInquiryIds = Db::table('crm_inquiry_port')->where('inquiry_id', '>', 0)->column('inquiry_id');
            foreach ((array)$portInquiryIds as $pid) {
                $pid = (int)$pid;
                if ($pid > 0) {
                    $portInquiryMap[$pid] = true;
                }
            }

            foreach ($leadRows as $row) {
                $reasonKey = $this->classifyOperationInquiryUnknownReason($row, $inquiryExistsMap, $staffInquiryMap, $portInquiryMap);
                if (!isset($groups[$reasonKey])) {
                    $reasonKey = 'other';
                }
                $groups[$reasonKey]['count']++;
                if (count($groups[$reasonKey]['samples']) < 10) {
                    $groups[$reasonKey]['samples'][] = [
                        'leads_id' => isset($row['leads_id']) ? (int)$row['leads_id'] : 0,
                        'kh_name' => isset($row['kh_name']) ? (string)$row['kh_name'] : '',
                        'pr_user' => isset($row['pr_user']) ? (string)$row['pr_user'] : '',
                        'inquiry_id' => isset($row['inquiry_id']) ? (string)$row['inquiry_id'] : '',
                        'port_id' => isset($row['port_id']) ? (string)$row['port_id'] : '',
                        'source_port' => isset($row['source_port']) ? (string)$row['source_port'] : '',
                        'oper_user' => isset($row['oper_user']) ? (string)$row['oper_user'] : '',
                    ];
                }
            }

            $allSamples = [];
            $sampleIndexMap = [];
            foreach ($reasonDefs as $reasonKey => $reasonType) {
                foreach ($groups[$reasonKey]['samples'] as $sIdx => $sampleRow) {
                    $sampleIndexMap[] = [$reasonKey, $sIdx];
                    $allSamples[] = $sampleRow;
                }
            }
            if (!empty($allSamples)) {
                $maskedSamples = PhonePrivacyService::maskClientList($allSamples);
                foreach ($sampleIndexMap as $flatIdx => $pos) {
                    if (isset($maskedSamples[$flatIdx]['kh_name'])) {
                        $groups[$pos[0]]['samples'][$pos[1]]['kh_name'] = (string)$maskedSamples[$flatIdx]['kh_name'];
                    }
                }
            }

            $data = [];
            $reasonStats = [];
            $total = 0;
            foreach ($reasonDefs as $reasonKey => $reasonType) {
                $group = $groups[$reasonKey];
                $total += (int)$group['count'];
                $reasonStats[] = [
                    'reason_key' => $reasonKey,
                    'reason_type' => $reasonType,
                    'count' => (int)$group['count'],
                ];
                $data[] = $group;
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $data,
                'summary' => ['total_count' => $total],
                'reason_stats' => $reasonStats,
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OperationInquirySummary] getOperationInquiryUnknownSourceDetailData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '未知来源异常明细获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['total_count' => 0],
                'reason_stats' => [],
            ]);
        }
    }

    /**
     * 导出：运营询盘汇总表（多 Sheet）。
     */
    public function exportOperationInquirySummary()
    {
        try {
            if (!$this->isSpreadsheetExportReady()) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $username = trim((string)Request::param('username', ''));

            $exportData = $this->collectOperationInquiryExportData($timebucket, $at_time, $month_keys, $inquiry_id, $username);
            $exportData['raw_rows'] = PhonePrivacyService::maskInquiryExportRows($exportData['raw_rows'] ?? []);
            $totalRows = count($exportData['source_rows']) + count($exportData['staff_rows']) + count($exportData['port_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title' => '来源汇总',
                    'headers' => ['排名', '询盘来源ID', '询盘来源', '询盘数量'],
                    'rows' => $exportData['source_rows'],
                ],
                [
                    'title' => '运营人员汇总',
                    'headers' => ['询盘来源', '排名', '运营人员', '询盘数量'],
                    'rows' => $exportData['staff_rows'],
                ],
                [
                    'title' => '运营端口明细',
                    'headers' => ['询盘来源', '运营人员', '排名', '运营端口', '询盘数量'],
                    'rows' => $exportData['port_rows'],
                ],
                [
                    'title' => '原始客户询盘明细',
                    'headers' => ['客户ID', '客户名称', '手机号/电话', '负责人', '团队', '询盘来源', '运营端口', '录入时间', '转客户时间'],
                    'rows' => $exportData['raw_rows'],
                ],
            ]);

            $this->outputSpreadsheet($spreadsheet, '运营询盘汇总表', 'operation_inquiry_summary');
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OperationInquirySummary] exportOperationInquirySummary failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    // =========================================================
    // 运营询盘汇总表 —— 私有辅助方法
    // =========================================================

    private function parseCsvPortIdsForOperatorInquiry($raw): array
    {
        return OperatorInquiryScopeService::parseLeadPortIds($raw);
    }

    private function fetchOperationStaffRowsForInquirySummary(int $inquiryIdToken): array
    {
        $current_admin = Admin::getMyInfo();
        $q = Db::table('admin')
            ->where($this->getOrgWhere($current_admin['org']))
            ->where('group_id', '=', $this->yygid)
            ->where('is_open', '=', 1);

        if ($inquiryIdToken <= 0) {
            $q->where(function ($sub) {
                $sub->whereNull('inquiry_id')
                    ->whereOr('inquiry_id', '=', '')
                    ->whereOr('inquiry_id', '=', 0);
            });
        } else {
            $q->whereRaw('CAST(inquiry_id AS UNSIGNED) = ?', [$inquiryIdToken]);
        }

        return $q->field('username,port_id,inquiry_id')->order('username')->select();
    }

    private function applyOperatorInquiryLeadsSourceBucket($query, int $inquiryIdToken)
    {
        if ($inquiryIdToken <= 0) {
            $query->whereRaw("(l.inquiry_id IS NULL OR l.inquiry_id = 0 OR TRIM(IFNULL(CAST(l.inquiry_id AS CHAR), '')) = '')");
        } else {
            $query->where('l.inquiry_id', '=', $inquiryIdToken);
        }
        return $query;
    }

    /**
     * 判断 leads.port_id 与运营人员端口配置是否有交集（复用共享多分隔符严格独立端口匹配规则）。
     */
    private function buildLeadPortIntersectAdminPortsWhere(array $adminPortIds): string
    {
        return OperatorInquiryScopeService::buildPortIntersectSqlWhere('l.port_id', $adminPortIds);
    }

    private function getOperationInquiryStaffNameExpr(): string
    {
        $leadColumns = $this->getInquirySummaryLeadsColumns();
        if (in_array('oper_user', $leadColumns, true)) {
            return "IFNULL(NULLIF(TRIM(l.oper_user), ''), '未分配运营')";
        }
        return "IFNULL(NULLIF(TRIM(l.pr_user), ''), '未分配运营')";
    }

    private function findOperationStaffForPortSummary(string $username, int $inquiryIdToken): ?array
    {
        $username = trim($username);
        if ($username === '') {
            return null;
        }
        $current_admin = Admin::getMyInfo();
        $row = Db::table('admin')
            ->where($this->getOrgWhere($current_admin['org']))
            ->where('username', '=', $username)
            ->where('group_id', '=', $this->yygid)
            ->where('is_open', '=', 1)
            ->field('username,port_id,inquiry_id')
            ->find();
        if (empty($row)) {
            return null;
        }
        if ($inquiryIdToken <= 0) {
            $ok = ($row['inquiry_id'] === null || $row['inquiry_id'] === '' || (int)$row['inquiry_id'] === 0);
        } else {
            $ok = ((int)$row['inquiry_id'] === $inquiryIdToken) || ((string)(int)$row['inquiry_id'] === (string)$inquiryIdToken);
        }
        return $ok ? $row : null;
    }

    private function applyRegularOperatorInquiryScope($query, string $alias = 'l', string $tag = 'ds_op_inq')
    {
        $currentAdmin = Admin::getMyInfo();
        $aid = (int)($currentAdmin['admin_id'] ?? session('aid') ?? 0);
        $adminRow = $aid > 0 ? Db::table('admin')->where('admin_id', $aid)->find() : null;
        if (!is_array($adminRow) || empty($adminRow) || (int)($adminRow['is_open'] ?? 0) !== 1) {
            $query->where('1=0');
            return $query;
        }
        $groupId = (int)($adminRow['group_id'] ?? 0);
        $username = trim((string)($adminRow['username'] ?? ''));
        $isSuper = ($aid === 1 || $groupId === 1 || $username === 'admin');
        if ($isSuper || $groupId !== (int)$this->yygid) {
            return $query;
        }
        $scope = OperatorInquiryScopeService::resolveScope($adminRow);
        if (($scope['mode'] ?? 'empty') === 'empty') {
            $query->where('1=0');
            return $query;
        }
        OperatorInquiryScopeService::applyScopeToQuery($query, $scope, $alias, $tag);
        return $query;
    }

    private function collectAssignedPortIdsForInquiryStaff(array $staffRows): array
    {
        $all = [];
        foreach ($staffRows as $op) {
            $ports = $this->parseCsvPortIdsForOperatorInquiry($op['port_id'] ?? '');
            foreach ($ports as $pid) {
                $all[$pid] = $pid;
            }
        }
        return array_values($all);
    }

    private function applyOperationInquiryUnassignedPortWhere($query, array $allAssignedPortIds)
    {
        if (empty($allAssignedPortIds)) {
            return $query;
        }
        $assignedWhere = $this->buildLeadPortIntersectAdminPortsWhere($allAssignedPortIds);
        $query->whereRaw("(l.port_id IS NULL OR TRIM(l.port_id) = '' OR NOT ({$assignedWhere}))");
        return $query;
    }

    private function getInquiryPortNameMapForSummary(int $inquiryId): array
    {
        if ($inquiryId <= 0) {
            return [];
        }
        $rows = Db::table('crm_inquiry_port')
            ->where('inquiry_id', '=', $inquiryId)
            ->field('id,port_name,status')
            ->select();
        $map = [];
        foreach ($rows as $row) {
            $pid = (int)($row['id'] ?? 0);
            if ($pid <= 0) {
                continue;
            }
            $name = trim((string)($row['port_name'] ?? ''));
            if ($name === '') {
                $name = 'ID:' . $pid;
            }
            if ((int)($row['status'] ?? 0) !== 0 && mb_strpos($name, '已停用') === false) {
                $name .= '（已停用）';
            }
            $map[$pid] = $name;
        }
        return $map;
    }

    private function buildOperationInquiryPortSummaryFromLeadRows(array $leadRows, array $validPortMap, string $fallbackName = '未分配端口', array $extraOptions = []): array
    {
        $portMetaMap = [];
        foreach ($validPortMap as $pid => $val) {
            $pidInt = (int)$pid;
            if ($pidInt <= 0) {
                continue;
            }
            if (is_array($val)) {
                $portMetaMap[$pidInt] = $val;
            } else {
                $portMetaMap[$pidInt] = [
                    'id' => $pidInt,
                    'inquiry_id' => 0,
                    'port_name' => (string)$val,
                    'status' => 0,
                ];
            }
        }
        $options = array_merge(['mode' => 'all', 'fallback_name' => $fallbackName], $extraOptions);
        return OperatorInquiryScopeService::summarizeLeadPortAttributions($leadRows, $portMetaMap, $options);
    }

    private function resolveOperationInquiryNameById(int $inquiryId): string
    {
        if ($inquiryId <= 0) {
            return '未知来源';
        }
        $row = Db::table('crm_inquiry')->where('id', '=', $inquiryId)->field('inquiry_name,status')->find();
        $name = trim((string)($row['inquiry_name'] ?? ''));
        if ($name === '') {
            return '来源ID:' . $inquiryId;
        }
        if ((int)($row['status'] ?? 0) !== 0 && mb_strpos($name, '已停用') === false) {
            $name .= '（已停用）';
        }
        return $name;
    }

    /**
     * 按询盘来源 ID 映射当前组织内所有启用运营人员已分配的端口集合（用于虚拟历史分组精确判定）。
     *
     * @param int $inquiryId >0 时仅加载该来源；<=0 时加载全组织全部运营人员
     * @return array<int, array<int, bool>>
     */
    private function buildAssignedPortSetByInquiryMap(int $inquiryId): array
    {
        $map = [];
        if ($inquiryId > 0) {
            $staffRows = $this->fetchOperationStaffRowsForInquirySummary($inquiryId);
            $set = [];
            foreach ($this->collectAssignedPortIdsForInquiryStaff($staffRows) as $pid) {
                $set[(int)$pid] = true;
            }
            $map[$inquiryId] = $set;
            return $map;
        }
        $currentAdmin = Admin::getMyInfo();
        $rows = Db::table('admin')
            ->where($this->getOrgWhere($currentAdmin['org'] ?? ''))
            ->where('group_id', '=', $this->yygid)
            ->where('is_open', '=', 1)
            ->field('inquiry_id,port_id')
            ->select();
        foreach ((array)$rows as $op) {
            $iid = (int)($op['inquiry_id'] ?? 0);
            if ($iid <= 0) {
                continue;
            }
            foreach (OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '') as $pid) {
                $map[$iid][$pid] = true;
            }
        }
        return $map;
    }

    /**
     * 按已确定且已去重的 crm_leads.id 批次水合 Sheet4 原始明细行：
     * - 绝不通过 LEFT JOIN admin / crm_contacts 造成关联表行膨胀重复
     * - 端口展示严格遵守当前登录人 $allowedPortSet 权限边界
     *
     * @param int[]                 $batchIds
     * @param array                 $portMetaMap
     * @param array<int, bool>|null $allowedPortSet
     * @param array<string, string> $adminTeamMap
     * @param array<int, string>    $inquiryDisplayMap
     * @return array
     */
    private function hydrateOperationInquiryRawDetailRowsByIds(
        array $batchIds,
        array $portMetaMap,
        ?array $allowedPortSet,
        array &$adminTeamMap,
        array &$inquiryDisplayMap
    ): array {
        if (empty($batchIds)) {
            return [];
        }
        $leadRows = Db::table('crm_leads')
            ->where('id', 'in', $batchIds)
            ->field('id,kh_name,pr_user,inquiry_id,port_id,at_time,to_kh_time')
            ->select();
        $leadById = [];
        $missingInquiryIds = [];
        foreach ((array)$leadRows as $lr) {
            $lid = (int)($lr['id'] ?? 0);
            if ($lid <= 0) {
                continue;
            }
            $leadById[$lid] = $lr;
            $iid = (int)($lr['inquiry_id'] ?? 0);
            if ($iid > 0 && !isset($inquiryDisplayMap[$iid])) {
                $missingInquiryIds[$iid] = $iid;
            }
        }
        if (!empty($missingInquiryIds)) {
            $fetchedNames = CrmInquiry::getDisplayNameMapByIds(array_values($missingInquiryIds));
            foreach ($missingInquiryIds as $iid) {
                $inquiryDisplayMap[$iid] = (string)($fetchedNames[$iid] ?? '未知来源');
            }
        }
        $contactRows = Db::table('crm_contacts')
            ->where('is_delete', '=', 0)
            ->where('leads_id', 'in', $batchIds)
            ->field("leads_id, GROUP_CONCAT(CONCAT(IFNULL(contact_extra,''),IFNULL(contact_value,'')) SEPARATOR ' / ') as contact_text")
            ->group('leads_id')
            ->select();
        $contactByLeadId = [];
        foreach ((array)$contactRows as $cr) {
            $contactByLeadId[(int)($cr['leads_id'] ?? 0)] = (string)($cr['contact_text'] ?? '');
        }

        $out = [];
        foreach ($batchIds as $lid) {
            if (!isset($leadById[$lid])) {
                continue;
            }
            $row = $leadById[$lid];
            $prUser = (string)($row['pr_user'] ?? '');
            $teamName = '未分组';
            if ($prUser !== '' && isset($adminTeamMap[$prUser]) && $adminTeamMap[$prUser] !== '') {
                $teamName = $adminTeamMap[$prUser];
            }
            $iid = (int)($row['inquiry_id'] ?? 0);
            $inquiryName = $iid > 0 ? (string)($inquiryDisplayMap[$iid] ?? '未知来源') : '未知来源';
            $out[] = [
                $lid,
                (string)($row['kh_name'] ?? ''),
                (string)($contactByLeadId[$lid] ?? ''),
                $prUser,
                $teamName,
                $inquiryName,
                OperatorInquiryScopeService::formatLeadMultiPortDisplay($row['port_id'] ?? '', $portMetaMap, $allowedPortSet),
                (string)($row['at_time'] ?? ''),
                (string)($row['to_kh_time'] ?? ''),
            ];
        }
        return $out;
    }

    private function collectOperationInquiryExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', int $inquiry_id = 0, string $username = ''): array
    {
        $maxRawRows = max(1, (int)$this->exportMaxRawDetailRows);
        $batchSize = max(1, (int)$this->operationExportBatchSize);
        $limitMsg = '当前查询范围内的明细数量超过单次同步Excel导出安全上限（' . $maxRawRows . '条），请缩小时间范围或按照来源、人员分批导出。';

        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_exp');
        if ($inquiry_id > 0) {
            $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiry_id);
        }

        $allowedPortIds = $this->resolveCurrentOperatorAllowedPortIdsForSummary();
        $allowedPortSet = null;
        if ($allowedPortIds !== null) {
            $allowedPortSet = [];
            foreach ($allowedPortIds as $pid) {
                $allowedPortSet[(int)$pid] = true;
            }
        }

        // 先按最终原始明细口径完成轻量数量预检 / 虚拟分组游标预扫，避免大查询先全量 select 占满内存
        $rawCandidateBaseQuery = clone $baseQuery;
        $filterVirtualUnassigned = false;
        $assignedPortsByInquiry = [];
        $rawImpossible = false;
        $precheckCount = 0;
        $virtualMatchedIds = [];

        if ($username === self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP) {
            $filterVirtualUnassigned = true;
            $assignedPortsByInquiry = $this->buildAssignedPortSetByInquiryMap($inquiry_id);
            $cursorUpper = (int)(clone $rawCandidateBaseQuery)->max('l.id');
            $seenCandidateIds = [];
            while ($cursorUpper > 0) {
                $batch = (clone $rawCandidateBaseQuery)
                    ->where('l.id', '<=', $cursorUpper)
                    ->field('l.id,l.inquiry_id,l.port_id')
                    ->order('l.id', 'desc')
                    ->limit($batchSize)
                    ->select();
                $batchArr = is_array($batch)
                    ? $batch
                    : ((is_object($batch) && method_exists($batch, 'toArray')) ? $batch->toArray() : iterator_to_array($batch));
                if (empty($batchArr)) {
                    break;
                }
                $minIdInBatch = null;
                foreach ($batchArr as $cand) {
                    $lid = (int)($cand['id'] ?? 0);
                    if ($lid <= 0) {
                        continue;
                    }
                    if ($minIdInBatch === null || $lid < $minIdInBatch) {
                        $minIdInBatch = $lid;
                    }
                    if (isset($seenCandidateIds[$lid])) {
                        continue;
                    }
                    $seenCandidateIds[$lid] = true;
                    $iid = (int)($cand['inquiry_id'] ?? 0);
                    $assignedSet = ($iid > 0 && isset($assignedPortsByInquiry[$iid])) ? $assignedPortsByInquiry[$iid] : [];
                    $matched = ($iid <= 0)
                        ? ($allowedPortSet === null)
                        : OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup($cand['port_id'] ?? '', $assignedSet, $allowedPortSet);
                    if ($matched) {
                        if (count($virtualMatchedIds) >= $maxRawRows) {
                            throw new \RuntimeException($limitMsg);
                        }
                        $virtualMatchedIds[] = $lid;
                    }
                }
                if ($minIdInBatch === null || count($batchArr) < $batchSize || $minIdInBatch <= 1) {
                    break;
                }
                $cursorUpper = $minIdInBatch - 1;
            }
            $precheckCount = count($virtualMatchedIds);
        } elseif ($username !== '') {
            // 导出与页面保持一致：按“运营账号配置端口 ∩ 当前登录人权限端口”过滤
            $op = $this->findOperationStaffForPortSummary($username, $inquiry_id);
            if ($op === null) {
                $rawImpossible = true;
            } else {
                $portIds = OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '');
                if ($allowedPortIds !== null) {
                    $portIds = array_values(array_intersect($portIds, $allowedPortIds));
                }
                if (empty($portIds)) {
                    $rawImpossible = true;
                } else {
                    $rawCandidateBaseQuery->whereRaw($this->buildLeadPortIntersectAdminPortsWhere($portIds));
                }
            }
            if (!$rawImpossible) {
                $precheckCount = (int)(clone $rawCandidateBaseQuery)->count('DISTINCT l.id');
                if ($precheckCount > $maxRawRows) {
                    throw new \RuntimeException($limitMsg);
                }
            }
        } else {
            $precheckCount = (int)(clone $rawCandidateBaseQuery)->count('DISTINCT l.id');
            if ($precheckCount > $maxRawRows) {
                throw new \RuntimeException($limitMsg);
            }
        }

        $portMetaMap = OperatorInquiryScopeService::fetchPortMetaMap(null);

        $sourceRowsRaw = (clone $baseQuery)
            ->field("CASE WHEN l.inquiry_id IS NULL OR l.inquiry_id = 0 OR TRIM(IFNULL(CAST(l.inquiry_id AS CHAR), '')) = '' THEN 0 ELSE CAST(l.inquiry_id AS UNSIGNED) END AS inquiry_bucket, COUNT(DISTINCT l.id) AS yw_num")
            ->group("CASE WHEN l.inquiry_id IS NULL OR l.inquiry_id = 0 OR TRIM(IFNULL(CAST(l.inquiry_id AS CHAR), '')) = '' THEN 0 ELSE CAST(l.inquiry_id AS UNSIGNED) END")
            ->order('yw_num', 'desc')
            ->order('inquiry_bucket', 'asc')
            ->select();
        $bucketIds = [];
        foreach ((array)$sourceRowsRaw as $row) {
            $iid = (int)($row['inquiry_bucket'] ?? 0);
            if ($iid > 0) {
                $bucketIds[$iid] = $iid;
            }
        }
        $inquiryMap = [];
        if (!empty($bucketIds)) {
            $inquiryMap = CrmInquiry::getDisplayNameMapByIds(array_values($bucketIds));
        }
        $sourceRows = [];
        foreach ((array)$sourceRowsRaw as $idx => $row) {
            $iid = (int)($row['inquiry_bucket'] ?? 0);
            $sourceRows[] = [
                $idx + 1,
                $iid,
                $iid > 0 ? (string)($inquiryMap[$iid] ?? ('ID:' . $iid)) : '未知来源',
                (int)($row['yw_num'] ?? 0),
            ];
        }

        $sourceNameMap = [];
        foreach ($sourceRows as $sr) {
            $sourceNameMap[(int)$sr[1]] = (string)$sr[2];
        }
        if ($inquiry_id > 0 && !isset($sourceNameMap[$inquiry_id])) {
            $sourceNameMap[$inquiry_id] = $this->resolveOperationInquiryNameById($inquiry_id);
        }

        $staffRows = [];
        $portRows = [];
        if ($inquiry_id > 0) {
            $staffRes = $this->collectOperationStaffRowsForExport($inquiry_id, $timebucket, $at_time, $month_keys, $username);
            $staffRows = $staffRes['staff_rows'];
            $portRows = $this->collectOperationPortRowsForExport($inquiry_id, $timebucket, $at_time, $month_keys, $username, $sourceNameMap[$inquiry_id] ?? '未知来源');
        } else {
            foreach ($sourceNameMap as $iid => $name) {
                $staffRes = $this->collectOperationStaffRowsForExport((int)$iid, $timebucket, $at_time, $month_keys, $username);
                foreach ($staffRes['staff_rows'] as $srow) {
                    $staffRows[] = $srow;
                }
                $portPartRows = $this->collectOperationPortRowsForExport((int)$iid, $timebucket, $at_time, $month_keys, $username, $name);
                foreach ($portPartRows as $prow) {
                    $portRows[] = $prow;
                }
            }
        }

        $rawRows = [];
        if (!$rawImpossible && $precheckCount > 0) {
            $adminTeamMap = [];
            $adminRows = Db::table('admin')->field('username,team_name')->select();
            foreach ((array)$adminRows as $ar) {
                $uname = trim((string)($ar['username'] ?? ''));
                if ($uname !== '' && !isset($adminTeamMap[$uname])) {
                    $tname = trim((string)($ar['team_name'] ?? ''));
                    $adminTeamMap[$uname] = $tname !== '' ? $tname : '未分组';
                }
            }
            $inquiryDisplayMap = $inquiryMap;

            if ($filterVirtualUnassigned) {
                foreach (array_chunk($virtualMatchedIds, $batchSize) as $chunkIds) {
                    $hydrated = $this->hydrateOperationInquiryRawDetailRowsByIds($chunkIds, $portMetaMap, $allowedPortSet, $adminTeamMap, $inquiryDisplayMap);
                    foreach ($hydrated as $hRow) {
                        if (count($rawRows) >= $maxRawRows) {
                            throw new \RuntimeException($limitMsg);
                        }
                        $rawRows[] = $hRow;
                    }
                }
            } else {
                $cursorUpper = (int)(clone $rawCandidateBaseQuery)->max('l.id');
                $seenRawIds = [];
                while ($cursorUpper > 0) {
                    $idRows = (clone $rawCandidateBaseQuery)
                        ->where('l.id', '<=', $cursorUpper)
                        ->field('l.id')
                        ->order('l.id', 'desc')
                        ->limit($batchSize)
                        ->select();
                    $idRowsArr = is_array($idRows)
                        ? $idRows
                        : ((is_object($idRows) && method_exists($idRows, 'toArray')) ? $idRows->toArray() : iterator_to_array($idRows));
                    if (empty($idRowsArr)) {
                        break;
                    }
                    $batchIds = [];
                    $minIdInBatch = null;
                    foreach ($idRowsArr as $ir) {
                        $lid = (int)($ir['id'] ?? 0);
                        if ($lid <= 0) {
                            continue;
                        }
                        if ($minIdInBatch === null || $lid < $minIdInBatch) {
                            $minIdInBatch = $lid;
                        }
                        if (isset($seenRawIds[$lid])) {
                            continue;
                        }
                        $seenRawIds[$lid] = true;
                        $batchIds[] = $lid;
                    }
                    if (!empty($batchIds)) {
                        if (count($rawRows) + count($batchIds) > $maxRawRows) {
                            throw new \RuntimeException($limitMsg);
                        }
                        $hydrated = $this->hydrateOperationInquiryRawDetailRowsByIds($batchIds, $portMetaMap, $allowedPortSet, $adminTeamMap, $inquiryDisplayMap);
                        foreach ($hydrated as $hRow) {
                            if (count($rawRows) >= $maxRawRows) {
                                throw new \RuntimeException($limitMsg);
                            }
                            $rawRows[] = $hRow;
                        }
                    }
                    if ($minIdInBatch === null || count($idRowsArr) < $batchSize || $minIdInBatch <= 1) {
                        break;
                    }
                    $cursorUpper = $minIdInBatch - 1;
                }
            }
        }

        return [
            'source_rows' => $sourceRows,
            'staff_rows' => $staffRows,
            'port_rows' => $portRows,
            'raw_rows' => $rawRows,
        ];
    }

    private function collectOperationStaffRowsForExport(int $inquiryId, string $timebucket = '', string $at_time = '', string $month_keys = '', string $username = ''): array
    {
        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_exp_staff');
        $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiryId);

        $allowedPortIds = $this->resolveCurrentOperatorAllowedPortIdsForSummary();
        $allowedPortSet = null;
        if ($allowedPortIds !== null) {
            $allowedPortSet = [];
            foreach ($allowedPortIds as $pid) {
                $allowedPortSet[(int)$pid] = true;
            }
        }

        $leadRows = (clone $baseQuery)->field('l.id,l.port_id')->select();
        $leadRowsArr = is_array($leadRows)
            ? $leadRows
            : ((is_object($leadRows) && method_exists($leadRows, 'toArray')) ? $leadRows->toArray() : iterator_to_array($leadRows));
        $dedupLeads = [];
        foreach ($leadRowsArr as $lr) {
            $lid = (int)($lr['id'] ?? 0);
            if ($lid > 0 && !isset($dedupLeads[$lid])) {
                $dedupLeads[$lid] = $lr;
            }
        }

        $staffRowsRaw = $this->fetchOperationStaffRowsForInquirySummary($inquiryId);
        $allAssignedPortIds = $this->collectAssignedPortIdsForInquiryStaff($staffRowsRaw);
        $assignedPortSet = [];
        foreach ($allAssignedPortIds as $pid) {
            $assignedPortSet[(int)$pid] = true;
        }
        $sourceName = $this->resolveOperationInquiryNameById($inquiryId);
        $rows = [];
        foreach ((array)$staffRowsRaw as $row) {
            $uname = trim((string)($row['username'] ?? ''));
            if ($uname === '') {
                continue;
            }
            if ($username !== '' && $uname !== $username) {
                continue;
            }
            $ports = OperatorInquiryScopeService::parseLeadPortIds($row['port_id'] ?? '');
            $staffPortSet = [];
            foreach ($ports as $sp) {
                if ($allowedPortSet !== null && !isset($allowedPortSet[$sp])) {
                    continue;
                }
                $staffPortSet[$sp] = true;
            }
            $cnt = 0;
            if (!empty($staffPortSet)) {
                foreach ($dedupLeads as $leadRow) {
                    $lPorts = OperatorInquiryScopeService::parseLeadPortIds($leadRow['port_id'] ?? '');
                    foreach ($lPorts as $lp) {
                        if (isset($staffPortSet[$lp])) {
                            $cnt++;
                            break;
                        }
                    }
                }
            }
            $rows[] = [
                'source_name' => $sourceName,
                'username' => $uname,
                'yw_num' => $cnt,
            ];
        }
        usort($rows, function ($a, $b) {
            if ((int)$a['yw_num'] !== (int)$b['yw_num']) {
                return (int)$b['yw_num'] <=> (int)$a['yw_num'];
            }
            return strcmp((string)$a['username'], (string)$b['username']);
        });

        if ($username === '' || $username === self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP) {
            $unassignedCount = 0;
            foreach ($dedupLeads as $leadRow) {
                if (OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup($leadRow['port_id'] ?? '', $assignedPortSet, $allowedPortSet)) {
                    $unassignedCount++;
                }
            }
            if ($unassignedCount > 0) {
                $rows[] = [
                    'source_name' => $sourceName,
                    'username' => self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP,
                    'yw_num' => $unassignedCount,
                ];
            }
        }

        $out = [];
        foreach ($rows as $idx => $row) {
            $out[] = [
                (string)$row['source_name'],
                $idx + 1,
                (string)$row['username'],
                (int)$row['yw_num'],
            ];
        }
        return ['staff_rows' => $out];
    }

    private function collectOperationPortRowsForExport(int $inquiryId, string $timebucket = '', string $at_time = '', string $month_keys = '', string $username = '', string $sourceName = ''): array
    {
        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'ds_op_exp_port');
        $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiryId);

        $allowedPortIds = $this->resolveCurrentOperatorAllowedPortIdsForSummary();
        $portMetaMap = OperatorInquiryScopeService::fetchPortMetaMap(null);
        $leadScopeQuery = clone $baseQuery;
        $displayUsername = '';
        $options = [
            'mode' => 'all',
            'allowed_port_ids' => $allowedPortIds,
            'fallback_name' => '未指定端口',
        ];

        if ($username === self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP) {
            $displayUsername = self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP;
            $staffRowsRaw = $this->fetchOperationStaffRowsForInquirySummary($inquiryId);
            $allAssignedPortIds = $this->collectAssignedPortIdsForInquiryStaff($staffRowsRaw);
            $options['mode'] = 'unassigned';
            $options['assigned_port_ids'] = $allAssignedPortIds;
        } elseif ($username !== '') {
            $op = $this->findOperationStaffForPortSummary($username, $inquiryId);
            if ($op === null) {
                return [];
            }
            $displayUsername = $username;
            $staffPortIds = OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '');
            $effectivePortIds = ($allowedPortIds !== null)
                ? array_values(array_intersect($staffPortIds, $allowedPortIds))
                : $staffPortIds;
            if (empty($effectivePortIds)) {
                return [];
            }
            $portWhere = $this->buildLeadPortIntersectAdminPortsWhere($effectivePortIds);
            $leadScopeQuery->whereRaw($portWhere);
            $options['mode'] = 'staff';
            $options['staff_port_ids'] = $effectivePortIds;
        }

        $leadRows = $leadScopeQuery->field('l.id,l.port_id')->select();
        $leadRowsArr = is_array($leadRows)
            ? $leadRows
            : ((is_object($leadRows) && method_exists($leadRows, 'toArray')) ? $leadRows->toArray() : iterator_to_array($leadRows));
        $summary = OperatorInquiryScopeService::summarizeLeadPortAttributions($leadRowsArr, $portMetaMap, $options);

        $rows = [];
        foreach ((array)($summary['data'] ?? []) as $row) {
            $rows[] = [
                (string)$sourceName,
                (string)$displayUsername,
                (int)($row['rank'] ?? 0),
                (string)($row['port_name'] ?? ''),
                (int)($row['yw_num'] ?? 0),
            ];
        }
        return $rows;
    }

    private function classifyOperationInquiryUnknownReason(array $leadRow, array $inquiryExistsMap, array $staffInquiryMap, array $portInquiryMap): string
    {
        if (!array_key_exists('inquiry_id', $leadRow) || $leadRow['inquiry_id'] === null) {
            return 'inquiry_null';
        }

        $rawStr = trim((string)$leadRow['inquiry_id']);
        if ($rawStr === '') {
            return 'inquiry_empty';
        }

        if (preg_match('/^-?\d+$/', $rawStr)) {
            $iid = (int)$rawStr;
            if ($iid === 0) {
                return 'inquiry_zero';
            }
            if ($iid > 0) {
                if (empty($inquiryExistsMap[$iid])) {
                    return 'inquiry_not_exists';
                }
                if (empty($staffInquiryMap[$iid])) {
                    return 'no_staff';
                }
                if (empty($portInquiryMap[$iid])) {
                    return 'no_port';
                }
            }
        }

        return 'other';
    }

    /**
     * 组装导出数据：业务人员业绩表。
     */
    private function collectBusinessPerformanceExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $username = ''): array
    {
        // 导出口径与页面口径一致：复用同一套公开 where 条件
        $where = $this->buildOrderListAlignedOrderWhere($timebucket, $at_time, $username, $month_keys);
        $service = new BusinessPerformanceSplitService();

        $adminRows = Db::table('admin')->field('admin_id,username,team_name')->select();
        $adminMapById = [];
        $adminMapByUsername = [];
        foreach ((array)$adminRows as $adminRow) {
            $adminId = (int)($adminRow['admin_id'] ?? 0);
            $adminName = trim((string)($adminRow['username'] ?? ''));
            if ($adminId > 0) {
                $adminMapById[$adminId] = $adminRow;
            }
            if ($adminName !== '') {
                $adminMapByUsername[$adminName] = $adminRow;
            }
        }

        // 业务人员业绩表展示排除名单（仅影响统计展示，不影响权限），统一由 Common.php 维护
        $excludeMap = $this->getPerformanceExcludeUsernameMap();

        $perfState = $service->createPerformanceAccumulator();
        $nonRepeatMap = [];
        $visibleOrdersForRaw = [];
        $seenRawIds = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($where) {
                $q = Db::table('crm_client_order');
                $this->applyPerformanceWhereToQuery($q, $where);
                return $q->field('id,order_no,order_time,cname,pr_user,pr_user_id,team_name,money,profit,check_status,joint_person,owner_profit_rate,collaborator_profit_rate,source,order_type');
            },
            function (array $batchOrders) use ($service, &$perfState, &$nonRepeatMap, &$visibleOrdersForRaw, &$seenRawIds, $adminMapById, $excludeMap) {
                foreach ($batchOrders as $ord) {
                    $ordArr = (array)$ord;
                    $oid = (int)($ordArr['id'] ?? 0);
                    if ($oid > 0 && isset($seenRawIds[$oid])) {
                        continue;
                    }
                    if ($oid > 0) {
                        $seenRawIds[$oid] = true;
                    }
                    $service->accumulateOrderPerformance($perfState, $ordArr, $adminMapById);
                    if (!$this->isPerformanceRepeatOrder($ordArr)) {
                        $u = trim((string)($ordArr['pr_user'] ?? ''));
                        if ($u !== '') {
                            $nonRepeatMap[$u] = (int)($nonRepeatMap[$u] ?? 0) + 1;
                        }
                    }

                    $splitParts = $service->splitOrderProfit($ordArr, $adminMapById);
                    $hasVisibleParticipant = false;
                    foreach ($splitParts as $part) {
                        $pName = trim((string)($part['username'] ?? ''));
                        if ($pName !== '' && !isset($excludeMap[$pName])) {
                            $hasVisibleParticipant = true;
                            break;
                        }
                    }
                    if ($hasVisibleParticipant) {
                        if (count($visibleOrdersForRaw) >= self::EXPORT_MAX_RAW_DETAIL_ROWS) {
                            throw new \RuntimeException('当前筛选条件命中原始订单明细超过单次同步 Excel 导出安全上限（' . self::EXPORT_MAX_RAW_DETAIL_ROWS . '条），为避免导出统计不完整，请缩小时间范围或按业务员分批导出。');
                        }
                        $visibleOrdersForRaw[] = $ordArr;
                    }
                }
            },
            $this->performanceCursorBatchSize
        );
        usort($visibleOrdersForRaw, function ($a, $b) {
            $tCmp = strcmp((string)($b['order_time'] ?? ''), (string)($a['order_time'] ?? ''));
            if ($tCmp !== 0) {
                return $tCmp;
            }
            return ((int)($b['id'] ?? 0)) <=> ((int)($a['id'] ?? 0));
        });

        $aggregate = $service->finalizePerformanceAccumulator($perfState);
        $aggMap = $aggregate['agg_map'];

        $inquiryMap = $this->buildPerformanceInquiryCountByUserMap($timebucket, $at_time, $month_keys, $username);

        $businessUsersQuery = Db::table('admin')
            ->where('group_id', 'in', [$this->ywgid, $this->ywzgid, $this->pdgid, 14])
            ->where('is_open', '=', 1)
            ->where('username', '<>', '')
            ->whereNotNull('username');
        if ($username !== '') {
            $businessUsersQuery->where('username', '=', $username);
        }
        $businessUsers = $businessUsersQuery
            ->field('username')
            ->select();

        foreach ((array)$businessUsers as $u) {
            $un = trim((string)($u['username'] ?? ''));
            if ($un === '' || isset($aggMap[$un])) {
                continue;
            }
            $aggMap[$un] = [
                'username' => $un,
                'order_count' => 0,
                'total_profit' => 0.0,
                'total_money' => 0.0,
                'snap_team_name' => '',
            ];
        }

        $this->mergePerformanceInquiryMetricsIntoAggMap($aggMap, $inquiryMap, $nonRepeatMap);

        $rows = [];
        foreach ($aggMap as $bucket => $row) {
            $displayUsername = trim((string)($row['username'] ?? ''));
            if ($displayUsername !== '' && isset($excludeMap[$displayUsername])) {
                continue;
            }
            $totalProfit = (float)($row['total_profit'] ?? 0);
            $totalMoney = (float)($row['total_money'] ?? 0);
            $rate = $totalMoney > 0 ? round(($totalProfit / $totalMoney) * 100, 2) : 0.0;
            $inquiryCount = (int)($row['inquiry_count'] ?? 0);
            $orderCount = (int)($row['order_count'] ?? 0);
            $nonRepeatOrderCount = (int)($row['non_repeat_order_count'] ?? 0);
            $conversionRate = $inquiryCount > 0
                ? round(($nonRepeatOrderCount / $inquiryCount) * 100, 2)
                : 0.0;

            $teamName = trim((string)($row['snap_team_name'] ?? ''));
            if ($teamName === '' && $displayUsername !== '' && isset($adminMapByUsername[$displayUsername])) {
                $teamName = trim((string)($adminMapByUsername[$displayUsername]['team_name'] ?? ''));
            }
            if ($teamName === '') {
                $teamName = '未分组';
            }

            $rows[] = [
                'username' => $displayUsername !== '' ? $displayUsername : (string)$bucket,
                'team_name' => $teamName,
                'inquiry_count' => $inquiryCount,
                'order_count' => $orderCount,
                'non_repeat_order_count' => $nonRepeatOrderCount,
                'conversion_rate' => $conversionRate,
                'total_profit' => $totalProfit,
                'total_money' => $totalMoney,
                'profit_rate' => $rate,
            ];
        }
        usort($rows, function ($a, $b) {
            return ((float)$b['total_profit']) <=> ((float)$a['total_profit']);
        });

        $summaryRows = [];
        $detailRows = [];
        foreach ($rows as $idx => $r) {
            $summaryRows[] = [
                $idx + 1,
                (string)$r['username'],
                (string)$r['team_name'],
                (int)$r['inquiry_count'],
                (int)$r['order_count'],
                number_format((float)$r['conversion_rate'], 2, '.', ''),
                number_format((float)$r['total_profit'], 2, '.', ''),
                number_format((float)$r['total_money'], 2, '.', ''),
                number_format((float)$r['profit_rate'], 2, '.', ''),
            ];
            $detailRows[] = [
                (string)$r['username'],
                (string)$r['team_name'],
                (int)$r['inquiry_count'],
                (int)$r['order_count'],
                number_format((float)$r['conversion_rate'], 2, '.', ''),
                number_format((float)$r['total_profit'], 2, '.', ''),
                number_format((float)$r['total_money'], 2, '.', ''),
                number_format((float)$r['profit_rate'], 2, '.', ''),
            ];
        }

        $ordersForRaw = PhonePrivacyService::maskOrderList($visibleOrdersForRaw);
        $rawRows = [];
        foreach ($ordersForRaw as $r) {
            $jointIds = $service->parseJointPersonIds($r['joint_person'] ?? '');
            $jointNames = [];
            foreach ($jointIds as $jointId) {
                if (isset($adminMapById[$jointId])) {
                    $jointNames[] = trim((string)($adminMapById[$jointId]['username'] ?? ''));
                } else {
                    $jointNames[] = '协同人#' . (int)$jointId;
                }
            }
            $jointNames = array_values(array_filter($jointNames, function ($name) {
                return trim((string)$name) !== '';
            }));

            $rates = $service->normalizeProfitRates($r['owner_profit_rate'] ?? null, $r['collaborator_profit_rate'] ?? null);
            $splitNote = '负责人全额记利润';
            if (!empty($jointIds) && (float)$rates['collaborator_rate'] > 0) {
                $splitNote = '负责人' . number_format((float)$rates['owner_rate'], 2, '.', '') . '%，协同人' . number_format((float)$rates['collaborator_rate'], 2, '.', '') . '%';
                if (count($jointIds) > 1) {
                    $splitNote .= '（多人协同均分）';
                }
            }

            $rawRows[] = [
                (int)($r['id'] ?? 0),
                (string)($r['order_no'] ?? ''),
                (string)($r['order_time'] ?? ''),
                (string)($r['cname'] ?? ''),
                (string)($r['pr_user'] ?? ''),
                trim((string)($r['team_name'] ?? '')) !== '' ? (string)$r['team_name'] : '未分组',
                number_format((float)($r['money'] ?? 0), 2, '.', ''),
                number_format((float)($r['profit'] ?? 0), 2, '.', ''),
                (int)($r['check_status'] ?? 0),
                number_format((float)$rates['owner_rate'], 2, '.', ''),
                number_format((float)$rates['collaborator_rate'], 2, '.', ''),
                implode(',', $jointNames),
                $splitNote,
            ];
        }

        return [
            'summary_rows' => $summaryRows,
            'detail_rows' => $detailRows,
            'raw_rows' => $rawRows,
        ];
    }

    // =========================================================
    // 订单产品汇总表
    // =========================================================

    /**
     * 订单产品汇总表 - 页面入口
     */
    public function orderProductSummaryTable()
    {
        return $this->fetch('order_product_summary_table');
    }

    /**
     * 订单产品汇总：团队名标准化（空值统一为"未分组"）
     */
    private function normalizeOrderProductTeamName(string $teamName): string
    {
        $teamName = trim($teamName);
        return $teamName === '' ? '未分组' : $teamName;
    }

    /**
     * 订单产品汇总：统一团队名称口径
     * 优先订单快照 o.team_name，其次 admin.team_name，最后"未分组"
     */
    private function getOrderProductSummaryTeamExpr(): string
    {
        return "IFNULL(NULLIF(TRIM(o.team_name),''), IFNULL(NULLIF(TRIM(a.team_name),''), '未分组'))";
    }

    /**
     * 订单产品汇总：专用时间过滤（避免通用 where 结构在 join/alias 场景下歧义）
     */
    private function parseOrderProductSummaryMonthKeys(string $month_keys = ''): array
    {
        return $this->parseMonthKeysToRanges($month_keys);
    }

    private function applyOrderProductSummaryTimeFilter($query, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        return $this->applyMonthShortcutTimeFilterSafe($query, 'o.order_time', $timebucket, $at_time, $month_keys);
    }

    // ===== [开始] 订单产品汇总第一屏利润/销量排序改造 =====
    /**
     * 订单产品汇总：公司/个人产品销量聚合
     * 注意：销量口径（SUM(qty)）保持不变，未做任何调整；
     * 利润口径已改为 crm_client_order.profit 按订单分摊，不再使用此查询取利润，
     * 因此这里不再 SELECT/SUM(sub_profit)，避免和分摊结果混淆。
     */
    private function buildOrderProductSummaryProductSalesQuery(string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        return $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys)
            ->field('oi.product_name, SUM(IFNULL(oi.qty,0)) as sale_qty')
            ->group('oi.product_name')
            ->order('sale_qty desc, oi.product_name asc');
    }

    /**
     * 订单产品汇总：公共基础查询
     * - 主表：crm_order_item
     * - 关联：crm_client_order
     * - 时间/状态：专用过滤（check_status=2 + order_time）
     */
    private function buildOrderProductSummaryBaseQuery(string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $query = Db::table('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'oi.order_id = o.id', 'INNER')
            ->leftJoin('admin a', 'o.pr_user = a.username');

        $query->where('o.check_status', '=', 2)
            ->where('o.is_deleted', '=', 0);
        $this->applyOrderProductSummaryTimeFilter($query, $timebucket, $at_time, $month_keys);
        $query->whereRaw("TRIM(IFNULL(oi.product_name, '')) <> ''");

        return $query;
    }

    /**
     * 订单产品汇总：按团队过滤（支持"未分组"）
     */
    private function applyOrderProductSummaryTeamFilter($query, string $teamName)
    {
        $teamName = $this->normalizeOrderProductTeamName($teamName);
        $teamExpr = $this->getOrderProductSummaryTeamExpr();
        $query->whereRaw($teamExpr . " = :team_name", ['team_name' => $teamName]);
        return $query;
    }

    // ===== [产品利润统计口径] =====
    // 产品利润的计算/分摊逻辑已统一迁移到 OrderProductProfitAllocationService，
    // 不在 Controller 内维护重复算法。唯一利润来源：crm_client_order.profit，
    // 按订单内明细销售金额占比分摊到产品；product_name 为空统一归类为"未分类产品"，
    // 保证产品利润合计恒等于订单 profit 合计。控制面板（本文件）与 Operator 运营页面
    // 共用同一套 Service，仅 Operator 侧额外传入组织业务员范围 orgUsernames 收口。
    // ===== [结束] =====

    /**
     * 第一屏：全公司产品销量排行 + 第二屏团队列表
     */
    public function getOrderProductSummaryData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        try {
            $teamExpr = $this->getOrderProductSummaryTeamExpr();

            // 销量口径保持不变：仍然是 SUM(oi.qty) 按 product_name 聚合
            $productRows = $this->buildOrderProductSummaryProductSalesQuery($timebucket, $at_time, $month_keys)
                ->select();
            $salesQtyMap = [];
            foreach ((array)$productRows as $row) {
                $salesQtyMap[trim((string)($row['product_name'] ?? ''))] = (float)($row['sale_qty'] ?? 0);
            }

            // 利润口径改为：以 crm_client_order.profit 为唯一来源，按订单内销售金额占比分摊到产品
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys);
            $profitMap = [];
            foreach ($profitRows as $row) {
                $profitMap[$row['product_name']] = (float)$row['total_profit'];
            }

            // 以两侧出现过的 product_name 取并集，避免任何一侧漏项
            $allProductNames = array_unique(array_merge(array_keys($salesQtyMap), array_keys($profitMap)));

            $productList = [];
            $totalSalesQty = 0.0;
            $totalProfit = 0.0;
            foreach ($allProductNames as $name) {
                $qty = $salesQtyMap[$name] ?? 0.0;
                $profit = $profitMap[$name] ?? 0.0;
                $totalSalesQty += $qty;
                $totalProfit += $profit;
                $productList[] = [
                    'product_name' => $name,
                    'sale_qty' => $qty,
                    'total_profit' => $profit,
                ];
            }
            usort($productList, function ($a, $b) {
                if ($a['total_profit'] !== $b['total_profit']) {
                    return $b['total_profit'] <=> $a['total_profit'];
                }
                if ($a['sale_qty'] !== $b['sale_qty']) {
                    return $b['sale_qty'] <=> $a['sale_qty'];
                }
                return $a['product_name'] <=> $b['product_name'];
            });

            $products = [];
            $rank = 1;
            foreach ($productList as $row) {
                $products[] = [
                    'rank' => $rank++,
                    'product_name' => $row['product_name'],
                    'sale_qty_raw' => $row['sale_qty'],
                    'sale_qty' => $row['sale_qty'],
                    'total_profit_raw' => $row['total_profit'],
                    'total_profit' => number_format($row['total_profit'], 2, '.', ','),
                ];
            }

            $teamRows = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys)
                ->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''")
                ->field($teamExpr . " as team_name, SUM(IFNULL(oi.qty,0)) as sale_qty, COUNT(DISTINCT NULLIF(TRIM(o.pr_user), '')) as member_count")
                ->group($teamExpr)
                ->order('sale_qty desc, team_name asc')
                ->select();

            $teams = [];
            $teamRank = 1;
            foreach ((array)$teamRows as $row) {
                $teamName = $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? ''));
                $teams[] = [
                    'rank' => $teamRank++,
                    'team_name' => $teamName,
                    'sale_qty' => (float)($row['sale_qty'] ?? 0),
                    'member_count' => (int)($row['member_count'] ?? 0),
                ];
            }

            $memberRows = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys)
                ->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''")
                ->field("TRIM(o.pr_user) as username")
                ->group("TRIM(o.pr_user)")
                ->select();
            $memberCount = count((array)$memberRows);

            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => [
                    'products' => $products,
                    'teams' => $teams,
                ],
                'summary' => [
                    'company' => [
                        'total_product_count' => count($products),
                        'total_sales_qty' => $totalSalesQty,
                        'total_profit_raw' => $totalProfit,
                        'total_profit' => number_format($totalProfit, 2, '.', ','),
                    ],
                    'team' => [
                        'team_count' => count($teams),
                        'member_count' => $memberCount,
                    ],
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OrderProductSummary] getOrderProductSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '订单产品汇总获取失败：' . $e->getMessage(),
                'data' => ['products' => [], 'teams' => []],
                'summary' => [
                    'company' => [
                        'total_product_count' => 0,
                        'total_sales_qty' => 0,
                        'total_profit_raw' => 0,
                        'total_profit' => number_format(0, 2, '.', ','),
                    ],
                    'team' => ['team_count' => 0, 'member_count' => 0],
                ],
            ]);
        }
    }
    // ===== [结束] 订单产品汇总第一屏利润/销量排序改造 =====

    /**
     * 第二屏：指定团队的成员列表（按销量排序）
     */
    public function getOrderProductTeamMembers()
    {
        $team_name = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $this->applyOrderProductSummaryTeamFilter($query, $team_name);
            $query->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''");

            $rows = $query
                ->field("TRIM(o.pr_user) as username, SUM(IFNULL(oi.qty,0)) as sale_qty")
                ->group("TRIM(o.pr_user)")
                ->order('sale_qty desc, username asc')
                ->select();

            $data = [];
            $rank = 1;
            $totalSalesQty = 0.0;
            foreach ((array)$rows as $row) {
                $qty = (float)($row['sale_qty'] ?? 0);
                $totalSalesQty += $qty;
                $data[] = [
                    'rank' => $rank++,
                    'username' => trim((string)($row['username'] ?? '')),
                    'sale_qty' => $qty,
                ];
            }

            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => $data,
                'summary' => [
                    'team_count' => empty($data) ? 0 : 1,
                    'member_count' => count($data),
                    'total_sales_qty' => $totalSalesQty,
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OrderProductSummary] getOrderProductTeamMembers failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队成员获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['team_count' => 0, 'member_count' => 0, 'total_sales_qty' => 0],
            ]);
        }
    }

    /**
     * 第三屏：指定团队的产品利润/销量排行
     */
    public function getOrderProductTeamProducts()
    {
        $team_name = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $this->applyOrderProductSummaryTeamFilter($query, $team_name);
            $query->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''");

            // 销量口径保持不变：SUM(oi.qty) 按 product_name 聚合
            $rows = $query
                ->field("oi.product_name, SUM(IFNULL(oi.qty,0)) as sale_qty")
                ->group("oi.product_name")
                ->select();
            $salesQtyMap = [];
            foreach ((array)$rows as $row) {
                $salesQtyMap[trim((string)($row['product_name'] ?? ''))] = (float)($row['sale_qty'] ?? 0);
            }

            // 利润口径改为：以 crm_client_order.profit 按订单销售金额占比分摊到产品（限定该团队）
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys, [], $team_name);
            $profitMap = [];
            foreach ($profitRows as $row) {
                $profitMap[$row['product_name']] = (float)$row['total_profit'];
            }

            $allProductNames = array_unique(array_merge(array_keys($salesQtyMap), array_keys($profitMap)));

            $productList = [];
            foreach ($allProductNames as $name) {
                $productList[] = [
                    'product_name' => $name,
                    'sale_qty' => $salesQtyMap[$name] ?? 0.0,
                    'total_profit' => $profitMap[$name] ?? 0.0,
                ];
            }
            usort($productList, function ($a, $b) {
                if ($a['total_profit'] !== $b['total_profit']) {
                    return $b['total_profit'] <=> $a['total_profit'];
                }
                if ($a['sale_qty'] !== $b['sale_qty']) {
                    return $b['sale_qty'] <=> $a['sale_qty'];
                }
                return $a['product_name'] <=> $b['product_name'];
            });

            $data = [];
            $rank = 1;
            $totalSalesQty = 0.0;
            $totalProfit = 0.0;
            foreach ($productList as $row) {
                $qty = $row['sale_qty'];
                $profit = $row['total_profit'];
                $totalSalesQty += $qty;
                $totalProfit += $profit;
                $data[] = [
                    'rank' => $rank++,
                    'product_name' => $row['product_name'],
                    'sale_qty_raw' => $qty,
                    'sale_qty' => $qty,
                    'total_profit_raw' => $profit,
                    'total_profit' => number_format($profit, 2, '.', ','),
                ];
            }

            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => $data,
                'summary' => [
                    'team_product_count' => count($data),
                    'total_product_count' => count($data),
                    'total_sales_qty' => $totalSalesQty,
                    'total_profit_raw' => $totalProfit,
                    'total_profit' => number_format($totalProfit, 2, '.', ','),
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OrderProductSummary] getOrderProductTeamProducts failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队产品排行获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => [
                    'team_product_count' => 0,
                    'total_product_count' => 0,
                    'total_sales_qty' => 0,
                    'total_profit_raw' => 0,
                    'total_profit' => number_format(0, 2, '.', ','),
                ],
            ]);
        }
    }

    /**
     * 第三屏：指定业务员的产品利润/销量排行
     */
    public function getOrderProductUserProducts()
    {
        $username = trim((string)Request::param('username', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        if ($username === '') {
            return json([
                'code' => 422,
                'msg' => '请先选择业务员',
                'data' => [],
                'summary' => [
                    'user_product_count' => 0,
                    'total_product_count' => 0,
                    'total_sales_qty' => 0,
                    'total_profit_raw' => 0,
                    'total_profit' => number_format(0, 2, '.', ','),
                ],
            ]);
        }

        try {
            $query = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $query->where('o.pr_user', '=', $username);

            // 销量口径保持不变：SUM(oi.qty) 按 product_name 聚合
            $rows = $query
                ->field("oi.product_name, SUM(IFNULL(oi.qty,0)) as sale_qty")
                ->group("oi.product_name")
                ->select();
            $salesQtyMap = [];
            foreach ((array)$rows as $row) {
                $salesQtyMap[trim((string)($row['product_name'] ?? ''))] = (float)($row['sale_qty'] ?? 0);
            }

            // 利润口径改为：以 crm_client_order.profit 按订单销售金额占比分摊到产品（限定该业务员）
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys, [], '', $username);
            $profitMap = [];
            foreach ($profitRows as $row) {
                $profitMap[$row['product_name']] = (float)$row['total_profit'];
            }

            $allProductNames = array_unique(array_merge(array_keys($salesQtyMap), array_keys($profitMap)));

            $productList = [];
            foreach ($allProductNames as $name) {
                $productList[] = [
                    'product_name' => $name,
                    'sale_qty' => $salesQtyMap[$name] ?? 0.0,
                    'total_profit' => $profitMap[$name] ?? 0.0,
                ];
            }
            usort($productList, function ($a, $b) {
                if ($a['total_profit'] !== $b['total_profit']) {
                    return $b['total_profit'] <=> $a['total_profit'];
                }
                if ($a['sale_qty'] !== $b['sale_qty']) {
                    return $b['sale_qty'] <=> $a['sale_qty'];
                }
                return $a['product_name'] <=> $b['product_name'];
            });

            $data = [];
            $rank = 1;
            $totalSalesQty = 0.0;
            $totalProfit = 0.0;
            foreach ($productList as $row) {
                $qty = $row['sale_qty'];
                $profit = $row['total_profit'];
                $totalSalesQty += $qty;
                $totalProfit += $profit;
                $data[] = [
                    'rank' => $rank++,
                    'product_name' => $row['product_name'],
                    'sale_qty_raw' => $qty,
                    'sale_qty' => $qty,
                    'total_profit_raw' => $profit,
                    'total_profit' => number_format($profit, 2, '.', ','),
                ];
            }

            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => $data,
                'summary' => [
                    'user_product_count' => count($data),
                    'total_product_count' => count($data),
                    'total_sales_qty' => $totalSalesQty,
                    'total_profit_raw' => $totalProfit,
                    'total_profit' => number_format($totalProfit, 2, '.', ','),
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OrderProductSummary] getOrderProductUserProducts failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '个人产品排行获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => [
                    'user_product_count' => 0,
                    'total_product_count' => 0,
                    'total_sales_qty' => 0,
                    'total_profit_raw' => 0,
                    'total_profit' => number_format(0, 2, '.', ','),
                ],
            ]);
        }
    }

    /**
     * 导出：订单产品汇总表（多 Sheet）。
     */
    public function exportOrderProductSummary()
    {
        try {
            if (!$this->isSpreadsheetExportReady()) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name = trim((string)Request::param('team_name', ''));
            $username = trim((string)Request::param('username', ''));

            $exportData = $this->collectOrderProductExportData($timebucket, $at_time, $month_keys, $team_name, $username);
            $totalRows = count($exportData['company_rows']) + count($exportData['team_rows']) + count($exportData['team_product_rows']) + count($exportData['user_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title' => '公司产品汇总',
                    'headers' => ['排名', '产品名称', '总利润', '总销量'],
                    'rows' => $exportData['company_rows'],
                ],
                [
                    'title' => '团队产品汇总',
                    'headers' => ['排名', '团队名称', '总利润', '总销量', '成员数'],
                    'rows' => $exportData['team_rows'],
                ],
                [
                    'title' => '团队产品明细',
                    'headers' => ['团队名称', '产品名称', '订单数', '总利润', '总销量'],
                    'rows' => $exportData['team_product_rows'],
                ],
                [
                    'title' => '个人产品汇总',
                    'headers' => ['团队', '成员', '产品名称', '订单数', '总利润', '总销量'],
                    'rows' => $exportData['user_rows'],
                ],
                [
                    'title' => '原始订单产品明细',
                    'headers' => ['订单ID', '订单号', '下单时间', '业务员', '团队', '产品名称', '销量', '利润'],
                    'rows' => $exportData['raw_rows'],
                ],
            ]);

            $this->outputSpreadsheet($spreadsheet, '订单产品汇总表', 'order_product_summary');
        } catch (\Throwable $e) {
            \think\facade\Log::error('[OrderProductSummary] exportOrderProductSummary failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    // =========================================================
    // 询盘产品汇总表
    // =========================================================

    /**
     * 询盘产品汇总表 - 页面入口
     */
    public function inquiryProductSummaryTable()
    {
        return $this->fetch('inquiry_product_summary_table');
    }

    /**
     * 询盘产品汇总：统一团队名称口径（空值归并"未分组"）
     */
    private function getInquiryProductSummaryTeamExpr(): string
    {
        return "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
    }

    /**
     * 询盘产品汇总：产品名称口径
     * - crm_leads.product_name 为数字ID时，优先映射 crm_products.product_name
     */
    private function getInquiryProductSummaryProductExpr(): string
    {
        return "CASE " .
            "WHEN TRIM(IFNULL(l.product_name, '')) = '' THEN '' " .
            "WHEN TRIM(IFNULL(l.product_name, '')) REGEXP '^[0-9]+$' " .
            "     AND p.id IS NOT NULL " .
            "     AND TRIM(IFNULL(p.product_name, '')) <> '' " .
            "THEN TRIM(p.product_name) " .
            "ELSE TRIM(l.product_name) END";
    }

    /**
     * 询盘产品汇总：统一产品排行查询写法（四个接口共用）
     */
    private function applyInquiryProductSummaryProductAgg($query)
    {
        $productExpr = $this->getInquiryProductSummaryProductExpr();
        return $query
            ->field($productExpr . " as product_name, COUNT(DISTINCT l.id) as inquiry_count")
            ->group($productExpr)
            ->order('inquiry_count desc, product_name asc');
    }

    /**
     * 询盘产品汇总：基础数据集（严格复用客户列表口径 + 返单排除）
     */
    private function buildInquiryProductSummaryBaseQuery(string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $baseIdSql = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys)
            ->field('l.id')
            ->buildSql();

        $query = Db::table([$baseIdSql => 'lb'])
            ->join('crm_leads l', 'lb.id = l.id')
            ->leftJoin('admin a', 'l.pr_user = a.username')
            ->leftJoin('crm_products p', "TRIM(IFNULL(l.product_name, '')) REGEXP '^[0-9]+$' AND p.id = CAST(TRIM(l.product_name) AS UNSIGNED)");

        $query->whereRaw("TRIM(IFNULL(l.product_name, '')) <> ''");
        return $query;
    }

    /**
     * 询盘产品汇总：按团队过滤（支持"未分组"）
     */
    private function applyInquiryProductSummaryTeamFilter($query, string $teamName)
    {
        $teamName = $this->normalizeOrderProductTeamName($teamName);
        $teamExpr = $this->getInquiryProductSummaryTeamExpr();
        $query->whereRaw($teamExpr . " = :team_name", ['team_name' => $teamName]);
        return $query;
    }

    /**
     * 第一屏：公司产品咨询数量排行 + 第二屏团队列表
     */
    public function getInquiryProductSummaryData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        try {
            $teamExpr = $this->getInquiryProductSummaryTeamExpr();
            $baseQuery = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);

            $productRows = $this->applyInquiryProductSummaryProductAgg(clone $baseQuery)
                ->select();

            $products = [];
            $totalInquiryCount = 0;
            $rank = 1;
            foreach ((array)$productRows as $row) {
                $count = (int)($row['inquiry_count'] ?? 0);
                $totalInquiryCount += $count;
                $products[] = [
                    'rank' => $rank++,
                    'product_name' => trim((string)($row['product_name'] ?? '')),
                    'inquiry_count' => $count,
                ];
            }

            $teamRows = (clone $baseQuery)
                ->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''")
                ->field($teamExpr . " as team_name, COUNT(DISTINCT l.id) as inquiry_count, COUNT(DISTINCT NULLIF(TRIM(l.pr_user), '')) as member_count")
                ->group($teamExpr)
                ->order('inquiry_count desc, team_name asc')
                ->select();

            $teams = [];
            $teamRank = 1;
            foreach ((array)$teamRows as $row) {
                $teamName = $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? ''));
                $teams[] = [
                    'rank' => $teamRank++,
                    'team_name' => $teamName,
                    'inquiry_count' => (int)($row['inquiry_count'] ?? 0),
                    'member_count' => (int)($row['member_count'] ?? 0),
                ];
            }

            $memberRows = (clone $baseQuery)
                ->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''")
                ->field("TRIM(l.pr_user) as username")
                ->group("TRIM(l.pr_user)")
                ->select();

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => [
                    'products' => $products,
                    'teams' => $teams,
                ],
                'summary' => [
                    'company' => [
                        'total_product_count' => count($products),
                        'total_inquiry_count' => $totalInquiryCount,
                    ],
                    'team' => [
                        'team_count' => count($teams),
                        'member_count' => count((array)$memberRows),
                    ],
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquiryProductSummary] getInquiryProductSummaryData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '询盘产品汇总获取失败：' . $e->getMessage(),
                'data' => ['products' => [], 'teams' => []],
                'summary' => [
                    'company' => ['total_product_count' => 0, 'total_inquiry_count' => 0],
                    'team' => ['team_count' => 0, 'member_count' => 0],
                ],
            ]);
        }
    }

    /**
     * 第二屏：指定团队成员列表（按咨询数量排序）
     */
    public function getInquiryProductTeamMembers()
    {
        $team_name  = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        if ($team_name === '') {
            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => [],
                'summary' => ['member_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }

        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $this->applyInquiryProductSummaryTeamFilter($query, $team_name);
            $query->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''");

            $rows = $query
                ->field("TRIM(l.pr_user) as username, COUNT(DISTINCT l.id) as inquiry_count")
                ->group("TRIM(l.pr_user)")
                ->order('inquiry_count desc, username asc')
                ->select();

            $data = [];
            $rank = 1;
            $totalInquiryCount = 0;
            foreach ((array)$rows as $row) {
                $count = (int)($row['inquiry_count'] ?? 0);
                $totalInquiryCount += $count;
                $data[] = [
                    'rank' => $rank++,
                    'username' => trim((string)($row['username'] ?? '')),
                    'inquiry_count' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $data,
                'summary' => [
                    'member_count' => count($data),
                    'total_inquiry_count' => $totalInquiryCount,
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquiryProductSummary] getInquiryProductTeamMembers failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队成员获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['member_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }
    }

    /**
     * 第三屏：指定团队产品咨询数量排行
     */
    public function getInquiryProductTeamProducts()
    {
        $team_name  = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        if ($team_name === '') {
            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => [],
                'summary' => ['team_product_count' => 0, 'total_product_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }

        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $this->applyInquiryProductSummaryTeamFilter($query, $team_name);
            $query->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''");

            $rows = $this->applyInquiryProductSummaryProductAgg($query)->select();

            $data = [];
            $rank = 1;
            $totalInquiryCount = 0;
            foreach ((array)$rows as $row) {
                $count = (int)($row['inquiry_count'] ?? 0);
                $totalInquiryCount += $count;
                $data[] = [
                    'rank' => $rank++,
                    'product_name' => trim((string)($row['product_name'] ?? '')),
                    'inquiry_count' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $data,
                'summary' => [
                    'team_product_count' => count($data),
                    'total_product_count' => count($data),
                    'total_inquiry_count' => $totalInquiryCount,
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquiryProductSummary] getInquiryProductTeamProducts failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '团队产品排行获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['team_product_count' => 0, 'total_product_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }
    }

    /**
     * 第三屏：指定成员产品咨询数量排行
     */
    public function getInquiryProductUserProducts()
    {
        $username   = trim((string)Request::param('username', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        if ($username === '') {
            return json([
                'code' => 422,
                'msg' => '请先选择成员',
                'data' => [],
                'summary' => ['user_product_count' => 0, 'total_product_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }

        try {
            $query = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
            $query->where('l.pr_user', '=', $username);

            $rows = $this->applyInquiryProductSummaryProductAgg($query)->select();

            $data = [];
            $rank = 1;
            $totalInquiryCount = 0;
            foreach ((array)$rows as $row) {
                $count = (int)($row['inquiry_count'] ?? 0);
                $totalInquiryCount += $count;
                $data[] = [
                    'rank' => $rank++,
                    'product_name' => trim((string)($row['product_name'] ?? '')),
                    'inquiry_count' => $count,
                ];
            }

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $data,
                'summary' => [
                    'user_product_count' => count($data),
                    'total_product_count' => count($data),
                    'total_inquiry_count' => $totalInquiryCount,
                ],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquiryProductSummary] getInquiryProductUserProducts failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '成员产品排行获取失败：' . $e->getMessage(),
                'data' => [],
                'summary' => ['user_product_count' => 0, 'total_product_count' => 0, 'total_inquiry_count' => 0],
            ]);
        }
    }

    /**
     * 导出：询盘产品汇总表（多 Sheet）。
     */
    public function exportInquiryProductSummary()
    {
        try {
            if (!$this->isSpreadsheetExportReady()) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $timebucket = trim((string)Request::param('timebucket', ''));
            $at_time    = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name  = trim((string)Request::param('team_name', ''));
            $username   = trim((string)Request::param('username', ''));

            $exportData = $this->collectInquiryProductExportData($timebucket, $at_time, $month_keys, $team_name, $username);
            $totalRows = count($exportData['company_rows']) + count($exportData['team_rows']) + count($exportData['user_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title' => '公司询盘产品汇总',
                    'headers' => ['排名', '产品名称', '询盘数量'],
                    'rows' => $exportData['company_rows'],
                ],
                [
                    'title' => '团队询盘产品汇总',
                    'headers' => ['排名', '团队名称', '产品名称', '询盘数量'],
                    'rows' => $exportData['team_rows'],
                ],
                [
                    'title' => '个人询盘产品汇总',
                    'headers' => ['团队', '成员', '产品名称', '询盘数量'],
                    'rows' => $exportData['user_rows'],
                ],
                [
                    'title' => '原始询盘明细',
                    'headers' => ['客户ID', '客户名称', '负责人', '团队', '产品名称', '询盘来源', '运营端口ID', '录入时间', '转客户时间'],
                    'rows' => $exportData['raw_rows'],
                ],
            ]);

            $this->outputSpreadsheet($spreadsheet, '询盘产品汇总表', 'inquiry_product_summary');
        } catch (\Throwable $e) {
            \think\facade\Log::error('[InquiryProductSummary] exportInquiryProductSummary failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '导出失败：' . $e->getMessage(),
            ]);
        }
    }

    /**
     * 组装导出数据：询盘产品汇总表。
     */
    private function collectInquiryProductExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $teamExpr    = $this->getInquiryProductSummaryTeamExpr();
        $productExpr = $this->getInquiryProductSummaryProductExpr();
        $baseQuery   = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
        if (trim($team_name) !== '') {
            $this->applyInquiryProductSummaryTeamFilter($baseQuery, trim($team_name));
        }
        if (trim($username) !== '') {
            $baseQuery->where('l.pr_user', '=', trim($username));
        }

        $companyRowsRaw = $this->applyInquiryProductSummaryProductAgg(clone $baseQuery)->select();
        $companyRows = [];
        foreach ((array)$companyRowsRaw as $idx => $row) {
            $companyRows[] = [
                $idx + 1,
                (string)($row['product_name'] ?? ''),
                (int)($row['inquiry_count'] ?? 0),
            ];
        }

        $teamRowsRaw = (clone $baseQuery)
            ->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''")
            ->field($teamExpr . " as team_name, {$productExpr} as product_name, COUNT(DISTINCT l.id) as inquiry_count")
            ->group($teamExpr . "," . $productExpr)
            ->order('team_name asc, inquiry_count desc, product_name asc')
            ->select();
        $teamRows = [];
        foreach ((array)$teamRowsRaw as $idx => $row) {
            $teamRows[] = [
                $idx + 1,
                $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? '')),
                (string)($row['product_name'] ?? ''),
                (int)($row['inquiry_count'] ?? 0),
            ];
        }

        $userRowsRaw = (clone $baseQuery)
            ->whereRaw("TRIM(IFNULL(l.pr_user, '')) <> ''")
            ->field($teamExpr . " as team_name, TRIM(l.pr_user) as username, {$productExpr} as product_name, COUNT(DISTINCT l.id) as inquiry_count")
            ->group($teamExpr . ",TRIM(l.pr_user)," . $productExpr)
            ->order('team_name asc, username asc, inquiry_count desc, product_name asc')
            ->select();
        $userRows = [];
        foreach ((array)$userRowsRaw as $row) {
            $userRows[] = [
                $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? '')),
                (string)($row['username'] ?? ''),
                (string)($row['product_name'] ?? ''),
                (int)($row['inquiry_count'] ?? 0),
            ];
        }

        $leadColumns  = $this->getInquirySummaryLeadsColumns();
        $hasKhName    = in_array('kh_name', $leadColumns, true);
        $hasAtTime    = in_array('at_time', $leadColumns, true);
        $hasToKhTime  = in_array('to_kh_time', $leadColumns, true);
        $rawRowsRaw = (clone $baseQuery)
            ->leftJoin('crm_inquiry ci', 'l.inquiry_id = ci.id')
            ->field([
                'l.id as lead_id',
                'l.pr_user_id as pr_user_id',
                'l.status as status',
                $teamExpr . ' as team_name',
                "TRIM(IFNULL(l.pr_user, '')) as username",
                $productExpr . ' as product_name',
                "IFNULL(ci.inquiry_name, '未知来源') as inquiry_name",
                "TRIM(IFNULL(l.port_id, '')) as port_ids",
                $hasKhName   ? "IFNULL(l.kh_name, '') as kh_name"       : "'' as kh_name",
                $hasAtTime   ? "IFNULL(l.at_time, '') as at_time"        : "'' as at_time",
                $hasToKhTime ? "IFNULL(l.to_kh_time, '') as to_kh_time" : "'' as to_kh_time",
            ])
            ->order('l.id desc')
            ->limit(20000)
            ->select();
        $rawRowsRaw = PhonePrivacyService::maskClientList((array)$rawRowsRaw);
        $rawRows = [];
        foreach ((array)$rawRowsRaw as $row) {
            $rawRows[] = [
                (int)($row['lead_id'] ?? 0),
                (string)($row['kh_name'] ?? ''),
                (string)($row['username'] ?? ''),
                $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? '')),
                (string)($row['product_name'] ?? ''),
                (string)($row['inquiry_name'] ?? '未知来源'),
                (string)($row['port_ids'] ?? ''),
                (string)($row['at_time'] ?? ''),
                (string)($row['to_kh_time'] ?? ''),
            ];
        }

        return [
            'company_rows' => $companyRows,
            'team_rows'    => $teamRows,
            'user_rows'    => $userRows,
            'raw_rows'     => $rawRows,
        ];
    }

    /**
     * 组装导出数据：订单产品汇总表。
     */
    private function collectOrderProductExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $teamExpr = $this->getOrderProductSummaryTeamExpr();
        $productExpr = "IFNULL(NULLIF(TRIM(oi.product_name), ''), '未命名产品')";

        $baseQuery = $this->buildOrderProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
        if (trim($team_name) !== '') {
            $this->applyOrderProductSummaryTeamFilter($baseQuery, trim($team_name));
        }
        if (trim($username) !== '') {
            $baseQuery->where('o.pr_user', '=', trim($username));
        }

        // 利润口径改为：以 crm_client_order.profit 按订单销售金额占比分摊到产品，
        // 一次性取出"订单+产品"粒度的分摊明细，下面各维度的利润统计均由此聚合而来，
        // 不再使用 SUM(oi.sub_profit)。销量（sale_qty/order_count/member_count）口径保持不变。
        $allocationRows = (new OrderProductProfitAllocationService())
            ->getOrderProductProfitAllocationRows($timebucket, $at_time, $month_keys, [], $team_name, $username);

        // 辅助：按 product_name 聚合分摊利润
        $profitByProduct = [];
        // 辅助：按 team_name 聚合分摊利润
        $profitByTeam = [];
        // 辅助：按 team_name + product_name 聚合分摊利润
        $profitByTeamProduct = [];
        // 辅助：按 team_name + username + product_name 聚合分摊利润
        $profitByTeamUserProduct = [];
        foreach ($allocationRows as $row) {
            $productName = (string)$row['product_name'];
            $teamName = $this->normalizeOrderProductTeamName((string)$row['team_name']);
            $rowUsername = (string)$row['username'];
            $profit = (float)$row['profit'];

            $profitByProduct[$productName] = ($profitByProduct[$productName] ?? 0.0) + $profit;
            $profitByTeam[$teamName] = ($profitByTeam[$teamName] ?? 0.0) + $profit;

            $teamProductKey = $teamName . '||' . $productName;
            $profitByTeamProduct[$teamProductKey] = ($profitByTeamProduct[$teamProductKey] ?? 0.0) + $profit;

            $teamUserProductKey = $teamName . '||' . $rowUsername . '||' . $productName;
            $profitByTeamUserProduct[$teamUserProductKey] = ($profitByTeamUserProduct[$teamUserProductKey] ?? 0.0) + $profit;
        }

        // 公司维度：销量沿用原查询（SUM(qty) 不变），利润取分摊结果
        $companySalesRaw = (clone $baseQuery)
            ->field("oi.product_name, SUM(IFNULL(oi.qty,0)) as sale_qty")
            ->group('oi.product_name')
            ->select();
        $companyList = [];
        foreach ((array)$companySalesRaw as $row) {
            $name = (string)($row['product_name'] ?? '');
            $companyList[] = [
                'product_name' => $name,
                'sale_qty' => (float)($row['sale_qty'] ?? 0),
                'total_profit' => $profitByProduct[$name] ?? 0.0,
            ];
        }
        usort($companyList, function ($a, $b) {
            if ($a['total_profit'] !== $b['total_profit']) {
                return $b['total_profit'] <=> $a['total_profit'];
            }
            if ($a['sale_qty'] !== $b['sale_qty']) {
                return $b['sale_qty'] <=> $a['sale_qty'];
            }
            return $a['product_name'] <=> $b['product_name'];
        });
        $companyRows = [];
        foreach ($companyList as $idx => $row) {
            $companyRows[] = [
                $idx + 1,
                $row['product_name'],
                number_format($row['total_profit'], 2, '.', ''),
                $row['sale_qty'],
            ];
        }

        // 团队维度：销量/成员数沿用原查询，利润取分摊结果按团队汇总
        $teamSalesRaw = (clone $baseQuery)
            ->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''")
            ->field($teamExpr . " as team_name, SUM(IFNULL(oi.qty,0)) as sale_qty, COUNT(DISTINCT NULLIF(TRIM(o.pr_user), '')) as member_count")
            ->group($teamExpr)
            ->select();
        $teamList = [];
        foreach ((array)$teamSalesRaw as $row) {
            $name = $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? ''));
            $teamList[] = [
                'team_name' => $name,
                'sale_qty' => (float)($row['sale_qty'] ?? 0),
                'member_count' => (int)($row['member_count'] ?? 0),
                'total_profit' => $profitByTeam[$name] ?? 0.0,
            ];
        }
        usort($teamList, function ($a, $b) {
            if ($a['total_profit'] !== $b['total_profit']) {
                return $b['total_profit'] <=> $a['total_profit'];
            }
            if ($a['sale_qty'] !== $b['sale_qty']) {
                return $b['sale_qty'] <=> $a['sale_qty'];
            }
            return $a['team_name'] <=> $b['team_name'];
        });
        $teamRows = [];
        foreach ($teamList as $idx => $row) {
            $teamRows[] = [
                $idx + 1,
                $row['team_name'],
                number_format($row['total_profit'], 2, '.', ''),
                $row['sale_qty'],
                $row['member_count'],
            ];
        }

        // 团队+产品维度：销量/订单数沿用原查询，利润取分摊结果
        $teamProductSalesRaw = (clone $baseQuery)
            ->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''")
            ->field($teamExpr . " as team_name, " . $productExpr . " as product_name, COUNT(DISTINCT o.id) as order_count, SUM(IFNULL(oi.qty,0)) as sale_qty")
            ->group($teamExpr . "," . $productExpr)
            ->select();
        $teamProductList = [];
        foreach ((array)$teamProductSalesRaw as $row) {
            $teamName = $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? ''));
            $productName = (string)($row['product_name'] ?? '未命名产品');
            $key = $teamName . '||' . $productName;
            $teamProductList[] = [
                'team_name' => $teamName,
                'product_name' => $productName,
                'order_count' => (int)($row['order_count'] ?? 0),
                'sale_qty' => round((float)($row['sale_qty'] ?? 0), 2),
                'total_profit' => round($profitByTeamProduct[$key] ?? 0.0, 2),
            ];
        }
        usort($teamProductList, function ($a, $b) {
            if ($a['team_name'] !== $b['team_name']) {
                return $a['team_name'] <=> $b['team_name'];
            }
            if ($a['total_profit'] !== $b['total_profit']) {
                return $b['total_profit'] <=> $a['total_profit'];
            }
            if ($a['sale_qty'] !== $b['sale_qty']) {
                return $b['sale_qty'] <=> $a['sale_qty'];
            }
            return $a['product_name'] <=> $b['product_name'];
        });
        $teamProductRows = [];
        foreach ($teamProductList as $row) {
            $teamProductRows[] = [
                $row['team_name'],
                $row['product_name'],
                $row['order_count'],
                $row['total_profit'],
                $row['sale_qty'],
            ];
        }

        // 团队+业务员+产品维度：销量/订单数沿用原查询，利润取分摊结果
        $userSalesRaw = (clone $baseQuery)
            ->whereRaw("TRIM(IFNULL(o.pr_user, '')) <> ''")
            ->field($teamExpr . " as team_name, TRIM(o.pr_user) as username, oi.product_name, COUNT(DISTINCT o.id) as order_count, SUM(IFNULL(oi.qty,0)) as sale_qty")
            ->group($teamExpr . ",TRIM(o.pr_user),oi.product_name")
            ->select();
        $userList = [];
        foreach ((array)$userSalesRaw as $row) {
            $teamName = $this->normalizeOrderProductTeamName((string)($row['team_name'] ?? ''));
            $rowUsername = (string)($row['username'] ?? '');
            $productName = (string)($row['product_name'] ?? '');
            $key = $teamName . '||' . $rowUsername . '||' . $productName;
            $userList[] = [
                'team_name' => $teamName,
                'username' => $rowUsername,
                'product_name' => $productName,
                'order_count' => (int)($row['order_count'] ?? 0),
                'sale_qty' => (float)($row['sale_qty'] ?? 0),
                'total_profit' => $profitByTeamUserProduct[$key] ?? 0.0,
            ];
        }
        usort($userList, function ($a, $b) {
            if ($a['team_name'] !== $b['team_name']) {
                return $a['team_name'] <=> $b['team_name'];
            }
            if ($a['username'] !== $b['username']) {
                return $a['username'] <=> $b['username'];
            }
            if ($a['total_profit'] !== $b['total_profit']) {
                return $b['total_profit'] <=> $a['total_profit'];
            }
            return $b['sale_qty'] <=> $a['sale_qty'];
        });
        $userRows = [];
        foreach ($userList as $row) {
            $userRows[] = [
                $row['team_name'],
                $row['username'],
                $row['product_name'],
                $row['order_count'],
                number_format($row['total_profit'], 2, '.', ''),
                $row['sale_qty'],
            ];
        }

        // 明细维度：直接使用"订单+产品"分摊结果（product_name 为空的行已在分摊时剔除），按订单倒序取前 20000 行
        usort($allocationRows, function ($a, $b) {
            return $b['order_id'] <=> $a['order_id'];
        });
        $rawRows = [];
        foreach (array_slice($allocationRows, 0, 20000) as $row) {
            $rawRows[] = [
                (int)$row['order_id'],
                (string)$row['order_no'],
                (string)$row['order_time'],
                (string)$row['username'],
                $this->normalizeOrderProductTeamName((string)$row['team_name']),
                (string)$row['product_name'],
                (float)$row['qty'],
                number_format((float)$row['profit'], 2, '.', ''),
            ];
        }

        return [
            'company_rows' => $companyRows,
            'team_rows' => $teamRows,
            'team_product_rows' => $teamProductRows,
            'user_rows' => $userRows,
            'raw_rows' => $rawRows,
        ];
    }

}
