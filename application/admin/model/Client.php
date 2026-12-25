<?php

namespace app\admin\model;

use app\admin\controller\Client as ControllerClient;
use app\admin\service\LiberumConfigService;
use app\admin\service\ClientRowMarkService;
use app\admin\service\SuccessClientOrderService;
use app\admin\service\OrgWhereHelper;
use think\Model;
use think\Db;
use app\admin\model\Contacts;
use think\facade\Log;
use think\facade\Session;


class Client extends Model
{
    protected $table = 'crm_leads';
    private static $liberumPickTimeFieldCache = null;

    /**
     * 客户级别筛选兼容条件：
     * - 新数据：kh_rank 存 crm_client_rank.id
     * - 旧数据：kh_rank 存 crm_client_rank.rank_name
     *
     * @param mixed  $selectedRankId 前端提交的客户级别ID
     * @param string $field           查询字段（支持别名，如 l.kh_rank）
     * @return array
     */
    private function buildKhRankCompatWhere($selectedRankId, $field = 'kh_rank')
    {
        $rankId = trim((string)$selectedRankId);
        if ($rankId === '') {
            return [];
        }

        $rankIdInt = (int)$rankId;
        if ($rankIdInt <= 0) {
            // 非法ID直接构造必不成立条件，避免误查全表
            return [[$field, '=', -1]];
        }

        $values = [(string)$rankIdInt];
        $rankRow = Db::table('crm_client_rank')
            ->where('id', $rankIdInt)
            ->field('id,rank_code')
            ->find();
        if (!empty($rankRow) && isset($rankRow['rank_code'])) {
            $rankCode = trim((string)$rankRow['rank_code']);
            if ($rankCode !== '') {
                $values[] = $rankCode;
            }
        }

        $values = array_values(array_unique(array_filter($values, function ($v) {
            return trim((string)$v) !== '';
        })));

        if (count($values) === 1) {
            return [[$field, '=', $values[0]]];
        }
        return [[$field, 'in', $values]];
    }

    /**
     * 解析 layui 日期范围（yyyy-MM-dd - yyyy-MM-dd）。
     * 返回 [startDateTime, endDateTime]，解析失败返回 ['', '']。
     */
    private function parseDateRangeString($rangeText)
    {
        $rangeText = trim((string)$rangeText);
        if ($rangeText === '') {
            return ['', ''];
        }

        if (!preg_match('/^(\d{4}-\d{2}-\d{2})\s+-\s+(\d{4}-\d{2}-\d{2})$/', $rangeText, $m)) {
            return ['', ''];
        }

        $startDate = $m[1];
        $endDate = $m[2];

        $startTs = strtotime($startDate . ' 00:00:00');
        $endTs = strtotime($endDate . ' 23:59:59');
        if ($startTs === false || $endTs === false || $startTs > $endTs) {
            return ['', ''];
        }

        return [date('Y-m-d H:i:s', $startTs), date('Y-m-d H:i:s', $endTs)];
    }

    /**
     * 公海领取日志时间字段：created_at > at_time > pick_time（兜底）。
     */
    private function getLiberumPickLogTimeField()
    {
        if (self::$liberumPickTimeFieldCache !== null) {
            return self::$liberumPickTimeFieldCache;
        }

        try {
            $columns = Db::query("SHOW COLUMNS FROM crm_liberum_pick_log");
            $fieldSet = [];
            foreach ((array)$columns as $col) {
                if (!empty($col['Field'])) {
                    $fieldSet[$col['Field']] = true;
                }
            }

            if (isset($fieldSet['created_at'])) {
                self::$liberumPickTimeFieldCache = 'created_at';
            } elseif (isset($fieldSet['at_time'])) {
                self::$liberumPickTimeFieldCache = 'at_time';
            } elseif (isset($fieldSet['pick_time'])) {
                self::$liberumPickTimeFieldCache = 'pick_time';
            } else {
                self::$liberumPickTimeFieldCache = '';
            }
        } catch (\Exception $e) {
            self::$liberumPickTimeFieldCache = '';
        }

        return self::$liberumPickTimeFieldCache;
    }


    public function contacts()
    {
        return $this->hasMany(Contacts::class, 'leads_id', 'id')->where('is_delete', 0)->field('leads_id,contact_type,contact_extra,contact_value,vdigits');
    }

    public function getContactAttr($value)
    {
        $contactMap = array_flip(ControllerClient::CONTACT_MAP);
        $v_foramt = [];
        foreach ($this->contacts as $v) {
            $contactType = $contactMap[$v['contact_type']] ?? '';
            $contactValue = $contactType . ':' . $v['contact_extra'] . $v['contact_value'];
            $v_foramt[] = $contactValue;
        }
        return $v_foramt;
    }

    /**
     * 我的客户列表（仅负责人为当前登录用户）
     * 保持原有分页/排序/状态口径，明确保留 next_up_time 字段。
     */
    public function getMyClientList($page, $pageSize, $username, $keyword = [])
    {
        $mapAtTime = []; // 添加时间
        $mapKhRank = []; // 客户级别
        $mapPhone = []; // 手机号
        $mapKhName = []; // 客户名称
        $where = []; // 运营人员
        $mapInquiry = []; // 所属渠道
        $mapPort = []; // 运营端口
        $mapProductName = [];
        $mapFollow = []; // 最近有跟进
        $followNoFlag = false; // recent_no_follow 标记
        $followBoundary = ''; // 边界时间
        $obtainType = isset($keyword['obtain_type']) ? trim((string)$keyword['obtain_type']) : '';
        $obtainTimeRange = isset($keyword['obtain_time']) ? trim((string)$keyword['obtain_time']) : '';
        $obtainStartTime = '';
        $obtainEndTime = '';
        list($obtainStartTime, $obtainEndTime) = $this->parseDateRangeString($obtainTimeRange);

        if (!empty($keyword['timebucket'])) {
            $mapAtTime[] = $keyword['timebucket'];
        }
        $selectedKhRank = isset($keyword['kh_rank']) ? trim((string)$keyword['kh_rank']) : '';
        if ($selectedKhRank !== '') {
            $mapKhRank = $this->buildKhRankCompatWhere($selectedKhRank, 'kh_rank');
        }
        if (!empty($keyword['phone'])) {
            $mapPhone = $this->getContactSearch($keyword['phone']);
        }
        if (!empty($keyword['kh_name'])) {
            $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        }
        if (!empty($keyword['oper_user'])) {
            $where[] = ['oper_user', 'like', '%' . $keyword['oper_user'] . '%'];
        }
        if (isset($keyword['inquiry_id']) && $keyword['inquiry_id'] !== '' && $keyword['inquiry_id'] !== null) {
            $mapInquiry = ['inquiry_id' => $keyword['inquiry_id']];
        }
        if (isset($keyword['port_id']) && $keyword['port_id'] !== '' && $keyword['port_id'] !== null) {
            $mapPort = ['port_id' => $keyword['port_id']];
        }
        if (isset($keyword['product_name']) && trim((string)$keyword['product_name']) !== '') {
            $mapProductName = ['product_name' => trim((string)$keyword['product_name'])];
        }

        if (!empty($keyword['__follow_filter']) && !empty($keyword['__follow_boundary'])) {
            $ff = $keyword['__follow_filter'];
            $bd = $keyword['__follow_boundary'];
            if ($ff === 'recent_follow') {
                $mapFollow = [['last_up_time', '>=', $bd]];
            } elseif ($ff === 'recent_no_follow') {
                $followNoFlag = true;
                $followBoundary = $bd;
            }
        }

        $configService = new LiberumConfigService();
        $ruleEffectiveDate = $configService->getDateValue('rule_effective_date', '2026-06-01');
        $operationAssignStartTime = $ruleEffectiveDate . ' 00:00:00';

        $pickExistsSql = "EXISTS (
            SELECT 1
            FROM crm_liberum_pick_log p
            WHERE p.is_deleted = 0
              AND (
                  p.leads_id = crm_leads.id
                  OR p.active_leads_id = crm_leads.id
              )
        )";
        $pickTimeField = $this->getLiberumPickLogTimeField();
        $pickExistsWithTimeSql = $pickExistsSql;
        if ($obtainStartTime !== '' && $obtainEndTime !== '' && $pickTimeField !== '') {
            $pickExistsWithTimeSql = "EXISTS (
                SELECT 1
                FROM crm_liberum_pick_log p
                WHERE p.is_deleted = 0
                  AND (
                      p.leads_id = crm_leads.id
                      OR p.active_leads_id = crm_leads.id
                  )
                  AND p.{$pickTimeField} BETWEEN '{$obtainStartTime}' AND '{$obtainEndTime}'
            )";
        }
        $operationAssignSql = "(crm_leads.oper_user IS NOT NULL AND TRIM(crm_leads.oper_user) <> '')";
        $operationAssignEffectiveSql = "({$operationAssignSql} AND crm_leads.at_time >= '{$operationAssignStartTime}')";
        $obtainTypeNameSql = "CASE
            WHEN {$pickExistsSql} THEN '公海领取'
            WHEN {$operationAssignEffectiveSql} THEN '运营分配'
            ELSE '自己创建'
        END AS obtain_type_name";

        $query = Db::table('crm_leads')
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapInquiry)
            ->where($mapKhRank)
            ->where($mapPort)
            ->where($mapAtTime)
            ->where($mapFollow)
            ->where($where)
            ->where(['status' => 1, 'issuccess' => -1])
            ->where(['pr_user' => $username])
            ->where($mapProductName)
            ->where(function ($q) use ($followNoFlag, $followBoundary) {
                if ($followNoFlag) {
                    $q->whereNull('last_up_time')
                        ->whereOr('last_up_time', '<', $followBoundary);
                }
            });

        if ($obtainType === 'liberum_pick') {
            $query->whereRaw($pickExistsSql);
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                if ($pickTimeField !== '') {
                    $query->whereRaw($pickExistsWithTimeSql);
                } else {
                    $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
                }
            }
        } elseif ($obtainType === 'operation_assign') {
            $query->whereRaw('NOT (' . $pickExistsSql . ')')
                ->whereRaw($operationAssignSql)
                ->where('at_time', '>=', $operationAssignStartTime);
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
            }
        } elseif ($obtainType === 'self_create') {
            $query->whereRaw('NOT (' . $pickExistsSql . ')')
                ->whereRaw('NOT (' . $operationAssignEffectiveSql . ')');
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
            }
        }

        // 颜色筛选：在 count/paginate 之前进入统一 Builder（含快速跟进复用本方法）
        $colorFilter = isset($keyword['color_filter']) ? trim((string)$keyword['color_filter']) : '';
        $rowMarkAdminId = isset($keyword['__row_mark_admin_id'])
            ? (int)$keyword['__row_mark_admin_id']
            : (int)Session::get('aid');
        (new ClientRowMarkService())->applyColorFilterToQuery($query, $rowMarkAdminId, $colorFilter, 1);

        return $query
            ->field('*, ' . $obtainTypeNameSql)
            ->order('at_time desc')
            ->paginate(['list_rows' => $pageSize, 'page' => $page])
            ->toArray();
    }

    /**
     * 快速跟进列表（查询口径完全复用“我的客户”）
     */
    public function getQuickFollowList($page, $pageSize, $username, $keyword = [])
    {
        return $this->getMyClientList($page, $pageSize, $username, $keyword);
    }

    /**
     * 跟进弹窗客户详情
     * 通过模型层统一查询，保证返回 next_up_time。
     */
    public function getFollowClientDetailById($clientId)
    {
        return Db::table('crm_leads')
            ->where(['id' => (int)$clientId])
            ->field('*')
            ->find();
    }

    /**
     * 客户详情页数据
     */
    public function getClientDetailById($clientId)
    {
        return Db::table('crm_leads')
            ->where('id', (int)$clientId)
            ->where('status', 1)
            ->field('*')
            ->find();
    }

    /**
     * 成交客户基础信息（用于关联订单权限校验）
     */
    public function getSuccessClientById($clientId)
    {
        return Db::table('crm_leads')
            ->where('id', (int)$clientId)
            ->where('issuccess', 1)
            ->where('status', 1)
            ->field('id,kh_name,issuccess,status,pr_user,pr_user_bef')
            ->find();
    }

    /**
     * 按指定状态获取可批量变更的客户基础信息
     */
    public function getBatchStatusClients(array $ids, int $fromIsSuccess, int $status = 1): array
    {
        if (empty($ids)) {
            return [];
        }

        $rows = Db::table('crm_leads')
            ->where('id', 'in', $ids)
            ->where('status', $status)
            ->where('issuccess', $fromIsSuccess)
            ->field('id,kh_name,issuccess,status')
            ->select();

        if (is_object($rows) && method_exists($rows, 'toArray')) {
            return $rows->toArray();
        }
        return is_array($rows) ? $rows : [];
    }

    /**
     * 批量更新客户成交状态（仅更新有效客户且当前状态匹配的数据）
     */
    public function batchUpdateIsSuccess(array $ids, int $fromIsSuccess, int $toIsSuccess, string $utTime, int $status = 1)
    {
        if (empty($ids)) {
            return 0;
        }

        return Db::table('crm_leads')
            ->where('id', 'in', $ids)
            ->where('status', $status)
            ->where('issuccess', $fromIsSuccess)
            ->update([
                'issuccess' => $toIsSuccess,
                'ut_time' => $utTime
            ]);
    }

    //查询
    public function getClientSearchList($page, $limit, $keyword)
    {

        $mapAtTime = []; //添加时间
        $mapKhRank = []; //客户级别
        $mapKhStatus = []; //客户状态
        $mapPhone = []; //手机号模糊查询
        $mapKhName = []; //客户名称
        $mapXsSource = []; //线索/客户来源
        $mapPrUser = []; //业务员/负责人

        if (!empty($keyword['timebucket'])) {
            $mapAtTime[] = $keyword['timebucket'];
        }
        $selectedKhRank = isset($keyword['kh_rank']) ? trim((string)$keyword['kh_rank']) : '';
        if ($selectedKhRank !== '') {
            $mapKhRank = $this->buildKhRankCompatWhere($selectedKhRank, 'kh_rank');
        }

        if ($keyword['kh_status'] != '') {

            $mapKhStatus =  ['kh_status' => $keyword['kh_status']];
        }

        if ($keyword['phone'] != '') {
            $mapPhone = $this->getContactSearch($keyword['phone']);
        }

        if ($keyword['kh_name'] != '') {
            $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        }

        if ($keyword['xs_source'] != '') {

            $mapXsSource =  ['xs_source' => $keyword['xs_source']];
        }

        if ($keyword['pr_user'] != '') {
            $mapPrUser = [['pr_user', 'like', '%' . $keyword['pr_user'] . '%']];
        }
        $current_admin = Admin::getMyInfo();
        $team_name = $current_admin['team_name'] ?? '';
        $a_where = [];
        if (strpos($current_admin['org'], 'admin') === false) {
            // 使用无 HTTP 副作用的组织条件，避免 new Controller 触发鉴权/缓存初始化
            $a_where = [OrgWhereHelper::getOrgWhere($current_admin['org'])];
        }
        $usernames  = [$current_admin['username']];
        if ($current_admin['group_id'] == 1) {
            $usernames = [];
            if ($a_where) {
                $usernames = Db::name('admin')->where($a_where)->column('username');
            }
        } else if ($team_name) {
            // 主管查看直属下属及自己的客户
            $usernames = Db::name('admin')->where('team_name', $team_name)->where($a_where)->column('username');
        }

        $result  = Db::table('crm_leads')
            ->where(function ($query) use ($usernames) {
                if ($usernames) {
                    $query->whereIn('pr_user', $usernames);
                }
            })
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapKhStatus)
            ->where($mapKhRank)
            ->where($mapXsSource)
            ->where($mapPrUser)
            ->where($mapAtTime)
            ->where(['status' => 1, 'issuccess' => -1])
            ->order('at_time desc')
            ->paginate(array('list_rows' => $limit, 'page' => $page))
            ->toArray();

        //数据集判断方式
        //if($result->isEmpty()){return null;}
        if ($result['total'] == 0) {
            return null;
        } else {
            return $result;
        }
    }


    public function getContactSearch($phone)
    {
        $phone = trim((string)$phone);
        if ($phone === '') {
            return []; // 不加条件
        }

        // 用户可能输入含空格/短横线/国家码，取数字部分做模糊
        $phoneKeyword = preg_replace('/\D+/', '', $phone);

        $rows = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->where('contact_type', 'in', [1, 3]) // 1主 3辅:contentReference[oaicite:4]{index=4}
            ->where('contact_value', 'like', "%{$phoneKeyword}%")
            ->field('leads_id')
            ->select();

        $leadsIds = array_column($rows, 'leads_id');

        if (empty($leadsIds)) {
            // 返回一个必不成立条件，避免 SQL 报错
            return [['id', '=', -1]];
        }
        return [['id', 'in', $leadsIds]];
    }


    // 在 application/admin/model/Client.php 内新增以下方法
    public function getJointClientSearchList($page, $limit, $keyword)
    {
        $mapAtTime   = [];
        $mapKhRank   = [];
        $mapKhStatus = [];
        $mapPhone    = [];
        $mapKhName   = [];
        $mapXsSource = [];
        $where       = [];
        $mapInquiry = [];
        $mapPort    = [];

        // 时间范围（控制器已转成 between 等 where 数组）
        if (!empty($keyword['timebucket'])) {
            $mapAtTime[] = $keyword['timebucket'];
        }
        if ($keyword['kh_rank'] !== '' && $keyword['kh_rank'] !== null) {
            $mapKhRank = $this->buildKhRankCompatWhere($keyword['kh_rank'], 'kh_rank');
        }
        if ($keyword['kh_status'] !== '' && $keyword['kh_status'] !== null) {
            $mapKhStatus = ['kh_status' => $keyword['kh_status']];
        }
        if (!empty($keyword['phone'])) {
            // 复用你已有的按电话查 leads_id 的逻辑（需在本模型中存在 getContactSearch 方法，TP5.1 版）
            $mapPhone = $this->getContactSearch($keyword['phone']);
        }
        if (!empty($keyword['oper_user'])) {
            $where[] = ['oper_user', 'like', '%' . $keyword['oper_user'] . '%'];
        }
        if (!empty($keyword['kh_name'])) {
            $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        }
        if ($keyword['xs_source'] !== '' && $keyword['xs_source'] !== null) {
            $mapXsSource = ['xs_source' => $keyword['xs_source']];
        }

        $mapSourcePort = []; // 来源端口
        if (!empty($keyword['source_port'])) {
            $mapSourcePort = ['source_port' => $keyword['source_port']];
        }
        if ($keyword['inquiry_id'] !== '' && $keyword['inquiry_id'] !== null) {
            $mapInquiry = ['inquiry_id' => $keyword['inquiry_id']];
        }
        if ($keyword['port_id'] !== '' && $keyword['port_id'] !== null) {
            $mapPort = ['port_id' => $keyword['port_id']];
        }
                // 当前登录用户，只取"我作为协同人"的客户，且不是我负责
        $currentUsername = session('username');
        $currentAdminId  = session('aid');

        // 成交状态筛选：空=全部(1/-1)；'1'=已成交；'-1'=未成交；非法参数构造不匹配结果
        $successFilter = isset($keyword['issuccess'])
            ? trim((string)$keyword['issuccess'])
            : '';

        $query = Db::table('crm_leads')
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapInquiry)      // **新增：按所属渠道筛选**  
            ->where($mapKhRank)
            ->where($mapXsSource)
            ->where($mapPort)         // **新增：按运营端口筛选**  
            ->where($mapAtTime)
            ->where($where)
            ->where('status', 1)
            ->where('pr_user', '<>', $currentUsername)                    // 负责人不是我
            ->where(function ($query) use ($currentAdminId) {
                $query->whereRaw("FIND_IN_SET('{$currentAdminId}', joint_person)");
            });

        if ($successFilter === '') {
            $query->whereIn('issuccess', [1, -1]);
        } elseif ($successFilter === '1') {
            $query->where('issuccess', 1);
        } elseif ($successFilter === '-1') {
            $query->where('issuccess', -1);
        } else {
            // 非法参数：构造必不成立条件，避免扩大查询范围或 SQL 错误
            $query->where('id', -1);
        }

        $result = $query
            ->order('at_time desc')
            ->paginate(['list_rows' => $limit, 'page' => $page])
            ->toArray();

        return ($result['total'] == 0) ? null : $result;
    }



    //个人查询
    public function getPersonClientSearchList($page, $limit, $keyword)
    {


        $mapAtTime = []; //添加时间
        $mapKhRank = []; //客户级别
        $mapKhStatus = []; //客户状态
        $mapPhone = []; //手机号模糊查询
        $mapKhName = []; //客户名称
        $mapXsSource = []; //线索/客户来源
        $where = [];
        $mapInquiry = [];
        $mapPort    = [];
        $mapProductName = []; // 产品名称（存储产品ID）


        if (!empty($keyword['timebucket'])) {
            $mapAtTime[] = $keyword['timebucket'];
        }

        $selectedKhRank = isset($keyword['kh_rank']) ? trim((string)$keyword['kh_rank']) : '';
        if ($selectedKhRank !== '') {
            $mapKhRank = $this->buildKhRankCompatWhere($selectedKhRank, 'kh_rank');
        }

        if ($keyword['kh_status'] != '') {

            $mapKhStatus =  ['kh_status' => $keyword['kh_status']];
        }

        if ($keyword['inquiry_id'] != '') {
            $mapInquiry = ['inquiry_id' => $keyword['inquiry_id']];
        }

        if ($keyword['phone'] != '') {
            $mapPhone = $this->getContactSearch($keyword['phone']);
        }

        if (!empty($keyword['oper_user'])) {
            $where[] = ['oper_user', 'like', '%' . $keyword['oper_user'] . '%'];
        }

        if ($keyword['kh_name'] != '') {
            $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        }

        if ($keyword['xs_source'] != '') {

            $mapXsSource =  ['xs_source' => $keyword['xs_source']];
        }

        if ($keyword['port_id'] != '') {
            $mapPort = ['port_id' => $keyword['port_id']];
        }

        if (isset($keyword['product_name']) && $keyword['product_name'] !== '' && $keyword['product_name'] !== null) {
            $mapProductName = ['product_name' => $keyword['product_name']];
        }

        $mapSourcePort = []; // 来源端口
        if (!empty($keyword['source_port'])) {
            $mapSourcePort = ['source_port' => $keyword['source_port']];
        }

        $obtainType = isset($keyword['obtain_type']) ? trim((string)$keyword['obtain_type']) : '';
        $obtainTimeRange = isset($keyword['obtain_time']) ? trim((string)$keyword['obtain_time']) : '';
        $obtainStartTime = '';
        $obtainEndTime = '';
        list($obtainStartTime, $obtainEndTime) = $this->parseDateRangeString($obtainTimeRange);
        $configService = new LiberumConfigService();
        $ruleEffectiveDate = $configService->getDateValue('rule_effective_date', '2026-06-01');
        $operationAssignStartTime = $ruleEffectiveDate . ' 00:00:00';

        $pickExistsSql = "EXISTS (
            SELECT 1
            FROM crm_liberum_pick_log p
            WHERE p.is_deleted = 0
              AND (
                  p.leads_id = crm_leads.id
                  OR p.active_leads_id = crm_leads.id
              )
        )";
        $pickTimeField = $this->getLiberumPickLogTimeField();
        $pickExistsWithTimeSql = $pickExistsSql;
        if ($obtainStartTime !== '' && $obtainEndTime !== '' && $pickTimeField !== '') {
            $pickExistsWithTimeSql = "EXISTS (
                SELECT 1
                FROM crm_liberum_pick_log p
                WHERE p.is_deleted = 0
                  AND (
                      p.leads_id = crm_leads.id
                      OR p.active_leads_id = crm_leads.id
                  )
                  AND p.{$pickTimeField} BETWEEN '{$obtainStartTime}' AND '{$obtainEndTime}'
            )";
        }
        $operationAssignSql = "(crm_leads.oper_user IS NOT NULL AND TRIM(crm_leads.oper_user) <> '')";
        $operationAssignEffectiveSql = "({$operationAssignSql} AND crm_leads.at_time >= '{$operationAssignStartTime}')";
        $obtainTypeNameSql = "CASE
            WHEN {$pickExistsSql} THEN '公海领取'
            WHEN {$operationAssignEffectiveSql} THEN '运营分配'
            ELSE '自己创建'
        END AS obtain_type_name";

        // 【新增-跟进筛选】最新跟进时间筛选条件
        $mapFollow = [];
        $followNoFlag = false; // recent_no_follow 标记
        $followBoundary = ''; // 边界时间（用于 recent_no_follow）

        // 【新增-跟进筛选】处理最新跟进时间筛选
        if (!empty($keyword['__follow_filter']) && !empty($keyword['__follow_boundary'])) {
            $ff = $keyword['__follow_filter'];
            $bd = $keyword['__follow_boundary'];

            if ($ff === 'recent_follow') {
                // 最近有跟进：last_up_time >= 边界
                $mapFollow = [['last_up_time', '>=', $bd]];
            } elseif ($ff === 'recent_no_follow') {
                // 最近无跟进（反选）：last_up_time IS NULL OR last_up_time < 边界
                // 需要用闭包实现 OR 条件，此处设置标记
                $followNoFlag = true;
                $followBoundary = $bd;
            }
        }

        $query  = Db::table('crm_leads')
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapInquiry)     // 使用所属渠道筛选
            ->where($mapKhRank)
            ->where($mapXsSource)
            ->where($mapProductName) // 产品名称按产品ID精确筛选
            ->where($mapPort)        // 使用运营端口筛选
            ->where($mapAtTime)
            ->where($mapFollow)      // 【新增-跟进筛选】最新跟进时间筛选（recent_follow）
            ->where($where)
            ->where(['status' => 1, 'issuccess' => -1]) //0 线索，1客户，2公海
            ->where(['pr_user' => session('username')]) //负责人
            ->where(function($q) use ($followNoFlag, $followBoundary) {
                // 【新增-跟进反选】最近无跟进：last_up_time IS NULL OR last_up_time < 边界
                if ($followNoFlag) {
                    $q->whereNull('last_up_time')
                      ->whereOr('last_up_time', '<', $followBoundary);
                }
            });

        if ($obtainType === 'liberum_pick') {
            $query->whereRaw($pickExistsSql);
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                if ($pickTimeField !== '') {
                    $query->whereRaw($pickExistsWithTimeSql);
                } else {
                    $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
                }
            }
        } elseif ($obtainType === 'operation_assign') {
            $query->whereRaw('NOT (' . $pickExistsSql . ')')
                ->whereRaw($operationAssignSql)
                ->where('at_time', '>=', $operationAssignStartTime);
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
            }
        } elseif ($obtainType === 'self_create') {
            $query->whereRaw('NOT (' . $pickExistsSql . ')')
                ->whereRaw('NOT (' . $operationAssignEffectiveSql . ')');
            if ($obtainStartTime !== '' && $obtainEndTime !== '') {
                $query->where('at_time', 'between', [$obtainStartTime, $obtainEndTime]);
            }
        }

        // 颜色筛选：与 getMyClientList / 快速跟进统一 SQL 口径
        $colorFilter = isset($keyword['color_filter']) ? trim((string)$keyword['color_filter']) : '';
        $rowMarkAdminId = isset($keyword['__row_mark_admin_id'])
            ? (int)$keyword['__row_mark_admin_id']
            : (int)Session::get('aid');
        (new ClientRowMarkService())->applyColorFilterToQuery($query, $rowMarkAdminId, $colorFilter, 1);

        $result = $query
            ->field('*, ' . $obtainTypeNameSql)
            ->order('at_time desc')
            ->paginate(array('list_rows' => $limit, 'page' => $page))
            ->toArray();

        //数据集判断方式
        //if($result->isEmpty()){return null;}
        if ($result['total'] == 0) {
            return null;
        } else {
            return $result;
        }
    }

    //检查客户
    /**
     * 检查客户统一查询 Builder（列表分页与 Excel 全量导出共用同一口径）
     *
     * @param array $keyword
     * @param array $visibleUsers
     * @param array $currentAdmin
     * @return array|null {query: Query, idIn: int[]} 无权限时返回 null
     */
    public function buildCheckClientQuery(array $keyword, array $visibleUsers = [], array $currentAdmin = [])
    {
        $mapIsSuccess = [];
        if (isset($keyword['issuccess']) && $keyword['issuccess'] !== '') {
            $isSuccess = (int)$keyword['issuccess'];
            if (in_array($isSuccess, [-1, 1], true)) {
                $mapIsSuccess = [['l.issuccess', '=', $isSuccess]];
            }
        }

        $adminId       = isset($currentAdmin['admin_id']) ? (int)$currentAdmin['admin_id'] : (int)session('aid');
        $adminGroupId  = isset($currentAdmin['group_id']) ? (int)$currentAdmin['group_id'] : (int)session('group_id');
        $currentUser   = isset($currentAdmin['username']) ? trim((string)$currentAdmin['username']) : trim((string)session('username'));
        $isSuperAdmin  = ($adminId === 1 || $adminGroupId === 1 || !empty($currentAdmin['is_super_admin']));

        // “检查客户”使用业务员精确筛选；先从基础 keyword 移除，避免被客户列表基础查询中的 like 影响
        $selectedPrUser = isset($keyword['pr_user']) ? trim((string)$keyword['pr_user']) : '';
        $idIn = [];
        if (!empty($keyword['__id_in']) && is_array($keyword['__id_in'])) {
            $seenIdIn = [];
            foreach ($keyword['__id_in'] as $idInItem) {
                $idInVal = (int)$idInItem;
                if ($idInVal > 0 && !isset($seenIdIn[$idInVal])) {
                    $seenIdIn[$idInVal] = 1;
                    $idIn[] = $idInVal;
                }
            }
        }
        $baseKeyword = (array)$keyword;
        $baseKeyword['pr_user'] = '';
        unset($baseKeyword['__id_in'], $baseKeyword['team_name']);

        // 基础口径对齐“客户列表”查询链路
        $query = $this->buildClientSearchAllBaseQuery($baseKeyword, $isSuperAdmin);
        $query->where($mapIsSuccess);
        if (!empty($idIn)) {
            $query->whereIn('l.id', $idIn);
        }

        // 检查客户扩展筛选：产品名称
        // 前端提交代表性产品 ID → 查名称 → 同名产品 ID 集合 → whereIn（不绕开本 Builder 权限条件）
        $rawProductParam = isset($keyword['product_name']) ? (string)$keyword['product_name'] : '';
        if ($rawProductParam !== '') {
            // 合法正整数才继续；非法参数必须空结果，不可因 (int) 转成 0 而跳过筛选
            if (!preg_match('/^[1-9]\d*$/', $rawProductParam)) {
                $query->where('l.id', -1);
            } else {
                $productId = (int)$rawProductParam;
                $productRow = Db::table('crm_products')
                    ->where('id', $productId)
                    ->field('product_name')
                    ->find();
                $productName = is_array($productRow) && array_key_exists('product_name', $productRow)
                    ? $productRow['product_name']
                    : null;
                if ($productName === null || $productName === '') {
                    $query->where('l.id', -1);
                } else {
                    // 同名集合不做 is_deleted=0，兼容历史关联到已软删产品的客户
                    $productIds = Db::table('crm_products')
                        ->where('product_name', $productName)
                        ->column('id');
                    if (empty($productIds)) {
                        $query->where('l.id', -1);
                    } else {
                        $query->whereIn('l.product_name', $productIds);
                    }
                }
            }
        }

        // 检查客户扩展筛选：运营人员
        if (!empty($keyword['oper_user'])) {
            $query->where('l.oper_user', 'like', '%' . trim((string)$keyword['oper_user']) . '%');
        }

        // 检查客户扩展筛选：跟进类型 + 天数
        $followNoFlag = false;
        $followBoundary = '';
        if (!empty($keyword['__follow_filter']) && !empty($keyword['__follow_boundary'])) {
            $ff = (string)$keyword['__follow_filter'];
            $bd = (string)$keyword['__follow_boundary'];
            if ($ff === 'recent_follow') {
                $query->where('l.last_up_time', '>=', $bd);
            } elseif ($ff === 'recent_no_follow') {
                $followNoFlag = true;
                $followBoundary = $bd;
            }
        }

        if ($followNoFlag) {
            $query->where(function ($q) use ($followBoundary) {
                $q->whereNull('l.last_up_time')
                  ->whereOr('l.last_up_time', '<', $followBoundary);
            });
        }

        // 检查客户权限：仅非超级管理员叠加负责人可见范围
        $visibleUsers = array_values(array_unique(array_filter(array_map('trim', (array)$visibleUsers))));
        if (!$isSuperAdmin) {
            if (empty($visibleUsers) && $currentUser !== '') {
                $visibleUsers = [$currentUser];
            }
            if (!empty($visibleUsers) || $currentUser !== '') {
                $query->where(function ($q) use ($visibleUsers, $currentUser) {
                    // 负责人
                    if (!empty($visibleUsers)) {
                        $q->whereIn('l.pr_user', $visibleUsers);
                    }

                    // 协同人（支持 joint_person JSON 或逗号）
                    if ($currentUser !== '') {
                        $adminId = Db::name('admin')
                            ->where('username', $currentUser)
                            ->value('admin_id');

                        if ($adminId) {
                            $adminId = (int)$adminId;
                            $q->whereOrRaw("FIND_IN_SET('{$adminId}', l.joint_person)")
                              ->whereOrRaw("FIND_IN_SET('{$adminId}', REPLACE(REPLACE(REPLACE(l.joint_person, '[', ''), ']', ''), '\"', ''))");
                        }
                    }
                });
            } else {
                return null;
            }
        }

        // 检查客户扩展筛选：团队名称（admin.team_name → username → l.pr_user）
        $selectedTeamName = isset($keyword['team_name']) ? trim((string)$keyword['team_name']) : '';
        if ($selectedTeamName !== '') {
            $teamUsernames = Db::name('admin')
                ->where('team_name', $selectedTeamName)
                ->where('username', '<>', '')
                ->column('username');
            $teamUsernames = array_values(array_unique(array_filter(array_map('trim', (array)$teamUsernames))));

            // 普通权限：团队成员 ∩ visibleUsers，只收窄不扩大
            if (!$isSuperAdmin) {
                $teamUsernames = array_values(array_intersect($teamUsernames, $visibleUsers));
            }

            if (empty($teamUsernames)) {
                $query->where('l.id', -1);
            } else {
                $query->whereIn('l.pr_user', $teamUsernames);
            }
        }

        // 业务员筛选：精确匹配，并校验非超级管理员的权限范围
        if ($selectedPrUser !== '') {
            if (!$isSuperAdmin && (empty($visibleUsers) || !in_array($selectedPrUser, $visibleUsers, true))) {
                // 不返回 null，避免分页异常
                $query->where('l.id', -1);
            }
            $query->where('l.pr_user', '=', $selectedPrUser);
        }

        return [
            'query' => $query,
            'idIn'  => $idIn,
        ];
    }

    public function getCheckClientSearchList($page, $limit, $keyword, array $visibleUsers = [], array $currentAdmin = [])
    {
        $page  = max(1, (int)$page);
        $limit = max(1, (int)$limit);

        $built = $this->buildCheckClientQuery((array)$keyword, $visibleUsers, $currentAdmin);
        if ($built === null) {
            return null;
        }

        $query = $built['query'];
        $idIn  = $built['idIn'];

        $total = (int)(clone $query)->distinct(true)->count('l.id');
        if ($total === 0) {
            return null;
        }

        $rowQuery = (clone $query)
            ->field('l.*')
            ->order('l.at_time desc');
        if (!empty($idIn)) {
            $rows = $rowQuery->select();
        } else {
            $rows = $rowQuery->page($page, $limit)->select();
        }
        if (is_object($rows) && method_exists($rows, 'toArray')) {
            $rows = $rows->toArray();
        } elseif (!is_array($rows)) {
            $rows = [];
        }
        if (!empty($idIn)) {
            $deduped = [];
            $seenRowId = [];
            foreach ($rows as $row) {
                $rowId = isset($row['id']) ? (int)$row['id'] : 0;
                if ($rowId > 0 && !isset($seenRowId[$rowId])) {
                    $seenRowId[$rowId] = 1;
                    $deduped[] = $row;
                }
            }
            $rows = $deduped;
            $total = count($rows);
        }

        // 兼容检查客户页面展示字段：主/辅电话
        $leadIds = array_values(array_unique(array_filter(array_column($rows, 'id'))));
        $phoneMap = [];
        if (!empty($leadIds)) {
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
        }
        foreach ($rows as &$row) {
            $lid = (int)$row['id'];
            $row['main_phone'] = isset($phoneMap[$lid]) ? $phoneMap[$lid]['main'] : '';
            $row['aux_phone']  = isset($phoneMap[$lid]) ? $phoneMap[$lid]['aux'] : '';
        }
        unset($row);

        return [
            'data'  => $rows,
            'total' => $total,
        ];
    }


    //成交客户查询
    public function getChengjiaoClientSearchList($page, $limit, $keyword, $sortField = '', $sortOrder = '')
    {


        $mapAtTime = []; //添加时间
        $mapKhRank = []; //客户级别
        $mapKhStatus = []; //客户状态
        $mapPhone = []; //手机号模糊查询
        $mapKhName = []; //客户名称
        $mapXsSource = []; //线索/客户来源
        $mapPrUser = []; //业务员/负责人

        // 权限：非超级管理员（aid!=1）强制绑定当前登录用户，禁止信任客户端 keyword[pr_user]
        // 与 successCliList 口径一致；超级管理员才可按请求参数筛选业务员
        if ((int)session('aid') === 1) {
            $selectedPrUser = isset($keyword['pr_user']) ? trim((string)$keyword['pr_user']) : '';
            if ($selectedPrUser !== '') {
                $mapPrUser['pr_user'] = $selectedPrUser;
            }
        } else {
            $mapPrUser['pr_user'] = session('username');
        }
        // 日期条件由 Controller::buildTimeWhere 标准化后写入 keyword['timebucket']
        if (!empty($keyword['timebucket'])) {
            $mapAtTime[] = $keyword['timebucket'];
        }

        if ($keyword['kh_rank'] != '') {
            $mapKhRank = $this->buildKhRankCompatWhere($keyword['kh_rank'], 'kh_rank');
        }

        if ($keyword['kh_status'] != '') {

            $mapKhStatus =  ['kh_status' => $keyword['kh_status']];
        }

        if ($keyword['phone'] != '') {
            $mapPhone = $this->getContactSearch($keyword['phone']);
        }

        if ($keyword['kh_name'] != '') {
            $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        }

        if ($keyword['xs_source'] != '') {

            $mapXsSource =  ['xs_source' => $keyword['xs_source']];
        }



        $query = Db::table('crm_leads')
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapKhStatus)
            ->where($mapKhRank)
            ->where($mapXsSource)
            ->where($mapAtTime)
            ->where($mapPrUser)
            ->where(['status' => 1, 'issuccess' => 1]); //0 线索，1客户，2公海

        // 成交日期 EXISTS：与 SuccessClientOrderService::getDealTimesByLeadIds 关联口径一致
        // contact 等值匹配，不对索引列包 TRIM；不 JOIN 订单，避免一人多单导致客户行重复；须在 paginate 前生效
        // 月份快捷：同一 EXISTS 内多月 OR（半开区间）；与单段 deal_time 条件互斥（由 Controller 保证）
        $dealMonthRanges = (isset($keyword['__deal_month_ranges']) && is_array($keyword['__deal_month_ranges']))
            ? $keyword['__deal_month_ranges']
            : [];
        $monthOrParts = [];
        $monthBind = [];
        $monthIdx = 0;
        foreach ($dealMonthRanges as $range) {
            if (!is_array($range)) {
                continue;
            }
            $rangeStart = isset($range['start']) ? trim((string)$range['start']) : '';
            $rangeEnd = isset($range['end']) ? trim((string)$range['end']) : '';
            if (!preg_match('/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/', $rangeStart)
                || !preg_match('/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/', $rangeEnd)) {
                continue;
            }
            $startKey = 'deal_month_start_' . $monthIdx;
            $endKey = 'deal_month_end_' . $monthIdx;
            $monthOrParts[] = '(o.order_time >= :' . $startKey . ' AND o.order_time < :' . $endKey . ')';
            $monthBind[$startKey] = $rangeStart;
            $monthBind[$endKey] = $rangeEnd;
            $monthIdx++;
            if ($monthIdx >= 12) {
                break;
            }
        }

        if (!empty($monthOrParts)) {
            $existsSql = 'EXISTS (
                SELECT 1
                FROM crm_contacts c
                INNER JOIN crm_client_order o ON o.contact = c.contact_value
                WHERE c.leads_id = crm_leads.id
                  AND c.is_delete = 0
                  AND c.contact_type IN (1, 3)
                  AND c.contact_value <> \'\'
                  AND o.contact <> \'\'
                  AND o.check_status = 2
                  AND o.is_deleted = 0
                  AND o.order_time IS NOT NULL
                  AND o.order_time <> \'0000-00-00 00:00:00\'
                  AND o.order_time <> \'0000-00-00\'
                  AND (' . implode(' OR ', $monthOrParts) . ')
            )';
            $query->whereRaw($existsSql, $monthBind);
        } else {
            $dealStart = isset($keyword['__deal_order_time_start']) ? trim((string)$keyword['__deal_order_time_start']) : '';
            $dealEnd = isset($keyword['__deal_order_time_end']) ? trim((string)$keyword['__deal_order_time_end']) : '';
            if ($dealStart !== '') {
                $existsSql = 'EXISTS (
                    SELECT 1
                    FROM crm_contacts c
                    INNER JOIN crm_client_order o ON o.contact = c.contact_value
                    WHERE c.leads_id = crm_leads.id
                      AND c.is_delete = 0
                      AND c.contact_type IN (1, 3)
                      AND c.contact_value <> \'\'
                      AND o.contact <> \'\'
                      AND o.check_status = 2
                      AND o.is_deleted = 0
                      AND o.order_time IS NOT NULL
                      AND o.order_time <> \'0000-00-00 00:00:00\'
                      AND o.order_time <> \'0000-00-00\'
                      AND o.order_time >= :deal_order_time_start
                ';
                $bind = ['deal_order_time_start' => $dealStart];
                if ($dealEnd !== '') {
                    $existsSql .= ' AND o.order_time <= :deal_order_time_end';
                    $bind['deal_order_time_end'] = $dealEnd;
                }
                $existsSql .= ')';
                $query->whereRaw($existsSql, $bind);
            }
        }

        // 订单利润合计区间（客户级 profit_total）：0 为合法值，禁止 empty/array_filter；Controller 已校验
        $minProfitTotal = isset($keyword['min_profit_total']) && trim((string)$keyword['min_profit_total']) !== ''
            ? (float)$keyword['min_profit_total']
            : null;
        $maxProfitTotal = isset($keyword['max_profit_total']) && trim((string)$keyword['max_profit_total']) !== ''
            ? (float)$keyword['max_profit_total']
            : null;

        // 筛选完成后、分页前：选出 profit_total、利润区间过滤并按白名单排序（Service 内再次校验 field/order）
        (new SuccessClientOrderService())->applySuccessClientProfitQuery(
            $query,
            $sortField,
            $sortOrder,
            'crm_leads',
            $minProfitTotal,
            $maxProfitTotal
        );

        $result = $query
            // ->where(['pr_user' => session('username')]) //负责人
            ->paginate(array('list_rows' => $limit, 'page' => $page))
            ->toArray();

        //数据集判断方式
        //if($result->isEmpty()){return null;}
        if ($result['total'] == 0) {
            return null;
        } else {
            return $result;
        }
    }


    /**
     * 客户列表（全部）基础查询：
     * - 与 getClientSearchListAll() 使用完全一致的筛选/权限/时间口径
     * - 不负责分页
     * - 不负责展示字段格式化
     */
    public function buildClientSearchAllBaseQuery(array $keyword = [], bool $skipOrgUserLimit = false)
    {
        $keyword = array_merge([
            'timebucket' => '',
            'kh_rank' => '',
            'kh_status' => '',
            'phone' => '',
            'kh_name' => '',
            'xs_source' => '',
            'pr_user' => '',
            'history_owner_id' => '',
            'inquiry_id' => '',
            'port_id' => '',
        ], $keyword);

        $mapAtTime   = []; // 添加时间
        $mapKhRank   = []; // 客户级别
        $mapKhStatus = []; // 客户状态
        $mapPhone    = []; // 手机号模糊 -> leads_id 集合
        $mapKhName   = []; // 客户名称
        $mapXsSource = []; // 客户来源
        $mapPrUser   = []; // 负责人
        $mapInquiry  = []; // 所属渠道
        $mapPort     = []; // 运营端口

        if (!empty($keyword['timebucket'])) $mapAtTime[] = $keyword['timebucket'];
        if ($keyword['kh_rank']   !== '' && $keyword['kh_rank']   !== null) $mapKhRank   = $this->buildKhRankCompatWhere($keyword['kh_rank'], 'l.kh_rank');
        if ($keyword['kh_status'] !== '' && $keyword['kh_status'] !== null) $mapKhStatus = ['kh_status' => $keyword['kh_status']];
        if (!empty($keyword['phone']))  $mapPhone = $this->getContactSearchAll($keyword['phone'], 'l');
        if (!empty($keyword['kh_name'])) $mapKhName = [['kh_name', 'like', '%' . $keyword['kh_name'] . '%']];
        if ($keyword['xs_source'] !== '' && $keyword['xs_source'] !== null) $mapXsSource = ['xs_source' => $keyword['xs_source']];
        if (!empty($keyword['pr_user'])) $mapPrUser = [['pr_user', 'like', '%' . $keyword['pr_user'] . '%']];
        if ($keyword['inquiry_id'] !== '' && $keyword['inquiry_id'] !== null) $mapInquiry = ['l.inquiry_id' => $keyword['inquiry_id']];
        if ($keyword['port_id'] !== '' && $keyword['port_id'] !== null) $mapPort = ['l.port_id' => $keyword['port_id']];

        $current_admin = Admin::getMyInfo();
        $team_name = $current_admin['team_name'] ?? '';
        $a_where = [];
        if (strpos($current_admin['org'], 'admin') === false) {
            // 使用无 HTTP 副作用的组织条件，避免 new Controller 触发鉴权/缓存初始化
            $a_where = [OrgWhereHelper::getOrgWhere($current_admin['org'])];
        }
        $usernames  = [$current_admin['username']];
        if ($current_admin['group_id'] == 1) {
            $usernames = [];
            if ($a_where) {
                $usernames = Db::name('admin')->where($a_where)->column('username');
            }
        } elseif ($team_name) {
            $usernames = Db::name('admin')->where('team_name', $team_name)->where($a_where)->column('username');
        }

        $query = Db::table('crm_leads')->alias('l')
            ->where($mapPhone)
            ->where($mapKhName)
            ->where($mapKhStatus)
            ->where($mapKhRank)
            ->where($mapXsSource)
            ->where($mapInquiry)
            ->where($mapPort)
            ->where($mapAtTime)
            ->where($mapPrUser)
            ->where('l.status', 1);

        if (!$skipOrgUserLimit) {
            $query->where(function ($subQuery) use ($usernames) {
                if ($usernames) {
                    $subQuery->whereIn('l.pr_user', $usernames);
                }
            });
        }

        $historyOwnerId = (int)$keyword['history_owner_id'];
        if ($historyOwnerId > 0) {
            $query->whereRaw(
                'EXISTS (SELECT 1 FROM crm_client_owner_history h WHERE h.leads_id = l.id AND h.owner_user_id = :history_owner_id)',
                ['history_owner_id' => $historyOwnerId]
            );
        }

        return $query;
    }

    /**
     * 客户列表（全部）最终结果集（用于对齐其它统计口径）：
     * - 与 getClientSearchListAll() 使用同一套 joins + group 去重逻辑
     * - 只选择必要字段（id/pr_user/inquiry_id/port_id），避免额外开销
     * - 不分页、不排序（排序不影响结果集）
     */
    public function buildClientSearchListAllFinalIdQuery(array $keyword = [])
    {
        return $this->buildClientSearchAllBaseQuery($keyword)
            ->leftJoin('crm_contacts c', "c.leads_id = l.id AND c.is_delete = 0 AND c.contact_type IN (1,3)")
            ->field([
                'l.id',
                'l.pr_user',
                'l.inquiry_id',
                'l.port_id',
            ])
            ->group('l.id');
    }

    //客户列表查询所有
    // 查询（客户列表页用）
    public function getClientSearchListAll($page, $limit, $keyword)
    {
        $page = max(1, (int)$page);
        $limit = max(1, (int)$limit);

        // 1) 仅按 leads 主表筛选统计，避免 contacts 一对多放大 total
        $baseQuery = $this->buildClientSearchAllBaseQuery((array)$keyword);
        $total = (int)(clone $baseQuery)->distinct(true)->count('l.id');
        if ($total === 0) {
            return null;
        }

        // 2) 分页只查 leads 当前页
        $rows = (clone $baseQuery)
            ->field('l.*')
            ->order('l.at_time desc')
            ->page($page, $limit)
            ->select();
        if (is_object($rows) && method_exists($rows, 'toArray')) {
            $rows = $rows->toArray();
        } elseif (!is_array($rows)) {
            $rows = [];
        }

        // 3) 批量查询当前页 contacts（主/辅电话 + 职位身份）
        $leadIds = array_values(array_unique(array_filter(array_column($rows, 'id'))));
        $phoneMap = [];
        if (!empty($leadIds)) {
            $contacts = Db::table('crm_contacts')
                ->alias('c')
                ->leftJoin('crm_position_title pt', 'pt.id = c.position_title_id AND pt.is_deleted = 0')
                ->where('c.is_delete', 0)
                ->whereIn('c.leads_id', $leadIds)
                ->whereIn('c.contact_type', [1, 3])
                ->order('c.id asc')
                ->field('c.leads_id,c.contact_type,c.contact_value,c.position_title_id,c.position_title,pt.title_name as pt_title_name')
                ->select();
            if (is_object($contacts) && method_exists($contacts, 'toArray')) {
                $contacts = $contacts->toArray();
            }

            foreach ($contacts as $c) {
                $lid = (int)$c['leads_id'];
                if (!isset($phoneMap[$lid])) {
                    $phoneMap[$lid] = [
                        'main_phones' => [],
                        'aux_phones' => [],
                        'main_titles' => [],
                        'aux_title_first' => '',
                    ];
                }

                $contactValue = trim((string)$c['contact_value']);
                if ($contactValue === '') {
                    continue;
                }

                // 职位身份：优先 title_name，其次 position_title，最后“未填写”
                $positionTitleName = trim((string)($c['pt_title_name'] ?? ''));
                if ($positionTitleName === '') {
                    $positionTitleName = trim((string)($c['position_title'] ?? ''));
                }
                if ($positionTitleName === '') {
                    $positionTitleName = '未填写';
                }
                $phoneAndTitle = $contactValue . '-' . $positionTitleName;

                if ((int)$c['contact_type'] === 1) {
                    if (!in_array($contactValue, $phoneMap[$lid]['main_phones'], true)) {
                        $phoneMap[$lid]['main_phones'][] = $contactValue;
                    }
                    if (!in_array($phoneAndTitle, $phoneMap[$lid]['main_titles'], true)) {
                        $phoneMap[$lid]['main_titles'][] = $phoneAndTitle;
                    }
                } elseif ((int)$c['contact_type'] === 3) {
                    if (!in_array($contactValue, $phoneMap[$lid]['aux_phones'], true)) {
                        $phoneMap[$lid]['aux_phones'][] = $contactValue;
                    }
                    // 辅助电话职位身份只保留第一条
                    if ($phoneMap[$lid]['aux_title_first'] === '') {
                        $phoneMap[$lid]['aux_title_first'] = $phoneAndTitle;
                    }
                }
            }
        }

        // 4) 合并回当前页 rows，保持返回字段结构不变
        foreach ($rows as &$row) {
            $lid = (int)$row['id'];
            $mainPhones = isset($phoneMap[$lid]['main_phones']) ? $phoneMap[$lid]['main_phones'] : [];
            $auxPhones = isset($phoneMap[$lid]['aux_phones']) ? $phoneMap[$lid]['aux_phones'] : [];
            $mainTitles = isset($phoneMap[$lid]['main_titles']) ? $phoneMap[$lid]['main_titles'] : [];
            $auxTitleFirst = isset($phoneMap[$lid]['aux_title_first']) ? $phoneMap[$lid]['aux_title_first'] : '';

            $row['main_phone'] = !empty($mainPhones) ? implode(',', $mainPhones) : '';
            $row['aux_phone'] = !empty($auxPhones) ? implode('<br>', $auxPhones) : '';
            $row['main_phone_position_titles'] = !empty($mainTitles) ? implode(',', $mainTitles) : '';
            $row['aux_phone_position_titles'] = $auxTitleFirst;
        }
        unset($row);

        return [
            'data' => $rows,
            'total' => $total,
        ];
    }



    /**
     * 号码模糊 -> leads_id 条件
     * @param string $phone   输入号码（可含空格/符号/国家码）
     * @param string $alias   可选主表别名（如 'l'），用于避免 id 歧义
     * @return array  形如  [['l.id','in',[...]]] 或 [['id','in',[...]]]
     */
    public function getContactSearchAll($phone, $alias = '')
    {
        $phone = trim((string)$phone);
        if ($phone === '') return [];

        // 仅取数字做模糊
        $phoneKeyword = preg_replace('/\D+/', '', $phone);

        $rows = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->where('contact_type', 'in', [1, 3]) // 只在主/辅电话里匹配
            ->where('contact_value', 'like', "%{$phoneKeyword}%")
            ->field('leads_id')
            ->select();

        $leadsIds = array_column($rows, 'leads_id');
        if (empty($leadsIds)) {
            return [[$alias ? $alias . '.id' : 'id', '=', -1]]; // 返回一个必不成立条件
        }
        return [[$alias ? $alias . '.id' : 'id', 'in', $leadsIds]];
    }



}
