<?php

namespace app\admin\controller;

use think\Db;
use think\facade\Request;
use think\facade\Session;
use app\admin\model\Admin;
use app\admin\model\CrmInquiry;
use app\admin\model\CrmInquiryPort;
use app\admin\service\PersonOrderService;
use app\admin\service\OrderImageService;
use app\admin\service\BusinessPerformanceSplitService;
use app\admin\service\OrderProductProfitAllocationService;
use app\admin\service\PhonePrivacyService;
use app\admin\service\OperatorInquiryExportService;
use app\admin\service\OperatorExportTaskService;
use app\admin\service\OperatorInquiryScopeService;

class Operator extends Common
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
    public function perList()
    {
        if (request()->isPost()) {
            return $this->perSearch();
        }

        $current_admin = Admin::getMyInfo();
        $khRankList = Db::table('crm_client_rank')->select();
        $this->assign('khRankList', $khRankList);
        $productList = $this->getProductList();
        $this->assign('productList', $productList);
      $adminResult = Db::name('admin')
    ->where('group_id', '<>', 1)
    ->where($this->getOrgWhere($current_admin['org']))
    ->field('admin_id,username,team_name') // 添加 team_name
    ->select();
$this->assign('adminResult', $adminResult);
         $teamNames = Db::name('admin')
        ->where('group_id', '<>', 1)
        ->where($this->getOrgWhere($current_admin['org']))
        ->where('team_name', '<>', '') // 排除空团队
        ->distinct(true)
        ->column('team_name');
    
    // 转换为模板需要的格式
    $teamResult = [];
    foreach ($teamNames as $teamName) {
        $teamResult[] = ['team_name' => $teamName];
    }
    $this->assign('teamResult', $teamResult);
        return $this->fetch();
    }

  public function perSearch($params = null)
{
    // 如果没有传入参数，从请求获取
    if ($params === null) {
        $params = Request::param();
    }
    
    $keyword = $params['keyword'] ?? [];
    $model   = model('client');

    // 确保获取分页参数
    $page = $params['page'] ?? input('page', 1);
    $limit = $params['limit'] ?? input('limit', 15); // 恢复默认分页值

    $list = $this->_search($params, $model, function ($query, $p) {
        $keyword = $p['keyword'] ?? [];
        
        // 处理联系方式搜索 - 先查询联系方式获取 leads_id
        $contactLeadsIds = [];
        if (!empty($keyword['contact'])) {
            $con = trim($keyword['contact']);
            $cleaned = preg_replace('/\D+/', '', $con); // 仅保留数字
            
            $contactLeadsIds = Db::table('crm_contacts')
                ->where('is_delete', 0)
                ->where(function ($q) use ($con, $cleaned) {
                    $q->where('contact_value', 'like', '%' . addslashes($con) . '%')
                      ->whereOrRaw("CONCAT(contact_extra, contact_value) LIKE '%" . addslashes($con) . "%'");
                    if ($cleaned && $cleaned !== $con) {
                        $q->whereOr('vdigits', 'like', '%' . $cleaned . '%');
                    }
                })
                ->column('leads_id');
            
            if (empty($contactLeadsIds)) {
                // 如果没有匹配的联系方式，返回空结果
                $query->where('1=0');
                return $query;
            }
        }
        
         $query->alias('c')
              ->join('admin a', 'c.pr_user = a.username', 'LEFT')
              ->field('c.*, a.team_name')
              ->append(['contact'])
              ->hidden(['contacts']);
        
        // 动态兼容“返单”排除：source/xs_source/inquiry_id 均按实际字段存在性处理
        $this->applyInquirySummaryExcludeRepeatLead($query, 'c');
        
        // 如果有联系方式搜索条件，添加 leads_id 过滤
        if (!empty($contactLeadsIds)) {
            $query->whereIn('c.id', $contactLeadsIds);
        }
        
        if (!empty($keyword['status'])) {
            $query->where('c.status', '=', $keyword['status']);
        }
        if (!empty($keyword['kh_name'])) {
            $query->where('c.kh_name', 'like', '%' . $keyword['kh_name'] . '%');
        }
        if (!empty($keyword['pr_user'])) {
            $query->where('c.pr_user', '=', $keyword['pr_user']);
        }
        if (!empty($keyword['product_name'])) {
            // 产品名称搜索：先查找匹配的产品ID，然后搜索
            $productIds = Db::table('crm_products')
                ->where('product_name', 'like', '%' . $keyword['product_name'] . '%')
                ->column('id');
            if (!empty($productIds)) {
                $query->where(function ($q) use ($keyword, $productIds) {
                    $q->whereIn('c.product_name', $productIds)
                      ->whereOr('c.product_name', 'like', '%' . $keyword['product_name'] . '%');
                });
            } else {
                $query->where('c.product_name', 'like', '%' . $keyword['product_name'] . '%');
            }
        }
        if (!empty($keyword['timebucket'])) {
            $where = $this->getClientimeWhere($keyword['timebucket'], 'c');
            $query->where($where);
        }
        if (!empty($keyword['at_time'])) {
            $where = $this->getClientimeWhere($keyword['at_time'], 'c');
            $query->where($where);
        }
        if (!empty($keyword['team_name'])) {
            $current_admin = Admin::getMyInfo();
            $usernames = Db::name('admin')
                ->where('team_name', $keyword['team_name'])
                ->where($this->getOrgWhere($current_admin['org']))
                ->column('username');
            
            if (!empty($usernames)) {
                $query->whereIn('c.pr_user', $usernames);
            } else {
                // 没有匹配的用户，返回空结果
                $query->where('1=0');
            }
        }
        
        // 根据当前运营人员的统一询盘范围规则匹配询盘数据（刘彪整 C 端特例 / 已配端口交集 / 其他空端口返回空）
        $current_admin = Admin::getMyInfo();
        $current_admin_info = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        $scope = OperatorInquiryScopeService::resolveScope(is_array($current_admin_info) ? $current_admin_info : []);
        OperatorInquiryScopeService::applyScopeToQuery($query, $scope, 'c', 'per_search_scope');
        
        return $query;
    }, $page, $limit);

    // 补充展示所需的派生字段，与 personClientSearch 保持一致
    if (empty($list) || empty($list['data'])) {
    return [
        'code'  => 0,
        'msg'   => '获取成功!',
            'data'  => [],
            'count' => 0,
            'rel'   => 1
        ];
    }
    
    $rows = &$list['data'];
    $leadIds = array_column($rows, 'id');
    
    // 1) 批量查询所属渠道名称和运营端口名称
    $inquiryMap = Db::table('crm_inquiry')->column('inquiry_name', 'id');
    $portMap = Db::table('crm_inquiry_port')->column('port_name', 'id');
    
    // 1.5) 批量查询产品名称映射（将产品ID转换为产品名称）
    $productMap = Db::table('crm_products')->column('product_name', 'id');
    
    // 2) 批量查询主/辅电话（crm_contacts：1=主，3=辅）
    $phoneMap = [];
    if (!empty($leadIds)) {
        $contacts = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->where('leads_id', 'in', $leadIds)
            ->where('contact_type', 'in', [1, 3])
            ->order('id', 'asc')
            ->field('leads_id, contact_type, contact_value')
            ->select();
        
        foreach ($contacts as $c) {
            $lid = $c['leads_id'];
            if (!isset($phoneMap[$lid])) {
                $phoneMap[$lid] = ['main' => '', 'aux' => ''];
            }
            if ($c['contact_type'] == 1 && $phoneMap[$lid]['main'] === '') {
                $phoneMap[$lid]['main'] = $c['contact_value'];
            } elseif ($c['contact_type'] == 3 && $phoneMap[$lid]['aux'] === '') {
                $phoneMap[$lid]['aux'] = $c['contact_value'];
            }
        }
    }
    
    // 3) 协同人姓名：从 admin 表按 joint_person 映射
    $uidSet = [];
    foreach ($rows as &$row) {
        // 所属渠道名称（如无对应名称则用自身ID）
        $row['inquiry_name'] = isset($inquiryMap[$row['inquiry_id']]) 
                                ? $inquiryMap[$row['inquiry_id']] 
                                : (string)($row['inquiry_id'] ?? '');
        
        // 运营端口名称（port_id 可能是逗号分隔的多选值，取第一个）
        $port_name = '';
        if (!empty($row['port_id'])) {
            $port_ids = array_filter(explode(',', $row['port_id']));
            if (!empty($port_ids)) {
                $first_port_id = trim($port_ids[0]);
                if ($first_port_id && isset($portMap[$first_port_id])) {
                    $port_name = $portMap[$first_port_id];
                } else {
                    $port_name = (string)$first_port_id;
                }
            }
        }
        $row['port_name'] = $port_name;
        
        // 产品名称转换（将产品ID转换为产品名称）
        if (!empty($row['product_name'])) {
            // 如果 product_name 是数字，尝试从产品表中查找名称
            if (is_numeric($row['product_name']) && isset($productMap[$row['product_name']])) {
                $row['product_name'] = $productMap[$row['product_name']];
            } elseif (is_numeric($row['product_name'])) {
                // 如果是数字但找不到对应产品，保持原值
                // $row['product_name'] = $row['product_name'];
            }
        }
        
        // 主/辅电话
        $row['main_phone'] = isset($phoneMap[$row['id']]) ? $phoneMap[$row['id']]['main'] : '';
        $row['aux_phone']  = isset($phoneMap[$row['id']]) ? $phoneMap[$row['id']]['aux'] : '';
        
        // joint_person 可能是 JSON 数组或逗号分隔的 ID 字符串
        $idsArr = [];
        if (!empty($row['joint_person'])) {
            $jp = $row['joint_person'];
            if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                $tmp = json_decode($jp, true);
                if (is_array($tmp)) $idsArr = $tmp;
            } else {
                $idsArr = preg_split('/[,，\s]+/', $jp, -1, PREG_SPLIT_NO_EMPTY);
            }
        }
        $row['_joint_ids'] = $idsArr;
        foreach ($idsArr as $uid) {
            $uidSet[$uid] = true;
        }
    }
    unset($row);
    
    // 一次性把协同人的 username 查出来
    $adminMap = [];
    if (!empty($uidSet)) {
        $adminMap = Db::table('admin')
            ->where('admin_id', 'in', array_keys($uidSet))
            ->column('username', 'admin_id');
    }
    
    foreach ($rows as &$row) {
        $names = [];
        foreach ($row['_joint_ids'] as $uid) {
            $names[] = isset($adminMap[$uid]) ? $adminMap[$uid] : (string)$uid;
        }
        $row['joint_person_names'] = $names ? implode('、', $names) : '';
        unset($row['_joint_ids']);
        if (isset($row['contact']) && is_array($row['contact'])) {
            $row['contact'] = OperatorInquiryExportService::formatInquiryContactList($row['contact']);
        }
    }
    unset($row);
    $rows = PhonePrivacyService::maskClientList($rows);
    
    return [
        'code'  => 0,
        'msg'   => '获取成功!',
        'data'  => $rows,
        'count' => $list['total'],
        'rel'   => 1
    ];
}

    /**
     * 校验当前登录身份及「运营管理 → 我的询盘」(Operator/perList) 菜单权限。
     * 返回有效 admin_id；未登录、账号停用或无菜单权限时返回 0。
     */
    private function resolveAuthorizedExportAdminId(): int
    {
        $identity = PhonePrivacyService::currentIdentity();
        $adminId = !empty($identity['valid']) ? (int)($identity['admin_id'] ?? 0) : 0;
        if ($adminId <= 0) {
            return 0;
        }
        if (!OperatorInquiryExportService::hasPerListMenuPermission($adminId)) {
            return 0;
        }
        return $adminId;
    }

    /**
     * 创建「我的询盘」后台异步导出任务（薄 Controller，业务逻辑下沉至 Service）。
     */
    public function createExportTask()
    {
        $adminId = $this->resolveAuthorizedExportAdminId();
        if ($adminId <= 0) {
            return json(['code' => 403, 'msg' => '您无此操作权限', 'data' => []], 403);
        }

        $keyword = OperatorInquiryExportService::extractKeywordFromRequest(Request::param());
        $res = OperatorExportTaskService::createTask($adminId, $keyword);
        if (empty($res['ok'])) {
            $code = (int)($res['code'] ?? 500);
            $data = isset($res['active_task_id']) ? ['active_task_id' => $res['active_task_id']] : [];
            return json([
                'code' => $code,
                'msg' => (string)($res['msg'] ?? '创建导出任务失败，请稍后重试'),
                'data' => $data,
            ]);
        }

        return json([
            'code' => 0,
            'msg' => (string)($res['msg'] ?? '导出任务已创建'),
            'data' => [
                'task_id' => (string)$res['task_id'],
                'status' => (string)$res['status'],
                'reused' => !empty($res['reused']),
            ],
        ]);
    }

    /**
     * 查询当前账号名下导出任务进度（强校验任务所有权，跨账号统一返回 404）。
     */
    public function getExportTaskStatus()
    {
        $adminId = $this->resolveAuthorizedExportAdminId();
        if ($adminId <= 0) {
            return json(['code' => 403, 'msg' => '您无此操作权限', 'data' => []], 403);
        }

        $taskId = trim((string)Request::param('task_id', ''));
        if (!OperatorExportTaskService::isValidTaskId($taskId)) {
            return json(['code' => 404, 'msg' => '导出任务不存在或已过期', 'data' => []], 404);
        }

        try {
            $status = OperatorExportTaskService::getTaskStatusForOwner($taskId, $adminId);
        } catch (\Throwable $e) {
            return json([
                'code' => 500,
                'msg' => OperatorExportTaskService::getSafeErrorMessage('REDIS_UNAVAILABLE'),
                'data' => [],
            ]);
        }

        if ($status === null) {
            return json(['code' => 404, 'msg' => '导出任务不存在或已过期', 'data' => []], 404);
        }

        if ($status['status'] === 'done' && !empty($status['has_file'])) {
            $status['download_url'] = url('Operator/downloadExportFile', ['task_id' => $taskId]);
        } else {
            $status['download_url'] = '';
        }

        return json([
            'code' => 0,
            'msg' => 'ok',
            'data' => $status,
        ]);
    }

    /**
     * 安全下载已完成导出文件：仅接受 task_id，不接受客户端传入路径；校验所有者后分块发送。
     */
    public function downloadExportFile()
    {
        $adminId = $this->resolveAuthorizedExportAdminId();
        if ($adminId <= 0) {
            return response('您无此操作权限', 403);
        }

        $taskId = trim((string)Request::param('task_id', ''));
        $dl = OperatorExportTaskService::prepareDownloadForOwner($taskId, $adminId);
        if (empty($dl['ok'])) {
            return response((string)($dl['msg'] ?? '导出文件不可用'), (int)($dl['http_status'] ?? 404));
        }

        $this->streamExportXlsxFile($dl);
    }

    /**
     * 旧入口兼容收口：彻底废除 PHP_INT_MAX + PhpSpreadsheet 同步导出路径，防止 504 与越权绕过。
     * - 未授权账号一律返回 403；
     * - AJAX 调用转发至 createExportTask()；
     * - 浏览器直接访问旧链接则提示并引导至「我的询盘」页面使用异步导出按钮。
     */
    public function exportAll()
    {
        $adminId = $this->resolveAuthorizedExportAdminId();
        if ($adminId <= 0) {
            if (Request::isAjax()) {
                return json(['code' => 403, 'msg' => '您无此操作权限', 'data' => []], 403);
            }
            return response('您无此操作权限', 403);
        }

        if (Request::isAjax()) {
            return $this->createExportTask();
        }

        $this->error('导出功能已升级为后台异步导出，请在“我的询盘”页面点击“导出全部数据”按钮发起导出', url('Operator/perList'));
    }

    /**
     * 分块流式输出 XLSX 文件，传输期间持有下载保护租约并在结束后安全释放。
     *
     * @param array $dl prepareDownloadForOwner() 返回值
     * @return void
     */
    private function streamExportXlsxFile(array $dl): void
    {
        $taskId = (string)$dl['task_id'];
        $path = (string)$dl['path'];
        $fileName = (string)$dl['file_name'];
        $asciiFileName = (string)$dl['ascii_file_name'];
        $fileSize = (int)$dl['file_size'];
        $leaseReleased = false;

        $releaseLease = function () use ($taskId, &$leaseReleased) {
            if (!$leaseReleased) {
                $leaseReleased = true;
                OperatorExportTaskService::releaseDownloadLease($taskId);
            }
        };
        register_shutdown_function($releaseLease);

        // 释放 PHP Session 锁，避免下载大文件期间阻塞同一账号其他页面请求
        if (session_status() === PHP_SESSION_ACTIVE) {
            @session_write_close();
        }

        $fp = @fopen($path, 'rb');
        if ($fp === false) {
            $releaseLease();
            http_response_code(404);
            echo OperatorExportTaskService::getSafeErrorMessage('FILE_EXPIRED');
            exit;
        }

        try {
            // 安全清理输出缓冲，避免污染 XLSX 二进制流
            $rounds = 0;
            while (ob_get_level() > 0 && $rounds < 32) {
                $before = ob_get_level();
                $cleaned = @ob_end_clean();
                $rounds++;
                if ($cleaned === false && ob_get_level() >= $before) {
                    break;
                }
            }

            if (headers_sent()) {
                return;
            }

            $encodedFileName = rawurlencode($fileName);
            header('Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
            header("Content-Disposition: attachment; filename=\"{$asciiFileName}\"; filename*=UTF-8''{$encodedFileName}");
            header('Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0');
            header('Pragma: no-cache');
            header('Expires: 0');
            header('X-Content-Type-Options: nosniff');
            header('Content-Length: ' . (string)$fileSize);

            // 分块发送（64KB/块），内存恒定，不因大文件下载导致 PHP 内存暴涨
            $chunkSize = 65536;
            while (!feof($fp) && !connection_aborted()) {
                $buf = fread($fp, $chunkSize);
                if ($buf === false || $buf === '') {
                    break;
                }
                echo $buf;
                flush();
            }
        } finally {
            if (is_resource($fp)) {
                fclose($fp);
            }
            $releaseLease();
        }
        exit;
    }

    //跟进
    public function dialogue()
    {
        $result = Db::table('crm_leads')->where(['id' => Request::param('id')])->find();
        if (is_array($result)) {
            $result = PhonePrivacyService::maskClientRow($result);
        }
        $result['comment'] = Db::table('crm_comment')->alias('com')->join('admin adm', 'com.user_id = adm.admin_id')->where(['leads_id' => Request::param('id')])->field('com.*,adm.username,adm.avatar')->select();
        foreach ($result['comment'] as $k => $v) {
            $result['comment'][$k]['reply'] = Db::table('crm_reply')->where(['comment_id' => $v['id']])->select();
        }
        $current_admin = Admin::getMyInfo();
        $this->assign('group_id', $current_admin['group_id']);
        $this->assign('curname', $current_admin['username']);
        $this->assign('result', $result);
        return $this->fetch();
    }

    public function order()
    {
        if (request()->isPost()) {
            $params = Request::param();
            if (!isset($params['keyword'])) {
                $params['keyword'] = [];
            }
            // 只在前端没传 timebucket/at_time 的情况下，默认设置 timebucket = month
            if (!isset($params['keyword']['timebucket']) && !isset($params['keyword']['at_time'])) {
                $params['keyword']['timebucket'] = 'month';
            }
            Request::merge($params);
            return $this->personOrderSearch();
        }
        
        // 获取全部渠道列表（启用优先，已停用置后并标注“（已停用）”，兼顾历史订单快照）
        $historySources = Db::name('crm_client_order')
            ->where('is_deleted', 0)
            ->where('source', '<>', '')
            ->whereNotNull('source')
            ->distinct(true)
            ->column('source');
        $channelList = CrmInquiry::listAllForFilter(is_array($historySources) ? $historySources : []);

        // 获取全部端口列表（启用优先，已停用置后并标注“（已停用）”，兼顾历史订单快照）
        $historyPorts = Db::name('crm_client_order')
            ->where('is_deleted', 0)
            ->where('source_port', '<>', '')
            ->whereNotNull('source_port')
            ->distinct(true)
            ->column('source_port');
        $portList = CrmInquiryPort::listAllForFilter(is_array($historyPorts) ? $historyPorts : []);
        
        //查询所有管理员（去除admin，排除 group_id=1 的 admin）
        $adminResult = Db::name('admin')->where('group_id', '<>', 1)->field('admin_id,username')->select();
        $this->assign('adminResult', $adminResult);
        
        //查询所有团队
        $teamList = $this->getTeamList();
        $this->assign('teamList', $teamList);
        
        $this->assign('customer_type', Order::CUSTOMER_TYPE);
        $this->assign('channelList', $channelList);
        $this->assign('portList', $portList);
        return $this->fetch();
    }

    /**
     * 校验当前登录账号是否有效启用且具备「运营管理-成交订单（Operator/order）」菜单权限。
     */
    private function hasOperatorOrderAccess(): bool
    {
        $aid = (int)session('aid');
        if ($aid <= 0) {
            return false;
        }
        $adminInfo = Db::table('admin')->where('admin_id', $aid)->find();
        if (!is_array($adminInfo) || empty($adminInfo) || (int)($adminInfo['is_open'] ?? 0) !== 1) {
            return false;
        }
        $groupId = (int)($adminInfo['group_id'] ?? 0);
        $username = trim((string)($adminInfo['username'] ?? ''));
        if ($aid === 1 || $groupId === 1 || $username === 'admin') {
            return true;
        }
        if ($groupId <= 0) {
            return false;
        }
        $ruleIds = Db::table('auth_rule')
            ->whereRaw("LOWER(TRIM(LEADING '/' FROM href)) IN ('admin/operator/order', 'operator/order')")
            ->column('id');
        if (empty($ruleIds)) {
            return false;
        }
        $groupRulesRaw = (string)Db::table('auth_group')->where('group_id', $groupId)->value('rules');
        if (trim($groupRulesRaw) === '') {
            return false;
        }
        $groupRuleSet = [];
        foreach (explode(',', $groupRulesRaw) as $rid) {
            $ridInt = (int)trim($rid);
            if ($ridInt > 0) {
                $groupRuleSet[$ridInt] = true;
            }
        }
        foreach ($ruleIds as $rid) {
            if (isset($groupRuleSet[(int)$rid])) {
                return true;
            }
        }
        return false;
    }

    /**
     * 成交订单列表接口（运营管理-成交订单表格）。
     * 列表行上的 wechat_receipt_image、inquiry_assign_image 在本方法中统一解析为
     * wechat_receipt_images、inquiry_assign_images（{@see OrderImageService::appendOrderImageFields}）。
     */
    public function personOrderSearch()
    {
        if (!$this->hasOperatorOrderAccess()) {
            return json([
                'code' => 403,
                'msg' => '无权访问运营管理-成交订单',
                'data' => [],
                'count' => 0,
                'rel' => 1,
                'totalInquiries' => 0,
                'successRate' => '0',
                'totalMoney' => '0',
                'totalProfit' => '0',
            ], 403);
        }

        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');

        $service = new PersonOrderService();
        $result = $service->search(
            Request::param(),
            $page,
            $limit,
            function ($timebucket, $field) {
                return $this->buildTimeWhere($timebucket, $field);
            },
            function ($org, $alias = '') {
                return $this->getOrgWhere($org, $alias);
            }
        );

        if (!empty($result['data']) && is_array($result['data'])) {
            $result['data'] = OrderImageService::appendOrderImageFields($result['data']);
            $result['data'] = PhonePrivacyService::maskOrderList($result['data']);
        }

        return json($result);
    }


    //数据分析
    public function main()
    {

        $params  = Request::param();

        //最近跟进动态 - 根据当前运营人员的 inquiry_id 和 port_id 匹配
        $current_admin = Admin::getMyInfo();
        // 缓存 admin 信息，避免重复查询
        static $current_admin_info_cache = null;
        if ($current_admin_info_cache === null) {
            $current_admin_info_cache = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        }
        $current_admin_info = $current_admin_info_cache;
        $personalScope = OperatorInquiryScopeService::resolveScope(is_array($current_admin_info) ? $current_admin_info : []);
        $result = [];
        
        if ($personalScope['mode'] !== 'empty') {
            $recentQuery = Db::table('crm_leads')
                ->alias('l')
                ->join('crm_comment c', 'c.leads_id = l.id')
                ->join('admin a', 'c.user_id = a.admin_id')
                ->field('l.id,l.pr_user,l.pr_user_id,l.status,a.username,a.avatar,l.kh_name,c.reply_msg,c.create_date')
                ->order('c.create_date desc');
            OperatorInquiryScopeService::applyScopeToQuery($recentQuery, $personalScope, 'l', 'main_recent');
            $result = $recentQuery->limit(10)->select();
        }
        $result = PhonePrivacyService::maskClientList(is_array($result) ? $result : (array)$result);
        $this->assign('result', $result);

        //管理员
        $strTimeToString = "000111222334455556666667";
        $strWenhou = array('夜深了，', '凌晨了，', '早上好！', '上午好！', '中午好！', '下午好！', '晚上好！', '夜深了，');
        //echo $strWenhou[(int)$strTimeToString[(int)date('G',time())]];
        $this->assign('wenhou', '尊敬的管理员' . $strWenhou[(int)$strTimeToString[(int)date('G', time())]]);

        //跟进数据 - 按统一运营范围匹配（刘彪整 C 端特例 / 已配端口交集 / 超管全量 / 其他空端口为 0）
        $wheretoday = [];
        $wheretoday['status'] = 1;
        $wheretoday['issuccess'] = -1;
        
        if ($personalScope['mode'] !== 'empty') {
            $allCountQuery = Db::table('crm_leads')->where($wheretoday);
            OperatorInquiryScopeService::applyScopeToQuery($allCountQuery, $personalScope, '', 'main_all_cnt');
            $all_count = $allCountQuery->count();

            $todayCountQuery = Db::table('crm_leads')
                ->where($wheretoday)
                ->whereTime('last_up_time', 'today');
            OperatorInquiryScopeService::applyScopeToQuery($todayCountQuery, $personalScope, '', 'main_today_cnt');
            $today_count = $todayCountQuery->count();
        } else {
            // 超级管理员或没有有效范围配置的情况
            $isSuper = (session('aid') == 1) || (($current_admin_info['group_id'] ?? 0) == 1) || (($current_admin_info['username'] ?? '') === 'admin');
            if ($isSuper) {
                // 超级管理员：统计全部数据
                $all_count = Db::table('crm_leads')
                    ->where($wheretoday)
                    ->count();
                $today_count = Db::table('crm_leads')
                    ->where($wheretoday)
                    ->whereTime('last_up_time', 'today')
                    ->count();
            } else {
                // 没有有效范围配置（含非刘彪空端口运营），返回0
                $all_count = 0;
                $today_count = 0;
            }
        }
        if ($all_count > 0) {
            $genjinlv = $today_count / $all_count * 100;
        } else {
            $genjinlv = 0;
        }

        $this->assign('all_count', $all_count - $today_count);
        $this->assign('today_count', $today_count);
        $this->assign('genjinlv', round($genjinlv, 2));
        if (request()->isPost()) {
            $data = $this->getPanelData($params);
            $this->assign('data', $data);
            return $this->fetch('main_content');
        }
        $params['keyword']['timebucket'] = 'today';
        $data = $this->getPanelData($params);
        $this->assign('data', $data);
        return $this->fetch('op_main');
    }

    public function perPanel()
    {
        $params  = Request::param();
        if (request()->isPost()) {
            $data = $this->getPerPanelData($params);
            $this->assign('data', $data);
            return $this->fetch('per_content');
        }
        $params['keyword']['timebucket'] = 'today';
        $data = $this->getPerPanelData($params);
        $this->assign('data', $data);
        return $this->fetch();
    }

    private function getPanelData($params)
    {
        $data = [
            'yw_data' => [],
            'yy_data' => [],
            'product_data' => [],
        ];
        $keyword  = $params['keyword'] ?? [];
        // 按当前登录 aid 获取 admin 信息，避免同进程跨账号切换时读取过期缓存
        $current_admin = Admin::getMyInfo();
        $where = [$this->getOrgWhere($current_admin['org']), ['is_open', '=', 1],];
        // 对于子查询，使用不带别名的条件，直接构建时间条件而不是使用闭包
        $l_where_sub = [['status', '=', 1]];
        // 对于主查询，使用带别名的条件
        $l_where = [['l.status', '=', 1]];
        $o_where = [];
        if (!empty($keyword['timebucket'])) {
            // 子查询：直接使用 buildTimeWhere 构建条件，然后手动组合 OR
            // 注意：buildTimeWhere 返回的格式需要包装在数组中才能用于 where 方法
            $time_where_at = $this->buildTimeWhere($keyword['timebucket'], 'at_time');
            $time_where_kh = $this->buildTimeWhere($keyword['timebucket'], 'to_kh_time');
            $l_where_sub[] = function($query) use ($time_where_at, $time_where_kh) {
                $query->where([$time_where_at])->whereOr([$time_where_kh]);
            };
            $l_where[] = $this->getClientimeWhere($keyword['timebucket'], 'l');
            $o_where[] = $this->buildTimeWhere($keyword['timebucket'], 'order_time');
        }
        if (!empty($keyword['at_time'])) {
            // 子查询：直接使用 buildTimeWhere 构建条件，然后手动组合 OR
            // 注意：buildTimeWhere 返回的格式需要包装在数组中才能用于 where 方法
            $time_where_at = $this->buildTimeWhere($keyword['at_time'], 'at_time');
            $time_where_kh = $this->buildTimeWhere($keyword['at_time'], 'to_kh_time');
            $l_where_sub[] = function($query) use ($time_where_at, $time_where_kh) {
                $query->where([$time_where_at])->whereOr([$time_where_kh]);
            };
            $l_where[] = $this->getClientimeWhere($keyword['at_time'], 'l');
            $o_where[] = $this->buildTimeWhere($keyword['at_time'], 'order_time');
        }

        //业务询盘数据
        $yw_where = array_merge($where, [['group_id', 'in', [$this->ywgid, $this->ywzgid]]]);
        $ywData = $this->getLeadsSubQuery($l_where_sub)->where($yw_where)->group('a.username,a.team_name')->field('a.username,a.team_name,count(l.id) as yw_num')->order('yw_num desc')->order('a.team_name')->order('a.username')->select();
        // 团队汇总：空团队统一归并到“未分组”（不改变统计口径：仍 count(l.id)）
        $ywTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
        $ywData_total = $this->getLeadsSubQuery($l_where_sub)
            ->where($yw_where)
            ->group($ywTeamExpr)
            ->field($ywTeamExpr . ' as team_name,count(l.id) as yw_num')
            ->order('yw_num desc')
            ->order('team_name')
            ->select();

        $current_admin_info_panel = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        if (!is_array($current_admin_info_panel) || empty($current_admin_info_panel)) {
            $current_admin_info_panel = is_array($current_admin) ? $current_admin : [];
        }
        $isSuperPanel = (session('aid') == 1) || (($current_admin_info_panel['group_id'] ?? $current_admin['group_id'] ?? 0) == 1) || (($current_admin_info_panel['username'] ?? $current_admin['username'] ?? '') === 'admin');
        $isRegularOperatorPanel = !$isSuperPanel && ((int)($current_admin_info_panel['group_id'] ?? $current_admin['group_id'] ?? 0) === (int)$this->yygid);
        $regularOpScopePanel = $isRegularOperatorPanel ? OperatorInquiryScopeService::resolveScope($current_admin_info_panel) : null;

        //运营数据 - 根据 inquiry_id 和 port_id 匹配活跃运营人员，并补充历史已停用／未分配端口分组
        $yyData = $this->getYyLeadsSubQuery($l_where_sub, $regularOpScopePanel)
            ->group('a.username,a.team_name,a.inquiry_id,a.port_id')
            ->field('a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num')
            ->order('yy_num', 'desc')
            ->order('a.team_name')
            ->order('a.username')
            ->select();
        $yyData = is_array($yyData) ? $yyData : (array)$yyData;

        // 获取渠道名称用于显示 - 包含已停用来源并标注“（已停用）”
        $inquiry_ids = array_filter(array_unique(array_column($yyData, 'inquiry_id')));
        $inquiry_map = [];
        if (!empty($inquiry_ids)) {
            $inquiry_map = CrmInquiry::getDisplayNameMapByIds($inquiry_ids);
        }
        foreach ($yyData as &$item) {
            $iid = (int)($item['inquiry_id'] ?? 0);
            $item['channel'] = isset($inquiry_map[$iid]) ? $inquiry_map[$iid] : '';
        }
        unset($item);

        // 按团队名称汇总（只统计运营组人员；按 DISTINCT l.id 去重避免同团队多端口跨运营重复膨胀）
        $yyData_total = $this->getYyLeadsSubQuery($l_where_sub, $regularOpScopePanel)
            ->where('a.team_name', '<>', '')
            ->group('a.team_name')
            ->field('a.team_name,count(DISTINCT l.id) as yy_num')
            ->order('yy_num', 'desc')
            ->order('a.team_name')
            ->select();
        $yyData_total = is_array($yyData_total) ? $yyData_total : (array)$yyData_total;

        // 补充历史已停用／未分配端口（全局视角或刘彪整 C 端范围内未被活跃运营认领的询盘）
        if (!$isRegularOperatorPanel || (is_array($regularOpScopePanel) && !empty($regularOpScopePanel['is_c_end_manager']))) {
            $unassignedPanelRows = $this->buildPanelUnassignedOperationRows($l_where_sub, $current_admin['org'] ?? '', $isRegularOperatorPanel ? $regularOpScopePanel : null);
            if (!empty($unassignedPanelRows['list'])) {
                foreach ($unassignedPanelRows['list'] as $uRow) {
                    $yyData[] = $uRow;
                }
            }
            if ($unassignedPanelRows['total_count'] > 0) {
                $yyData_total[] = [
                    'team_name' => self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP,
                    'yy_num' => $unassignedPanelRows['total_count'],
                ];
            }
        }

        // 计算控制面板运营询盘汇总的真实唯一询盘数（按 crm_leads.id 去重，严格区分唯一询盘数与多归属次数）
        $yyUniqueLeadCount = 0;
        if (!$isRegularOperatorPanel || (is_array($regularOpScopePanel) && ($regularOpScopePanel['mode'] ?? 'empty') !== 'empty')) {
            $yyUniqueQuery = Db::table('crm_leads')->where($l_where_sub);
            if ($isRegularOperatorPanel && is_array($regularOpScopePanel)) {
                OperatorInquiryScopeService::applyScopeToQuery($yyUniqueQuery, $regularOpScopePanel, '', 'panel_yy_uniq');
            }
            $yyUniqueLeadCount = (int)$yyUniqueQuery->count('DISTINCT id');
        }
        $yyStaffAttributionTotal = array_sum(array_map('intval', array_column($yyData, 'yy_num')));
        $yyTeamAttributionTotal = array_sum(array_map('intval', array_column($yyData_total, 'yy_num')));
        $yySummary = [
            'unique_lead_count' => $yyUniqueLeadCount,
            'staff_attribution_total' => $yyStaffAttributionTotal,
            'team_attribution_total' => $yyTeamAttributionTotal,
            'has_multi_attribution' => ($yyStaffAttributionTotal !== $yyUniqueLeadCount || $yyTeamAttributionTotal !== $yyUniqueLeadCount),
        ];

        // 询盘产品数据 Top10：全局视角不再依赖当前活跃运营端口白名单，保留历史停用来源/端口/软删产品询盘；
        // 普通运营人员仍严格受 OperatorInquiryScopeService 约束
        $oper_prod_where = $this->normalizeLeadsSubWhereWithAlias($l_where_sub, 'l');
        $oper_prod = [];
        if (!$isRegularOperatorPanel) {
            $oper_prod = Db::table('crm_leads')
                ->alias('l')
                ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                ->where($oper_prod_where)
                ->where('l.product_name', '<>', '')
                ->where('l.product_name', '<>', null)
                ->group('IFNULL(p.product_name, l.product_name)')
                ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                ->order('count', 'desc')
                ->limit(10)
                ->select();
        } elseif (is_array($regularOpScopePanel) && ($regularOpScopePanel['mode'] ?? 'empty') !== 'empty') {
            $operProdQuery = Db::table('crm_leads')
                ->alias('l')
                ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                ->where($oper_prod_where)
                ->where('l.product_name', '<>', '')
                ->where('l.product_name', '<>', null);
            OperatorInquiryScopeService::applyScopeToQuery($operProdQuery, $regularOpScopePanel, 'l', 'panel_top_prod');
            $oper_prod = $operProdQuery
                ->group('IFNULL(p.product_name, l.product_name)')
                ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                ->order('count', 'desc')
                ->limit(10)
                ->select();
        }
        
        // 订单产品数据（统一订单产品汇总口径：crm_order_item + crm_client_order）
        $order_prod = [];
        $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');
        if (!empty($orgUsernames)) {
            $summary_timebucket = (string)($keyword['timebucket'] ?? '');
            $summary_at_time = (string)($keyword['at_time'] ?? '');
            $order_rows = $this->buildOrderProductSummaryProductSalesQuery($orgUsernames, $summary_timebucket, $summary_at_time)
                ->limit(10)
                ->select();

            foreach ((array)$order_rows as $row) {
                $name = trim((string)($row['product_name'] ?? ''));
                if ($name === '') {
                    continue;
                }
                $order_prod[] = [
                    'product_name' => $name,
                    'count' => (float)($row['sale_qty'] ?? 0),
                ];
            }
        }

        // 个人询盘统计 - 按统一运营范围匹配（刘彪整 C 端特例 / 已配端口交集 / 超管全量 / 其他空端口为 0）
        // 实时从数据库读取最新账号配置，避免依赖未定义变量或过期 Session
        $current_admin_info = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        if (!is_array($current_admin_info) || empty($current_admin_info)) {
            $current_admin_info = is_array($current_admin) ? $current_admin : [];
        }
        $isSuper = (session('aid') == 1) || (($current_admin_info['group_id'] ?? $current_admin['group_id'] ?? 0) == 1) || (($current_admin_info['username'] ?? $current_admin['username'] ?? '') === 'admin');
        
        $xp_count = 0;
        $profit = 0;
        
        if ($isSuper) {
            // 超级管理员：统计全部询盘数量
            $time_where_at = $this->buildTimeWhere('month', 'at_time');
            $time_where_kh = $this->buildTimeWhere('month', 'to_kh_time');
            $xp_count = Db::table('crm_leads')
                ->where('status', 1)
                ->where(function($query) use ($time_where_at, $time_where_kh) {
                    $query->where([$time_where_at])->whereOr([$time_where_kh]);
                })
                ->count();
        } else {
            $panelScope = OperatorInquiryScopeService::resolveScope($current_admin_info);
            if ($panelScope['mode'] !== 'empty') {
                $time_where_at = $this->buildTimeWhere('month', 'at_time');
                $time_where_kh = $this->buildTimeWhere('month', 'to_kh_time');
                $xpQuery = Db::table('crm_leads')
                    ->where('status', 1)
                    ->where(function($query) use ($time_where_at, $time_where_kh) {
                        $query->where([$time_where_at])->whereOr([$time_where_kh]);
                    });
                OperatorInquiryScopeService::applyScopeToQuery($xpQuery, $panelScope, '', 'panel_xp');
                $xp_count = $xpQuery->count();
            }
        }

        // ====== 我的业绩（严格对齐「业绩订单 -> 订单列表」本月利润合计口径）======
        // 口径：crm_client_order，check_status=2，时间=本月（order_time），普通用户：pr_user=本人 OR at_user=本人
        $profit = $this->getPanelMonthProfitByOrderListRule($current_admin_info);

        $data['xp_count'] = $xp_count;
        $data['profit'] = $profit;

        //总询盘统计 - 按渠道和端口统计（复用共享多端口解析与历史兜底口径，并输出唯一询盘数 vs 端口归属次数摘要）
        $total_inquiry_stats_summary = [
            'unique_lead_count' => 0,
            'port_attribution_total' => 0,
            'has_multi_port' => false,
        ];
        $total_inquiry_stats = $this->getTotalInquiryStats($l_where_sub, $regularOpScopePanel, $total_inquiry_stats_summary);

        $data['yw_data']['list'] = $ywData;
        $data['yw_data']['total'] = $ywData_total;
        $data['yy_data']['list'] = $yyData;
        $data['yy_data']['total'] = $yyData_total;
        $data['yy_data']['summary'] = $yySummary;
        $data['product_data']['oper_prod'] = $oper_prod;
        $data['product_data']['order_prod'] = $order_prod;
        $data['total_inquiry_stats'] = $total_inquiry_stats;
        $data['total_inquiry_stats_summary'] = $total_inquiry_stats_summary;

        $data['org'] = trim($current_admin['org'], $this->org_fgx);

        return $data;
    }

    /**
     * 控制面板「我的业绩」- 复用订单列表统计口径
     * 口径对齐 Order.php -> clientSearch():
     * - 表：crm_client_order
     * - 审核通过：check_status = 2
     * - 时间范围：本月（order_time）
     * - 普通用户：pr_user=本人 OR at_user=本人
     * - 返回：两位小数（字符串）
     */
    private function getPanelMonthProfitByOrderListRule($currentAdmin): string
    {
        $username = $currentAdmin['username'] ?? '';
        $isSuper = (session('aid') == 1) || (($currentAdmin['group_id'] ?? null) == 1) || ($username === 'admin');

        $where = [];
        $where[] = ['check_status', '=', 2];
        $where[] = ['is_deleted', '=', 0];
        $where[] = $this->buildTimeWhere('month', 'order_time');

        $query = Db::table('crm_client_order')->where($where);
        if (!$isSuper && $username !== '') {
            $query->where(function ($q) use ($username) {
                $q->where('pr_user', '=', $username)
                    ->whereOr('at_user', '=', $username);
            });
        }

        $profit = (float)$query->sum('profit');
        return number_format($profit, 2, '.', '');
    }

    private function getPerPanelData($params)
    {
        $data = [
            'yw_data' => [],
            'yy_data' => [],
            'product_data' => [],
        ];
        $keyword  = $params['keyword'] ?? [];
        $current_admin = Admin::getMyInfo();
        $current_admin_info = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        $where = [$this->getOrgWhere($current_admin['org']), ['is_open', '=', 1]];
        
        // 判断当前用户是业务员还是运营人员
        $is_yw = in_array($current_admin_info['group_id'] ?? 0, [$this->ywgid, $this->ywzgid]);
        $is_yy = ($current_admin_info['group_id'] ?? 0) == $this->yygid;
        $yyScope = null;
        
        // 对于子查询，使用不带别名的条件
        $l_where_sub = [['status', '=', 1]];
        // 对于主查询，使用带别名的条件
        $l_where = [['l.status', '=', 1]];
        
        // 根据用户类型添加不同的过滤条件
        if ($is_yw) {
            // 业务员：通过 pr_user 或 oper_user 匹配
            $l_where_sub[] = ['pr_user', '=', $current_admin['username']];
            $l_where[] = ['l.pr_user', '=', $current_admin['username']];
        } elseif ($is_yy) {
            // 运营人员：统一使用 OperatorInquiryScopeService（刘彪整 C 端特例 / 已配端口交集 / 其他空端口返回空）
            $yyScope = OperatorInquiryScopeService::resolveScope(is_array($current_admin_info) ? $current_admin_info : []);
            if ($yyScope['mode'] === 'empty') {
                $data['yw_data']['list'] = [];
                $data['yw_data']['total'] = [];
                $data['product_data']['oper_prod'] = [];
                return $data;
            }
        }
        
        // 处理时间条件 - 对于子查询，直接使用 buildTimeWhere 构建条件，然后手动组合 OR
        if (!empty($keyword['timebucket'])) {
            $time_where_at = $this->buildTimeWhere($keyword['timebucket'], 'at_time');
            $time_where_kh = $this->buildTimeWhere($keyword['timebucket'], 'to_kh_time');
            // 对于子查询，使用闭包组合时间条件
            $l_where_sub[] = function($query) use ($time_where_at, $time_where_kh) {
                $query->where([$time_where_at])->whereOr([$time_where_kh]);
            };
            // 对于主查询，使用 getClientimeWhere 方法
            $l_where[] = $this->getClientimeWhere($keyword['timebucket'], 'l');
        }
        if (!empty($keyword['at_time'])) {
            $time_where_at = $this->buildTimeWhere($keyword['at_time'], 'at_time');
            $time_where_kh = $this->buildTimeWhere($keyword['at_time'], 'to_kh_time');
            // 对于子查询，使用闭包组合时间条件
            $l_where_sub[] = function($query) use ($time_where_at, $time_where_kh) {
                $query->where([$time_where_at])->whereOr([$time_where_kh]);
            };
            // 对于主查询，使用 getClientimeWhere 方法
            $l_where[] = $this->getClientimeWhere($keyword['at_time'], 'l');
        }

        //业务询盘数据 - 只显示业务员的数据
        $yw_where = array_merge($where, [['group_id', 'in', [$this->ywgid, $this->ywzgid]]]);
        $ywData = $this->getLeadsSubQuery($l_where_sub, 'pr_user', $yyScope)->where($yw_where)->group('a.username,a.team_name')->field('a.username,a.team_name,count(l.id) as yw_num')->order('yw_num desc')->order('a.team_name')->order('a.username')->select();
        // 团队汇总：空团队统一归并到“未分组”（不改变统计口径：仍 count(l.id)）
        $ywTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
        $ywData_total = $this->getLeadsSubQuery($l_where_sub, 'pr_user', $yyScope)
            ->where($yw_where)
            ->group($ywTeamExpr)
            ->field($ywTeamExpr . ' as team_name,count(l.id) as yw_num')
            ->order('yw_num desc')
            ->order('team_name')
            ->select();

        // 刘彪 C 端管理特例：补充非 10/11 启用业务员跟进的 C 端有效询盘（归类为“其他角色/历史跟进人”），不影响其他账号
        if ($is_yy && is_array($yyScope) && !empty($yyScope['is_c_end_manager'])) {
            $mergedYw = OperatorInquiryScopeService::appendOtherFollowerRowsForCEndManager(
                is_array($ywData) ? $ywData : (array)$ywData,
                is_array($ywData_total) ? $ywData_total : (array)$ywData_total,
                $l_where,
                (string)($current_admin['org'] ?? ''),
                [$this->ywgid, $this->ywzgid],
                $yyScope
            );
            $ywData = $mergedYw['list'];
            $ywData_total = $mergedYw['total'];
        }

        //询盘产品数据 - 根据当前用户的类型匹配
        $oper_prod = [];
        if ($is_yw) {
            // 业务员：通过 pr_user 匹配
            $oper_prod = Db::table('crm_leads')
                ->alias('l')
                ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                ->where($l_where)
                ->where('l.product_name', '<>', '')
                ->where('l.product_name', '<>', null)
                ->group('IFNULL(p.product_name, l.product_name)')
                ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                ->order('count', 'desc')
                ->select();
        } elseif ($is_yy && is_array($yyScope) && $yyScope['mode'] !== 'empty') {
            // 运营人员：在顶层 Query 直接施加参数化范围条件，与左侧保持完全一致的 status/时间/范围口径，保留软删产品原有计数口径
            $operProdQuery = Db::table('crm_leads')
                ->alias('l')
                ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                ->where($l_where)
                ->where('l.product_name', '<>', '')
                ->where('l.product_name', '<>', null);
            OperatorInquiryScopeService::applyScopeToQuery($operProdQuery, $yyScope, 'l', 'per_panel_prod');
            $oper_prod = $operProdQuery
                ->group('IFNULL(p.product_name, l.product_name)')
                ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                ->order('count', 'desc')
                ->select();
        }
        
        $data['yw_data']['list'] = $ywData;
        $data['yw_data']['total'] = $ywData_total;
        $data['product_data']['oper_prod'] = $oper_prod;
        return $data;
    }

    private function getLeadsSubQuery($where, $field = 'pr_user', ?array $scope = null)
    {
        $current_admin = Admin::getMyInfo();
        $users = Db::table('admin')->where($this->getOrgWhere($current_admin['org']))->column('username');
        
        // 如果用户列表为空，返回空查询
        if (empty($users)) {
            return Db::table('admin')->alias('a')->where('1=0');
        }
        
        // 处理 where 条件，将带表别名的字段转换为不带别名的（因为子查询中没有别名）
        $sub_where = [];
        foreach ($where as $condition) {
            if (is_array($condition) && isset($condition[0])) {
                // 检查是否是嵌套数组格式（如 buildTimeWhere 返回的 [[$field, '>=', $start]]）
                if (is_array($condition[0]) && isset($condition[0][0])) {
                    // 嵌套数组格式
                    $nested_condition = $condition[0];
                    $field_name = $nested_condition[0];
                    if (is_string($field_name) && strpos($field_name, '.') !== false) {
                        $field_name = substr($field_name, strpos($field_name, '.') + 1);
                    }
                    $sub_where[] = [[$field_name, $nested_condition[1] ?? '=', $nested_condition[2] ?? null]];
                } else {
                    // 普通数组格式
                    $field_name = $condition[0];
                    // 如果字段名包含表别名（如 l.status），移除别名
                    if (is_string($field_name) && strpos($field_name, '.') !== false) {
                        $field_name = substr($field_name, strpos($field_name, '.') + 1);
                    }
                    // 处理 buildTimeWhere 返回的格式：[$field, 'between time', [...]]
                    if (count($condition) == 3 && isset($condition[1]) && $condition[1] == 'between time') {
                        $sub_where[] = [$field_name, $condition[1], $condition[2]];
                    } else {
                        $sub_where[] = [$field_name, $condition[1] ?? '=', $condition[2] ?? null];
                    }
                }
            } elseif (is_callable($condition)) {
                // 闭包条件：创建一个包装闭包，确保字段名不包含表别名
                $sub_where[] = function($query) use ($condition) {
                    // 直接调用原闭包，因为 getClientimeWhere 已经处理了别名（传递空字符串时）
                    $condition($query);
                };
            } else {
                $sub_where[] = $condition;
            }
        }
        // 构建子查询，使用 * 选择所有字段以确保包含 id 字段
        $subQueryBuilder = Db::table('crm_leads')
            ->where($sub_where)->where($field, 'in', $users);
        if (is_array($scope)) {
            OperatorInquiryScopeService::applyScopeToQuery($subQueryBuilder, $scope, '', 'leads_sub');
        }
        $subQuery = $subQueryBuilder->buildSql();
        return Db::table('admin')->alias('a')
            ->leftJoin([$subQuery => 'l'], 'a.username = l.' . $field);
    }

    /**
     * 返回与正常运营询盘查询兼容的 a/l 双别名空集。
     * 子查询与外层均使用 1=0，保证真正空结果，且后续 COUNT(DISTINCT l.id) 可正常解析。
     */
    private function getEmptyYyLeadsSubQuery()
    {
        $emptyLeadsSql = Db::table('crm_leads')
            ->where('1=0')
            ->field('id,inquiry_id,port_id')
            ->buildSql();
        return Db::table('admin')->alias('a')
            ->leftJoin([$emptyLeadsSql => 'l'], '1=0')
            ->where('1=0');
    }

    /**
     * 获取运营人员询盘数据的子查询
     * 根据 crm_leads 的 inquiry_id 和 port_id 匹配 admin 表中的运营人员（复用共享多分隔符严格端口匹配与权限范围收敛）
     */
    private function getYyLeadsSubQuery($where, ?array $scope = null)
    {
        $current_admin = Admin::getMyInfo();
        if (is_array($scope) && ($scope['mode'] ?? 'empty') === 'empty') {
            return $this->getEmptyYyLeadsSubQuery();
        }
        
        // 处理 where 条件，将带表别名的字段转换为不带别名的（因为子查询中没有别名）
        $sub_where = [];
        foreach ($where as $condition) {
            if (is_array($condition) && isset($condition[0])) {
                // 检查是否是嵌套数组格式（如 buildTimeWhere 返回的 [[$field, '>=', $start]]）
                if (is_array($condition[0]) && isset($condition[0][0])) {
                    // 嵌套数组格式
                    $nested_condition = $condition[0];
                    $field_name = $nested_condition[0];
                    if (is_string($field_name) && strpos($field_name, '.') !== false) {
                        $field_name = substr($field_name, strpos($field_name, '.') + 1);
                    }
                    $sub_where[] = [[$field_name, $nested_condition[1] ?? '=', $nested_condition[2] ?? null]];
                } else {
                    // 普通数组格式
                    $field_name = $condition[0];
                    // 如果字段名包含表别名（如 l.status），移除别名
                    if (is_string($field_name) && strpos($field_name, '.') !== false) {
                        $field_name = substr($field_name, strpos($field_name, '.') + 1);
                    }
                    // 处理 buildTimeWhere 返回的格式：[$field, 'between time', [...]]
                    if (count($condition) == 3 && isset($condition[1]) && $condition[1] == 'between time') {
                        $sub_where[] = [$field_name, $condition[1], $condition[2]];
                    } else {
                        $sub_where[] = [$field_name, $condition[1] ?? '=', $condition[2] ?? null];
                    }
                }
            } elseif (is_callable($condition)) {
                // 闭包条件：创建一个包装闭包，确保字段名不包含表别名
                $sub_where[] = function($query) use ($condition) {
                    // 直接调用原闭包，因为 getClientimeWhere 已经处理了别名（传递空字符串时）
                    $condition($query);
                };
            } else {
                $sub_where[] = $condition;
            }
        }
        
        // 构建子查询：查询所有符合条件的 leads（有 inquiry_id 和 port_id）
        $subQueryBuilder = Db::table('crm_leads')
            ->where($sub_where)
            ->where('inquiry_id', '<>', '')
            ->whereNotNull('inquiry_id')
            ->where('port_id', '<>', '')
            ->whereNotNull('port_id');
        if (is_array($scope)) {
            OperatorInquiryScopeService::applyScopeToQuery($subQueryBuilder, $scope, '', 'yy_sub');
        }
        $subQuery = $subQueryBuilder->buildSql();
        
        // 先获取所有运营人员及其 port_id 列表，用于构建 JOIN 条件
        // 只统计用户组是运营的人员（group_id = yygid）
        $yyAdminQuery = Db::table('admin')
            ->where($this->getOrgWhere($current_admin['org']))
            ->where('group_id', '=', $this->yygid)
            ->where('inquiry_id', '<>', '')
            ->whereNotNull('inquiry_id')
            ->where('port_id', '<>', '')
            ->whereNotNull('port_id')
            ->where('is_open', '=', 1);
        $scopeMode = is_array($scope) ? (string)($scope['mode'] ?? '') : '';
        $scopeInquiryId = is_array($scope) ? (int)($scope['inquiry_id'] ?? 0) : 0;
        $scopeAllowedPorts = null;
        if ($scopeMode === 'whole_channel' && $scopeInquiryId > 0) {
            $yyAdminQuery->where('inquiry_id', '=', $scopeInquiryId);
        } elseif ($scopeMode === 'channel_ports' && $scopeInquiryId > 0) {
            $yyAdminQuery->where('inquiry_id', '=', $scopeInquiryId);
            $scopeAllowedPorts = array_values(array_unique(array_filter(array_map('intval', (array)($scope['port_ids'] ?? [])), function ($v) {
                return $v > 0;
            })));
        }
        $yy_admins = $yyAdminQuery
            ->field('admin_id,inquiry_id,port_id')
            ->select();
        
        // 构建 JOIN 条件：对于每个运营人员，使用共享多分隔符严格端口匹配检查 port_id 交集
        $joinConditions = [];
        $matchedAdminIds = [];
        foreach ((array)$yy_admins as $admin) {
            $adminId = (int)($admin['admin_id'] ?? 0);
            $admin_inquiry_id = (int)($admin['inquiry_id'] ?? 0);
            if ($adminId <= 0 || $admin_inquiry_id <= 0) {
                continue;
            }
            $admin_port_ids = OperatorInquiryScopeService::parseLeadPortIds($admin['port_id'] ?? '');
            if ($scopeAllowedPorts !== null) {
                $admin_port_ids = array_values(array_intersect($admin_port_ids, $scopeAllowedPorts));
            }
            if (empty($admin_port_ids)) {
                continue;
            }
            $port_where = OperatorInquiryScopeService::buildPortIntersectSqlWhere('l.port_id', $admin_port_ids);
            if ($port_where !== '1=0') {
                $joinConditions[] = "(a.admin_id = {$adminId} AND l.inquiry_id = {$admin_inquiry_id} AND {$port_where})";
                $matchedAdminIds[$adminId] = $adminId;
            }
        }
        
        if (empty($joinConditions) || empty($matchedAdminIds)) {
            return $this->getEmptyYyLeadsSubQuery();
        }
        
        $joinCondition = '(' . implode(' OR ', $joinConditions) . ')';
        
        $outerQuery = Db::table('admin')->alias('a')
            ->leftJoin([$subQuery => 'l'], $joinCondition)
            ->where($this->getOrgWhere($current_admin['org']))
            ->where('a.group_id', '=', $this->yygid)
            ->where('a.inquiry_id', '<>', '')
            ->whereNotNull('a.inquiry_id')
            ->where('a.port_id', '<>', '')
            ->whereNotNull('a.port_id')
            ->where('a.is_open', '=', 1);
        if (is_array($scope)) {
            $outerQuery->where('a.admin_id', 'in', array_values($matchedAdminIds));
        }
        return $outerQuery;
    }

    public function getProdAll()
    {
        $type = Request::param('type');
        if (!in_array($type, ['order', 'oper'])) {
            return ['code' => 400, 'msg' => '参数错误'];
        }
        $current_admin = Admin::getMyInfo();
        $where = [$this->getOrgWhere($current_admin['org']), ['is_open', '=', 1],];
        $l_where = [];
        $o_where = [];
        $time = '';
        if (Request::param('timebucket')) {
            $time = Request::param('timebucket');
        }
        if (Request::param('at_time')) {
            $time = Request::param('at_time');
        }
        if ($time) {
            $l_where[] = $this->buildTimeWhere($time, 'at_time');
            $o_where[] = $this->buildTimeWhere($time, 'order_time');
        }
        if ($type == 'oper') {
            // 询盘产品全部列表：全局视角解耦当前活跃运营端口白名单，保留历史停用来源/端口/软删产品询盘；
            // 普通运营人员仍受 OperatorInquiryScopeService 约束
            $current_admin_info = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
            if (!is_array($current_admin_info) || empty($current_admin_info)) {
                $current_admin_info = is_array($current_admin) ? $current_admin : [];
            }
            $isSuper = (session('aid') == 1) || (($current_admin_info['group_id'] ?? $current_admin['group_id'] ?? 0) == 1) || (($current_admin_info['username'] ?? $current_admin['username'] ?? '') === 'admin');
            $isRegularOperator = !$isSuper && ((int)($current_admin_info['group_id'] ?? $current_admin['group_id'] ?? 0) === (int)$this->yygid);

            $l_where_sub = $this->normalizeLeadsSubWhereWithAlias($l_where, 'l');
            $l_where_sub[] = ['l.status', '=', 1];

            $data = [];
            if (!$isRegularOperator) {
                $data = Db::table('crm_leads')
                    ->alias('l')
                    ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                    ->where($l_where_sub)
                    ->where('l.product_name', '<>', '')
                    ->where('l.product_name', '<>', null)
                    ->group('IFNULL(p.product_name, l.product_name)')
                    ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                    ->order('count', 'desc')
                    ->select();
            } else {
                $scope = OperatorInquiryScopeService::resolveScope($current_admin_info);
                if (($scope['mode'] ?? 'empty') !== 'empty') {
                    $q = Db::table('crm_leads')
                        ->alias('l')
                        ->join('crm_products p', 'l.product_name = p.id', 'LEFT')
                        ->where($l_where_sub)
                        ->where('l.product_name', '<>', '')
                        ->where('l.product_name', '<>', null);
                    OperatorInquiryScopeService::applyScopeToQuery($q, $scope, 'l', 'prod_all_oper');
                    $data = $q->group('IFNULL(p.product_name, l.product_name)')
                        ->field('IFNULL(p.product_name, l.product_name) as product_name,count(l.id) as count')
                        ->order('count', 'desc')
                        ->select();
                }
            }
        } else {
            $data = [];
            $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');
            if (!empty($orgUsernames)) {
                $summary_timebucket = '';
                $summary_at_time = '';
                if (Request::param('at_time')) {
                    $summary_at_time = (string)Request::param('at_time');
                } elseif (Request::param('timebucket')) {
                    $summary_timebucket = (string)Request::param('timebucket');
                }

                $rows = $this->buildOrderProductSummaryProductSalesQuery($orgUsernames, $summary_timebucket, $summary_at_time)
                    ->select();
                foreach ((array)$rows as $row) {
                    $name = trim((string)($row['product_name'] ?? ''));
                    if ($name === '') {
                        continue;
                    }
                    $data[] = [
                        'product_name' => $name,
                        'count' => (float)($row['sale_qty'] ?? 0),
                    ];
                }
            }
        }
        return  json([
            'code' => 200,
            'msg' => '获取成功!',
            'data' => $data,
        ]);
    }

    public function getDetail()
    {

        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        if (Request::isPost()) {
            // $type = Request::param('type', 'yw-total');
            if ($timebucket || $at_time) {
                $timebucket = $timebucket ? $timebucket : $at_time;
            }
            if (!$timebucket) $timebucket = 'today';

            // if (!in_array($type, ['yw-total', 'yy-total'])) {
            //     return ['code' => 400, 'msg' => '参数错误'];
            // }

            $data = $this->getCrossData($timebucket);
            return json([
                'code' => 200,
                'msg' => '获取成功!',
                'data' => $data
            ]);
        }
        $this->assign('timebucket', $timebucket);
        $this->assign('at_time', $at_time);
        return $this->fetch();
    }

    private function getCrossData($timebucket)
    {
        $current_admin = Admin::getMyInfo();
        $current_admin_info = Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find();
        if (!is_array($current_admin_info) || empty($current_admin_info)) {
            $current_admin_info = is_array($current_admin) ? $current_admin : [];
        }
        $isSuper = (session('aid') == 1) || (($current_admin_info['group_id'] ?? $current_admin['group_id'] ?? 0) == 1) || (($current_admin_info['username'] ?? $current_admin['username'] ?? '') === 'admin');
        $isRegularOperator = !$isSuper && ((int)($current_admin_info['group_id'] ?? $current_admin['group_id'] ?? 0) === (int)$this->yygid);

        $a_where = [$this->getOrgWhere($current_admin['org']), ['is_open', '=', 1], ['group_id', 'in', [$this->ywgid, $this->ywzgid, $this->yygid]]];
        $l_where = [['status', '=', 1]];
        // 时间条件
        if (!empty($timebucket)) {
            $l_where[] = $this->getClientimeWhere($timebucket);
        }
        // 时间段内所有有效客户（保留历史停用来源/端口及空端口，普通运营仍按授权范围收敛）
        $leadsQuery = Db::table('crm_leads')->where($l_where);
        $allowedPortSet = null;
        $scope = null;
        if ($isRegularOperator) {
            $scope = OperatorInquiryScopeService::resolveScope($current_admin_info);
            if (($scope['mode'] ?? 'empty') === 'empty') {
                $leadsQuery->where('1=0');
                $allowedPortSet = [];
            } else {
                OperatorInquiryScopeService::applyScopeToQuery($leadsQuery, $scope, '', 'cross_leads');
                if (($scope['mode'] ?? '') === 'channel_ports') {
                    $allowedPortSet = [];
                    foreach ((array)($scope['port_ids'] ?? []) as $pid) {
                        $pidInt = (int)$pid;
                        if ($pidInt > 0) {
                            $allowedPortSet[$pidInt] = true;
                        }
                    }
                }
            }
        }
        $leads = $leadsQuery->field('id,pr_user,inquiry_id,port_id')->select();

        //所有业务
        $yw_where = array_merge($a_where, [['group_id', 'in', [$this->ywgid, $this->ywzgid]]]);
        $yw_admins = Db::table('admin')
            ->where($yw_where)
            ->where('username', '<>', '')
            ->order('team_name,username')
            ->select();

        //所有运营 - 根据 inquiry_id 和 port_id 有值的记录
        $yy_admins_raw = Db::table('admin')
            ->where($a_where)
            ->where('group_id', '=', $this->yygid)
            ->where('inquiry_id', '<>', '')
            ->whereNotNull('inquiry_id')
            ->where('port_id', '<>', '')
            ->whereNotNull('port_id')
            ->where('username', '<>', '')
            ->order('team_name,username')
            ->select();

        // 构建运营人员映射表（统一使用 OperatorInquiryScopeService::parseLeadPortIds，支持多分隔符与严格正整数校验）
        $yy_map = [];
        $assignedPortsByInquiry = [];
        $yy_admins = [];
        $scopeInquiryId = (is_array($scope) && isset($scope['inquiry_id'])) ? (int)$scope['inquiry_id'] : 0;
        foreach ((array)$yy_admins_raw as $yy_admin) {
            $admin_inquiry_id = (int)($yy_admin['inquiry_id'] ?? 0);
            if ($admin_inquiry_id <= 0) {
                continue;
            }
            $admin_port_ids = OperatorInquiryScopeService::parseLeadPortIds($yy_admin['port_id'] ?? '');
            if (empty($admin_port_ids)) {
                continue;
            }
            foreach ($admin_port_ids as $pid) {
                $assignedPortsByInquiry[$admin_inquiry_id][$pid] = true;
            }

            // 普通运营人员端口级权限：仅保留与其合法授权端口有交集的运营列与映射，避免泄露他人端口归属
            $visiblePortIds = $admin_port_ids;
            if ($allowedPortSet !== null) {
                if ($scopeInquiryId > 0 && $admin_inquiry_id !== $scopeInquiryId) {
                    continue;
                }
                $visiblePortIds = array_values(array_filter($admin_port_ids, function ($pid) use ($allowedPortSet) {
                    return isset($allowedPortSet[$pid]);
                }));
                if (empty($visiblePortIds)) {
                    continue;
                }
            } elseif (is_array($scope) && ($scope['mode'] ?? '') === 'whole_channel' && $scopeInquiryId > 0 && $admin_inquiry_id !== $scopeInquiryId) {
                continue;
            }

            $yy_admins[] = $yy_admin;
            foreach ($visiblePortIds as $pid) {
                $key = $admin_inquiry_id . '_' . $pid;
                if (!isset($yy_map[$key])) {
                    $yy_map[$key] = [];
                }
                $yy_map[$key][$yy_admin['username']] = $yy_admin['username'];
            }
        }

        // 构建交叉数据：
        // 1) 按 crm_leads.id 严格去重，区分「唯一询盘数」与「归属次数」；
        // 2) 活跃运营归属与「历史已停用／未分配端口」虚拟分组独立判定，绝不因互斥 else 丢弃混合端口中的历史停用/未分配/缺失端口归属。
        $crossLeadIds = [];
        $ywUniqueLeadIds = [];
        $ywPortAttributionCounts = [];
        $seenLeads = [];
        $hasUnassignedCross = false;
        $vCol = self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP;

        foreach ((array)$leads as $lead) {
            $leadId = (int)($lead['id'] ?? 0);
            if ($leadId <= 0 || isset($seenLeads[$leadId])) {
                continue;
            }
            $seenLeads[$leadId] = true;

            $prUser = trim((string)($lead['pr_user'] ?? ''));
            if ($prUser === '') {
                continue;
            }

            $iidRaw = $lead['inquiry_id'] ?? 0;
            $leadInquiryId = (is_numeric($iidRaw) && (int)$iidRaw > 0) ? (int)$iidRaw : 0;
            $leadPortIds = OperatorInquiryScopeService::parseLeadPortIds($lead['port_id'] ?? '');
            $effectivePortIds = $leadPortIds;
            if ($allowedPortSet !== null) {
                $effectivePortIds = array_values(array_filter($leadPortIds, function ($pid) use ($allowedPortSet) {
                    return isset($allowedPortSet[$pid]);
                }));
            }

            $matchedOperators = [];
            if ($leadInquiryId > 0) {
                foreach ($effectivePortIds as $pid) {
                    $key = $leadInquiryId . '_' . $pid;
                    if (isset($yy_map[$key])) {
                        foreach ($yy_map[$key] as $yy_username) {
                            $matchedOperators[$yy_username] = true;
                        }
                    }
                }
            }

            $assignedSet = ($leadInquiryId > 0 && isset($assignedPortsByInquiry[$leadInquiryId])) ? $assignedPortsByInquiry[$leadInquiryId] : [];
            $matchesVirtual = ($leadInquiryId <= 0)
                ? ($allowedPortSet === null)
                : OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup($lead['port_id'] ?? '', $assignedSet, $allowedPortSet);

            if (!empty($matchedOperators)) {
                foreach (array_keys($matchedOperators) as $yy_username) {
                    $crossLeadIds[$prUser][$yy_username][$leadId] = true;
                }
            }
            if ($matchesVirtual) {
                $hasUnassignedCross = true;
                $crossLeadIds[$prUser][$vCol][$leadId] = true;
            }
            if (!empty($matchedOperators) || $matchesVirtual) {
                $ywUniqueLeadIds[$prUser][$leadId] = true;
                $portAttr = empty($effectivePortIds) ? 1 : count($effectivePortIds);
                $ywPortAttributionCounts[$prUser] = (int)($ywPortAttributionCounts[$prUser] ?? 0) + $portAttr;
            }
        }

        if ($hasUnassignedCross) {
            $yy_admins[] = ['username' => $vCol];
        }

        // 按团队分组业务人员
        $team_colors = ['#db7070','#c6db70','#70db9b','#709bdb','#c670db',  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4', '#FECA57', '#cf1717', '#aacf17', '#17cf60', '#1760cf', '#aa17cf']; // 每个组的颜色
        $color_index = 0;

        // 构建横向表头（所有运营 + 归属次数 + 唯一询盘数）
        $headers = ['姓名'];
        foreach ($yy_admins as $yy_admin) {
            $headers[] = $yy_admin['username'];
        }
        $headers[] = '归属次数';
        $headers[] = '唯一询盘数';
        $attrColIdx = count($headers) - 2;
        $uniqueColIdx = count($headers) - 1;

        // 按团队处理业务人员
        $teams = [];
        $teamUniqueLeadIds = [];
        $teamColLeadIds = [];
        $teamPortAttributions = [];
        $grandUniqueLeadIds = [];
        $grandColLeadIds = [];
        $grandPortAttributions = 0;

        foreach ((array)$yw_admins as $yw_admin) {
            $team_name = $yw_admin['team_name'];
            $ywUsername = (string)$yw_admin['username'];
            if (!isset($teams[$team_name])) {
                $teams[$team_name] = [
                    'name' => $team_name,
                    'color' => $team_colors[$color_index % count($team_colors)],
                    'headers' => $headers,
                    'rows' => [],
                    'totals' => array_fill(0, count($headers), 0),
                    'grandTotal' => 0,
                    'uniqueLeadCount' => 0,
                    'attributionTotal' => 0,
                    'staffAttributionTotal' => 0,
                    'portAttributionTotal' => 0,
                    'hasMultiAttribution' => false,
                ];
                $teamUniqueLeadIds[$team_name] = [];
                $teamColLeadIds[$team_name] = [];
                $teamPortAttributions[$team_name] = 0;
                $color_index++;
            }

            // 构建行数据
            $row_data = [$ywUsername];
            $row_attr_total = 0;

            foreach ($yy_admins as $idx => $yy_admin) {
                $yyUsername = (string)$yy_admin['username'];
                $colIdx = $idx + 1;
                $cellLeadSet = $crossLeadIds[$ywUsername][$yyUsername] ?? [];
                $count = count($cellLeadSet);
                $row_data[] = $count;
                $row_attr_total += $count;

                if (!empty($cellLeadSet)) {
                    foreach (array_keys($cellLeadSet) as $lid) {
                        $teamColLeadIds[$team_name][$colIdx][$lid] = true;
                        $grandColLeadIds[$colIdx][$lid] = true;
                    }
                }
            }

            $rowUniqueSet = $ywUniqueLeadIds[$ywUsername] ?? [];
            $row_unique_total = count($rowUniqueSet);
            $row_data[] = $row_attr_total;   // 归属次数
            $row_data[] = $row_unique_total; // 唯一询盘数（按 crm_leads.id 去重）

            $teams[$team_name]['rows'][] = $row_data;
            foreach (array_keys($rowUniqueSet) as $lid) {
                $teamUniqueLeadIds[$team_name][$lid] = true;
                $grandUniqueLeadIds[$lid] = true;
            }
            $rowPortAttr = (int)($ywPortAttributionCounts[$ywUsername] ?? 0);
            $teamPortAttributions[$team_name] += $rowPortAttr;
            $grandPortAttributions += $rowPortAttr;
        }

        // 回填团队列总计、归属次数、唯一询盘数
        $grand_totals = array_fill(0, count($headers), 0);
        $grand_attr_total = 0;
        $yyColCount = count($yy_admins);

        foreach ($teams as $team_name => &$team) {
            $teamAttrSum = 0;
            for ($c = 1; $c <= $yyColCount; $c++) {
                $colCnt = isset($teamColLeadIds[$team_name][$c]) ? count($teamColLeadIds[$team_name][$c]) : 0;
                $team['totals'][$c] = $colCnt;
                $teamAttrSum += $colCnt;
            }
            $teamUniqueCnt = count($teamUniqueLeadIds[$team_name]);
            $team['totals'][$attrColIdx] = $teamAttrSum;
            $team['totals'][$uniqueColIdx] = $teamUniqueCnt;
            $team['grandTotal'] = $teamUniqueCnt;
            $team['uniqueLeadCount'] = $teamUniqueCnt;
            $team['attributionTotal'] = $teamAttrSum;
            $team['staffAttributionTotal'] = $teamAttrSum;
            $team['portAttributionTotal'] = $teamPortAttributions[$team_name];
            $team['hasMultiAttribution'] = ($teamAttrSum !== $teamUniqueCnt || $teamPortAttributions[$team_name] !== $teamUniqueCnt);
        }
        unset($team);

        for ($c = 1; $c <= $yyColCount; $c++) {
            $colCnt = isset($grandColLeadIds[$c]) ? count($grandColLeadIds[$c]) : 0;
            $grand_totals[$c] = $colCnt;
            $grand_attr_total += $colCnt;
        }
        $grand_unique_total = count($grandUniqueLeadIds);
        $grand_totals[$attrColIdx] = $grand_attr_total;
        $grand_totals[$uniqueColIdx] = $grand_unique_total;

        // 构建最终数据结构
        $result = [
            'teams' => array_values($teams),
            'grandTotals' => [
                'headers' => $headers,
                'totals' => $grand_totals,
                'grandTotal' => $grand_unique_total,
                'uniqueLeadCount' => $grand_unique_total,
                'attributionTotal' => $grand_attr_total,
                'staffAttributionTotal' => $grand_attr_total,
                'portAttributionTotal' => $grandPortAttributions,
                'hasMultiAttribution' => ($grand_attr_total !== $grand_unique_total || $grandPortAttributions !== $grand_unique_total),
            ]
        ];
        return $result;
    }

    private function getCrossData_style1($timebucket)
    {
        $current_admin = Admin::getMyInfo();
        $a_where = [$this->getOrgWhere($current_admin['org']), ['is_open', '=', 1], ['group_id', 'in', [$this->ywgid, $this->ywzgid, $this->yygid]]];
        $l_where = [['status', '=', 1]];
        // 时间条件
        if (!empty($timebucket)) {
            $l_where[] = $this->getClientimeWhere($timebucket);
        }
        //时间段内所有客户
        $leads = Db::table('crm_leads')->where($l_where)->fetchCollection()->select();

        //所有业务和运营
        $admins = Db::table('admin')
            ->where($a_where)
            ->where('username', '<>', '')
            ->order('team_name,channel,username')->fetchCollection()
            ->select();

        $cross = [];
        foreach ($leads as $lead) {
            if (!isset($cross[$lead['pr_user']])) {
                $cross[$lead['pr_user']] = [];
            }
            if (!isset($cross[$lead['pr_user']][$lead['oper_user']])) {
                $cross[$lead['pr_user']][$lead['oper_user']] = 1;
            } else {
                $cross[$lead['pr_user']][$lead['oper_user']]++;
            }
        }

        // 数据结构
        $yw_admins = $admins->where('group_id', 'in', [$this->ywgid, $this->ywzgid]);
        $data = [];
        $team_yy_users = [];
        foreach ($yw_admins as $yw_admin) {
            if (!isset($team_yy_users[$yw_admin['team_name']])) {
                $team_yy_users[$yw_admin['team_name']] = [];
            }

            if (isset($cross[$yw_admin['username']])) {
                foreach ($cross[$yw_admin['username']] as $yy_user => $count) {
                    if (!in_array($yy_user, $team_yy_users[$yw_admin['team_name']])) {
                        $team_yy_users[$yw_admin['team_name']][] = $yy_user;
                    }
                }
            }
        }

        // 构建数据结构
        foreach ($yw_admins as $yw_admin) {
            if (!isset($data[$yw_admin['team_name']])) {
                $data[$yw_admin['team_name']] = [
                    'name' => $yw_admin['team_name'],
                    'headers' => ['姓名'], // 第一列空格
                    'rows' => [],
                    'totals' => [],
                    'grandTotal' => 0
                ];
                // 添加该团队有数据的运营人员表头
                foreach ($team_yy_users[$yw_admin['team_name']] as $yy_user) {
                    $data[$yw_admin['team_name']]['headers'][] = $yy_user;
                }
            }

            // 添加业务人员行数据
            $row_data = [$yw_admin['username']]; // 第一列是业务人员名称
            $row_total = 0;

            foreach ($team_yy_users[$yw_admin['team_name']] as $yy_user) {
                $count = isset($cross[$yw_admin['username']][$yy_user]) ? $cross[$yw_admin['username']][$yy_user] : 0;
                $row_data[] = $count;
                $row_total += $count;
            }

            $data[$yw_admin['team_name']]['rows'][] = $row_data;
            $data[$yw_admin['team_name']]['grandTotal'] += $row_total;
        }

        // 计算每个团队的列总计
        foreach ($data as $team_name => &$team) {
            $col_totals = [0]; // 第一列总计为0
            for ($i = 1; $i < count($team['headers']); $i++) {
                $col_total = 0;
                foreach ($team['rows'] as $row) {
                    $col_total += $row[$i];
                }
                $col_totals[] = $col_total;
            }
            $team['totals'] = [$col_totals];
        }

        return array_values($data);
    }

    private function getYyCrossData($where, $l_where)
    {
        $data = [
            'headers' => [],
            'rows' => [],
            'totals' => [],
            'grandTotal' => 0
        ];

        // 获取业务人员列表（横向表头）
        $yw_where = array_merge($where, [['group_id', 'in', [$this->ywgid, $this->ywzgid]]]);
        $yw_users = Db::table('admin')
            ->where($yw_where)
            ->where('username', '<>', '')
            ->field('username,team_name')
            ->order('team_name,username')
            ->select();

        // 获取运营人员列表（纵向表头）
        $yy_where = array_merge($where, [['group_id', '=', $this->yygid]]);
        $yy_users = Db::table('admin')
            ->where($yy_where)
            ->where('username', '<>', '')
            ->field('username,team_name')
            ->order('team_name,username')
            ->select();

        // 构建业务表头
        $yw_headers = [];
        foreach ($yw_users as $yw_user) {
            $yw_headers[] = $yw_user['username'];
        }
        $data['headers'] = $yw_headers;

        // 构建运营数据行
        foreach ($yy_users as $yy_user) {
            $row = [
                'name' => $yy_user['username'],
                'values' => [],
                'total' => 0
            ];

            // 获取该运营人员与各业务人员的交叉数据
            foreach ($yw_users as $yw_user) {
                $count = Db::table('crm_leads')
                    ->where('pr_user', $yw_user['username'])
                    ->where('oper_user', $yy_user['username'])
                    ->where($l_where)
                    ->count();

                $row['values'][] = $count;
                $row['total'] += $count;
            }

            $data['rows'][] = $row;
        }

        // 计算列总计
        $col_totals = array_fill(0, count($yw_headers), 0);
        $grand_total = 0;

        foreach ($data['rows'] as $row) {
            foreach ($row['values'] as $index => $value) {
                $col_totals[$index] += $value;
                $grand_total += $value;
            }
        }

        $data['totals'] = $col_totals;
        $data['grandTotal'] = $grand_total;

        return $data;
    }

    /**
     * 将不带别名的 crm_leads where 数组转换为带指定别名（默认 l）的条件，避免与 crm_products.status 冲突
     */
    private function normalizeLeadsSubWhereWithAlias(array $conditions, string $alias = 'l'): array
    {
        $out = [];
        $prefix = $alias !== '' ? ($alias . '.') : '';
        foreach ($conditions as $condition) {
            if (is_array($condition) && isset($condition[0])) {
                if (is_array($condition[0]) && isset($condition[0][0])) {
                    $nested = $condition[0];
                    $field = (string)$nested[0];
                    if ($prefix !== '' && strpos($field, '.') === false) {
                        $field = $prefix . $field;
                    }
                    $out[] = [[$field, $nested[1] ?? '=', $nested[2] ?? null]];
                } else {
                    $field = (string)$condition[0];
                    if ($field === 'status' || $field === 'l.status') {
                        $out[] = [$prefix . 'status', $condition[1] ?? '=', $condition[2] ?? 1];
                    } else {
                        if ($prefix !== '' && strpos($field, '.') === false) {
                            $field = $prefix . $field;
                        }
                        if (count($condition) === 3 && isset($condition[1]) && $condition[1] === 'between time') {
                            $out[] = [$field, $condition[1], $condition[2]];
                        } else {
                            $out[] = [$field, $condition[1] ?? '=', $condition[2] ?? null];
                        }
                    }
                }
            } elseif (is_callable($condition)) {
                $out[] = $condition;
            } else {
                $out[] = $condition;
            }
        }
        return $out;
    }

    /**
     * 统计控制面板中未被当前活跃运营账号认领的历史已停用／未分配端口询盘
     *
     * @return array{list: array, total_count: int}
     */
    private function buildPanelUnassignedOperationRows(array $lWhereSub, string $org, ?array $scope = null): array
    {
        $activeOps = Db::table('admin')
            ->where($this->getOrgWhere($org))
            ->where('group_id', '=', $this->yygid)
            ->where('is_open', '=', 1)
            ->where('inquiry_id', '<>', '')
            ->whereNotNull('inquiry_id')
            ->where('port_id', '<>', '')
            ->whereNotNull('port_id')
            ->field('inquiry_id,port_id')
            ->select();

        $assignedPortsByInquiry = [];
        foreach ((array)$activeOps as $op) {
            $iid = (int)($op['inquiry_id'] ?? 0);
            if ($iid <= 0) {
                continue;
            }
            foreach (OperatorInquiryScopeService::parseLeadPortIds($op['port_id'] ?? '') as $pid) {
                $assignedPortsByInquiry[$iid][$pid] = true;
            }
        }

        $q = Db::table('crm_leads')->where($lWhereSub);
        if (is_array($scope)) {
            if (($scope['mode'] ?? 'empty') === 'empty') {
                return ['list' => [], 'total_count' => 0];
            }
            OperatorInquiryScopeService::applyScopeToQuery($q, $scope, '', 'panel_unassigned');
        }

        $leadRows = $q->field('id,inquiry_id,port_id')->select();
        $bucketCounts = [];
        $seenLeadIds = [];
        foreach ((array)$leadRows as $row) {
            $lid = (int)($row['id'] ?? 0);
            if ($lid <= 0 || isset($seenLeadIds[$lid])) {
                continue;
            }
            $seenLeadIds[$lid] = true;
            $iidRaw = $row['inquiry_id'] ?? 0;
            $iid = (is_numeric($iidRaw) && (int)$iidRaw > 0) ? (int)$iidRaw : 0;
            $assignedSet = ($iid > 0 && isset($assignedPortsByInquiry[$iid])) ? $assignedPortsByInquiry[$iid] : [];
            if ($iid <= 0 || OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup($row['port_id'] ?? '', $assignedSet, null)) {
                $bucketCounts[$iid] = (int)($bucketCounts[$iid] ?? 0) + 1;
            }
        }

        if (empty($bucketCounts)) {
            return ['list' => [], 'total_count' => 0];
        }

        arsort($bucketCounts);
        $bucketIds = array_values(array_filter(array_keys($bucketCounts), function ($v) {
            return (int)$v > 0;
        }));
        $nameMap = !empty($bucketIds) ? CrmInquiry::getDisplayNameMapByIds($bucketIds) : [];

        $list = [];
        $totalCount = 0;
        foreach ($bucketCounts as $iid => $cnt) {
            $cnt = (int)$cnt;
            if ($cnt <= 0) {
                continue;
            }
            $iid = (int)$iid;
            $channelName = $iid > 0 ? ($nameMap[$iid] ?? ('ID:' . $iid)) : '未知来源';
            $totalCount += $cnt;
            $list[] = [
                'username' => self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP,
                'team_name' => self::VIRTUAL_UNASSIGNED_OPERATOR_GROUP,
                'inquiry_id' => $iid,
                'port_id' => '',
                'yy_num' => $cnt,
                'channel' => $channelName,
            ];
        }

        return ['list' => $list, 'total_count' => $totalCount];
    }

    /**
     * 获取总询盘统计
     * 优先复用 OperatorInquiryScopeService::summarizeLeadPortAttributions() 按渠道与端口统计：
     * - 支持多种分隔符与严格端口校验，不再因 explode(',') 丢失多端口
     * - 正常端口与历史停用/缺失端口混合时，同时保留已知端口与「端口记录已缺失(ID:X)」
     * - 输出 $summaryOut 区分真实唯一询盘数与端口归属次数
     */
    private function getTotalInquiryStats($l_where_sub, ?array $scope = null, ?array &$summaryOut = null)
    {
        $summaryOut = [
            'unique_lead_count' => 0,
            'port_attribution_total' => 0,
            'has_multi_port' => false,
        ];
        if (is_array($scope) && ($scope['mode'] ?? 'empty') === 'empty') {
            return [];
        }

        $current_admin = Admin::getMyInfo();
        $stats = [];
        
        // 获取全部渠道（含停用），避免停用后历史分桶消失；展示名对停用渠道加标注
        $inquiries = Db::table('crm_inquiry')
            ->where($this->getOrgWhere($current_admin['org']))
            ->field('id, inquiry_name, status')
            ->order('inquiry_name', 'asc')
            ->select();
        
        if (empty($inquiries)) {
            return $stats;
        }
        
        $inquiry_ids = array_column($inquiries, 'id');
        $inquiry_map = [];
        foreach ($inquiries as $inq) {
            $name = (string)$inq['inquiry_name'];
            if ((int)($inq['status'] ?? 0) !== 0 && mb_strpos($name, '已停用') === false) {
                $name .= '（已停用）';
            }
            $inquiry_map[(int)$inq['id']] = $name;
        }
        
        // 批量获取全部端口（含停用），构建 portMetaMap 并标记有配置端口的渠道
        $all_ports = Db::table('crm_inquiry_port')
            ->where($this->getOrgWhere($current_admin['org']))
            ->where('inquiry_id', 'in', $inquiry_ids)
            ->field('id, inquiry_id, port_name, status')
            ->order('inquiry_id, port_name', 'asc')
            ->select();
        
        $portMetaMap = [];
        $hasPortsByInquiry = [];
        foreach ((array)$all_ports as $port) {
            $iid = (int)($port['inquiry_id'] ?? 0);
            $pid = (int)($port['id'] ?? 0);
            if ($pid <= 0) {
                continue;
            }
            $hasPortsByInquiry[$iid] = true;
            $portMetaMap[$pid] = [
                'id' => $pid,
                'inquiry_id' => $iid,
                'port_name' => trim((string)($port['port_name'] ?? '')),
                'status' => (int)($port['status'] ?? 0),
            ];
        }

        // 解析普通运营人员端口白名单（超管/全局/刘彪整 C 端为 null）
        $allowedPortSet = null;
        if (is_array($scope) && ($scope['mode'] ?? '') === 'channel_ports') {
            $allowedPortSet = [];
            foreach ((array)($scope['port_ids'] ?? []) as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $allowedPortSet[$pidInt] = true;
                }
            }
        }
        
        // 批量查询符合条件的询盘（若传入普通运营权限范围则按共享 Service 收敛）
        $leadsQueryBuilder = Db::table('crm_leads')
            ->where($l_where_sub)
            ->where('inquiry_id', 'in', $inquiry_ids)
            ->where('inquiry_id', '<>', '')
            ->whereNotNull('inquiry_id');
        if (is_array($scope)) {
            OperatorInquiryScopeService::applyScopeToQuery($leadsQueryBuilder, $scope, '', 'total_inq_stats');
        }
        $leads_query = $leadsQueryBuilder
            ->field('id, inquiry_id, port_id')
            ->select();
        
        // 按主键去重并按渠道分组
        $dedupAllLeadIds = [];
        $leadsByInquiry = [];
        foreach ((array)$leads_query as $lead) {
            $lid = (int)($lead['id'] ?? 0);
            if ($lid <= 0 || isset($dedupAllLeadIds[$lid])) {
                continue;
            }
            $dedupAllLeadIds[$lid] = true;
            $iid = (int)($lead['inquiry_id'] ?? 0);
            if ($iid <= 0) {
                continue;
            }
            $leadsByInquiry[$iid][] = $lead;
        }
        
        // 构建统计结果：有配置端口的渠道复用共享 summarizeLeadPortAttributions()，无端口渠道按渠道唯一询盘数汇总
        foreach ($inquiries as $inquiry) {
            $inquiry_id = (int)$inquiry['id'];
            if (empty($leadsByInquiry[$inquiry_id])) {
                continue;
            }
            $inquiry_name = (string)$inquiry['inquiry_name'];
            $channel_name = isset($inquiry_map[$inquiry_id]) ? $inquiry_map[$inquiry_id] : $inquiry_name;
            
            if (!empty($hasPortsByInquiry[$inquiry_id])) {
                $portSummary = OperatorInquiryScopeService::summarizeLeadPortAttributions(
                    $leadsByInquiry[$inquiry_id],
                    $portMetaMap,
                    [
                        'mode' => 'all',
                        'fallback_name' => '未指定端口',
                        'allowed_port_ids' => $allowedPortSet === null
                            ? null
                            : array_keys($allowedPortSet),
                    ]
                );
                foreach ((array)($portSummary['data'] ?? []) as $pRow) {
                    $cnt = (int)($pRow['yw_num'] ?? 0);
                    if ($cnt <= 0) {
                        continue;
                    }
                    $pName = (string)($pRow['port_name'] ?? '未指定端口');
                    $stats[] = [
                        'channel_name' => $channel_name,
                        'port_name' => $pName,
                        'display_name' => $channel_name . ' - ' . $pName,
                        'count' => $cnt,
                    ];
                }
            } else {
                // 如果该渠道未配置任何端口，统计整个渠道的唯一询盘数量
                $count = count($leadsByInquiry[$inquiry_id]);
                if ($count > 0) {
                    $stats[] = [
                        'channel_name' => $channel_name,
                        'port_name' => '',
                        'display_name' => $channel_name,
                        'count' => $count,
                    ];
                }
            }
        }
        
        // 按数量降序排序
        usort($stats, function($a, $b) {
            return $b['count'] - $a['count'];
        });

        $uniqueLeadCount = count($dedupAllLeadIds);
        $portAttributionTotal = array_sum(array_map('intval', array_column($stats, 'count')));
        $summaryOut = [
            'unique_lead_count' => $uniqueLeadCount,
            'port_attribution_total' => $portAttributionTotal,
            'has_multi_port' => ($portAttributionTotal !== $uniqueLeadCount),
        ];
        
        return $stats;
    }

    /**
     * 构建与 Order::clientSearch() 订单列表一致的 crm_client_order 条件（仅时间 + 权限口径，不含关键词）。
     * 说明：历史上业绩表先用「启用 + 业务组」admin 名单再 whereIn(pr_user)，会漏掉列表里仍统计到的订单；
     * 此处对齐列表：profile team_name、org→admin 拉 pr_user 范围、与列表相同的 check_status/order_time。
     */
    private function buildOrderListAlignedOrderWhere(string $timebucket, string $at_time, string $filterPrUser = '', string $month_keys = ''): array
    {
        $where = [];
        $user = Admin::getMyInfo();
        $profileTeamName = trim((string)($user['team_name'] ?? ''));
        if ($profileTeamName !== '') {
            $where[] = ['team_name', '=', $profileTeamName];
        }
        $where[] = ['check_status', '=', 2];
        $where[] = ['is_deleted', '=', 0];

        // 时间优先级统一：month_keys > at_time > timebucket > month
        $where[] = function ($query) use ($timebucket, $at_time, $month_keys) {
            $this->applyMonthShortcutTimeFilterSafe($query, 'order_time', $timebucket, $at_time, $month_keys);
        };

        // pr_user 范围：复制 Order::clientSearch() 中 admin + org 逻辑（不限制 is_open / group_id）
        $org_where = [];
        if (!empty($user['org'])) {
            $org_where[] = $this->getOrgWhere($user['org']);
        }
        $team_name = $profileTeamName;
        if ($team_name) {
            $usernames = Db::table('admin')->where('team_name', $team_name)->where($org_where)->column('username');
        } else {
            if (!empty($org_where)) {
                $usernames = Db::table('admin')->where($org_where)->column('username');
            }
        }
        if (isset($usernames)) {
            if (!$usernames) {
                $where[] = ['pr_user', '=', time()];
            } else {
                $where[] = ['pr_user', 'in', $usernames];
            }
        }

        if ($filterPrUser !== '') {
            $where[] = ['pr_user', '=', $filterPrUser];
        }

        return $where;
    }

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
        ];

        try {

        // 需要从业绩表中排除的业务员（按姓名匹配）
        // 后续只需要在这里增删名字即可控制显示范围
        // 业务人员业绩表展示排除名单（仅影响统计展示行和 summary，不影响账号权限）
        // 统一由 Common::getPerformanceExcludeUsernames() 维护，如需调整请修改 Common.php
        $excludeMap = $this->getPerformanceExcludeUsernameMap();
        $service = new BusinessPerformanceSplitService();

        $where = $this->buildOrderListAlignedOrderWhere($timebucket, $at_time, $filter_username, $month_keys);

        $current_admin = Admin::getMyInfo();
        $adminQuery = Db::table('admin')->field('admin_id,username,team_name');
        if (!empty($current_admin['org'])) {
            $adminQuery->where($this->getOrgWhere($current_admin['org']));
        }
        $adminRows = $adminQuery->select();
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

        $ordersQuery = Db::table('crm_client_order');
        $this->applyPerformanceWhereToQuery($ordersQuery, $where);
        $orders = $ordersQuery
            ->field('id,order_time,pr_user,pr_user_id,joint_person,owner_profit_rate,collaborator_profit_rate,money,profit,team_name')
            ->order('order_time desc,id desc')
            ->select();
        $aggregate = $service->aggregateOrderPerformance((array)$orders, $adminMapById);
        $agg_map = $aggregate['agg_map'];

        $sum_profit_all = round((float)($aggregate['total_profit'] ?? 0), 2);
        $sum_money_all = round((float)($aggregate['total_money'] ?? 0), 2);
        $sum_rate_all = $sum_money_all > 0 ? round(($sum_profit_all / $sum_money_all) * 100, 2) : 0;

        // 3) 补零：仅展示用（启用 + 业务组），不参与上面的 SUM
        $business_users_query = Db::table('admin')
            ->where($this->getOrgWhere($current_admin['org']))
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
            ->limit(500)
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

        $result = [];
        $sum_profit_visible = 0.0;
        $sum_money_visible = 0.0;
        foreach ($agg_map as $bucket => $row) {
            $displayUsername = trim((string)($row['username'] ?? ''));
            // 统一在输出前过滤，确保有订单/补零人员都能正确排除
            if ($displayUsername !== '' && isset($excludeMap[$displayUsername])) {
                continue;
            }

            $total_profit = (float)($row['total_profit'] ?? 0);
            $total_money = (float)($row['total_money'] ?? 0);
            $sum_profit_visible = round($sum_profit_visible + $total_profit, 2);
            $sum_money_visible = round($sum_money_visible + $total_money, 2);
            $profit_rate = $total_money > 0 ? round(($total_profit / $total_money) * 100, 2) : 0;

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
                'order_count' => (int)($row['order_count'] ?? 0),
                'profit_raw' => $total_profit,
                'profit' => number_format($total_profit, 2),
                'total_money_raw' => $total_money,
                'total_money' => number_format($total_money, 2),
                'profit_rate_raw' => $profit_rate,
                'profit_rate' => number_format($profit_rate, 2),
            ];
        }

        $sum_rate_visible = $sum_money_visible > 0 ? round(($sum_profit_visible / $sum_money_visible) * 100, 2) : 0;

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
     * 调用示例：POST admin/operator/debugPerformanceDiff 参数 timebucket、at_time 与业绩表一致。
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

        $current_admin = Admin::getMyInfo();
        $old_usernames = Db::table('admin')
            ->where($this->getOrgWhere($current_admin['org']))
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
                'new_where_note' => '对齐 Order::clientSearch 权限 + check_status=2 + order_time',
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
     * =========================
     * 团队业绩（统一订单口径）
     * =========================
     * 统一口径严格对齐「业绩订单 -> 订单列表」：
     * - 来源表：crm_client_order
     * - 审核状态：check_status = 2
     * - 时间字段：order_time（at_time 自定义范围优先，否则 timebucket buildTimeWhere，否则默认 month）
     * - 金额字段：money
     * - 利润字段：profit
     */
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

    private function buildPerformanceOrderQuery(string $timebucket = '', string $at_time = '', array $extra = [], string $alias = '', string $month_keys = '')
    {
        $query = $alias === '' ? Db::table('crm_client_order') : Db::table('crm_client_order')->alias($alias);
        $where = $this->buildPerformanceOrderWhere($timebucket, $at_time, $extra, $alias, $month_keys);
        return $this->applyPerformanceWhereToQuery($query, $where);
    }

    /**
     * 获取当前组织内所有业务人员 username 列表（不含 group_id 白名单限制）
     * 与订单列表口径一致：只按 org 过滤，不排除 group_id=17/18 等真实团队成员
     */
    private function getOrgUsernames($org)
    {
        $query = Db::table('admin')
            ->where('username', '<>', '')
            ->whereNotNull('username')
            ->field('username')
            ->limit(2000);
        if (!empty($org)) {
            $query->where($this->getOrgWhere($org));
        }
        $rows = $query->select();
        if (empty($rows)) {
            return [];
        }
        $usernames = array_map(function ($username) {
            return trim((string)$username);
        }, array_column($rows, 'username'));
        $usernames = array_values(array_unique(array_filter($usernames)));
        return $usernames;
    }

    /**
     * 获取【团队】业绩数据
     * 统计口径：统一订单口径（crm_client_order，check_status=2，order_time）
     * 团队名称：只使用订单表 crm_client_order.team_name（订单快照团队）
     * 人员范围：组织内全部 username（与订单列表一致，不限制 group_id）
     */
    public function getTeamPerformanceData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $emptySummary = ['total_profit' => '0.00', 'total_money' => '0.00', 'profit_rate' => '0.00'];

        try {
            $current_admin = Admin::getMyInfo();

            // 组织内全部 username，与订单列表口径一致（不限制 group_id，避免漏掉 17/18 等真实成员）
            $usernames = $this->getOrgUsernames($current_admin['org'] ?? '');
            if (empty($usernames)) {
                return json([
                    'code' => 0,
                    'msg' => '获取成功',
                    'data' => [],
                    'summary' => $emptySummary
                ]);
            }

            // 排除指定业务员：从 SQL 统计口径直接扣除，保证团队总利润/总金额/排名均不含这些人
            $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
            $perfQuery = $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                ->whereIn('pr_user', $usernames);
            $this->applyTeamPerformanceExcludedUsers($perfQuery, $excludedUsers);
            $rows = $perfQuery
                ->field('team_name, SUM(profit) as total_profit, SUM(money) as total_money')
                ->group('team_name')
                ->order('total_profit desc')
                ->select();

        $result = [];
        $sum_profit = 0;
        $sum_money  = 0;
        foreach ($rows as $r) {
            $profit = (float)($r['total_profit'] ?: 0);
            $money  = (float)($r['total_money'] ?: 0);
            $sum_profit += $profit;
            $sum_money  += $money;

            $rate = $money > 0 ? round($profit / $money * 100, 2) : 0;
            $result[] = [
                'team_name'   => ($r['team_name'] ?? '') !== '' ? $r['team_name'] : '未分组',
                'profit'      => number_format($profit, 2),
                'total_money' => number_format($money, 2),
                'profit_rate' => number_format($rate, 2),
            ];
        }

        // 已按 total_profit desc 排序，这里只补 rank
        $rank = 1;
        foreach ($result as &$item) {
            $item['rank'] = $rank++;
        }
        unset($item);

        $sum_rate = $sum_money > 0 ? round($sum_profit / $sum_money * 100, 2) : 0;
            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result,
                'summary' => [
                    'total_profit' => number_format($sum_profit, 2),
                    'total_money'  => number_format($sum_money, 2),
                    'profit_rate'  => number_format($sum_rate, 2),
                ]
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
     * 用于渲染团队成员业绩排行的页面模板
     */
    public function teamMemberPerformancePage()
    {
        $team_name = Request::param('team_name', '');
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        $this->assign('team_name', $team_name);
        $this->assign('timebucket', $timebucket);
        $this->assign('at_time', $at_time);
        $this->assign('month_keys', $month_keys);

        return $this->fetch('operator/team_member_performance_table');
    }

    /**
     * 获取团队成员业绩数据
     * 返回指定团队下业务员的业绩排行数据
     */
    public function getTeamMemberPerformanceData()
    {
        $team_name_raw = Request::param('team_name', '');
        $team_name = trim((string)$team_name_raw);
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $emptySummary = ['total_profit' => '0.00', 'total_money' => '0.00', 'profit_rate' => '0.00'];

        try {
            $current_admin = Admin::getMyInfo();

        // 1) 组织权限内的全部 username（与订单列表一致，不限制 group_id）
        $org_usernames = $this->getOrgUsernames($current_admin['org'] ?? '');

        // 标准化：空/null/空格/"未分组" 都视为未分组
        $is_ungrouped = ($team_name === '' || $team_name === '未分组');

            if (empty($org_usernames)) {
                return json([
                    'code' => 200,
                    'msg' => 'ok',
                    'data' => [],
                    'summary' => $emptySummary
                ]);
            }

        // 2) 先从 admin 表取该团队的业务员用户名集合（组织权限内）
        $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
        $team_usernames_query = Db::name('admin')
            ->whereIn('username', $org_usernames);
        if ($is_ungrouped) {
            $team_usernames_query->where(function ($q) {
                $q->whereNull('team_name')->whereOr('team_name', '=', '');
            });
        } else {
            $team_usernames_query->where('team_name', '=', $team_name);
        }
        // 在 admin 名单查询层面即排除指定业务员（字段为 username）
        $this->applyTeamPerformanceExcludedUsers($team_usernames_query, $excludedUsers, 'username');
        $team_usernames = $team_usernames_query->column('username');
        $team_usernames = $team_usernames ? array_values(array_filter($team_usernames)) : [];

        // 该团队没有成员：优雅返回空数据
            if (empty($team_usernames)) {
                return json([
                    'code' => 200,
                    'msg' => 'ok',
                    'data' => [],
                    'summary' => $emptySummary
                ]);
            }

        // 3) 按成员用户名集合统计订单（不要依赖订单表 team_name，避免历史脏数据/不同步）
        // $excludedUsers 已在步骤2中过滤了 $team_usernames，此处再在 SQL 层加一次保险
        $memberOrderQuery = $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
            ->whereIn('pr_user', $team_usernames);
        $this->applyTeamPerformanceExcludedUsers($memberOrderQuery, $excludedUsers);
        $order_stats = $memberOrderQuery
            ->field('pr_user, SUM(profit) as total_profit, SUM(money) as total_money')
            ->group('pr_user')
            ->order('total_profit desc')
            ->select();

        $result = [];
        $sum_profit = 0.0;
        $sum_money  = 0.0;
        $hasUser = [];
        foreach ($order_stats as $stat) {
            $u = (string)($stat['pr_user'] ?? '');
            if ($u === '') {
                continue;
            }
            $profit = (float)($stat['total_profit'] ?: 0);
            $money  = (float)($stat['total_money'] ?: 0);
            $sum_profit += $profit;
            $sum_money  += $money;
            $hasUser[$u] = true;
            $rate = $money > 0 ? round($profit / $money * 100, 2) : 0;
            $result[] = [
                'username' => $u,
                'profit' => number_format($profit, 2),
                'total_money' => number_format($money, 2),
                'profit_rate' => number_format($rate, 2),
            ];
        }

        // 4) 补零：团队成员本期无订单也要显示（保证成员列表完整且可点右侧）
        foreach ($team_usernames as $u) {
            $u = (string)$u;
            if ($u === '' || isset($hasUser[$u])) {
                continue;
            }
            $result[] = [
                'username' => $u,
                'profit' => number_format(0, 2),
                'total_money' => number_format(0, 2),
                'profit_rate' => number_format(0, 2),
            ];
        }

        // 按利润降序排序
        usort($result, function($a, $b) {
            $profit_a = floatval(str_replace(',', '', $a['profit']));
            $profit_b = floatval(str_replace(',', '', $b['profit']));
            return $profit_b <=> $profit_a;
        });

        // 添加排名（从1开始）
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
     * 获取个人业绩清单
     * 返回指定业务员的订单明细数据，按成交日期倒序排列
     * 口径与订单列表一致：check_status=2，order_time，pr_user，team_name（订单快照）
     */
    public function getMemberPerformanceDetail()
    {
        $username = Request::param('username', '');
        $team_name = Request::param('team_name', '');
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));

        if (empty($username)) {
            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => [],
                'summary' => ['total_money' => '0.00', 'total_profit' => '0.00']
            ]);
        }

        // 团队业绩表排除逻辑：被排除的业务员第三屏直接返回空数据，不显示任何明细
        $excludedUsers = $this->getExcludedTeamPerformanceUsernames();
        if (!empty($excludedUsers) && in_array($username, $excludedUsers)) {
            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => [],
                'summary' => ['total_money' => '0.00', 'total_profit' => '0.00']
            ]);
        }

        $current_admin = Admin::getMyInfo();

        // 组织权限校验：仅允许查询组织内成员
        $org_usernames = $this->getOrgUsernames($current_admin['org'] ?? '');
        if (!empty($org_usernames) && !in_array($username, $org_usernames)) {
            return json([
                'code' => 403,
                'msg' => '无权限查看该成员数据',
                'data' => []
            ]);
        }

        // 1) 基于稳定主键游标全量查询该业务员订单明细（消除原 limit(1000) 统计截断）
        $extra = ['pr_user' => $username];
        $result = [];
        $sumMoneyCents = 0;
        $sumProfitCents = 0;
        $seenOrderIds = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($timebucket, $at_time, $extra, $month_keys) {
                return $this->buildPerformanceOrderQuery($timebucket, $at_time, $extra, '', $month_keys)
                    ->field('id,order_time,cname,money,profit,pr_user_id');
            },
            function (array $batchOrders) use (&$result, &$sumMoneyCents, &$sumProfitCents, &$seenOrderIds) {
                foreach ($batchOrders as $order) {
                    $orderArr = (array)$order;
                    $oid = (int)($orderArr['id'] ?? 0);
                    if ($oid > 0) {
                        if (isset($seenOrderIds[$oid])) {
                            continue;
                        }
                        $seenOrderIds[$oid] = true;
                    }
                    $moneyCents = BusinessPerformanceSplitService::toCents($orderArr['money'] ?: 0);
                    $profitCents = BusinessPerformanceSplitService::toCents($orderArr['profit'] ?: 0);
                    $sumMoneyCents += $moneyCents;
                    $sumProfitCents += $profitCents;

                    $result[] = [
                        'id'         => $oid,
                        'order_time' => $orderArr['order_time'] ?: '',
                        'cname'      => (string)PhonePrivacyService::maskCustomerNameForOrder($orderArr['cname'] ?: '', $orderArr),
                        'money'      => number_format(BusinessPerformanceSplitService::fromCents($moneyCents), 2),
                        'profit'     => number_format(BusinessPerformanceSplitService::fromCents($profitCents), 2),
                    ];
                }
            },
            $this->performanceCursorBatchSize
        );

        usort($result, function ($a, $b) {
            $tCmp = strcmp((string)($b['order_time'] ?? ''), (string)($a['order_time'] ?? ''));
            if ($tCmp !== 0) {
                return $tCmp;
            }
            return ((int)($b['id'] ?? 0)) <=> ((int)($a['id'] ?? 0));
        });
        foreach ($result as &$rowRef) {
            unset($rowRef['id']);
        }
        unset($rowRef);

        $sum_money = BusinessPerformanceSplitService::fromCents($sumMoneyCents);
        $sum_profit = BusinessPerformanceSplitService::fromCents($sumProfitCents);

        return json([
            'code' => 200,
            'msg' => 'ok',
            'data' => $result,
            'summary' => [
                'total_money'  => number_format($sum_money, 2),
                'total_profit' => number_format($sum_profit, 2),
            ]
        ]);
    }

    /**
     * 订单产品汇总：团队名标准化（空值统一为“未分组”）
     */
    // =========================================================================

    private function normalizeOrderProductTeamName(string $teamName): string
    {
        $teamName = trim($teamName);
        return $teamName === '' ? '未分组' : $teamName;
    }

    /**
     * 订单产品汇总：统一团队名称口径
     * 优先订单快照 o.team_name，其次 admin.team_name，最后“未分组”
     */
    private function getOrderProductSummaryTeamExpr(): string
    {
        return "IFNULL(NULLIF(TRIM(o.team_name),''), IFNULL(NULLIF(TRIM(a.team_name),''), '未分组'))";
    }

    /**
     * 通用：解析 month_keys（YYYY-MM,YYYY-MM）为月份起止范围。
     */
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
     * 兼容旧调用入口：统一转发到安全实现。
     */
    private function applyMonthShortcutTimeFilter($query, string $dateField, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        return $this->applyMonthShortcutTimeFilterSafe($query, $dateField, $timebucket, $at_time, $month_keys);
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
     */
    private function buildOrderProductSummaryProductSalesQuery(array $orgUsernames, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        return $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys)
            ->field('oi.product_name, SUM(IFNULL(oi.qty,0)) as sale_qty, SUM(IFNULL(oi.sub_profit,0)) as total_profit')
            ->group('oi.product_name')
            ->order('total_profit desc, sale_qty desc, oi.product_name asc');
    }

    /**
     * 订单产品汇总：公共基础查询
     * - 主表：crm_order_item
     * - 关联：crm_client_order
     * - 时间/状态：专用过滤（check_status=2 + order_time）
     */
    private function buildOrderProductSummaryBaseQuery(array $orgUsernames, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $query = Db::table('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'oi.order_id = o.id', 'INNER')
            ->leftJoin('admin a', 'o.pr_user = a.username');

        $query->where('o.check_status', '=', 2)
            ->where('o.is_deleted', '=', 0);
        $this->applyOrderProductSummaryTimeFilter($query, $timebucket, $at_time, $month_keys);
        if (empty($orgUsernames)) {
            $query->whereRaw('1=0');
            return $query;
        }
        $query->whereIn('o.pr_user', $orgUsernames);
        $query->whereRaw("TRIM(IFNULL(oi.product_name, '')) <> ''");

        return $query;
    }

    /**
     * 订单产品汇总：按团队过滤（支持“未分组”）
     */
    private function applyOrderProductSummaryTeamFilter($query, string $teamName)
    {
        $teamName = $this->normalizeOrderProductTeamName($teamName);
        $teamExpr = $this->getOrderProductSummaryTeamExpr();
        $query->whereRaw($teamExpr . " = :team_name", ['team_name' => $teamName]);
        return $query;
    }

    /**
     * 第一屏：全公司产品销量排行 + 第二屏团队列表
     */
    public function getOrderProductSummaryData()
    {
        $timebucket = Request::param('timebucket', '');
        $at_time    = Request::param('at_time', '');
        $month_keys = trim((string)Request::param('month_keys', ''));
        $current_admin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');

        if (empty($orgUsernames)) {
            return json([
                'code' => 200,
                'msg' => 'ok',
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

        try {
            $teamExpr = $this->getOrderProductSummaryTeamExpr();

            // 销量口径保持不变：仍然是 SUM(oi.qty) 按 product_name 聚合
            $productRows = $this->buildOrderProductSummaryProductSalesQuery($orgUsernames, $timebucket, $at_time, $month_keys)
                ->select();
            $salesQtyMap = [];
            foreach ((array)$productRows as $row) {
                $salesQtyMap[trim((string)($row['product_name'] ?? ''))] = (float)($row['sale_qty'] ?? 0);
            }

            // 利润口径改为：以 crm_client_order.profit 为唯一来源，按订单内销售金额占比分摊到产品
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys, $orgUsernames);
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

            $teamRows = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys)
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

            $memberRows = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys)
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
        $current_admin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');

        if (empty($orgUsernames)) {
            return json([
                'code' => 200,
                'msg' => 'ok',
                'data' => [],
                'summary' => ['team_count' => 0, 'member_count' => 0, 'total_sales_qty' => 0],
            ]);
        }

        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys);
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
        $current_admin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');

        if (empty($orgUsernames)) {
            return json([
                'code' => 200,
                'msg' => 'ok',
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

        $team_name = $this->normalizeOrderProductTeamName($team_name);

        try {
            $query = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys);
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
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys, $orgUsernames, $team_name);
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
        $current_admin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($current_admin['org'] ?? '');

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

        if (!empty($orgUsernames) && !in_array($username, $orgUsernames, true)) {
            return json([
                'code' => 403,
                'msg' => '无权限查看该业务员数据',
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
            $query = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys);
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
            $profitRows = (new OrderProductProfitAllocationService())->getOrderProductProfitAllocation($timebucket, $at_time, $month_keys, $orgUsernames, '', $username);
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
     * 询盘产品汇总：统一团队名称口径（空值归并“未分组”）
     */
    private function getInquiryProductSummaryTeamExpr(): string
    {
        return "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
    }

    /**
     * 询盘产品汇总：产品名称口径
     * - crm_leads.product_name 为数字ID时，优先映射 crm_products.product_name
     * - 映射不到回退原值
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
        // buildInquirySummaryClientBaseQuery() 产出的 l 是“子查询别名”，只包含 id/pr_user/...，
        // 不能直接在其上读取 l.product_name；这里必须先拿 id 再回连真实 crm_leads(l)。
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
     * 询盘产品汇总：按团队过滤（支持“未分组”）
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
        $team_name = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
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
        $team_name = trim((string)Request::param('team_name', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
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

            $rows = $this->applyInquiryProductSummaryProductAgg($query)
                ->select();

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
        $username = trim((string)Request::param('username', ''));
        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');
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

            $rows = $this->applyInquiryProductSummaryProductAgg($query)
                ->select();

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
     * 统一解析时间参数：与 buildPerformanceOrderWhere 保持同一规则。
     * - 自定义格式：at_time = "YYYY-MM-DD,YYYY-MM-DD"（优先）
     * - 否则使用 timebucket
     * - 若二者都为空，默认 month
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
     * 业务询盘汇总三连屏：构建与团队业绩表同时间解析规则的 leads 时间条件。
     */
    private function buildInquirySummaryLeadsWhere(string $timebucket = '', string $at_time = '', string $month_keys = ''): array
    {
        $l_where_sub = [['status', '=', 1]];
        $time_params = $this->resolveInquirySummaryTimeParams($timebucket, $at_time, $month_keys);

        if (!empty($time_params['is_month_keys'])) {
            $monthRanges = $time_params['month_ranges'] ?? [];
            $l_where_sub[] = function ($query) use ($monthRanges) {
                foreach ($monthRanges as $idx => $range) {
                    $method = $idx === 0 ? 'where' : 'whereOr';
                    $query->{$method}(function ($orQ) use ($range) {
                        $orQ->where(function ($q) use ($range) {
                            $q->where('at_time', '>=', $range['start'])
                                ->where('at_time', '<=', $range['end']);
                        })->whereOr(function ($q) use ($range) {
                            $q->where('to_kh_time', '>=', $range['start'])
                                ->where('to_kh_time', '<=', $range['end']);
                        });
                    });
                }
            };
            return $l_where_sub;
        }

        if ($time_params['is_custom']) {
            $start_time = $time_params['start_date'] . ' 00:00:00';
            $end_time = $time_params['end_date'] . ' 23:59:59';
            $l_where_sub[] = function ($query) use ($start_time, $end_time) {
                $query->where(function ($q) use ($start_time, $end_time) {
                    $q->where('at_time', '>=', $start_time)
                        ->where('at_time', '<=', $end_time);
                })->whereOr(function ($q) use ($start_time, $end_time) {
                    $q->where('to_kh_time', '>=', $start_time)
                        ->where('to_kh_time', '<=', $end_time);
                });
            };
            return $l_where_sub;
        }

        $effective_timebucket = $time_params['timebucket'];
        $time_where_at = $this->buildTimeWhere($effective_timebucket, 'at_time');
        $time_where_kh = $this->buildTimeWhere($effective_timebucket, 'to_kh_time');
        $l_where_sub[] = function ($query) use ($time_where_at, $time_where_kh) {
            $query->where([$time_where_at])->whereOr([$time_where_kh]);
        };
        return $l_where_sub;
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
     * 获取可用于“返单”过滤的来源字段集合（同时支持 source + xs_source）。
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
     * 动态查询“返单”渠道 ID（crm_inquiry.inquiry_name='返单'）。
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
     * 统一应用单字段“排除返单”过滤（source/xs_source 可复用）。
     * 过滤规则：字段为空或去空白后不等于“返单”。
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
     * 统一排除“返单”客户（三列统计共用）：
     * - crm_leads.source = '返单'
     * - crm_leads.xs_source = '返单'
     * - crm_leads.inquiry_id 对应 crm_inquiry.inquiry_name = '返单'
     */
    private function applyInquirySummaryExcludeRepeatLead($query, string $leadAlias = 'l')
    {
        $leadAlias = trim($leadAlias);
        if ($leadAlias === '' || !preg_match('/^[A-Za-z_][A-Za-z0-9_]*$/', $leadAlias)) {
            $leadAlias = 'l';
        }

        // A/B：同时排除 source 与 xs_source 的“返单”
        $sourceFields = $this->getInquirySummaryRepeatSourceFields();
        foreach ($sourceFields as $field) {
            $this->applyInquirySummarySourceExclude($query, $field, $leadAlias);
        }

        // C：排除 inquiry_id 命中“返单”渠道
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
     * 口径来源：application/admin/model/Client.php::buildClientSearchAllBaseQuery()
     */
    private function buildInquirySummaryClientBaseQuery(string $timebucket = '', string $at_time = '', bool $excludeRepeatSource = true, string $month_keys = '')
    {
        $keyword = [];
        $time_params = $this->resolveInquirySummaryTimeParams($timebucket, $at_time, $month_keys);
        if (!empty($time_params['is_month_keys'])) {
            $keyword['timebucket'] = '';
        } elseif ($time_params['is_custom']) {
            $keyword['timebucket'] = [
                ['at_time', '>=', $time_params['start_date'] . ' 00:00:00'],
                ['at_time', '<=', $time_params['end_date'] . ' 23:59:59'],
            ];
        } else {
            $keyword['timebucket'] = $this->buildTimeWhere($time_params['timebucket'], 'at_time');
        }

        // 关键：返单过滤必须放在 crm_leads 原始层，不能放在最终子查询别名 l 上。
        // 运营询盘统计（$excludeRepeatSource=false）归属维度为渠道/端口而非负责人团队，
        // 须跳过按当前登录人 team_name 过滤 pr_user（否则普通运营/刘彪会漏掉跨团队业务员跟进的本人端口询盘），
        // 运营权限由调用方 applyRegularOperatorInquiryScope() 严格收敛。
        $skipOrgUserLimit = !$excludeRepeatSource;
        $clientBaseQuery = model('Client')->buildClientSearchAllBaseQuery($keyword, $skipOrgUserLimit);
        if (!empty($time_params['is_month_keys'])) {
            $monthRanges = $time_params['month_ranges'] ?? [];
            $clientBaseQuery->where(function ($monthOrQuery) use ($monthRanges) {
                foreach ($monthRanges as $idx => $range) {
                    $method = $idx === 0 ? 'where' : 'whereOr';
                    $monthOrQuery->{$method}(function ($monthQuery) use ($range) {
                        $monthQuery->where('l.at_time', '>=', $range['start'])
                            ->where('l.at_time', '<=', $range['end']);
                    });
                }
            });
        }
        if ($excludeRepeatSource) {
            $this->applyInquirySummaryExcludeRepeatLead($clientBaseQuery, 'l');
        }

        // 与客户列表最终结果集保持同构（join + group 去重）
        $finalIdQuerySql = (clone $clientBaseQuery)
            ->leftJoin('crm_contacts c', "c.leads_id = l.id AND c.is_delete = 0 AND c.contact_type IN (1,3)")
            ->field([
                'l.id',
                'l.pr_user',
                'l.inquiry_id',
                'l.port_id',
            ])
            ->group('l.id')
            ->buildSql();

        $query = Db::table([$finalIdQuerySql => 'l']);
        return $query;
    }

    // ===========================
    // 新增：团队询盘汇总排除配置（仅影响三连屏）
    // ===========================

    /**
     * 需要从「团队询盘汇总」排除的团队名称（第一屏/联动查询均生效）。
     * 说明：这里只做数组配置，不读库、不改表结构。
     */
    private function getExcludedInquiryTeamNames(): array
    {
        $items = [
            // '测试团队',
            // '自己的团队11',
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
            // '郭志华',
            // '郭志华2',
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
     * 新增：统一应用团队/业务员排除条件（优先 SQL 层过滤）。
     * 注意：这里默认按 a.team_name / a.username 过滤，保持现有 getLeadsSubQuery() 链式别名写法不变。
     */
    private function applyInquirySummaryExcludes($query, array $excludedTeams = [], array $excludedUsers = [], string $normalizedTeamExpr = '')
    {
        if (!empty($excludedTeams)) {
            // 团队排除必须基于“归一化后的团队名”，否则 NULL/空白会漏排或误排
            if ($normalizedTeamExpr !== '') {
                $escaped = array_map(function ($v) {
                    return "'" . addslashes((string)$v) . "'";
                }, $excludedTeams);
                $inSql = implode(',', $escaped);
                $query->whereRaw("({$normalizedTeamExpr}) NOT IN ({$inSql})");
            } else {
                // 兼容旧调用：没有传归一化表达式时，退回按 a.team_name 排除
                $query->where('a.team_name', 'not in', $excludedTeams);
            }
        }
        if (!empty($excludedUsers)) {
            // 业务员排除以 leads.pr_user 为准，避免因 admin 不存在/未启用导致排除失效
            $query->where('l.pr_user', 'not in', $excludedUsers);
        }
        return $query;
    }

    /**
     * 第一屏：团队询盘汇总（复用业务询盘口径）。
     */
    public function getInquiryTeamSummaryData()
    {
        try {
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            // 新增：排除团队/排除业务员（影响统计口径，不只是展示隐藏）
            $excludedTeams = $this->getExcludedInquiryTeamNames();
            $excludedUsers = $this->getExcludedInquiryUsernames();

            // 团队名称归一化：NULL/空字符串/纯空白 => "未分组"，其余 TRIM 后作为团队名
            $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";

            // 基础数据集：严格复用客户列表口径（crm_leads + at_time + pr_user 可见范围）
            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
            $baseTotal = (int)(clone $baseQuery)->count();

            \think\facade\Log::info('[InquirySummaryDebug] params=' . json_encode([
                'timebucket' => $timebucket,
                'at_time' => $at_time,
                'excludedTeams' => $excludedTeams,
                'excludedUsers' => $excludedUsers,
            ], JSON_UNESCAPED_UNICODE));
            \think\facade\Log::info('[InquirySummaryDebug] base_total=' . $baseTotal);

            $query = (clone $baseQuery)->leftJoin('admin a', 'l.pr_user = a.username');
            $rawTotal = (int)(clone $query)->count();
            \think\facade\Log::info('[InquirySummaryDebug] raw_total_before_excludes=' . $rawTotal);

            // 分步应用排除，便于定位差异
            $afterExcludeTeamTotal = $rawTotal;
            if (!empty($excludedTeams)) {
                $qTeam = (clone $query);
                $this->applyInquirySummaryExcludes($qTeam, $excludedTeams, [], $normalizedTeamExpr);
                $afterExcludeTeamTotal = (int)$qTeam->count();
            }
            \think\facade\Log::info('[InquirySummaryDebug] after_exclude_team_total=' . $afterExcludeTeamTotal);

            $afterExcludeUserTotal = $afterExcludeTeamTotal;
            if (!empty($excludedUsers)) {
                $qUser = (clone $query);
                $this->applyInquirySummaryExcludes($qUser, $excludedTeams, $excludedUsers, $normalizedTeamExpr);
                $afterExcludeUserTotal = (int)$qUser->count();
            }
            \think\facade\Log::info('[InquirySummaryDebug] after_excludes_total=' . $afterExcludeUserTotal);

            // 先保证基础集一致，再做人为排除
            $this->applyInquirySummaryExcludes($query, $excludedTeams, $excludedUsers, $normalizedTeamExpr);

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
     * 统一构建“团队来源汇总”数据（第二屏展示 + 导出第5个sheet共用）。
     * - 传 team_name 时仅返回该团队
     * - 不传 team_name 时返回全部团队
     */
    private function buildInquiryTeamSourceSummaryRows(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = ''): array
    {
        $team_name = trim($team_name);
        $excludedTeams = $this->getExcludedInquiryTeamNames();
        $excludedUsers = $this->getExcludedInquiryUsernames();

        if ($team_name !== '' && !empty($excludedTeams) && in_array($team_name, $excludedTeams, true)) {
            return [
                'rows' => [],
                'summary' => [
                    'team_name' => $team_name,
                    'total_count' => 0,
                ],
            ];
        }

        $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";
        $inquiryNameExpr = "CASE WHEN ci.inquiry_name IS NULL OR TRIM(ci.inquiry_name) = '' THEN '未知来源' WHEN ci.status <> 0 THEN CONCAT(TRIM(ci.inquiry_name), '（已停用）') ELSE TRIM(ci.inquiry_name) END";

        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
        $query = (clone $baseQuery)
            ->leftJoin('admin a', 'l.pr_user = a.username')
            ->leftJoin('crm_inquiry ci', 'l.inquiry_id = ci.id');

        $this->applyInquirySummaryExcludes($query, $excludedTeams, $excludedUsers, $normalizedTeamExpr);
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
     * 临时调试接口：对比“客户列表真实总数”与“询盘汇总基础集总数”，并给出 id 差异样本（最多20条）
     * 仅管理员可访问（aid=1 / group_id=1 / username=admin）
     */
    public function debugInquirySummaryCompare()
    {
        $user = Admin::getMyInfo();
        $isAdmin = (int)session('aid') === 1
            || (int)($user['group_id'] ?? 0) === 1
            || (string)($user['username'] ?? '') === 'admin';
        if (!$isAdmin) {
            return json(['code' => 403, 'msg' => 'forbidden', 'data' => []]);
        }

        $timebucket = Request::param('timebucket', '');
        $at_time = Request::param('at_time', '');

        // 与 Client::clientSearchAll() 一致的关键字结构：最终只用 keyword['timebucket'] 承载 at_time 条件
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

        // 用“客户列表最终结果集”做基准差异对比（id层面）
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

            // 新增：如果团队在排除名单里，禁止联动查出
            $excludedTeams = $this->getExcludedInquiryTeamNames();
            if (!empty($excludedTeams) && in_array($team_name, $excludedTeams, true)) {
                return json([
                    'code' => 0,
                    'msg' => '获取成功',
                    'data' => [],
                    'summary' => ['total_count' => 0],
                ]);
            }

            // 新增：排除业务员（第二屏不显示，且不计入统计）
            $excludedUsers = $this->getExcludedInquiryUsernames();

            // 同一套基础数据集（与客户列表一致）
            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
            $query = (clone $baseQuery)
                ->leftJoin('admin a', 'l.pr_user = a.username');

            if ($team_name === '未分组') {
                // 点击“未分组”时：admin 不存在、team_name 空/null/纯空白都纳入
                $query->whereRaw("(a.username IS NULL OR a.team_name IS NULL OR TRIM(a.team_name) = '')");
            } else {
                // 正常团队：TRIM 后匹配，避免前后空格导致查不到
                $query->whereRaw("TRIM(a.team_name) = :team_name", ['team_name' => $team_name]);
            }

            $this->applyInquirySummaryExcludes($query, [], $excludedUsers);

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

            // 新增：如果业务员在排除名单里，禁止通过接口参数绕过前端隐藏继续查看
            $excludedUsers = $this->getExcludedInquiryUsernames();
            if (!empty($excludedUsers) && in_array($username, $excludedUsers, true)) {
                return json([
                    'code' => 403,
                    'msg' => '无权限查看该成员数据',
                    'data' => [],
                    'summary' => ['total_count' => 0],
                ]);
            }

            // 权限口径：以客户列表可见负责人范围为准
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
                $channel_name = '未分类';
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
     * 导出：团队询盘汇总三连屏完整数据（多 Sheet）。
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

            $fileName = '团队询盘汇总_' . date('Ymd_His') . '.xlsx';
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
                    'headers' => ['排名', '业务员', '团队', '订单数', '利润', '总金额', '利润率(%)'],
                    'rows' => $exportData['summary_rows'],
                ],
                [
                    'title' => '业务员明细数据',
                    'headers' => ['业务员', '团队', '订单数', '利润', '总金额', '利润率(%)'],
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
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name = trim((string)Request::param('team_name', ''));
            $username = trim((string)Request::param('username', ''));

            $exportData = $this->collectTeamPerformanceExportData($timebucket, $at_time, $month_keys, $team_name, $username);
            $totalRows = count($exportData['team_rows']) + count($exportData['member_rows']) + count($exportData['detail_rows']) + count($exportData['raw_rows']);
            if ($totalRows <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出数据',
                ]);
            }

            $spreadsheet = $this->buildMultiSheetSpreadsheet([
                [
                    'title' => '团队业绩汇总',
                    'headers' => ['排名', '团队名称', '订单数', '总利润', '总金额', '利润率(%)'],
                    'rows' => $exportData['team_rows'],
                ],
                [
                    'title' => '团队成员业绩汇总',
                    'headers' => ['团队名称', '排名', '成员', '订单数', '总利润', '总金额', '利润率(%)'],
                    'rows' => $exportData['member_rows'],
                ],
                [
                    'title' => '个人业绩明细',
                    'headers' => ['团队', '成员', '订单数', '总利润', '总金额', '利润率(%)', '最近下单时间'],
                    'rows' => $exportData['detail_rows'],
                ],
                [
                    'title' => '原始订单明细',
                    'headers' => ['订单ID', '订单号', '下单时间', '客户名称', '业务员', '团队', '订单金额', '利润', '审核状态'],
                    'rows' => $exportData['raw_rows'],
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
            $totalRows = count($exportData['company_rows']) + count($exportData['team_rows']) + count($exportData['user_rows']) + count($exportData['raw_rows']);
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
            $at_time = trim((string)Request::param('at_time', ''));
            $month_keys = trim((string)Request::param('month_keys', ''));
            $team_name = trim((string)Request::param('team_name', ''));
            $username = trim((string)Request::param('username', ''));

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
     * 组装导出数据：团队汇总、成员汇总、渠道明细、原始明细、团队来源汇总。
     */
    private function collectInquirySummaryExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = ''): array
    {
        $excludedTeams = $this->getExcludedInquiryTeamNames();
        $excludedUsers = $this->getExcludedInquiryUsernames();
        $normalizedTeamExpr = "CASE WHEN a.team_name IS NULL OR TRIM(a.team_name) = '' THEN '未分组' ELSE TRIM(a.team_name) END";

        $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, true, $month_keys);
        $baseJoinAdmin = (clone $baseQuery)->leftJoin('admin a', 'l.pr_user = a.username');
        $this->applyInquirySummaryExcludes($baseJoinAdmin, $excludedTeams, $excludedUsers, $normalizedTeamExpr);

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

        // 第5个sheet“团队来源汇总”固定导出当前时间范围内所有团队的数据，不受当前选中团队过滤影响。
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
     * 组装导出数据：业务人员业绩表。
     */
    private function collectBusinessPerformanceExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $username = ''): array
    {
        $where = $this->buildOrderListAlignedOrderWhere($timebucket, $at_time, $username, $month_keys);
        $service = new BusinessPerformanceSplitService();

        $currentAdmin = Admin::getMyInfo();
        $adminMapById = [];
        $adminMapByUsername = [];
        $adminQuery = Db::table('admin')->field('admin_id,username,team_name');
        if (!empty($currentAdmin['org'])) {
            $adminQuery->where($this->getOrgWhere($currentAdmin['org']));
        }
        foreach ((array)$adminQuery->select() as $adminRow) {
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
        $visibleOrdersForRaw = [];
        $seenOrderIds = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($where) {
                $q = Db::table('crm_client_order');
                $this->applyPerformanceWhereToQuery($q, $where);
                return $q->field('id,order_no,order_time,cname,pr_user,pr_user_id,team_name,money,profit,check_status,joint_person,owner_profit_rate,collaborator_profit_rate');
            },
            function (array $batchOrders) use ($service, &$perfState, &$visibleOrdersForRaw, &$seenOrderIds, $adminMapById, $excludeMap) {
                foreach ($batchOrders as $ord) {
                    $ordArr = (array)$ord;
                    $oid = (int)($ordArr['id'] ?? 0);
                    if ($oid > 0) {
                        if (isset($seenOrderIds[$oid])) {
                            continue;
                        }
                        $seenOrderIds[$oid] = true;
                    }
                    $service->accumulateOrderPerformance($perfState, $ordArr, $adminMapById);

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

        $businessUsersQuery = Db::table('admin')
            ->where($this->getOrgWhere($currentAdmin['org']))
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

        $rows = [];
        foreach ($aggMap as $bucket => $row) {
            $displayUsername = trim((string)($row['username'] ?? ''));
            if ($displayUsername !== '' && isset($excludeMap[$displayUsername])) {
                continue;
            }
            $totalProfit = (float)($row['total_profit'] ?? 0);
            $totalMoney = (float)($row['total_money'] ?? 0);
            $rate = $totalMoney > 0 ? round(($totalProfit / $totalMoney) * 100, 2) : 0.0;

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
                'order_count' => (int)($row['order_count'] ?? 0),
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
                (int)$r['order_count'],
                number_format((float)$r['total_profit'], 2, '.', ''),
                number_format((float)$r['total_money'], 2, '.', ''),
                number_format((float)$r['profit_rate'], 2, '.', ''),
            ];
            $detailRows[] = [
                (string)$r['username'],
                (string)$r['team_name'],
                (int)$r['order_count'],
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

    /**
     * 组装导出数据：团队业绩表（ISS-018：与 DataStatistics 同口径，复用 BusinessPerformanceSplitService）。
     */
    private function collectTeamPerformanceExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $currentAdmin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($currentAdmin['org'] ?? '');
        if (empty($orgUsernames)) {
            return ['team_rows' => [], 'member_rows' => [], 'detail_rows' => [], 'raw_rows' => []];
        }

        $teamName = trim((string)$team_name);
        $username = trim((string)$username);
        $teamExpr = "IFNULL(NULLIF(TRIM(team_name), ''), '未分组')";
        $exportExcludedUsers = $this->getExcludedTeamPerformanceUsernames();
        $excludedUserMap = [];
        foreach ((array)$exportExcludedUsers as $eu) {
            $eu = trim((string)$eu);
            if ($eu !== '') {
                $excludedUserMap[$eu] = true;
            }
        }

        $adminRows = Db::table('admin')
            ->where($this->getOrgWhere($currentAdmin['org'] ?? ''))
            ->field('admin_id,username,team_name')
            ->select();
        $adminMapById = [];
        foreach ((array)$adminRows as $ar) {
            $aid = (int)($ar['admin_id'] ?? 0);
            if ($aid > 0) {
                $adminMapById[$aid] = $ar;
            }
        }

        $service = new BusinessPerformanceSplitService();
        $teamAggCents = [];
        $memberAggCents = [];
        $matchedOrderRows = [];
        $matchedOrderIds = [];
        $seenOrderIds = [];
        BusinessPerformanceSplitService::iterateQueryByIdCursor(
            function () use ($timebucket, $at_time, $month_keys, $orgUsernames, $teamExpr) {
                return $this->buildPerformanceOrderQuery($timebucket, $at_time, [], '', $month_keys)
                    ->whereIn('pr_user', $orgUsernames)
                    ->fieldRaw("id,order_no,order_time,cname,TRIM(pr_user) as pr_user,pr_user_id,{$teamExpr} as team_name,money,profit,check_status,joint_person,owner_profit_rate,collaborator_profit_rate");
            },
            function (array $batchOrders) use ($service, $adminMapById, $excludedUserMap, $teamName, $username, &$teamAggCents, &$memberAggCents, &$matchedOrderRows, &$matchedOrderIds, &$seenOrderIds) {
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
                    $orderTime = (string)($orderArr['order_time'] ?? '');
                    $orderMatched = false;
                    $ownerTeam = trim((string)($orderArr['team_name'] ?? ''));
                    if ($ownerTeam === '') {
                        $ownerTeam = '未分组';
                    }

                    foreach ($splitRows as $splitRow) {
                        $uname = trim((string)($splitRow['username'] ?? ''));
                        if ($uname === '' || isset($excludedUserMap[$uname])) {
                            continue;
                        }
                        $splitAdminId = (int)($splitRow['admin_id'] ?? 0);
                        $splitTeam = ($splitAdminId > 0 && isset($adminMapById[$splitAdminId]))
                            ? trim((string)($adminMapById[$splitAdminId]['team_name'] ?? ''))
                            : '';
                        if ($splitTeam === '') {
                            $splitTeam = trim((string)($splitRow['team_name'] ?? ''));
                        }
                        if ($splitTeam === '') {
                            $splitTeam = $ownerTeam;
                        }

                        if ($teamName !== '' && $splitTeam !== $teamName) {
                            continue;
                        }
                        if ($username !== '' && $uname !== $username) {
                            continue;
                        }

                        $orderMatched = true;
                        $sProfitCents = BusinessPerformanceSplitService::toCents($splitRow['profit'] ?? 0);
                        $sMoneyCents = BusinessPerformanceSplitService::toCents($splitRow['money'] ?? 0);

                        if (!isset($teamAggCents[$splitTeam])) {
                            $teamAggCents[$splitTeam] = ['team_name' => $splitTeam, 'order_count' => 0, 'total_profit_cents' => 0, 'total_money_cents' => 0];
                        }
                        if ((int)($splitRow['order_count_weight'] ?? 0) > 0 || (string)($splitRow['role'] ?? '') === 'owner') {
                            $teamAggCents[$splitTeam]['order_count']++;
                        }
                        $teamAggCents[$splitTeam]['total_profit_cents'] += $sProfitCents;
                        $teamAggCents[$splitTeam]['total_money_cents'] += $sMoneyCents;

                        $mKey = $splitTeam . '||' . $uname;
                        if (!isset($memberAggCents[$mKey])) {
                            $memberAggCents[$mKey] = [
                                'team_name' => $splitTeam,
                                'username' => $uname,
                                'order_count' => 0,
                                'total_profit_cents' => 0,
                                'total_money_cents' => 0,
                                'latest_order_time' => '',
                            ];
                        }
                        $memberAggCents[$mKey]['order_count']++;
                        $memberAggCents[$mKey]['total_profit_cents'] += $sProfitCents;
                        $memberAggCents[$mKey]['total_money_cents'] += $sMoneyCents;
                        if ($orderTime !== '' && ($memberAggCents[$mKey]['latest_order_time'] === '' || strcmp($orderTime, $memberAggCents[$mKey]['latest_order_time']) > 0)) {
                            $memberAggCents[$mKey]['latest_order_time'] = $orderTime;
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

        $teamAgg = [];
        foreach ($teamAggCents as $tKey => $tb) {
            $teamAgg[$tKey] = [
                'team_name' => $tb['team_name'],
                'order_count' => (int)$tb['order_count'],
                'total_profit' => BusinessPerformanceSplitService::fromCents((int)$tb['total_profit_cents']),
                'total_money' => BusinessPerformanceSplitService::fromCents((int)$tb['total_money_cents']),
            ];
        }
        $memberAgg = [];
        foreach ($memberAggCents as $mKey => $mb) {
            $memberAgg[$mKey] = [
                'team_name' => $mb['team_name'],
                'username' => $mb['username'],
                'order_count' => (int)$mb['order_count'],
                'total_profit' => BusinessPerformanceSplitService::fromCents((int)$mb['total_profit_cents']),
                'total_money' => BusinessPerformanceSplitService::fromCents((int)$mb['total_money_cents']),
                'latest_order_time' => $mb['latest_order_time'],
            ];
        }

        $teamList = array_values($teamAgg);
        usort($teamList, function ($a, $b) {
            $cmp = ((float)$b['total_profit']) <=> ((float)$a['total_profit']);
            return $cmp !== 0 ? $cmp : strcmp((string)$a['team_name'], (string)$b['team_name']);
        });
        $teamRows = [];
        foreach ($teamList as $idx => $row) {
            $profit = (float)$row['total_profit'];
            $money  = (float)$row['total_money'];
            $rate   = $money > 0 ? round(($profit / $money) * 100, 2) : 0.0;
            $teamRows[] = [
                $idx + 1,
                (string)$row['team_name'],
                (int)$row['order_count'],
                number_format($profit, 2, '.', ''),
                number_format($money, 2, '.', ''),
                number_format($rate, 2, '.', ''),
            ];
        }

        $memberList = array_values($memberAgg);
        usort($memberList, function ($a, $b) {
            $teamCmp = strcmp((string)$a['team_name'], (string)$b['team_name']);
            if ($teamCmp !== 0) {
                return $teamCmp;
            }
            $profitCmp = ((float)$b['total_profit']) <=> ((float)$a['total_profit']);
            return $profitCmp !== 0 ? $profitCmp : strcmp((string)$a['username'], (string)$b['username']);
        });
        $memberRows = [];
        $memberDetailRows = [];
        $rankByTeam = [];
        foreach ($memberList as $row) {
            $team = (string)$row['team_name'];
            if (!isset($rankByTeam[$team])) {
                $rankByTeam[$team] = 0;
            }
            $rankByTeam[$team]++;
            $profit = (float)$row['total_profit'];
            $money  = (float)$row['total_money'];
            $rate   = $money > 0 ? round(($profit / $money) * 100, 2) : 0.0;
            $memberRows[] = [
                $team,
                $rankByTeam[$team],
                (string)$row['username'],
                (int)$row['order_count'],
                number_format($profit, 2, '.', ''),
                number_format($money, 2, '.', ''),
                number_format($rate, 2, '.', ''),
            ];
            $memberDetailRows[] = [
                $team,
                (string)$row['username'],
                (int)$row['order_count'],
                number_format($profit, 2, '.', ''),
                number_format($money, 2, '.', ''),
                number_format($rate, 2, '.', ''),
                (string)$row['latest_order_time'],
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
            'team_rows' => $teamRows,
            'member_rows' => $memberRows,
            'detail_rows' => $memberDetailRows,
            'raw_rows' => $rawRows,
        ];
    }

    /**
     * 组装导出数据：运营询盘汇总表。
     */
    /**
     * 解析当前登录人在运营询盘汇总中的端口级权限集合（与 DataStatistics 完全一致）。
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
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_exp');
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
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_exp_staff');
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
        $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_exp_port');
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
     * 组装导出数据：订单产品汇总表。
     */
    private function collectOrderProductExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $currentAdmin = Admin::getMyInfo();
        $orgUsernames = $this->getOrgUsernames($currentAdmin['org'] ?? '');
        if (empty($orgUsernames)) {
            return ['company_rows' => [], 'team_rows' => [], 'user_rows' => [], 'raw_rows' => []];
        }
        $teamExpr = $this->getOrderProductSummaryTeamExpr();

        $baseQuery = $this->buildOrderProductSummaryBaseQuery($orgUsernames, $timebucket, $at_time, $month_keys);
        if (trim($team_name) !== '') {
            $this->applyOrderProductSummaryTeamFilter($baseQuery, trim($team_name));
        }
        if (trim($username) !== '') {
            $baseQuery->where('o.pr_user', '=', trim($username));
        }

        // 利润口径改为：以 crm_client_order.profit 按订单销售金额占比分摊到产品，
        // 一次性取出"订单+产品"粒度的分摊明细（已限定当前组织范围 orgUsernames），
        // 下面各维度的利润统计均由此聚合而来，不再使用 SUM(oi.sub_profit)。
        // 销量（sale_qty/order_count/member_count）口径保持不变，仍沿用原 SUM(qty) 查询。
        $allocationRows = (new OrderProductProfitAllocationService())
            ->getOrderProductProfitAllocationRows($timebucket, $at_time, $month_keys, $orgUsernames, $team_name, $username);

        $profitByProduct = [];
        $profitByTeam = [];
        $profitByTeamUserProduct = [];
        foreach ($allocationRows as $row) {
            $productName = (string)$row['product_name'];
            $teamName = $this->normalizeOrderProductTeamName((string)$row['team_name']);
            $rowUsername = (string)$row['username'];
            $profit = (float)$row['profit'];

            $profitByProduct[$productName] = ($profitByProduct[$productName] ?? 0.0) + $profit;
            $profitByTeam[$teamName] = ($profitByTeam[$teamName] ?? 0.0) + $profit;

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

        // 明细维度：直接使用"订单+产品"分摊结果（product_name 为空已归类为"未分类产品"，不丢弃），按订单倒序取前 20000 行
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
            'user_rows' => $userRows,
            'raw_rows' => $rawRows,
        ];
    }

    /**
     * 组装导出数据：询盘产品汇总表。
     */
    private function collectInquiryProductExportData(string $timebucket = '', string $at_time = '', string $month_keys = '', string $team_name = '', string $username = ''): array
    {
        $teamExpr = $this->getInquiryProductSummaryTeamExpr();
        $productExpr = $this->getInquiryProductSummaryProductExpr();
        $baseQuery = $this->buildInquiryProductSummaryBaseQuery($timebucket, $at_time, $month_keys);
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

        $leadColumns = $this->getInquirySummaryLeadsColumns();
        $hasKhName = in_array('kh_name', $leadColumns, true);
        $hasAtTime = in_array('at_time', $leadColumns, true);
        $hasToKhTime = in_array('to_kh_time', $leadColumns, true);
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
                $hasKhName ? "IFNULL(l.kh_name, '') as kh_name" : "'' as kh_name",
                $hasAtTime ? "IFNULL(l.at_time, '') as at_time" : "'' as at_time",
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
            'team_rows' => $teamRows,
            'user_rows' => $userRows,
            'raw_rows' => $rawRows,
        ];
    }

    // ===========================
    // 运营询盘汇总表三连屏（operationInquirySummary）
    // ===========================

    /**
     * 解析多分隔符端口 ID：复用共享 OperatorInquiryScopeService::parseLeadPortIds()，保证 PHP 与 SQL 口径完全统一。
     */
    private function parseCsvPortIdsForOperatorInquiry($raw): array
    {
        return OperatorInquiryScopeService::parseLeadPortIds($raw);
    }

    /**
     * 运营人员列表口径：与 getYyLeadsSubQuery 一致（运营组、启用、组织），可按询盘来源筛选；
     * 未配置 port_id 的账号也返回，便于第二屏展示 0、第三屏空态。
     */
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

    /**
     * 按询盘来源 bucket 过滤基础子查询 l（0 表示未知/空来源）。
     */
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
     * l.port_id 与运营人员端口集合存在交集时的 SQL 片段（复用共享多分隔符严格独立端口匹配规则）。
     */
    private function buildLeadPortIntersectAdminPortsWhere(array $adminPortIds): string
    {
        return OperatorInquiryScopeService::buildPortIntersectSqlWhere('l.port_id', $adminPortIds);
    }

    /**
     * 校验并返回当前组织下、运营组、负责指定来源的运营账号（第三屏用）。
     */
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

    private function applyRegularOperatorInquiryScope($query, string $alias = 'l', string $tag = 'op_inq')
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

    /**
     * 第三屏合法端口映射：仅取当前 inquiry_id 下真实存在的端口（含停用，停用端口标注“（已停用）”）。
     */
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

    /**
     * 第三屏按 leads 集合聚合端口：
     * - 每条 leads 仅计入 1 个分组（首个合法端口）
     * - 无任何合法端口命中时归入兜底分组
     */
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

    /**
     * 第一屏：按询盘来源汇总（基础集与「团队询盘汇总」相同：客户列表最终 id 集）。
     */
    public function getOperationInquirySummarySourceData()
    {
        try {
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_src');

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
     * 第二屏：指定来源下各运营人员询盘数（与 DataStatistics 同源：正确区分唯一询盘总数与人员归属次数，支持混合端口）。
     */
    public function getOperationInquirySummaryStaffData()
    {
        try {
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_staff');
            $this->applyOperatorInquiryLeadsSourceBucket($baseQuery, $inquiry_id);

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
            $uniqueTotalCount = count($dedupLeads);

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
                                break;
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
     * 第三屏：端口询盘明细（与 DataStatistics 同源：严格按运营合法端口与登录人权限端口交集统计，彻底修复多端口首端口错归）。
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
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_port');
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

            $leadRows = $leadScopeQuery
                ->field('l.id,l.port_id')
                ->select();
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
     * 未知来源第三屏：异常原因明细（按当前时间筛选与来源 bucket 口径）。
     */
    public function getOperationInquiryUnknownSourceDetailData()
    {
        try {
            $inquiry_id = (int)Request::param('inquiry_id', 0);
            $timebucket = Request::param('timebucket', '');
            $at_time = Request::param('at_time', '');
            $month_keys = trim((string)Request::param('month_keys', ''));

            $baseQuery = $this->buildInquirySummaryClientBaseQuery($timebucket, $at_time, false, $month_keys);
            $this->applyRegularOperatorInquiryScope($baseQuery, 'l', 'op_unknown');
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
            $currentAdmin = Admin::getMyInfo();
            $staffRows = Db::table('admin')
                ->where($this->getOrgWhere($currentAdmin['org']))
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
            $portInquiryIds = Db::table('crm_inquiry_port')
                ->where('inquiry_id', '>', 0)
                ->column('inquiry_id');
            foreach ((array)$portInquiryIds as $pid) {
                $pid = (int)$pid;
                if ($pid > 0) {
                    $portInquiryMap[$pid] = true;
                }
            }

            foreach ($leadRows as $row) {
                $reasonKey = $this->classifyOperationInquiryUnknownReason(
                    $row,
                    $inquiryExistsMap,
                    $staffInquiryMap,
                    $portInquiryMap
                );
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
     * 未知来源异常分类（优先级：NULL/空字符串/0/缺失来源映射/无运营人员/无端口/其他）。
     */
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

}

