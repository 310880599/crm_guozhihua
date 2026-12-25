<?php
namespace app\admin\controller;

use app\admin\model\Admin;
use app\admin\model\HistoryOrder as HistoryOrderModel;
use app\admin\service\HistoryOrderService;
use app\admin\service\OrderService;
use app\admin\service\PhonePrivacyService;
use PhpOffice\PhpSpreadsheet\IOFactory;
use PhpOffice\PhpSpreadsheet\Shared\Date as SpreadsheetDate;
use think\Db;
use think\facade\Env;
use think\facade\Request;

class HistoryOrder extends Common
{
    /**
     * 历史订单成交时间截止（含 2025-12-02 全天）
     */
    private const HISTORY_ORDER_MAX_TIME = '2025-12-02 23:59:59';

    /**
     * 当前登录管理员信息
     *
     * @var array
     */
    protected $currentAdmin = [];

    public function initialize()
    {
        parent::initialize();
        $this->currentAdmin = Admin::getMyInfo();
    }

    /**
     * 判断当前登录用户是否为超级管理员
     * admin账号 或 group_id=1 均视为超级管理员，拥有全部历史订单权限
     *
     * @return bool
     */
    private function isSuperAdmin(): bool
    {
        $admin = $this->currentAdmin ?: Admin::getMyInfo();
        return ($admin['username'] ?? '') === 'admin' || (int)($admin['group_id'] ?? 0) === 1;
    }

    public function index()
    {
        if (request()->isPost()) {
            return $this->historyOrderSearch();
        }
        return $this->fetch();
    }

    private function historyOrderSearch()
    {
        $clientPhone = input('client_phone', '');
        $orderNo = input('order_no', '');
        $productName = input('product_name', '');
        $prUser = input('pr_user', '');
        $page = input('page/d', 1);
        $limit = input('limit/d', 10);

        $query = HistoryOrderModel::order('id desc')->where('is_deleted', 0);
        if (!$this->isSuperAdmin()) {
            $query->where('create_user_id', (int)session('aid'));
        }
        if ($clientPhone !== '') {
            $query->where('client_phone', 'like', "%{$clientPhone}%");
        }
        if ($orderNo !== '') {
            $query->where('order_no', 'like', "%{$orderNo}%");
        }
        if ($productName !== '') {
            $query->where('product_name', 'like', "%{$productName}%");
        }
        if ($prUser !== '') {
            $query->where('pr_user', 'like', "%{$prUser}%");
        }

        $list = $query->paginate(['list_rows' => $limit, 'page' => $page])->toArray();
        $list['data'] = PhonePrivacyService::maskHistoryOrderList($list['data'] ?? []);
        return json([
            'code' => 0,
            'msg' => '获取成功!',
            'data' => $list['data'],
            'count' => $list['total'],
            'rel' => 1,
        ]);
    }

    /**
     * 历史订单负责人下拉数据源
     *
     * 说明：与 Auth/adminList 不同，本接口专供“历史订单-新增/编辑”页面使用，
     * 不做任何管理员权限节点校验，也不按团队/主管范围过滤，
     * 保证普通员工也能正常获取负责人列表用于默认回填，避免负责人为空。
     */
    public function getResponsibleUsers()
    {
        $list = Admin::where('is_open', 1)
            ->order('admin_id', 'asc')
            ->field('admin_id, username')
            ->select();

        return json(['code' => 0, 'data' => $list]);
    }

    public function add()
    {
        if (Request::isPost()) {
            $data = Request::only([
                'client_phone',
                'order_time',
                'money',
                'profit',
                'product_id',
                'product_name',
                'pr_user_id',
                'pr_user',
                'voucher_image',
                'remark',
            ], 'post');

            $admin = Admin::getMyInfo();
            $service = new HistoryOrderService();
            $data['order_no'] = $service->generateOrderNo();
            $data['client_phone'] = trim((string)($data['client_phone'] ?? ''));

            $sourceParam = $this->resolveSourceOrderIdParam();
            if (!$sourceParam['ok']) {
                return json(['code' => -200, 'msg' => $sourceParam['msg']]);
            }
            $fromOrderId = $sourceParam['order_id'];
            $usedProtectedFromOrder = null;

            $saveWithSourceOrder = ($fromOrderId > 0);
            if ($saveWithSourceOrder) {
                Db::startTrans();
            }
            try {
                if ($fromOrderId > 0) {
                    Db::name('crm_client_order')->where('id', $fromOrderId)->lock(true)->value('id');
                    $fromOrder = PhonePrivacyService::loadOrderOwnerRow($fromOrderId);
                    if (empty($fromOrder)
                        || !array_key_exists('is_deleted', $fromOrder)
                        || (int)$fromOrder['is_deleted'] !== 0
                        || !$this->canAccessSourceOrder($fromOrder, is_array($admin) ? $admin : [])
                    ) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '来源订单不存在、已移入订单回收或无权限关联']);
                    }

                    $sourceContact = trim((string)($fromOrder['contact'] ?? ''));
                    if (PhonePrivacyService::canViewFullOrderPhone($fromOrder)) {
                        if ($data['client_phone'] === '' || PhonePrivacyService::containsMaskedPhone($data['client_phone'])) {
                            if ($sourceContact === '') {
                                Db::rollback();
                                return json(['code' => -200, 'msg' => '来源订单无有效联系方式，请先填写完整客户手机号']);
                            }
                            $data['client_phone'] = $sourceContact;
                        }
                    } else {
                        if ($sourceContact === '') {
                            Db::rollback();
                            return json(['code' => -200, 'msg' => '来源订单无有效联系方式，无法关联保存']);
                        }
                        $data['client_phone'] = $sourceContact;
                        $usedProtectedFromOrder = $fromOrder;
                    }
                }

                $clientCheck = $this->validateHistoryOrderClientPhone($data['client_phone']);
                if (!$clientCheck['ok']) {
                    if ($saveWithSourceOrder) {
                        Db::rollback();
                    }
                    return json([
                        'code' => -200,
                        'msg' => $clientCheck['msg']
                    ]);
                }
                $data['client_id'] = (int)$clientCheck['client_id'];
                $data['create_user_id'] = (int)session('aid');
                $data['create_user'] = (string)($admin['username'] ?? '');

                $submittedPrUserId = (int)($data['pr_user_id'] ?? 0);
                $submittedPrUser = trim((string)($data['pr_user'] ?? ''));
                if ($usedProtectedFromOrder !== null) {
                    // 来源订单号码受保护：禁止把该号码关联到其他负责人（特别是当前操作人自己），防止新增历史订单越权查看完整号码
                    $sourceOwnerId = (int)($usedProtectedFromOrder['pr_user_id'] ?? 0);
                    if ($sourceOwnerId <= 0) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '来源订单缺少有效负责人，无法关联受保护号码']);
                    }
                    if ($submittedPrUserId > 0 && $submittedPrUserId !== $sourceOwnerId) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '无权限将非本人负责来源订单的受保护号码关联至其他负责人']);
                    }
                    $ownerAdmin = $this->resolveValidResponsibleAdmin($sourceOwnerId, false);
                    if (empty($ownerAdmin)) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '来源订单负责人不存在，无法保存历史订单']);
                    }
                    if ($submittedPrUser !== '' && $submittedPrUser !== (string)$ownerAdmin['username']) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '无权限将非本人负责来源订单的受保护号码关联至其他负责人']);
                    }
                    $data['pr_user_id'] = (int)$ownerAdmin['admin_id'];
                    $data['pr_user'] = (string)$ownerAdmin['username'];
                } else {
                    // 正常新增：默认当前登录用户；提交负责人 ID 必须为真实启用员工，且姓名以后端查库为准
                    $targetPrUserId = $submittedPrUserId > 0 ? $submittedPrUserId : (int)session('aid');
                    $ownerAdmin = $this->resolveValidResponsibleAdmin($targetPrUserId, true);
                    if (empty($ownerAdmin)) {
                        if ($saveWithSourceOrder) {
                            Db::rollback();
                        }
                        return json(['code' => -200, 'msg' => '所选负责人不存在或已停用，请重新选择']);
                    }
                    $data['pr_user_id'] = (int)$ownerAdmin['admin_id'];
                    $data['pr_user'] = (string)$ownerAdmin['username'];
                }

                $data['is_deleted'] = 0;
                $data['deleted_time'] = null;
                $data['deleted_by'] = null;

                $data['create_time'] = date('Y-m-d H:i:s');
                $data['update_time'] = date('Y-m-d H:i:s');

                $orderTimeCheck = $this->validateHistoryOrderTime($data['order_time'] ?? '');
                if (!$orderTimeCheck['ok']) {
                    if ($saveWithSourceOrder) {
                        Db::rollback();
                    }
                    return json(['code' => -200, 'msg' => $orderTimeCheck['msg']]);
                }

                $res = HistoryOrderModel::create($data);
                if ($saveWithSourceOrder) {
                    if ($res) {
                        Db::commit();
                    } else {
                        Db::rollback();
                    }
                }
                return $res ? json(['code' => 0, 'msg' => '添加成功！']) : json(['code' => -200, 'msg' => '添加失败！']);
            } catch (\Throwable $e) {
                if ($saveWithSourceOrder) {
                    Db::rollback();
                }
                return json(['code' => -200, 'msg' => '添加失败！']);
            }
        }

        $currentAdmin = Admin::getMyInfo();
        $this->assign('currentAdmin', $currentAdmin);
        $sourceParam = $this->resolveSourceOrderIdParam();
        if (!$sourceParam['ok']) {
            return $this->error($sourceParam['msg']);
        }
        $prefillPhone = '';
        $fromOrderId = $sourceParam['order_id'];
        $canEditPhone = 1;
        $lockedPrUserId = 0;
        $lockedPrUserName = '';
        $lockedPrUserIsOpen = 1;
        if ($fromOrderId > 0) {
            $fromOrder = PhonePrivacyService::loadOrderOwnerRow($fromOrderId);
            if (empty($fromOrder)
                || !array_key_exists('is_deleted', $fromOrder)
                || (int)$fromOrder['is_deleted'] !== 0
                || !$this->canAccessSourceOrder($fromOrder, is_array($currentAdmin) ? $currentAdmin : [])
            ) {
                return $this->error('来源订单不存在、已移入订单回收或无权限关联');
            }
            $canEditPhone = PhonePrivacyService::canViewFullOrderPhone($fromOrder) ? 1 : 0;
            $prefillPhone = (string)($fromOrder['contact'] ?? '');
            if (!$canEditPhone) {
                $prefillPhone = (string)PhonePrivacyService::maskPhone($prefillPhone);
                $lockedPrUserId = (int)($fromOrder['pr_user_id'] ?? 0);
                $lockedPrUserName = (string)($fromOrder['pr_user'] ?? '');
                if ($lockedPrUserId > 0) {
                    $ownerAdmin = $this->resolveValidResponsibleAdmin($lockedPrUserId, false);
                    if (!empty($ownerAdmin)) {
                        $lockedPrUserName = (string)$ownerAdmin['username'];
                        $lockedPrUserIsOpen = (int)$ownerAdmin['is_open'];
                    } else {
                        $lockedPrUserIsOpen = 0;
                    }
                }
            }
        }
        $this->assign('prefillPhone', $prefillPhone);
        $this->assign('fromOrderId', $fromOrderId);
        $this->assign('canEditPhone', $canEditPhone);
        $this->assign('lockedPrUserId', $lockedPrUserId);
        $this->assign('lockedPrUserName', $lockedPrUserName);
        $this->assign('lockedPrUserIsOpen', $lockedPrUserIsOpen);
        return $this->fetch();
    }

    public function edit()
    {
        $id = input('id/d', 0);
        if ($id <= 0) {
            return $this->error('参数错误');
        }

        $entry = HistoryOrderModel::where('id', $id)->where('is_deleted', 0)->find();
        if (empty($entry)) {
            return $this->error('记录不存在或已删除');
        }

        if (!$this->isSuperAdmin() && (int)($entry['create_user_id'] ?? 0) !== (int)session('aid')) {
            return $this->error('无权限修改该订单');
        }

        if (Request::isAjax()) {
            $data = Request::only([
                'client_phone',
                'order_time',
                'money',
                'profit',
                'product_id',
                'product_name',
                'pr_user_id',
                'pr_user',
                'voucher_image',
                'remark',
            ], 'post');
            unset($data['order_no']);

            $orderTimeCheck = $this->validateHistoryOrderTime($data['order_time'] ?? '');
            if (!$orderTimeCheck['ok']) {
                return json(['code' => -200, 'msg' => $orderTimeCheck['msg']]);
            }

            Db::startTrans();
            try {
                $lockedEntry = Db::name('crm_client_history_order')
                    ->where('id', $id)
                    ->where('is_deleted', 0)
                    ->lock(true)
                    ->find();
                if (empty($lockedEntry)) {
                    Db::rollback();
                    return json(['code' => -200, 'msg' => '记录不存在或已删除']);
                }
                if (!$this->isSuperAdmin() && (int)($lockedEntry['create_user_id'] ?? 0) !== (int)session('aid')) {
                    Db::rollback();
                    return json(['code' => -200, 'msg' => '无权限修改该订单']);
                }

                $canEditHistoryPhone = PhonePrivacyService::canEditHistoryOrderPhone($lockedEntry);
                $origPrUserId = (int)($lockedEntry['pr_user_id'] ?? 0);
                $origPrUser = trim((string)($lockedEntry['pr_user'] ?? ''));

                if (!$canEditHistoryPhone) {
                    // 无完整号码权限时，服务端禁止修改负责人归属（防止先改负责人为自己再获取完整号码）
                    $submittedPrUserIdRaw = array_key_exists('pr_user_id', $data) ? trim((string)$data['pr_user_id']) : '';
                    $submittedPrUserRaw = array_key_exists('pr_user', $data) ? trim((string)$data['pr_user']) : '';
                    if (($submittedPrUserIdRaw !== '' && (int)$submittedPrUserIdRaw !== $origPrUserId)
                        || ($submittedPrUserRaw !== '' && $origPrUser !== '' && $submittedPrUserRaw !== $origPrUser)
                    ) {
                        Db::rollback();
                        return json(['code' => -200, 'msg' => '无权限变更该历史订单负责人']);
                    }
                    $data['pr_user_id'] = $origPrUserId;
                    $data['pr_user'] = (string)($lockedEntry['pr_user'] ?? '');
                    $data['client_phone'] = trim((string)($lockedEntry['client_phone'] ?? ''));
                    $data['client_id'] = (int)($lockedEntry['client_id'] ?? 0);
                } else {
                    if (array_key_exists('pr_user_id', $data) && trim((string)$data['pr_user_id']) !== '') {
                        $submittedPrUserId = (int)$data['pr_user_id'];
                        if ($submittedPrUserId !== $origPrUserId) {
                            $ownerAdmin = $this->resolveValidResponsibleAdmin($submittedPrUserId, true);
                            if (empty($ownerAdmin)) {
                                Db::rollback();
                                return json(['code' => -200, 'msg' => '所选负责人不存在或已停用，请重新选择']);
                            }
                            $data['pr_user_id'] = (int)$ownerAdmin['admin_id'];
                            $data['pr_user'] = (string)$ownerAdmin['username'];
                        } else {
                            $ownerAdmin = $this->resolveValidResponsibleAdmin($origPrUserId, false);
                            $data['pr_user_id'] = $origPrUserId;
                            $data['pr_user'] = !empty($ownerAdmin) ? (string)$ownerAdmin['username'] : (string)($lockedEntry['pr_user'] ?? '');
                        }
                    } else {
                        $data['pr_user_id'] = $origPrUserId;
                        $data['pr_user'] = (string)($lockedEntry['pr_user'] ?? '');
                    }

                    if (array_key_exists('client_phone', $data)) {
                        $data['client_phone'] = trim((string)$data['client_phone']);
                        if (PhonePrivacyService::containsMaskedPhone($data['client_phone'])) {
                            $data['client_phone'] = trim((string)($lockedEntry['client_phone'] ?? ''));
                        }
                        $clientCheck = $this->validateHistoryOrderClientPhone($data['client_phone']);
                        if (!$clientCheck['ok']) {
                            Db::rollback();
                            return json([
                                'code' => -200,
                                'msg' => $clientCheck['msg']
                            ]);
                        }
                        $data['client_id'] = (int)$clientCheck['client_id'];
                    }
                }

                $data['update_time'] = date('Y-m-d H:i:s');
                $res = Db::name('crm_client_history_order')
                    ->where('id', $id)
                    ->where('is_deleted', 0)
                    ->update($data);
                if ($res === false) {
                    Db::rollback();
                    return json(['code' => -200, 'msg' => '修改失败！']);
                }
                Db::commit();
                return json(['code' => 0, 'msg' => '修改成功！']);
            } catch (\Throwable $e) {
                Db::rollback();
                return json(['code' => -200, 'msg' => '修改失败！']);
            }
        }

        $entryArr = is_array($entry) ? $entry : (method_exists($entry, 'toArray') ? $entry->toArray() : (array)$entry);
        $canEditPhone = PhonePrivacyService::canEditHistoryOrderPhone($entryArr) ? 1 : 0;
        $entryArr = PhonePrivacyService::maskHistoryOrderRow($entryArr);
        $this->assign('entry', $entryArr);
        $this->assign('canEditPhone', $canEditPhone);
        $this->assign('canViewFullPhone', $canEditPhone);
        return $this->fetch();
    }

    /**
     * 历史订单详情（只读展示，不允许编辑）
     */
    public function detail()
    {
        $id = input('id/d', 0);
        if ($id <= 0) {
            return $this->error('参数错误');
        }

        $entry = HistoryOrderModel::where('id', $id)
            ->where('is_deleted', 0)
            ->field([
                'id',
                'order_no',
                'client_phone',
                'order_time',
                'money',
                'profit',
                'product_name',
                'pr_user',
                'pr_user_id',
                'voucher_image',
                'remark',
                'create_user',
                'create_time',
                'update_time',
            ])
            ->find();
        if (empty($entry)) {
            return $this->error('记录不存在或已删除');
        }

        $entryArr = is_array($entry) ? $entry : (method_exists($entry, 'toArray') ? $entry->toArray() : (array)$entry);
        $entryArr = PhonePrivacyService::maskHistoryOrderRow($entryArr);
        $this->assign('entry', $entryArr);
        return $this->fetch();
    }

    public function del()
    {
        $id = input('id/d', 0);
        if ($id <= 0) {
            return json(['code' => -200, 'msg' => '参数错误']);
        }

        $entry = Db::name('crm_client_history_order')
            ->where('id', $id)
            ->where('is_deleted', 0)
            ->find();
        if (empty($entry)) {
            return json(['code' => -200, 'msg' => '记录不存在或已删除']);
        }
        if (!$this->isSuperAdmin() && (int)($entry['create_user_id'] ?? 0) !== (int)session('aid')) {
            return json(['code' => -200, 'msg' => '无权限删除该订单']);
        }

        $aff = Db::name('crm_client_history_order')
            ->where('id', $id)
            ->where('is_deleted', 0)
            ->update([
                'is_deleted' => 1,
                'deleted_time' => date('Y-m-d H:i:s'),
                'deleted_by' => (int)session('aid'),
            ]);

        return $aff ? json(['code' => 0, 'msg' => '删除成功！']) : json(['code' => -200, 'msg' => '删除失败！']);
    }

    public function batchDel()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求']);
        }
        $ids = input('post.ids/a', []);
        if (empty($ids)) {
            return json(['code' => -200, 'msg' => '未选择任何记录']);
        }

        $query = Db::name('crm_client_history_order')
            ->whereIn('id', $ids)
            ->where('is_deleted', 0);
        if (!$this->isSuperAdmin()) {
            $query->where('create_user_id', (int)session('aid'));
        }

        Db::startTrans();
        try {
            $delCount = $query->update([
                'is_deleted' => 1,
                'deleted_time' => date('Y-m-d H:i:s'),
                'deleted_by' => (int)session('aid'),
            ]);
            Db::commit();

            if ($delCount > 0) {
                return json(['code' => 0, 'msg' => '删除成功', 'data' => ['count' => $delCount]]);
            }
            return json(['code' => -200, 'msg' => '删除失败或记录不存在']);
        } catch (\Throwable $e) {
            Db::rollback();
            return json(['code' => -200, 'msg' => '删除异常：' . $e->getMessage()]);
        }
    }

    public function import()
    {
        return $this->fetch();
    }

    public function importDo()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求']);
        }

        $file = request()->file('file');
        if (!$file) {
            return json(['code' => -200, 'msg' => '请上传Excel文件']);
        }

        $saveDir = Env::get('root_path') . 'runtime' . DIRECTORY_SEPARATOR . 'upload' . DIRECTORY_SEPARATOR . 'excel';
        if (!is_dir($saveDir)) {
            @mkdir($saveDir, 0777, true);
        }
        $info = $file->validate(['size' => 10 * 1024 * 1024, 'ext' => 'xlsx,xls,csv'])->move($saveDir);
        if (!$info) {
            return json(['code' => -200, 'msg' => $file->getError() ?: '文件保存失败']);
        }
        $filePath = $info->getPathname();
        $ext = strtolower($info->getExtension());

        $rows = [];
        try {
            if ($ext === 'csv') {
                $handle = fopen($filePath, 'r');
                if (!$handle) {
                    throw new \Exception('CSV文件读取失败');
                }

                $first = fgets($handle);
                if (substr((string)$first, 0, 3) === "\xEF\xBB\xBF") {
                    $first = substr((string)$first, 3);
                }
                $buffer = (string)$first . stream_get_contents($handle);
                fclose($handle);

                $tmp = tmpfile();
                fwrite($tmp, $buffer);
                fseek($tmp, 0);

                $lineNo = 0;
                while (($line = fgetcsv($tmp)) !== false) {
                    $lineNo++;
                    if ($lineNo === 1) {
                        $headerText = implode('', $line);
                        if (mb_strpos($headerText, '客户') !== false || mb_strpos($headerText, '订单') !== false) {
                            continue;
                        }
                    }

                    $line = array_pad($line, 8, '');
                    $rows[] = [
                        'client_phone' => trim((string)$line[0]),
                        'order_no' => trim((string)$line[1]),
                        'order_time' => trim((string)$line[2]),
                        'money' => trim((string)$line[3]),
                        'profit' => trim((string)$line[4]),
                        'product_name' => trim((string)$line[5]),
                        'pr_user' => trim((string)$line[6]),
                        'remark' => trim((string)$line[7]),
                        '_source_row' => $lineNo,
                    ];
                }
                fclose($tmp);
            } else {
                if (!class_exists('\PhpOffice\PhpSpreadsheet\IOFactory')) {
                    return json([
                        'code' => -200,
                        'msg' => '服务器未安装 PhpSpreadsheet，无法解析 .xlsx/.xls，请安装 phpoffice/phpspreadsheet 或改用 CSV 导入',
                    ]);
                }

                $spreadsheet = IOFactory::load($filePath);
                $sheet = $spreadsheet->getActiveSheet();
                $highestRow = $sheet->getHighestRow();

                $firstRowText = implode('', [
                    (string)$sheet->getCell('A1')->getFormattedValue(),
                    (string)$sheet->getCell('B1')->getFormattedValue(),
                ]);
                $hasHeader = mb_strpos($firstRowText, '客户') !== false || mb_strpos($firstRowText, '订单') !== false;
                $start = $hasHeader ? 2 : 1;

                for ($r = $start; $r <= $highestRow; $r++) {
                    $rawOrderTime = $sheet->getCell("C{$r}")->getValue();
                    $orderTime = $this->normalizeImportOrderTime($rawOrderTime);

                    $row = [
                        'client_phone' => trim((string)$sheet->getCell("A{$r}")->getFormattedValue()),
                        'order_no' => trim((string)$sheet->getCell("B{$r}")->getFormattedValue()),
                        'order_time' => $orderTime,
                        'money' => trim((string)$sheet->getCell("D{$r}")->getFormattedValue()),
                        'profit' => trim((string)$sheet->getCell("E{$r}")->getFormattedValue()),
                        'product_name' => trim((string)$sheet->getCell("F{$r}")->getFormattedValue()),
                        'pr_user' => trim((string)$sheet->getCell("G{$r}")->getFormattedValue()),
                        'remark' => trim((string)$sheet->getCell("H{$r}")->getFormattedValue()),
                        '_source_row' => $r,
                    ];

                    if ($row['client_phone'] === ''
                        && $row['order_no'] === ''
                        && $row['order_time'] === ''
                        && $row['money'] === ''
                        && $row['profit'] === ''
                        && $row['product_name'] === ''
                        && $row['pr_user'] === ''
                        && $row['remark'] === '') {
                        continue;
                    }
                    $rows[] = $row;
                }
            }
        } catch (\Throwable $e) {
            return json(['code' => -200, 'msg' => '解析失败：' . $e->getMessage()]);
        }

        if (empty($rows)) {
            return json(['code' => -200, 'msg' => '没有可导入的数据']);
        }

        foreach ($rows as $idx => $row) {
            $orderTimeCheck = $this->validateHistoryOrderTime($row['order_time'] ?? '', $row['_source_row'] ?? 0);
            if (!$orderTimeCheck['ok']) {
                return json(['code' => -200, 'msg' => $orderTimeCheck['msg']]);
            }

            $clientPhone = trim((string)($row['client_phone'] ?? ''));
            $clientCheck = $this->validateHistoryOrderClientPhone($clientPhone);
            if (!$clientCheck['ok']) {
                $rowIndex = (int)($row['_source_row'] ?? 0);
                return json([
                    'code' => -200,
                    'msg' => '导入失败：第' . $rowIndex . '行' . $clientCheck['msg'],
                ]);
            }
            $rows[$idx]['client_phone'] = $clientPhone;
            $rows[$idx]['client_id'] = (int)$clientCheck['client_id'];
        }

        $providedOrderNos = [];
        foreach ($rows as $idx => $row) {
            if ($row['order_no'] === '') {
                continue;
            }
            if (isset($providedOrderNos[$row['order_no']])) {
                return json(['code' => -200, 'msg' => '导入失败：第' . ($idx + 1) . '行订单编号重复']);
            }
            $providedOrderNos[$row['order_no']] = true;
        }

        if (!empty($providedOrderNos)) {
            $exists = Db::name('crm_client_history_order')
                ->whereIn('order_no', array_keys($providedOrderNos))
                ->count();
            if ((int)$exists > 0) {
                return json(['code' => -200, 'msg' => '导入失败：存在重复订单编号']);
            }
        }

        $admin = Admin::getMyInfo();
        $now = date('Y-m-d H:i:s');
        $historyOrderService = new HistoryOrderService();
        $reservedOrderNos = $providedOrderNos;
        $insertData = [];

        foreach ($rows as $row) {
            $orderNo = $row['order_no'];
            if ($orderNo === '') {
                $orderNo = $historyOrderService->generateOrderNo(array_keys($reservedOrderNos));
            }
            $reservedOrderNos[$orderNo] = true;

            $insertData[] = [
                'client_id' => (int)$row['client_id'],
                'client_phone' => $row['client_phone'],
                'order_no' => $orderNo,
                'order_time' => $row['order_time'],
                'money' => (float)$row['money'],
                'profit' => (float)$row['profit'],
                'product_id' => 0,
                'product_name' => $row['product_name'],
                'pr_user_id' => 0,
                'pr_user' => $row['pr_user'],
                'voucher_image' => '',
                'remark' => $row['remark'],
                'create_user_id' => (int)session('aid'),
                'create_user' => (string)($admin['username'] ?? ''),
                'create_time' => $now,
                'update_time' => $now,
                'is_deleted' => 0,
                'deleted_time' => null,
                'deleted_by' => null,
            ];
        }

        Db::startTrans();
        try {
            $inserted = Db::name('crm_client_history_order')->insertAll($insertData);
            Db::commit();
            return json(['code' => 0, 'msg' => "导入成功：{$inserted} 条"]);
        } catch (\Throwable $e) {
            Db::rollback();
            return json(['code' => -200, 'msg' => '写入失败：' . $e->getMessage()]);
        }
    }

    public function tpl()
    {
        $filename = '历史订单导入模板_' . date('Ymd_His') . '.csv';
        $csvLine = function (array $cols) {
            $safe = array_map(function ($val) {
                $val = (string)$val;
                $val = str_replace('"', '""', $val);
                return '"' . $val . '"';
            }, $cols);
            return implode(',', $safe) . "\r\n";
        };

        $header = ['客户手机号', '订单编号', '成交时间', '成交金额', '利润', '产品名称', '负责人', '备注'];
        $examples = [
            ['13800138000', 'H202512020001', '2025-12-02 10:00:00', '1999.00', '300.00', 'CRM系统A套餐', '张三', '首次合作'],
            ['13900139000', '', '2025-12-01 11:00:00', '2999.00', '500.00', 'CRM系统B套餐', '李四', '续费客户'],
        ];

        if (function_exists('ob_get_level')) {
            while (ob_get_level() > 0) {
                ob_end_clean();
            }
        }

        header('Content-Type: text/csv; charset=UTF-8');
        header('Content-Disposition: attachment; filename="' . $filename . '"');
        header('Pragma: no-cache');
        header('Expires: 0');
        header('Cache-Control: must-revalidate, post-check=0, pre-check=0');

        echo "\xEF\xBB\xBF";
        echo $csvLine($header);
        foreach ($examples as $example) {
            echo $csvLine($example);
        }
        exit;
    }

    /**
     * 校验历史订单成交时间：非空、Y-m-d H:i:s 合法日期、不超过截止时间
     *
     * @param mixed $orderTime
     * @param int|null $sourceRow 导入时的真实行号；为空则为手工新增/编辑
     * @return array{ok: bool, msg: string}
     */
    private function validateHistoryOrderTime($orderTime, $sourceRow = null): array
    {
        $value = trim((string)$orderTime);
        $isImport = $sourceRow !== null;

        if ($value === '') {
            return [
                'ok' => false,
                'msg' => $isImport
                    ? ('导入失败：第' . (int)$sourceRow . '行成交时间不能为空。')
                    : '成交时间不能为空',
            ];
        }

        $dt = \DateTime::createFromFormat('Y-m-d H:i:s', $value);
        $errors = \DateTime::getLastErrors();
        $hasParseError = $dt === false
            || ($errors !== false && (
                (int)($errors['warning_count'] ?? 0) > 0
                || (int)($errors['error_count'] ?? 0) > 0
            ));
        if ($hasParseError) {
            return [
                'ok' => false,
                'msg' => $isImport
                    ? ('导入失败：第' . (int)$sourceRow . '行成交时间格式不正确，请使用 yyyy-MM-dd HH:mm:ss。')
                    : '成交时间格式不正确，请使用 yyyy-MM-dd HH:mm:ss。',
            ];
        }

        $maxTime = \DateTime::createFromFormat('Y-m-d H:i:s', self::HISTORY_ORDER_MAX_TIME);
        if ($dt > $maxTime) {
            return [
                'ok' => false,
                'msg' => $isImport
                    ? ('导入失败：第' . (int)$sourceRow . '行成交时间超过允许范围，历史订单成交时间必须为2025-12-02 23:59:59及以前。')
                    : '历史订单成交时间只能选择2025年12月2日及以前的时间，请重新选择。',
            ];
        }

        return ['ok' => true, 'msg' => ''];
    }

    /**
     * 校验历史订单客户手机号：11位纯数字、CRM 真实客户、归属权限
     *
     * @param string $clientPhone
     * @return array{ok: bool, msg: string, client_id: int}
     */
    private function validateHistoryOrderClientPhone(string $clientPhone): array
    {
        $clientPhone = trim($clientPhone);
        if (!preg_match('/^\d{11}$/', $clientPhone)) {
            return [
                'ok' => false,
                'msg' => '客户手机号必须为11位数字',
                'client_id' => 0,
            ];
        }

        $leadId = $this->resolveClientIdByPhone($clientPhone);
        if ($leadId <= 0) {
            return [
                'ok' => false,
                'msg' => '未找到该客户，请确认客户手机号',
                'client_id' => 0,
            ];
        }

        $lead = Db::name('crm_leads')
            ->where('id', $leadId)
            ->field('id,pr_user,joint_person')
            ->find();
        if (empty($lead)) {
            return [
                'ok' => false,
                'msg' => '未找到该客户，请确认客户手机号',
                'client_id' => 0,
            ];
        }

        if ($this->isSuperAdmin()) {
            return [
                'ok' => true,
                'msg' => '',
                'client_id' => (int)$leadId,
            ];
        }

        $currentUsername = trim((string)session('username'));
        $clientPrUser = trim((string)($lead['pr_user'] ?? ''));
        $isOwner = ($clientPrUser === $currentUsername);

        $currentAid = (string)((int)session('aid'));
        $jointRaw = trim((string)($lead['joint_person'] ?? ''));
        $jointPersonIds = [];
        if ($jointRaw !== '') {
            $decoded = json_decode($jointRaw, true);
            if (is_array($decoded)) {
                $jointPersonIds = $decoded;
            } else {
                $jointPersonIds = explode(',', $jointRaw);
            }
            $jointPersonIds = array_map('strval', array_filter(array_map('trim', $jointPersonIds), function ($v) {
                return $v !== '';
            }));
        }
        $isJointPerson = in_array($currentAid, $jointPersonIds, true);

        if ($isOwner || $isJointPerson) {
            return [
                'ok' => true,
                'msg' => '',
                'client_id' => (int)$leadId,
            ];
        }

        return [
            'ok' => false,
            'msg' => '该客户不属于您的客户或协同客户，无法保存历史订单',
            'client_id' => 0,
        ];
    }

    /**
     * 兼容 Excel 序列化时间和普通时间文本
     *
     * @param mixed $rawOrderTime
     * @return string
     */
    private function normalizeImportOrderTime($rawOrderTime): string
    {
        if ($rawOrderTime === null) {
            return '';
        }

        if (is_numeric($rawOrderTime) && (float)$rawOrderTime > 0) {
            try {
                $dateTime = SpreadsheetDate::excelToDateTimeObject($rawOrderTime);
                return $dateTime->format('Y-m-d H:i:s');
            } catch (\Throwable $e) {
                return trim((string)$rawOrderTime);
            }
        }

        return trim((string)$rawOrderTime);
    }

    /**
     * 统一解析 HistoryOrder::add() GET/POST 的来源订单参数（兼容 from_order_id 与 order_id）
     *
     * @return array{ok: bool, order_id: int, msg: string}
     */
    private function resolveSourceOrderIdParam(): array
    {
        $fromParsed = $this->parseSingleSourceOrderId(Request::param('from_order_id', null));
        if (!$fromParsed['ok']) {
            return ['ok' => false, 'order_id' => 0, 'msg' => '来源订单参数非法'];
        }

        $orderParsed = $this->parseSingleSourceOrderId(Request::param('order_id', null));
        if (!$orderParsed['ok']) {
            return ['ok' => false, 'order_id' => 0, 'msg' => '来源订单参数非法'];
        }

        $fromVal = $fromParsed['value'];
        $orderVal = $orderParsed['value'];
        if ($fromVal > 0 && $orderVal > 0 && $fromVal !== $orderVal) {
            return ['ok' => false, 'order_id' => 0, 'msg' => '来源订单参数冲突'];
        }

        return [
            'ok' => true,
            'order_id' => $fromVal > 0 ? $fromVal : $orderVal,
            'msg' => '',
        ];
    }

    /**
     * 解析单个来源订单 ID 参数：仅接受空/缺失/0 或合法正整数字符串，拒绝负数、数组及其他非法非空值
     *
     * @param mixed $raw
     * @return array{ok: bool, value: int}
     */
    private function parseSingleSourceOrderId($raw): array
    {
        if ($raw === null) {
            return ['ok' => true, 'value' => 0];
        }
        if (is_array($raw) || is_object($raw) || is_bool($raw)) {
            return ['ok' => false, 'value' => 0];
        }
        $str = trim((string)$raw);
        if ($str === '' || $str === '0') {
            return ['ok' => true, 'value' => 0];
        }
        if (!preg_match('/^[1-9]\d*$/', $str)) {
            return ['ok' => false, 'value' => 0];
        }
        $intVal = (int)$str;
        if ($intVal <= 0 || (string)$intVal !== $str) {
            return ['ok' => false, 'value' => 0];
        }
        return ['ok' => true, 'value' => $intVal];
    }

    /**
     * 校验当前登录员工是否对来源正式订单拥有原有访问/业务操作权限
     *
     * @param array $fromOrder
     * @param array $currentAdmin
     * @return bool
     */
    private function canAccessSourceOrder(array $fromOrder, array $currentAdmin): bool
    {
        $identity = PhonePrivacyService::currentIdentity();
        if (empty($identity['valid'])) {
            return false;
        }
        if ($this->isSuperAdmin() || OrderService::canManageAllOrders($currentAdmin) || PhonePrivacyService::hasFullPhonePrivilege()) {
            return true;
        }
        $aid = (int)$identity['admin_id'];
        $username = (string)$identity['username'];

        if ((int)($fromOrder['pr_user_id'] ?? 0) === $aid) {
            return true;
        }
        if ((int)($fromOrder['at_user_id'] ?? 0) === $aid) {
            return true;
        }
        if ($username !== '' && trim((string)($fromOrder['pr_user'] ?? '')) === $username) {
            return true;
        }
        if ($username !== '' && trim((string)($fromOrder['at_user'] ?? '')) === $username) {
            return true;
        }

        $jointRaw = trim((string)($fromOrder['joint_person'] ?? ''));
        if ($jointRaw !== '') {
            $decoded = json_decode($jointRaw, true);
            $rawItems = is_array($decoded) ? $decoded : explode(',', $jointRaw);
            $jointIds = [];
            foreach ($rawItems as $item) {
                if (is_array($item)) {
                    $item = $item['uid'] ?? ($item['id'] ?? ($item['admin_id'] ?? ''));
                }
                $val = trim((string)$item);
                if ($val !== '') {
                    $jointIds[] = $val;
                }
            }
            if (in_array((string)$aid, $jointIds, true)) {
                return true;
            }
        }

        return false;
    }

    /**
     * 校验历史订单负责人 ID 对应的真实员工身份
     *
     * @param int  $adminId
     * @param bool $requireOpen
     * @return array|null
     */
    private function resolveValidResponsibleAdmin($adminId, bool $requireOpen = true): ?array
    {
        $adminId = (int)$adminId;
        if ($adminId <= 0) {
            return null;
        }
        $query = Db::name('admin')
            ->where('admin_id', $adminId)
            ->field('admin_id,username,is_open');
        if ($requireOpen) {
            $query->where('is_open', 1);
        }
        $row = $query->find();
        if (empty($row) || trim((string)($row['username'] ?? '')) === '') {
            return null;
        }
        return [
            'admin_id' => (int)$row['admin_id'],
            'username' => trim((string)$row['username']),
            'is_open' => (int)($row['is_open'] ?? 0),
        ];
    }

    /**
     * 根据手机号查找 CRM 客户ID（leads_id）
     *
     * @param string $clientPhone
     * @return int
     */
    private function resolveClientIdByPhone(string $clientPhone): int
    {
        if ($clientPhone === '') {
            return 0;
        }

        $leadId = Db::name('crm_contacts')
            ->where('contact_value', $clientPhone)
            ->where('is_delete', 0)
            ->order('id desc')
            ->value('leads_id');

        return (int)$leadId;
    }

    /**
     * 批量构建手机号到 CRM 客户ID（leads_id）的映射
     *
     * @param array $phones
     * @return array<string, int>
     */
    private function buildClientIdMapByPhones(array $phones): array
    {
        $phones = array_values(array_filter(array_unique(array_map('trim', $phones))));
        if (empty($phones)) {
            return [];
        }

        $contacts = Db::name('crm_contacts')
            ->field('contact_value, leads_id')
            ->whereIn('contact_value', $phones)
            ->where('is_delete', 0)
            ->order('id desc')
            ->select();

        $map = [];
        foreach ($contacts as $contact) {
            $contactValue = trim((string)($contact['contact_value'] ?? ''));
            if ($contactValue === '' || isset($map[$contactValue])) {
                continue;
            }
            $map[$contactValue] = (int)($contact['leads_id'] ?? 0);
        }

        return $map;
    }
}
