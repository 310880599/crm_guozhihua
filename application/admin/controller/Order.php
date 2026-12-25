<?php

namespace app\admin\controller;

use think\Db;
use think\facade\Log;
use think\facade\Request;
use think\facade\Session;
use think\Container;
use app\admin\model\CrmInquiry;
use app\admin\service\OrderImageService;
use app\admin\service\OrderService;
use app\admin\service\OrderExportService;
use app\admin\service\OrderContractAttachmentService;
use app\admin\service\OrderRecycleService;
use app\admin\service\ClientOrderService;
use app\admin\service\PhonePrivacyService;

class Order extends Common
{

    const CUSTOMER_TYPE = [
        '个人用户（无公司）',
        '小型私企（终端用户）',
        '大型私企（上市/集团公司）',
        '经销商（商贸非自用）',
        '国企央企（含境外）',
        '政府事业单位',
        '部队/军企',
        '国外客户(外国人/公司)',
        '其他',
    ];

    const CUSTOMER_TYPE_PERSONAL = [
        '个人用户（无公司）',
    ];

    const CUSTOMER_TYPE_COMPANY = [
        '小型私企（终端用户）',
        '大型私企（上市/集团公司）',
        '经销商（商贸非自用）',
        '国企央企（含境外）',
        '政府事业单位',
        '部队/军企',
        '国外客户(外国人/公司)',
        '其他',
    ];

    /**
     * 利润达到阈值时，必须上传两类凭证
     *
     * @param mixed $profit
     * @return bool
     */
    private function isVoucherRequired($profit)
    {
        return floatval($profit) >= 2000;
    }

    /**
     * 去掉渠道展示后缀「（已停用）」，避免写入订单快照字段
     *
     * @param string $name
     * @return string
     */
    private function stripDisabledChannelLabel($name)
    {
        $name = trim((string)$name);
        if ($name === '') {
            return '';
        }
        $suffix = '（已停用）';
        $suffixLen = mb_strlen($suffix, 'UTF-8');
        $nameLen = mb_strlen($name, 'UTF-8');
        if ($nameLen >= $suffixLen && mb_substr($name, -$suffixLen, null, 'UTF-8') === $suffix) {
            return trim(mb_substr($name, 0, $nameLen - $suffixLen, 'UTF-8'));
        }
        return $name;
    }

    /**
     * 订单编辑保存：渠道启停用保护
     * - 来源+端口均与原快照一致：允许保留停用历史
     * - 主动改选：目标必须启用，且端口须挂在对应来源下
     * - 空提交且原有快照：回填原值，避免清空
     *
     * @param string $newSource 已去后缀的提交来源名
     * @param string $sourcePortInput 原始提交（多为端口 ID）
     * @param string $resolvedPortName 已解析的端口名
     * @param array|null $resolvedPortRow 按 ID 查到的端口行
     * @param string $oldSource 原订单 source
     * @param string $oldSourcePort 原订单 source_port
     * @return array{ok:bool,msg:string,preserve_source?:string,preserve_source_port?:string}
     */
    private function validateOrderEditChannelSnapshot(
        $newSource,
        $sourcePortInput,
        $resolvedPortName,
        $resolvedPortRow,
        $oldSource,
        $oldSourcePort
    ) {
        $newSource = $this->stripDisabledChannelLabel(trim((string)$newSource));
        $sourcePortInput = $this->stripDisabledChannelLabel(trim((string)$sourcePortInput));
        $resolvedPortName = $this->stripDisabledChannelLabel(trim((string)$resolvedPortName));
        $oldSource = $this->stripDisabledChannelLabel(trim((string)$oldSource));
        $oldSourcePort = $this->stripDisabledChannelLabel(trim((string)$oldSourcePort));

        // 未提交渠道但订单原有快照：视为未改动，强制保留
        if ($newSource === '' && $oldSource !== '') {
            $newSource = $oldSource;
        }
        if ($resolvedPortName === '' && $sourcePortInput === '' && $oldSourcePort !== '') {
            $resolvedPortName = $oldSourcePort;
        }

        if ($newSource === '') {
            return ['ok' => false, 'msg' => '请选择询盘来源'];
        }
        if ($resolvedPortName === '' && $sourcePortInput === '') {
            return ['ok' => false, 'msg' => '请选择运营端口'];
        }

        $sourceUnchanged = ($oldSource !== '' && $newSource === $oldSource);
        $portUnchanged = ($oldSourcePort !== '' && $resolvedPortName === $oldSourcePort);

        // 来源+端口均未变：允许停用历史快照直接保留
        if ($sourceUnchanged && $portUnchanged) {
            return [
                'ok' => true,
                'msg' => '',
                'preserve_source' => $oldSource,
                'preserve_source_port' => $oldSourcePort,
            ];
        }

        // —— 以下为「主动改选」路径：目标必须启用 ——
        $portRow = is_array($resolvedPortRow) ? $resolvedPortRow : null;
        if (!$portRow && $sourcePortInput !== '') {
            $isNumericId = ctype_digit($sourcePortInput)
                || (is_numeric($sourcePortInput) && (int)$sourcePortInput > 0 && strpos($sourcePortInput, '.') === false);
            if ($isNumericId) {
                $portRow = Db::name('crm_inquiry_port')
                    ->where('id', (int)$sourcePortInput)
                    ->field('id, inquiry_id, port_name, status')
                    ->find();
            }
        }

        // 名称兜底：仅当能唯一匹配到「父来源名=提交来源」的端口时才采用，禁止任意取第一条
        if (!$portRow && $resolvedPortName !== '') {
            $parentIds = Db::name('crm_inquiry')->where('inquiry_name', $newSource)->column('id');
            if (!empty($parentIds)) {
                $nameHits = Db::name('crm_inquiry_port')
                    ->where('port_name', $resolvedPortName)
                    ->whereIn('inquiry_id', $parentIds)
                    ->field('id, inquiry_id, port_name, status')
                    ->select();
                if (is_array($nameHits) && count($nameHits) === 1) {
                    $portRow = $nameHits[0];
                } elseif (is_array($nameHits) && count($nameHits) > 1) {
                    return [
                        'ok' => false,
                        'msg' => '运营端口存在同名记录，无法唯一确认，请重新选择启用中的端口',
                    ];
                }
            }
        }

        if (!$portRow || empty($portRow['id'])) {
            return ['ok' => false, 'msg' => '运营端口数据无效，请重新选择'];
        }

        $parent = Db::name('crm_inquiry')
            ->where('id', (int)$portRow['inquiry_id'])
            ->field('id, inquiry_name, status')
            ->find();
        if (!$parent) {
            return ['ok' => false, 'msg' => '运营端口所属询盘来源不存在，请重新选择'];
        }

        $parentName = $this->stripDisabledChannelLabel(trim((string)($parent['inquiry_name'] ?? '')));
        if ($parentName !== $newSource) {
            return ['ok' => false, 'msg' => '运营端口与询盘来源不匹配，请重新选择'];
        }

        // 来源改选：目标来源必须启用
        if (!$sourceUnchanged && (int)($parent['status'] ?? 0) !== 0) {
            return ['ok' => false, 'msg' => '所选询盘来源已停用，请选择启用中的来源'];
        }
        // 来源未改但仍挂在停用父来源上：仅允许搭配「原端口」；改选其他端口时父来源也须启用
        if ($sourceUnchanged && (int)($parent['status'] ?? 0) !== 0 && !$portUnchanged) {
            // 允许在同一停用来源下改选「启用」子端口；若父已停用且子也非启用则拒绝
            if ((int)($portRow['status'] ?? 0) !== 0) {
                return ['ok' => false, 'msg' => '所选运营端口已停用，请选择启用中的端口'];
            }
            // 父停用时改选其他启用端口：产品上仍拒绝跨到「其他停用」，启用子端口可接受
            // 但父停用时启用子端口通常不存在；若存在则允许
        }

        // 端口改选：目标端口必须启用（保留原端口已在上方短路）
        if (!$portUnchanged && (int)($portRow['status'] ?? 0) !== 0) {
            return ['ok' => false, 'msg' => '所选运营端口已停用，请选择启用中的端口'];
        }

        // 来源未改、端口改到启用端口：若父停用，上面已处理；若父启用则通过
        // 额外：来源改选时父必须启用（已查）；再确认无「只改来源名但端口仍指向旧停用」的漏洞——端口校验已覆盖

        return [
            'ok' => true,
            'msg' => '',
            'preserve_source' => $newSource,
            'preserve_source_port' => $this->stripDisabledChannelLabel(trim((string)($portRow['port_name'] ?? $resolvedPortName))),
        ];
    }

    /**
     * 合同附件：读取请求并解析写入结果（不信任前端 profit）
     *
     * @param array $profitCalcParams
     * @param array $existingOrder
     * @param bool $requireIfNeeded 正式提交/提审时 true；草稿 false
     * @param int $orderId
     * @return array{ok:bool,message:string,should_write:bool,encoded:?string,list:array}
     */
    private function resolveContractAttachmentsForSave(array $profitCalcParams, array $existingOrder, $requireIfNeeded, $orderId = 0)
    {
        $sentinel = '__FIELD_NOT_EXISTS__';
        $raw = Request::param('contract_attachments', $sentinel);
        $hasInput = ($raw !== $sentinel);
        $clearFlag = (int)Request::param('clear_contract_attachments', 0);
        $uploaderId = (int)Session::get('aid');

        return OrderContractAttachmentService::resolveFromSubmission(
            $profitCalcParams,
            $existingOrder,
            $hasInput ? $raw : null,
            $clearFlag,
            (bool)$requireIfNeeded,
            $uploaderId,
            (int)$orderId
        );
    }

    /**
     * 订单落库后，将临时合同附件提升到正式目录并回写 JSON。
     * 任一项失败抛异常以触发 DB 回滚；文件仅 copy 不删 tmp，成功后再 cleanup。
     *
     * @param int $orderId
     * @param array $list
     * @return array 提升后的列表（供提交成功后 cleanupTempSources 使用原始 list）
     * @throws \Exception
     */
    private function bindContractAttachmentsAfterInsert($orderId, array $list)
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0 || empty($list)) {
            return [];
        }
        $promoted = OrderContractAttachmentService::promoteListToOrder($list, $orderId, false);
        if (empty($promoted['ok'])) {
            throw new \Exception($promoted['message'] ?: '合同附件绑定订单失败');
        }
        $bound = $promoted['list'];
        if (count($bound) !== count($list)) {
            throw new \Exception('合同附件绑定不完整，已中止提交');
        }
        $encoded = OrderContractAttachmentService::encodeList($bound);
        if ($encoded === null || OrderContractAttachmentService::listHasTempStorage($encoded)) {
            throw new \Exception('合同附件仍处于临时目录，已中止提交');
        }
        $res = Db::name('crm_client_order')->where('id', $orderId)->update([
            'contract_attachments' => $encoded,
        ]);
        if ($res === false) {
            throw new \Exception('合同附件写入失败');
        }
        return $bound;
    }

    /**
     * 正式提交时校验客户类别与公司类别组合，不静默改值。
     *
     * @param mixed $customerTypeFlag
     * @param mixed $customerType
     * @return string 错误信息，空字符串表示通过
     */
    private function validateCustomerTypeCombination($customerTypeFlag, $customerType)
    {
        $flag = trim((string)$customerTypeFlag);
        $type = trim((string)$customerType);

        if ($type === '') {
            return '请选择公司类别';
        }

        if ($flag === '1') {
            if (!in_array($type, self::CUSTOMER_TYPE_PERSONAL, true)) {
                return '个人客户的公司类别只能选择“个人用户（无公司）”';
            }
            return '';
        }

        if ($flag === '0') {
            if (!in_array($type, self::CUSTOMER_TYPE_COMPANY, true)) {
                return '当前公司类别与客户类别不匹配';
            }
            return '';
        }

        return '请选择客户类别';
    }

    /**
     * 订单详情页协同人展示值（兼容历史多种存储格式）
     *
     * @param mixed $jointPersonRaw
     * @return string
     */
    private function buildJointPersonDisplay($jointPersonRaw)
    {
        $tokens = $this->parseJointPersonTokens($jointPersonRaw);
        if (empty($tokens)) {
            return '无';
        }

        $adminIds = [];
        foreach ($tokens as $token) {
            if ($token !== '' && ctype_digit($token)) {
                $adminIds[] = (int)$token;
            }
        }
        $adminIds = array_values(array_unique($adminIds));

        $adminMap = [];
        if (!empty($adminIds)) {
            $adminMap = Db::name('admin')->whereIn('admin_id', $adminIds)->column('username', 'admin_id');
        }

        $displayNames = [];
        $seen = [];
        foreach ($tokens as $token) {
            $name = $token;
            if (ctype_digit($token)) {
                $adminId = (int)$token;
                if (isset($adminMap[$adminId]) && trim((string)$adminMap[$adminId]) !== '') {
                    $name = trim((string)$adminMap[$adminId]);
                }
            }

            $name = trim((string)$name);
            if ($name === '' || isset($seen[$name])) {
                continue;
            }
            $displayNames[] = $name;
            $seen[$name] = 1;
        }

        if (empty($displayNames)) {
            return '无';
        }

        if (count($displayNames) === 1) {
            return $displayNames[0];
        }

        return implode('、', $displayNames) . '（历史多人协同数据）';
    }

    /**
     * 解析协同人字段，兼容空字符串/单值/逗号分隔/JSON数组/PHP数组
     *
     * @param mixed $raw
     * @return array
     */
    private function parseJointPersonTokens($raw)
    {
        $items = [];

        if (is_array($raw)) {
            $items = $raw;
        } elseif (is_string($raw)) {
            $str = trim($raw);
            if ($str === '') {
                return [];
            }
            if (preg_match('/^\s*\[.*\]\s*$/', $str)) {
                $decoded = json_decode($str, true);
                if (is_array($decoded)) {
                    $items = $decoded;
                } else {
                    $items = explode(',', $str);
                }
            } elseif (strpos($str, ',') !== false) {
                $items = explode(',', $str);
            } else {
                $items = [$str];
            }
        } elseif ($raw !== null && $raw !== '') {
            $items = [$raw];
        }

        $tokens = [];
        $seen = [];
        foreach ($items as $item) {
            if (is_array($item)) {
                foreach ($item as $nested) {
                    $value = trim((string)$nested);
                    if ($value === '' || isset($seen[$value])) {
                        continue;
                    }
                    $tokens[] = $value;
                    $seen[$value] = 1;
                }
                continue;
            }

            $value = trim((string)$item);
            if ($value === '' || isset($seen[$value])) {
                continue;
            }
            $tokens[] = $value;
            $seen[$value] = 1;
        }

        return $tokens;
    }

    /**
     * 百分比只读展示值，空值按默认值兜底
     *
     * @param mixed $value
     * @param float $default
     * @return string
     */
    private function formatRateDisplay($value, $default)
    {
        $rate = $default;
        if ($value !== null) {
            $raw = trim((string)$value);
            if ($raw !== '' && is_numeric($raw)) {
                $rate = (float)$raw;
            }
        }
        $formatted = rtrim(rtrim(number_format($rate, 2, '.', ''), '0'), '.');
        if ($formatted === '') {
            $formatted = '0';
        }
        return $formatted . '%';
    }

    //订单列表
    public function index()
    {
        if (request()->isPost()) {
            //获取函数的所有方法
            $params = Request::param();
            if (!isset($params['keyword'])) {
                $params['keyword'] = [];
            }
            $params['keyword']['timebucket'] = 'month';
            Request::merge($params);
            return $this->clientSearch();
            // $key = input('post.key');
            // $page = input('page') ? input('page') : 1;
            // $pageSize = input('limit') ? input('limit') : config('pageSize');
            // $list = db('crm_client_order')
            //     ->order('create_time desc')
            //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
            //     ->toArray();
            // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
        }

        // $total_money = db('crm_client_order')->sum('money');
        // $total_profit = db('crm_client_order')->sum('profit');
        // $this->assign('total_money', number_format($total_money, 2));
        // $this->assign('total_profit', number_format($total_profit, 2));


        //查询所有管理员（去除admin）
        $adminResult = Db::name('admin')->where('group_id', '<>', 1)->field('admin_id,username')->select();
        $this->assign('adminResult', $adminResult);

        //查询所有团队
        $teamList = $this->getTeamList();
        $this->assign('teamList', $teamList);

        //查询所有公司
        $user = \app\admin\model\Admin::getMyInfo();
        $orgList = self::ORG;
        if ($user['org']) {
            $orgList = $this->getOrg($user['org']);
        }
        $this->assign('orgList', $orgList);

        //查询所有客户来源（历史查询：包含启用与已停用来源，停用项标“（已停用）”）
        $sourceList = $this->getHistorySourceFilterOptions();
        $this->assign('sourceList', $sourceList);
        $this->assign('customer_type', self::CUSTOMER_TYPE);

        // 高级查询：产品名称 / 供应商可搜索单选下拉（当前有效主档 + 历史明细快照补集）
        // 仅供页面选项展示；实际筛选仍走 clientSearch → applyOrderItemSnapshotSearch（LIKE / 同一 EXISTS）
        $needOrgFilter = ($user['org'] && strpos($user['org'], 'admin') === false);

        // 当前有效产品（与 Order::add/edit 一致：p/c.is_deleted=0，按需 org）
        $productQuery = Db::name('crm_products')->alias('p')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id')
            ->where([
                'p.is_deleted' => 0,
                'c.is_deleted' => 0,
            ]);
        if ($needOrgFilter) {
            $productQuery->where($this->getOrgWhere($user['org'], 'p'));
        }
        $currentProductNames = $productQuery->group('p.product_name')->column('p.product_name');

        // 历史订单明细产品名称补集（快照，仅纳入未软删除订单）
        $historyProductNames = Db::name('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'o.id = oi.order_id')
            ->where('o.is_deleted', 0)
            ->whereNotNull('oi.product_name')
            ->where('oi.product_name', '<>', '')
            ->distinct(true)
            ->column('oi.product_name');

        $productNameMap = [];
        foreach (array_merge((array)$currentProductNames, (array)$historyProductNames) as $name) {
            $name = trim((string)$name);
            if ($name !== '') {
                $productNameMap[$name] = true;
            }
        }
        $productNameList = array_keys($productNameMap);
        sort($productNameList, SORT_STRING);
        $this->assign('productNameList', $productNameList);

        // 当前有效供应商（crm_product_category，与 getCategoryList / 产品范围 org 规则一致）
        $supplierQuery = Db::name('crm_product_category')->where('is_deleted', 0);
        if ($needOrgFilter) {
            $supplierQuery->where($this->getOrgWhere($user['org']));
        }
        $currentSupplierNames = $supplierQuery->column('category_name');

        // 历史订单明细供应商名称补集（仅纳入未软删除订单）
        $historySupplierNames = Db::name('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'o.id = oi.order_id')
            ->where('o.is_deleted', 0)
            ->whereNotNull('oi.supplier_name')
            ->where('oi.supplier_name', '<>', '')
            ->distinct(true)
            ->column('oi.supplier_name');

        $supplierNameMap = [];
        foreach (array_merge((array)$currentSupplierNames, (array)$historySupplierNames) as $name) {
            $name = trim((string)$name);
            if ($name !== '') {
                $supplierNameMap[$name] = true;
            }
        }
        $supplierNameList = array_keys($supplierNameMap);
        sort($supplierNameList, SORT_STRING);
        $this->assign('supplierNameList', $supplierNameList);
        $this->assignOrderDeleteCapabilities();

        return $this->fetch();
    }

    /**
     * 下发订单删除与回收操作专用权限变量及 CSRF Token（仅服务端控制显隐，后端仍独立强校验）
     */
    protected function assignOrderDeleteCapabilities()
    {
        $op = OrderRecycleService::resolveCurrentOperator();
        $this->assign('canDeleteApprovedOrder', OrderRecycleService::canDeleteApprovedOrder($op) ? 1 : 0);
        $this->assign('canDeleteFailedOrder', OrderRecycleService::canDeleteFailedOrder($op) ? 1 : 0);
        $this->assign('orderRecycleCsrfToken', OrderRecycleService::ensureCsrfToken());
    }

    // ================= 列宽记忆：读取 =================
    // POST: page_key, table_id
    public function getColWidths()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey = trim((string)input('post.page_key', ''));
        $tableId = trim((string)input('post.table_id', ''));

        if ($pageKey === '' || $tableId === '') {
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }

        try {
            $rows = Db::name('crm_table_colwidth')
                ->where('admin_id', intval($aid))
                ->where('page_key', $pageKey)
                ->where('table_id', $tableId)
                ->field('field,width')
                ->select();

            $map = [];
            foreach ($rows as $r) {
                if (!empty($r['field'])) {
                    $map[$r['field']] = intval($r['width']);
                }
            }
            return json(['code' => 0, 'msg' => 'ok', 'data' => $map]);
        } catch (\Throwable $e) {
            // 表不存在/异常：直接返回空，不影响页面
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }
    }

    // ================= 列宽记忆：保存 =================
    // POST: page_key, table_id, widths(JSON字符串 或 数组)
    public function saveColWidths()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey = trim((string)input('post.page_key', ''));
        $tableId = trim((string)input('post.table_id', ''));
        $widths  = input('post.widths');

        if ($pageKey === '' || $tableId === '') {
            return json(['code' => 0, 'msg' => 'ok']);
        }

        // widths 兼容：数组 / JSON字符串
        if (is_string($widths)) {
            $decoded = json_decode($widths, true);
            if (json_last_error() === JSON_ERROR_NONE && is_array($decoded)) {
                $widths = $decoded;
            } else {
                $widths = [];
            }
        }
        if (!is_array($widths)) $widths = [];

        $rows = [];
        $now  = time();

        foreach ($widths as $field => $w) {
            $field = trim((string)$field);
            if ($field === '' || !preg_match('/^[a-zA-Z0-9_]+$/', $field)) continue;

            $w = intval($w);
            if ($w <= 0 || $w > 3000) continue; // 上限与前端一致

            $rows[] = [
                'admin_id'   => intval($aid),
                'page_key'   => $pageKey,
                'table_id'   => $tableId,
                'field'      => $field,
                'width'      => $w,
                'updated_at' => $now,
            ];
        }

        if (empty($rows)) {
            return json(['code' => 0, 'msg' => 'ok']);
        }

        try {
            // 批量 upsert：依赖唯一索引 (admin_id,page_key,table_id,field)
            $values = [];
            foreach ($rows as $r) {
                $values[] = "(" .
                    intval($r['admin_id']) . "," .
                    "'" . addslashes($r['page_key']) . "'," .
                    "'" . addslashes($r['table_id']) . "'," .
                    "'" . addslashes($r['field']) . "'," .
                    intval($r['width']) . "," .
                    intval($r['updated_at']) .
                ")";
            }

            $sql = "INSERT INTO `crm_table_colwidth` (`admin_id`,`page_key`,`table_id`,`field`,`width`,`updated_at`) VALUES "
                . implode(',', $values)
                . " ON DUPLICATE KEY UPDATE `width`=VALUES(`width`), `updated_at`=VALUES(`updated_at`)";

            Db::execute($sql);

            return json(['code' => 0, 'msg' => 'ok']);
        } catch (\Throwable $e) {
            return json(['code' => 0, 'msg' => 'ok']);
        }
    }

    // ================= 列配置记忆（显示/隐藏）：读取 =================
    // POST: page_key
    public function getColConfig()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey = trim((string)input('post.page_key', ''));
        if ($pageKey === '') {
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }

        try {
            $row = Db::name('crm_table_col_config')
                ->where('uid', intval($aid))
                ->where('page_key', $pageKey)
                ->value('config_json');

            if (empty($row)) {
                return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
            }

            $arr = json_decode($row, true);
            if (json_last_error() !== JSON_ERROR_NONE || !is_array($arr)) {
                $arr = [];
            }

            return json(['code' => 0, 'msg' => 'ok', 'data' => $arr]);
        } catch (\Throwable $e) {
            // 表不存在/异常：直接返回空，不影响页面
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }
    }

    // ================= 列配置记忆（显示/隐藏）：保存 =================
    // POST: page_key, config_json(JSON字符串 或 数组)
    public function saveColConfig()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey    = trim((string)input('post.page_key', ''));
        $configJson = input('post.config_json');

        if ($pageKey === '') {
            return json(['code' => 0, 'msg' => 'ok']);
        }

        // 兼容：数组 / JSON 字符串；最终转为 JSON 字符串（对象/数组），非法则 {}
        $configArr = [];
        if (is_string($configJson) && $configJson !== '') {
            $decoded = json_decode($configJson, true);
            if (json_last_error() === JSON_ERROR_NONE && is_array($decoded)) {
                $configArr = $decoded;
            }
        } elseif (is_array($configJson)) {
            $configArr = $configJson;
        }

        if (!is_array($configArr)) {
            $configArr = [];
        }

        $json = json_encode($configArr, JSON_UNESCAPED_UNICODE);
        if ($json === false || $json === null) {
            $json = '{}';
        }

        // 防御性长度限制，避免异常大数据
        if (strlen($json) > 200000) {
            $json = '{}';
        }

        $now      = time();
        $uid      = intval($aid);
        $pageSafe = addslashes($pageKey);
        $cfgSafe  = addslashes($json);

        try {
            $sql = "INSERT INTO `crm_table_col_config` (`uid`,`page_key`,`config_json`,`create_time`,`ut_time`) VALUES "
                . "(" . $uid . ",'" . $pageSafe . "','" . $cfgSafe . "'," . $now . "," . $now . ")"
                . " ON DUPLICATE KEY UPDATE `config_json`=VALUES(`config_json`), `ut_time`=VALUES(`ut_time`)";

            Db::execute($sql);

            return json(['code' => 0, 'msg' => 'ok']);
        } catch (\Throwable $e) {
            // 任意异常都不影响页面：仍返回 code=0
            return json(['code' => 0, 'msg' => 'ok']);
        }
    }

    // ================= 列顺序记忆：读取 =================
    // POST: page_key, table_key
    public function getColOrder()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey  = trim((string)input('post.page_key', ''));
        $tableKey = trim((string)input('post.table_key', ''));

        if ($pageKey === '' || $tableKey === '') {
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }

        try {
            $row = Db::name('crm_table_column_order')
                ->where('admin_id', intval($aid))
                ->where('page_key', $pageKey)
                ->where('table_key', $tableKey)
                ->value('column_order');

            if (empty($row)) {
                return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
            }

            $arr = json_decode($row, true);
            if (json_last_error() !== JSON_ERROR_NONE || !is_array($arr)) {
                $arr = [];
            }

            return json(['code' => 0, 'msg' => 'ok', 'data' => $arr]);
        } catch (\Throwable $e) {
            return json(['code' => 0, 'msg' => 'ok', 'data' => []]);
        }
    }

    // ================= 列顺序记忆：保存 =================
    // POST: page_key, table_key, column_order(JSON字符串 或 数组)
    public function saveColOrder()
    {
        $aid = Session::get('aid');
        if (empty($aid)) {
            return json(['code' => 401, 'msg' => '未登录', 'data' => []]);
        }

        $pageKey     = trim((string)input('post.page_key', ''));
        $tableKey    = trim((string)input('post.table_key', ''));
        $columnOrder = input('post.column_order');

        if ($pageKey === '' || $tableKey === '') {
            return json(['code' => 0, 'msg' => 'ok']);
        }

        if (is_string($columnOrder)) {
            $arr = json_decode($columnOrder, true);
            if (json_last_error() !== JSON_ERROR_NONE || !is_array($arr)) {
                $arr = [];
            }
        } elseif (is_array($columnOrder)) {
            $arr = $columnOrder;
        } else {
            $arr = [];
        }

        $arr = array_values(array_unique(array_filter($arr, function ($f) {
            $f = trim((string)$f);
            return $f !== '' && preg_match('/^[a-zA-Z0-9_]+$/', $f);
        })));
        if (count($arr) > 500) {
            $arr = array_slice($arr, 0, 500);
        }

        $json = json_encode($arr, JSON_UNESCAPED_UNICODE);
        if ($json === false || $json === null) {
            $json = '[]';
        }
        if (strlen($json) > 200000) {
            $json = '[]';
        }

        $now = time();
        try {
            $sql = "INSERT INTO `crm_table_column_order` (`admin_id`,`page_key`,`table_key`,`column_order`,`create_time`,`update_time`) VALUES "
                . "(" . intval($aid) . ",'" . addslashes($pageKey) . "','" . addslashes($tableKey) . "','" . addslashes($json) . "'," . $now . "," . $now . ")"
                . " ON DUPLICATE KEY UPDATE `column_order`=VALUES(`column_order`), `update_time`=VALUES(`update_time`)";
            Db::execute($sql);
            return json(['code' => 0, 'msg' => 'ok']);
        } catch (\Throwable $e) {
            return json(['code' => 0, 'msg' => 'ok']);
        }
    }

    //导出订单
    public function exportindex()
    {
        if (request()->isPost()) {
            //获取函数的所有方法
            $params = Request::param();
            if (!isset($params['keyword'])) {
                $params['keyword'] = [];
            }
            $params['keyword']['timebucket'] = 'month';
            Request::merge($params);
            return $this->clientSearch();
            // $key = input('post.key');
            // $page = input('page') ? input('page') : 1;
            // $pageSize = input('limit') ? input('limit') : config('pageSize');
            // $list = db('crm_client_order')
            //     ->order('create_time desc')
            //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
            //     ->toArray();
            // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
        }

        // $total_money = db('crm_client_order')->sum('money');
        // $total_profit = db('crm_client_order')->sum('profit');
        // $this->assign('total_money', number_format($total_money, 2));
        // $this->assign('total_profit', number_format($total_profit, 2));


        //查询所有管理员（去除admin）
        $adminResult = Db::name('admin')->where('group_id', '<>', 1)->field('admin_id,username')->select();
        $this->assign('adminResult', $adminResult);

        //查询所有团队
        $teamList = $this->getTeamList();
        $this->assign('teamList', $teamList);

        //查询所有公司
        $user = \app\admin\model\Admin::getMyInfo();
        $orgList = self::ORG;
        if ($user['org']) {
            $orgList = $this->getOrg($user['org']);
        }
        $this->assign('orgList', $orgList);

        //查询所有客户来源（历史查询：包含启用与已停用来源，停用项标“（已停用）”）
        $sourceList = $this->getHistorySourceFilterOptions();
        $this->assign('sourceList', $sourceList);
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assignOrderDeleteCapabilities();
        return $this->fetch();
    }


    //（我的订单）列表
    public function personindex()
    {

        if (request()->isPost()) {
            $params = Request::param();
            if (!isset($params['keyword'])) {
                $params['keyword'] = [];
            }
            $params['keyword']['timebucket'] = 'month';
            Request::merge($params);
            return $this->personClientSearch();
            // $key = input('post.key');
            // $page = input('page') ? input('page') : 1;
            // $pageSize = input('limit') ? input('limit') : config('pageSize');
            // $list = db('crm_client_order')
            //     ->where(['pr_user' => Session::get('username')])
            //     ->order('create_time desc')
            //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
            //     ->toArray();
            // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
        }
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('sourceList', $this->getHistorySourceFilterOptions());
        $this->assignOrderDeleteCapabilities();
        return $this->fetch();
    }

        //（订单草稿）列表
        public function draftindex()
        {
    
            if (request()->isPost()) {
                $params = Request::param();
                if (!isset($params['keyword'])) {
                    $params['keyword'] = [];
                }
                // 只有未选择时间时才默认「本月」，否则使用表单提交的 timebucket
                if (!isset($params['keyword']['timebucket']) || $params['keyword']['timebucket'] === '') {
                    $params['keyword']['timebucket'] = 'month';
                }
                Request::merge($params);
                return $this->draftClientSearch();
                // $key = input('post.key');
                // $page = input('page') ? input('page') : 1;
                // $pageSize = input('limit') ? input('limit') : config('pageSize');
                // $list = db('crm_client_order')
                //     ->where(['pr_user' => Session::get('username')])
                //     ->order('create_time desc')
                //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
                //     ->toArray();
                // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
            }
            $this->assign('customer_type', self::CUSTOMER_TYPE);
            $this->assign('sourceList', $this->getHistorySourceFilterOptions());
            $this->assignOrderDeleteCapabilities();
            return $this->fetch();
        }


    // 协同人订单页面入口（新增）
    public function collabIndex()
    {
        if (request()->isPost()) {
            return $this->collabSearch();
        }
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('sourceList', $this->getHistorySourceFilterOptions());
        $this->assignOrderDeleteCapabilities();
        return $this->fetch('order/collabindex');
    }

    // 协同人订单搜索接口（新增，返回 JSON）
    public function collabSearch()
    {
        $params = Request::param();
        if (!isset($params['keyword'])) {
            $params['keyword'] = [];
        }
        // 如果前端没有传 timebucket，默认使用本月
        if (!isset($params['keyword']['timebucket']) || empty($params['keyword']['timebucket'])) {
            $params['keyword']['timebucket'] = 'month';
        }
        Request::merge($params);
        return $this->collaboratorClientSearch();
    }

    //（待审核订单）列表
    public function pendingindex()
    {

        if (request()->isPost()) {
            $params = Request::param();
            if (!isset($params['keyword']) || !is_array($params['keyword'])) {
                $params['keyword'] = [];
            }
            Request::merge($params);
            return $this->pendingClientSearch();
            // $key = input('post.key');
            // $page = input('page') ? input('page') : 1;
            // $pageSize = input('limit') ? input('limit') : config('pageSize');
            // $list = db('crm_client_order')
            //     ->where(['pr_user' => Session::get('username')])
            //     ->order('create_time desc')
            //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
            //     ->toArray();
            // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
        }
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('sourceList', $this->getHistorySourceFilterOptions());
        return $this->fetch();
    }
    
    
    //（审核失败订单）列表
    public function failedindex()
    {

        if (request()->isPost()) {
            return $this->failedClientSearch();
            // $key = input('post.key');
            // $page = input('page') ? input('page') : 1;
            // $pageSize = input('limit') ? input('limit') : config('pageSize');
            // $list = db('crm_client_order')
            //     ->where(['pr_user' => Session::get('username')])
            //     ->order('create_time desc')
            //     ->paginate(array('list_rows' => $pageSize, 'page' => $page))
            //     ->toArray();
            // return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
        }
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('sourceList', $this->getHistorySourceFilterOptions());
        $this->assignOrderDeleteCapabilities();
        return $this->fetch();
    }
    
    

    // 新建订单第3版
    public function add()
    {
        if (request()->isPost()) {
            // ✅新增：区分“提交保存 / 保存草稿”
            $saveType = Request::param('save_type', 'submit');
            $isDraft = ($saveType === 'draft');
            $submitLockKey = '';

            // 严格区分“未指定草稿新建”与“显式指定草稿转正”，拒绝非空非法 draft_id
            $allAddParams = Request::param();
            $hasDraftIdParam = is_array($allAddParams) && array_key_exists('draft_id', $allAddParams);
            $rawDraftIdParam = $hasDraftIdParam ? $allAddParams['draft_id'] : null;
            $draftParamParsed = OrderRecycleService::parseDraftIdParam($rawDraftIdParam, $hasDraftIdParam);
            if (!$isDraft && empty($draftParamParsed['ok'])) {
                return json(['code' => -200, 'msg' => (string)$draftParamParsed['msg']]);
            }
            $hasExplicitDraftId = !$isDraft && !empty($draftParamParsed['explicit']);
            $explicitDraftId = $hasExplicitDraftId ? (int)$draftParamParsed['draft_id'] : 0;

            $adminInfo = \app\admin\model\Admin::getMyInfo();
            $canManageAllOrders = OrderService::canManageAllOrders($adminInfo);

            // ====== 联系方式统一清洗与校验 ======
            $rawContact = Request::param('contact', '');
            $cleanContact = OrderService::normalizeContact($rawContact);
            if (
                !$isDraft
                && (
                    !ctype_digit($cleanContact)
                    || strlen($cleanContact) != 11
                )
            ) {
                return json(['code' => 0, 'msg' => '请输入11位纯数字联系方式']);
            }

            // ====== 验证客户是否属于当前用户或协同人 ======
            $contact = $cleanContact;
            $leadsId = null; // 保存客户ID，用于后续更新成交状态
            $custinfo = null; // 保存客户信息，用于后续填充cname等字段
            if (!empty($contact)) {
                $currentUsername = Session::get('username');
                $currentAdminId = Session::get('aid');
                
                // 查找客户信息
                $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $contact)->find();
                
                if ($coninfo) {
                    $custinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
                    if ($custinfo) {
                        $leadsId = $custinfo['id']; // 保存客户ID
                        $isMyCustomer = ($custinfo['pr_user'] == $currentUsername);
                        
                        // 检查是否是协同人客户
                        $isCollaboratorCustomer = false;
                        if (!empty($custinfo['joint_person'])) {
                            $jp = $custinfo['joint_person'];
                            $jointPersonIds = [];
                            if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                                $tmp = json_decode($jp, true);
                                if (is_array($tmp)) {
                                    $jointPersonIds = $tmp;
                                }
                            } else {
                                $jointPersonIds = array_values(array_filter(explode(',', $jp)));
                            }
                            if (in_array($currentAdminId, $jointPersonIds)) {
                                $isCollaboratorCustomer = true;
                            }
                        }
                        
                        // 如果客户既不是我的客户，也不是协同人客户，则不允许添加订单
                        if (!$canManageAllOrders && !$isMyCustomer && !$isCollaboratorCustomer) {
                            return fail('该客户不属于您的客户或协同人客户，无法添加订单');
                        }

                        // 订单正式提交前：客户电话职位身份必须完整（后端兜底）
                        if (!$isDraft) {
                            $checkResult = OrderService::checkClientPhonePositionTitleComplete($leadsId);
                            if (!$checkResult['ok']) {
                                return json(['code' => 0, 'msg' => '客户电话职位身份未完善']);
                            }
                        }
                    }
                }
            }
            
            // ====== 读取主表字段 ======
            $data = [];
            $data['contact']          = $cleanContact;        // 客户联系方式（已清洗）
            $data['cname']            = Request::param('cname', '');       // 客户名称

            // 服务端优先从可信客户记录取得原始客户名称，防止脱敏展示名或篡改参数入库
            $trustedCustForName = $custinfo;
            if ((empty($trustedCustForName) || empty($trustedCustForName['kh_name'])) && !empty($contact)) {
                $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $contact)->find();
                if ($coninfo && !empty($coninfo['leads_id'])) {
                    $tempCustinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
                    if ($tempCustinfo && !empty($tempCustinfo['kh_name'])) {
                        $trustedCustForName = $tempCustinfo;
                    }
                }
            }
            if ($trustedCustForName && !empty($trustedCustForName['kh_name'])) {
                $data['cname'] = (string)$trustedCustForName['kh_name'];
            }
            
            // 如果cname仍然为空，返回错误
            if (empty($data['cname'])) {
                // 草稿：允许不完整（但前端已做弱校验 contact/cname 至少一个）
                if (!$isDraft) {
                    return json(['code' => -200, 'msg' => '客户名称不能为空，请先输入联系方式并验证客户信息']);
                }
                $data['cname'] = '';
            }
            
            // 用户属性：0=公司，1=个人
            $data['customer_type_flag'] = Request::param('customer_type_flag', 0);
            $data['customer_type_flag'] = in_array($data['customer_type_flag'], ['0', '1']) ? (int)$data['customer_type_flag'] : 0;
            
            // 客户公司：如果是公司（0）则必填，如果是个人（1）则可以为空
            $clientCompany = Request::param('client_company', '');
            if ($data['customer_type_flag'] == 0) {
                $clientCompany = trim($clientCompany);
                // 公司类型：提交保存保持强校验；草稿允许为空/不校验格式
                if (!$isDraft) {
                    if ($clientCompany === '') {
                        return json(['code' => 0, 'msg' => '客户公司名称不能为空']);
                    }
                    // 校验：允许中文 + 中文括号（），且不少于2个字符
                    if (!preg_match('/^[\x{4e00}-\x{9fa5}（）]{2,}$/u', $clientCompany)) {
                        return json(['code' => 0, 'msg' => '客户公司名称只能填写中文（可包含中文括号），且不少于2个字']);
                    }
                }
                $data['client_company'] = $clientCompany; // 草稿可为空
            } else {
                // 个人类型，客户公司可以为空
                $data['client_company'] = '';
            }
            
            $data['province']         = Request::param('province', '');  // 省份
            $data['city']             = Request::param('city', '');       // 城市
            $data['country']          = Request::param('country');        // 发货地址
            $data['customer_type']    = Request::param('customer_type');  // 公司类别
            // 正式提交 / 草稿转正式：按新规则校验客户类别与公司类别组合；普通草稿保持宽松
            if (!$isDraft) {
                $typeComboMsg = $this->validateCustomerTypeCombination($data['customer_type_flag'], $data['customer_type']);
                if ($typeComboMsg !== '') {
                    return json(['code' => -200, 'msg' => $typeComboMsg]);
                }
            }
            $data['source']           = Request::param('source');         // 询盘来源（运营渠道，存储为文字）
            // 强制覆盖 pr_user 为当前登录人，无论前端传什么值
            $data['pr_user']          = Session::get('username');
            $data['pr_user_id']       = (int)Session::get('aid');
            $data['oper_user']        = Request::param('oper_user');      // 运营人员
            $data['bank_account']     = Request::param('bank_account');   // 收款账户 ID
            // 【收款账户快照模式】根据 bank_account ID 查询账户名称并写入快照字段
            if (!empty($data['bank_account'])) {
                $data['bank_account_name'] = $this->resolveBankAccountName($data['bank_account']);
            } else {
                $data['bank_account_name'] = '';  // 如果为空，快照字段也置空
            }
            // ✅审核状态：草稿=0，提交=1（待审核）
            $data['check_status']     = $isDraft ? 0 : 1;

            // 处理运营端口：优先识别端口ID并反查名称；查不到时按名称兜底
            $sourcePortInput = trim((string)Request::param('source_port', ''));
            $sourcePortName = '';
            $data['source_port'] = '';
            if ($sourcePortInput !== '') {
                $isNumericId = ctype_digit($sourcePortInput) || (is_numeric($sourcePortInput) && (int)$sourcePortInput > 0);
                if ($isNumericId) {
                    $portInfo = Db::name('crm_inquiry_port')->where('id', (int)$sourcePortInput)->field('id, port_name')->find();
                    if (!empty($portInfo['port_name'])) {
                        $sourcePortName = trim((string)$portInfo['port_name']);
                    }
                }
                if ($sourcePortName === '') {
                    $sourcePortName = mb_substr($sourcePortInput, 0, 100, 'UTF-8');
                }
                $data['source_port'] = $sourcePortName;
            }

            // 返单强规则（仅正式提交校验，草稿不拦截）
            if (!$isDraft) {
                $returnRuleCheck = OrderService::validateReturnOrderSelection(
                    $data['contact'],
                    $data['source'],
                    $sourcePortInput,
                    0,
                    $sourcePortName
                );
                if (empty($returnRuleCheck['ok'])) {
                    $this->redisUnLock();
                    return json([
                        'code' => 0,
                        'msg' => (string)($returnRuleCheck['message'] ?? '该客户已有审核通过订单，本次订单必须选择返单来源和对应返单运营端口，请勿选择非返单来源。'),
                    ]);
                }

                // 返单订单必须存在历史成交依据（后台强拦截，不允许绕过前端提醒直接提交）
                $historyCheck = $this->checkReturnOrderHistoryRequired($data['contact'], $data['source'], 0);
                if (empty($historyCheck['pass'])) {
                    $this->redisUnLock();
                    return json([
                        'code' => 0,
                        'msg' => (string)($historyCheck['msg'] ?? '当前订单来源为返单，但系统未找到历史成交记录，请先补录历史订单后再提交。'),
                    ]);
                }
            }
            // 最终入库前以后端规则统一修正 source / order_type
            $data = OrderService::applyOrderTypeByReturnRule($data, 0);
            // 强制覆盖 team_name 为当前登录人的团队名称
            $currentUsername = Session::get('username');
            $loginTeamName = '';
            // 从 admin 表读取登录人的团队名称
            $adminInfo = Db::name('admin')->where('username', $currentUsername)->field('team_name')->find();
            if ($adminInfo && !empty($adminInfo['team_name'])) {
                $loginTeamName = $adminInfo['team_name'];
            } else {
                // fallback: 如果查不到，尝试从 session 获取
                $loginTeamName = Session::get('team_name') ?: '';
            }
            $data['team_name']        = $loginTeamName;  // 强制使用登录人团队名称
            $data['at_user']          = Session::get('username');         // 创建人
            $data['at_user_id']       = (int)Session::get('aid');
            // 成交时间：提交必填；草稿允许为空（写 NULL，避免 datetime 插入 '' 报错）
            $orderTime = trim((string)Request::param('order_time', ''));

            if ($isDraft) {
                // 草稿：允许不填，空则写 NULL
                $data['order_time'] = ($orderTime === '') ? null : $orderTime;
            } else {
                // 提交：必须填写
                if ($orderTime === '') {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => '成交时间不能为空']);
                }
                // 可选：格式校验（yyyy-MM-dd HH:mm:ss）
                if (!preg_match('/^\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}$/', $orderTime)) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => '成交时间格式不正确，请选择正确的日期时间']);
                }
                $data['order_time'] = $orderTime;
            }
            $data['shipping_cost']    = Request::param('shipping_cost');  // 估算运费
            // 票种性质（普票、专票、不开票）- 验证并保存
            $invoiceType = Request::param('invoice_type', '');
            if (in_array($invoiceType, ['普票', '专票', '不开票'])) {
                $data['invoice_type'] = $invoiceType;
            } else {
                $data['invoice_type'] = ''; // 如果值不正确，设为空
            }
            $data['invoice_amount']   = Request::param('invoice_amount'); // 开票金额
            $data['tax_amount']       = Request::param('tax_amount');     // 税费金额
            $data['debugging_cost']   = Request::param('debugging_cost'); // 调试费
            $data['sales_commission'] = Request::param('sales_commission'); // 佣金
            $data['split_remarks']    = Request::param('split_remarks');  // 分成备注
            $data['amount_received']  = Request::param('amount_received'); // 已收款金额
            //$data['remark']           = Request::param('remark');         // 备注
            
            // ====== 后端统一重算利润（禁止使用前端传入 profit / margin_rate）======
            // 口径：purchase_price = 【进价合计】（整行，非单价），详见 OrderService::recalculateOrderProfit 注释
            // 这里只准备 params，供下方 buildOrderSaveData 与凭证校验复用
            $profitCalcParams = [
                'qty' => Request::param('qty/a'),
                'unit_price' => Request::param('unit_price/a'),
                'purchase_price' => Request::param('purchase_price/a'),
                'shipping_cost' => $data['shipping_cost'],
                'tax_amount' => $data['tax_amount'],
                'debugging_cost' => $data['debugging_cost'],
                'sales_commission' => $data['sales_commission'],
            ];

            // ✅草稿：可不传凭证；正式提交必须通过统一凭证校验
            // 合同附件：草稿允许为空但仍可写入；正式提交按利润>=3000 强制校验
            $contractAttachPendingList = [];
            $contractExistingOrder = [];
            $contractOrderIdHint = 0;
            $draftIdForContract = (!empty($draftParamParsed['ok']) && !empty($draftParamParsed['explicit']))
                ? (int)$draftParamParsed['draft_id']
                : 0;
            if ($draftIdForContract > 0) {
                $draftRowForContract = Db::name('crm_client_order')->where('id', $draftIdForContract)->where('is_deleted', 0)->find();
                if ($draftRowForContract && OrderRecycleService::classifyOrderForDelete($draftRowForContract) === OrderRecycleService::CLASS_TRUE_DRAFT) {
                    $uname = Session::get('username') ?? '';
                    if ($uname && ($draftRowForContract['at_user'] === $uname || $draftRowForContract['pr_user'] === $uname)) {
                        $contractExistingOrder = $draftRowForContract;
                        $contractOrderIdHint = $draftIdForContract;
                    }
                }
            }
            if ($isDraft) {
                $data['wechat_receipt_image'] = '';
                $data['inquiry_assign_image'] = '';
                // 与两类凭证草稿清空策略不同：合同附件按提交值写入（不校验必填），避免首次草稿丢失已传文件
                $contractResolve = $this->resolveContractAttachmentsForSave($profitCalcParams, $contractExistingOrder, false, $contractOrderIdHint);
                if (empty($contractResolve['ok'])) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => $contractResolve['message']]);
                }
                if (!empty($contractResolve['should_write'])) {
                    $data['contract_attachments'] = $contractResolve['encoded'];
                    $contractAttachPendingList = $contractResolve['list'];
                }
            } else {
                $MAX_WECHAT_RECEIPT_IMAGES = 10;
                $MAX_INQUIRY_ASSIGN_IMAGES = 10;

                $wechatReceiptRaw = Request::param('wechat_receipt_image', '');
                $wechatReceiptParsed = OrderService::parseImageList($wechatReceiptRaw);
                if (count($wechatReceiptParsed) > $MAX_WECHAT_RECEIPT_IMAGES) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => '微信沟通凭证图片数量不能超过 ' . $MAX_WECHAT_RECEIPT_IMAGES . ' 张']);
                }
                $wechatReceiptUrls = OrderService::normalizeVoucherImages($wechatReceiptParsed, $MAX_WECHAT_RECEIPT_IMAGES);

                $inquiryAssignRaw = Request::param('inquiry_assign_image', '');
                $inquiryAssignParsed = OrderService::parseImageList($inquiryAssignRaw);
                if (count($inquiryAssignParsed) > $MAX_INQUIRY_ASSIGN_IMAGES) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => '询盘来源凭证图片数量不能超过 ' . $MAX_INQUIRY_ASSIGN_IMAGES . ' 张']);
                }
                $inquiryAssignUrls = OrderService::normalizeVoucherImages($inquiryAssignParsed, $MAX_INQUIRY_ASSIGN_IMAGES);

                $voucherValidationParams = $profitCalcParams;
                $voucherValidationParams['wechat_receipt_image'] = $wechatReceiptRaw;
                $voucherValidationParams['inquiry_assign_image'] = $inquiryAssignRaw;
                $mustReturn = !empty($returnRuleCheck['rule']['must_return']);
                $voucherValidation = OrderService::validateVoucherRequirement($voucherValidationParams, [], $mustReturn);
                if (empty($voucherValidation['ok'])) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => $voucherValidation['message']]);
                }

                $data['wechat_receipt_image'] = json_encode($wechatReceiptUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
                $data['inquiry_assign_image'] = json_encode($inquiryAssignUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);

                $contractResolve = $this->resolveContractAttachmentsForSave($profitCalcParams, $contractExistingOrder, true, $contractOrderIdHint);
                if (empty($contractResolve['ok'])) {
                    $this->redisUnLock();
                    return json(['code' => 0, 'msg' => $contractResolve['message']]);
                }
                // 正式提交：始终写入解析后的最终列表（可为空 JSON→null），保证与校验一致
                $data['contract_attachments'] = $contractResolve['encoded'];
                $contractAttachPendingList = $contractResolve['list'];
            }
            $managerIds   = Request::param('product_manager/a'); // ★ 产品经理（管理员）ID 数组
            // ✅文本状态（如表里有 status 字段则同步）
            $data['status']           = $isDraft ? '草稿' : '待审核';
            $data['create_time']      = date("Y-m-d H:i:s");
            $data['order_no']         = date("YmdHis") . rand(1000, 9999);


            // 3) 解析并写入协同人（joint_person），兼容数组/JSON/逗号分隔，但仅允许 0/1 人
            $jpRaw = Request::param('joint_person');
            $jpIds = [];
            if (is_array($jpRaw)) {
                $jpIds = $jpRaw;
            } else if (is_string($jpRaw)) {
                $jpRaw = trim($jpRaw);
                if ($jpRaw !== '') {
                    if ($jpRaw[0] === '[') {
                        $tmp = json_decode($jpRaw, true);
                        if (is_array($tmp)) $jpIds = $tmp;
                    } else {
                        $jpIds = explode(',', $jpRaw);
                    }
                }
            }
            // 仅保留数字、去空去重
            $jpIds = array_values(array_unique(array_filter(array_map(function ($v) {
                return preg_replace('/\D/', '', (string)$v);
            }, $jpIds), function ($v) {
                return $v !== '';
            })));

            if (count($jpIds) > 1) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '一个订单只能选择一个协同人']);
            }
            $singleJointPerson = $jpIds[0] ?? '';
            $data['joint_person'] = $singleJointPerson;

            $allowedRates = [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
            $ownerRateRaw = Request::param('owner_profit_rate', 100);
            $collaboratorRateRaw = Request::param('collaborator_profit_rate', 0);

            $ownerRateText = trim(str_replace('%', '', (string)$ownerRateRaw));
            $collaboratorRateText = trim(str_replace('%', '', (string)$collaboratorRateRaw));
            if (!is_numeric($ownerRateText) || !is_numeric($collaboratorRateText)) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '利润占比只能按10%递增选择']);
            }
            $ownerRateFloat = (float)$ownerRateText;
            $collaboratorRateFloat = (float)$collaboratorRateText;
            if (abs($ownerRateFloat - round($ownerRateFloat)) > 0.000001 || abs($collaboratorRateFloat - round($collaboratorRateFloat)) > 0.000001) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '利润占比只能按10%递增选择']);
            }
            $ownerRate = (int)round($ownerRateFloat);
            $collaboratorRate = (int)round($collaboratorRateFloat);

            if (!in_array($ownerRate, $allowedRates, true) || !in_array($collaboratorRate, $allowedRates, true)) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '利润占比只能按10%递增选择']);
            }
            if ($singleJointPerson !== '' && $collaboratorRate < 10) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '您已经选择了协同人，请给协同人至少10%以上的占比。']);
            }
            if (($ownerRate + $collaboratorRate) !== 100) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '负责人占比和协同人占比之和必须等于100%。']);
            }
            if ($singleJointPerson === '' && ($ownerRate !== 100 || $collaboratorRate !== 0)) {
                $this->redisUnLock();
                return json(['code' => 0, 'msg' => '未选择协同人时，负责人占比必须为100%，协同人占比必须为0%']);
            }

            $data['owner_profit_rate'] = number_format($ownerRate, 2, '.', '');
            $data['collaborator_profit_rate'] = number_format($collaboratorRate, 2, '.', '');



            // ====== 明细字段（注意：product_name[] 现在是【产品ID】）======
            $productIds     = Request::param('product_name/a'); // <-- 产品ID数组
            $specModels     = Request::param('spec_model/a');
            $units          = Request::param('unit/a');
            $qtys           = Request::param('qty/a');
            $unitPrices     = Request::param('unit_price/a');
            $totalPrices    = Request::param('total_price/a');
            $purchasePrices = Request::param('purchase_price/a');
            $subProfits     = Request::param('sub_profit/a');
            $itemRemarks    = Request::param('item_remark/a');

            // 汇总要查询的产品ID
            $idArr = [];
            if (!empty($productIds) && is_array($productIds)) {
                foreach ($productIds as $pid) {
                    $pid = (int)$pid;
                    if ($pid > 0) $idArr[] = $pid;
                }
                $idArr = array_values(array_unique($idArr));
            }

            // 【订单快照改造】批量查询产品信息，构建产品名称、供应商ID、供应商名称的映射
            // 注意：这里不过滤 status，因为历史订单可能引用已删除的产品，需要保留产品名称
            $prodMap = [];      // product_id => product_name
            $supIdMap = [];     // product_id => category_id (供应商ID)
            $supNameMap = [];   // product_id => category_name (供应商名称)
            if (!empty($idArr)) {
                $rows = Db::name('crm_products')->alias('p')
                    ->leftJoin('crm_product_category c', 'p.category_id = c.id')
                    ->where('p.id', 'in', $idArr)
                    ->field('p.id, p.product_name, p.category_id, c.category_name')
                    ->select();
                foreach ($rows as $r) {
                    $prodMap[$r['id']] = $r['product_name'];
                    $supIdMap[$r['id']] = $r['category_id'] ?? 0;
                    $supNameMap[$r['id']] = $r['category_name'] ?? '';
                }
                
                // 【兼容校验】如果某些产品ID查询不到（异常/被删/数据脏），直接返回错误
                $missingPids = [];
                foreach ($idArr as $pid) {
                    if (!isset($prodMap[$pid])) {
                        $missingPids[] = $pid;
                    }
                }
                if (!empty($missingPids)) {
                    if (!$isDraft) {
                        $this->redisUnLock();
                        return json(['code' => -200, 'msg' => '产品ID ' . implode(', ', $missingPids) . ' 不存在或已删除，无法保存']);
                    }
                }
            }

            // 统一由 Service 构造明细行 + 主表金额（唯一口径，杜绝 Controller 自己再算一遍）
            $saveBundle = OrderService::buildOrderSaveData(
                [
                    'product_ids'      => $productIds,
                    'manager_ids'      => $managerIds,
                    'spec_models'      => $specModels,
                    'units'            => $units,
                    'qty'              => $qtys,
                    'unit_price'       => $unitPrices,
                    'purchase_price'   => $purchasePrices,
                    'item_remarks'     => $itemRemarks,
                    'shipping_cost'    => $data['shipping_cost'],
                    'tax_amount'       => $data['tax_amount'],
                    'debugging_cost'   => $data['debugging_cost'],
                    'sales_commission' => $data['sales_commission'],
                ],
                $prodMap,
                $supIdMap,
                $supNameMap,
                0 // 主表 insert 后再回填 order_id
            );
            $itemsData = $saveBundle['items'];

            // ★ 防御性补丁：无论 $data 之前从哪里取过值，在落库前强制剥掉
            // profit / margin_rate / money，杜绝前端 / 其他开发者后续改动带入污染值。
            unset($data['profit'], $data['margin_rate'], $data['money']);

            // 主表金额字段一律以 Service 计算结果为准（禁止信任前端 profit / margin_rate / money）
            $data['money']       = $saveBundle['money'];
            $data['profit']      = $saveBundle['profit'];
            $data['margin_rate'] = $saveBundle['margin_rate'];

            // 主表 product_name（存第一个产品名称，非ID）
            if ($saveBundle['product_name_summary'] !== '') {
                $data['product_name'] = $saveBundle['product_name_summary'];
            }

            // ===== 防重复提交：BEGIN =====
            if (!$isDraft) {
                $lockResult = OrderService::acquireSubmitLock([
                    'aid' => Session::get('aid'),
                    'username' => Session::get('username'),
                    'contact' => $data['contact'] ?? '',
                    'money' => $data['money'] ?? 0,
                    'profit' => $data['profit'] ?? 0,
                    'source' => $data['source'] ?? '',
                    'source_port' => $data['source_port'] ?? '',
                    'order_time' => $data['order_time'] ?? '',
                    'product_name' => is_array($productIds) ? $productIds : [],
                    'qty' => is_array($qtys) ? $qtys : [],
                    'unit_price' => is_array($unitPrices) ? $unitPrices : [],
                    'purchase_price' => is_array($purchasePrices) ? $purchasePrices : [],
                    'product_manager' => is_array($managerIds) ? $managerIds : [],
                ], 8);
                if (empty($lockResult['ok'])) {
                    return json(['code' => 1, 'msg' => '请勿重复提交，订单正在处理中']);
                }
                $submitLockKey = (string)($lockResult['key'] ?? '');
            }
            // ===== 防重复提交：END =====

            // 开启事务，插入订单主表和明细表
            Db::startTrans();
            try {
                $orderId = null;
                // ====== 提交保存时：草稿转正（锁内复核真正草稿且未软删，再 update） ======
                if (!$isDraft) {
                    $draftId = $hasExplicitDraftId ? $explicitDraftId : 0;
                    $draftOrder = null;
                    // 优先A：用户显式指定 draft_id，在事务内加行锁严格校验；任一校验失败直接中止，绝不回退匹配其他草稿或新建订单
                    if ($hasExplicitDraftId && $draftId > 0) {
                        $lockedDraft = Db::name('crm_client_order')
                            ->where('id', $draftId)
                            ->lock(true)
                            ->find();
                        if (empty($lockedDraft)) {
                            throw new \Exception('指定的草稿不存在或已被删除，无法转正提交');
                        }
                        $pr_user = Session::get('username') ?? '';
                        if ($pr_user === '' || ($lockedDraft['at_user'] !== $pr_user && $lockedDraft['pr_user'] !== $pr_user)) {
                            throw new \Exception('您无权限操作该草稿，无法转正提交');
                        }
                        $draftClass = OrderRecycleService::classifyOrderForDelete($lockedDraft);
                        if ($draftClass !== OrderRecycleService::CLASS_TRUE_DRAFT) {
                            if ($draftClass === OrderRecycleService::CLASS_ALREADY_DELETED) {
                                throw new \Exception('该订单已移入订单回收，无法作为草稿转正提交');
                            }
                            if ($draftClass === OrderRecycleService::CLASS_PENDING) {
                                throw new \Exception('该草稿已提交审核，请勿重复提交');
                            }
                            if ($draftClass === OrderRecycleService::CLASS_APPROVED) {
                                throw new \Exception('该订单已审核通过，无法作为草稿转正提交');
                            }
                            if ($draftClass === OrderRecycleService::CLASS_TRUE_FAILED) {
                                throw new \Exception('该订单已非草稿状态，无法转正提交');
                            }
                            throw new \Exception('该草稿状态异常，已拒绝转正提交，请联系管理员核查');
                        }
                        $draftOrder = $lockedDraft;
                    }
                    // 兜底B：用户未指定 draft_id（未传/空/0），保留按 contact 匹配当前用户最新草稿并在事务内加行锁复核
                    if (!$hasExplicitDraftId && !$draftOrder) {
                        $username = Session::get('username') ?? '';
                        $contactNorm = OrderService::normalizeContact(Request::param('contact', ''));
                        if ($username !== '' && $contactNorm !== '') {
                            $drafts = Db::name('crm_client_order')
                                ->where('check_status', 0)
                                ->where('is_deleted', 0)
                                ->where(function ($q) use ($username) {
                                    $q->where('at_user', $username)->whereOr('pr_user', $username);
                                })
                                ->orderRaw('COALESCE(ut_time, create_time) DESC')
                                ->order('id', 'DESC')
                                ->select();
                            foreach ($drafts as $d) {
                                $dContact = trim((string)($d['contact'] ?? ''));
                                $dNorm = OrderService::normalizeContact($dContact);
                                if ($dNorm === $contactNorm) {
                                    $candidateDraftId = (int)$d['id'];
                                    $lockedCandidate = Db::name('crm_client_order')
                                        ->where('id', $candidateDraftId)
                                        ->where('check_status', 0)
                                        ->where('is_deleted', 0)
                                        ->lock(true)
                                        ->find();
                                    if ($lockedCandidate && OrderRecycleService::classifyOrderForDelete($lockedCandidate) === OrderRecycleService::CLASS_TRUE_DRAFT) {
                                        $draftOrder = $lockedCandidate;
                                        $draftId = $candidateDraftId;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    if ($draftOrder && $draftId > 0) {
                        // 草稿转正：条件 update 主表（check_status=0 AND is_deleted=0），再重建明细表
                        unset($data['create_time']);
                        $data['check_status'] = 1;
                        $data['status'] = '待审核';
                        $data['ut_time'] = date('Y-m-d H:i:s');
                        $draftUpdateAffected = Db::name('crm_client_order')
                            ->where('id', $draftId)
                            ->where('check_status', 0)
                            ->where('is_deleted', 0)
                            ->update($data);
                        if ($draftUpdateAffected === false || (int)$draftUpdateAffected < 1) {
                            throw new \Exception('草稿状态已变化或已删除，请刷新页面后重试');
                        }
                        Db::name('crm_order_item')->where('order_id', $draftId)->delete();
                        if (!empty($itemsData)) {
                            foreach ($itemsData as &$item) {
                                $item['order_id'] = $draftId;
                            }
                            unset($item);
                            $res = Db::name('crm_order_item')->insertAll($itemsData);
                            if ($res === false || $res != count($itemsData)) {
                                throw new \Exception('订单明细插入失败');
                            }
                        }
                        if (!empty($leadsId)) {
                            Db::name('crm_leads')->where('id', $leadsId)->update(['issuccess' => 1]);
                        }
                        if (!empty($contractAttachPendingList)) {
                            $this->bindContractAttachmentsAfterInsert($draftId, $contractAttachPendingList);
                        }
                        Db::commit();
                        // DB 成功后再删 tmp / 清 Session（文件系统无法回滚）
                        if (!empty($contractAttachPendingList)) {
                            try {
                                OrderContractAttachmentService::cleanupTempSources($contractAttachPendingList, $draftId);
                            } catch (\Exception $cleanupEx) {
                                // 订单已提交；清理失败只保留 tmp，不影响本次成功结果
                            }
                        }
                        return json(['code' => 0, 'msg' => '添加成功！', 'data' => ['id' => $draftId, 'from_draft' => 1]]);
                    }
                }

                // ====== 原有逻辑：insert 新订单（草稿保存 or 非草稿恢复的正常提交）======
                $orderId = Db::name('crm_client_order')->insertGetId($data);
                if (!$orderId) {
                    throw new \Exception('主订单插入失败');
                }
                if (!empty($contractAttachPendingList)) {
                    $this->bindContractAttachmentsAfterInsert($orderId, $contractAttachPendingList);
                }
                // 插入明细行
                if (!empty($itemsData)) {
                    // 回填每个明细的 order_id
                    foreach ($itemsData as &$item) {
                        $item['order_id'] = $orderId;
                    }
                    unset($item);
                    $res = Db::name('crm_order_item')->insertAll($itemsData);
                    if ($res === false || $res != count($itemsData)) {
                        throw new \Exception('订单明细插入失败');
                    }
                }
                
                // 订单添加成功后，更新客户的成交状态为已成交
                if (!$isDraft && !empty($leadsId)) {
                    // 更新客户的成交状态为已成交
                    Db::name('crm_leads')->where('id', $leadsId)->update(['issuccess' => 1]);
                }
                
                Db::commit();
                if (!empty($contractAttachPendingList)) {
                    try {
                        OrderContractAttachmentService::cleanupTempSources($contractAttachPendingList, (int)$orderId);
                    } catch (\Exception $cleanupEx) {
                        // 订单已提交；清理失败只保留 tmp，不影响本次成功结果
                    }
                }
                if ($isDraft) {
                    return json(['code' => 0, 'msg' => '草稿保存成功', 'draft_id' => $orderId, 'data' => ['id' => $orderId]]);
                }
                return json(['code' => 0, 'msg' => '添加成功！']);
            } catch (\Exception $e) {
                Db::rollback();
                // ===== 防重复提交：BEGIN =====
                if (!$isDraft && $submitLockKey !== '') {
                    OrderService::releaseSubmitLock($submitLockKey);
                }
                // ===== 防重复提交：END =====
                // 注意：若已 copy 出正式文件，DB 回滚不会撤销文件；tmp+Session 仍保留，允许安全重试
                return json(['code' => -200, 'msg' => '添加失败！' . $e->getMessage()]);
            }
        }

        // ====== GET：渲染页面下拉等 ======

        // 团队/来源/客户性质/运营
        $teamList = $this->getTeamList();
        $this->assign('teamList', $teamList);

        // 从 crm_inquiry 表获取询盘来源列表（客户渠道）
        $currentAdmin = \app\admin\model\Admin::getMyInfo();
        $inquiryWhere = [];
        if ($currentAdmin['org'] && strpos($currentAdmin['org'], 'admin') === false) {
            $inquiryWhere[] = $this->getOrgWhere($currentAdmin['org']);
        }
        // 只获取启用状态的询盘来源（status = 0）
        $inquiryQuery = Db::name('crm_inquiry');
        if (!empty($inquiryWhere)) {
            $inquiryQuery->where($inquiryWhere);
        }
        $inquiryList = $inquiryQuery
            ->where('status', '=', 0)
            ->field('id, inquiry_name')
            ->order('inquiry_name', 'asc')
            ->select();
        
        // 获取询盘来源名称列表（用于下拉框）
        $sourceList = array_column($inquiryList, 'inquiry_name');
        $this->assign('sourceList', $sourceList);

        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('personalCustomerTypes', self::CUSTOMER_TYPE_PERSONAL);
        $this->assign('companyCustomerTypes', self::CUSTOMER_TYPE_COMPANY);

        $userlist = Db::name('admin')->where('group_id', '<>', 1)->field('admin_id,username')->select();
        // 【收款账户快照模式】只显示未删除的账户（is_deleted=0）
        $accountList = Db::name('crm_receive_account')->where('is_deleted', 0)->field('id, account')->select();
        //var_dump($bankaccount);
        $this->assign('userlist', $userlist);
        $this->assign('accountList', $accountList);
        $this->assign('username', Session::get('username'));
        $this->assign('team_name', Session::get('team_name'));

        $yyData = $this->getYyList();
        $operUserList = $yyData['_yyList'];
        $this->assign('operUserList', $operUserList);
        $this->assign('yyList', json_encode($yyData['yyList'], JSON_UNESCAPED_UNICODE));

        // 从 crm_inquiry_port 表获取端口列表，按询盘来源（inquiry_id）分组
        $shopList = [];
        foreach ($inquiryList as $inquiry) {
            $inquiryName = $inquiry['inquiry_name'];
            $inquiryId = $inquiry['id'];
            
            // 查询该询盘来源对应的所有端口
            $ports = Db::name('crm_inquiry_port')
                ->where('inquiry_id', $inquiryId)
                ->where('status', '=', 0) // 只获取启用状态的端口
                ->field('id, port_name')
                ->order('port_name', 'asc')
                ->select();
            
            $shops = [];
            foreach ($ports as $port) {
                $shops[] = [
                    'id' => $port['id'],
                    'name' => $port['port_name']
                ];
            }
            
            if (!empty($shops)) {
                $shopList[$inquiryName] = $shops;
            }
        }
        $this->assign('shopList', json_encode($shopList, JSON_UNESCAPED_UNICODE));

        // 产品列表（与客户新增页一致，分组、取最小ID、带分类名）
        $currentAdmin = \app\admin\model\Admin::getMyInfo();
        $productRows = Db::name('crm_products')->alias('p')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id');
        if ($currentAdmin['org'] && strpos($currentAdmin['org'], 'admin') === false) {
            $productRows->where($this->getOrgWhere($currentAdmin['org'], 'p'));
        }
        // 使用新的软删除字段：只获取未删除的产品和供应商（is_deleted = 0）
        $productRows->where([
            'p.is_deleted' => 0,
            'c.is_deleted' => 0,
        ]);
        $productRows = $productRows
            ->group('p.product_name, c.category_name')
            ->field('MIN(p.id) as id, p.product_name, c.category_name')
            ->order('p.product_name', 'asc')
            ->select();
        $this->assign('productList', $productRows);

        // 协同人 xmSelect
        $teamName = session('team_name') ?: '';
        $adminList = Db::name('admin')
            ->where('group_id', '<>', 1)
            ->whereIn('group_id', [10, 11, 14, 17, 18, 19, 21, 22])
            ->field('admin_id, username')
            ->select();
        $collaboratorData = [];
        foreach ($adminList as $admin) {
            $collaboratorData[] = ['name' => $admin['username'], 'value' => $admin['admin_id']];
        }
        $this->assign('collaboratorList', json_encode($collaboratorData, JSON_UNESCAPED_UNICODE));

        // 查询所有产品经理（admin表中 group_id=14），按用户名升序
        $extraManagerIds = []; // 李营，可为空数组 [] 表示不额外包含任何人
        $managerList = Db::name('admin')
            ->where(function($q) use ($extraManagerIds){
                $q->whereIn('group_id', [13, 14, 18, 19, 22]);
                if (!empty($extraManagerIds)) {
                    $q->whereOr('admin_id', 'in', $extraManagerIds);   // ✅ TP5.1 兼容
                }
            })
            ->field('admin_id, username')
            ->order('username', 'asc')
            ->select();
        
        $this->assign('managerList', $managerList);
        $this->assignOrderDeleteCapabilities();
        

        return $this->fetch('order/add');
    }





    public function changeyewu()
    {
        $data  = Request::param();
        $custphone = OrderService::normalizeContact($data['contact'] ?? '');
        if ($custphone === '') {
            $res['code'] = 0;
            $res['msg'] = "该客户信息没用找到";
            $this->success($res);
            return;
        }
        $adminInfo = \app\admin\model\Admin::getMyInfo();
        $canManageAllOrders = OrderService::canManageAllOrders($adminInfo);
        // $where=[];
        // $where['phone'] = $custphone;
        // $custinfo = Db::name('crm_leads')->where($where)->find();
        $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $custphone)->find();
        if (!$coninfo) {
            $res['code'] = 0;
            $res['msg'] = "该客户信息没用找到";
        } else {
            $custinfo =  Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
            if ($custinfo) {
                // if ($custinfo['pr_user'] != Session::get('username')) {
                //     $res['code'] = 0;
                //     $res['msg'] = "该客户在" . $custinfo['pr_user'] . "业务员下";
                //     return $this->success($res);
                // }
                // 检查客户是否属于当前用户或协同人
                $currentUsername = Session::get('username');
                $currentAdminId = Session::get('aid');
                $isMyCustomer = ($custinfo['pr_user'] == $currentUsername);
                
                // 检查是否是协同人客户
                $isCollaboratorCustomer = false;
                if (!empty($custinfo['joint_person'])) {
                    $jp = $custinfo['joint_person'];
                    $jointPersonIds = [];
                    if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                        // JSON 数组格式
                        $tmp = json_decode($jp, true);
                        if (is_array($tmp)) {
                            $jointPersonIds = $tmp;
                        }
                    } else {
                        // 逗号分隔格式
                        $jointPersonIds = array_values(array_filter(explode(',', $jp)));
                    }
                    // 检查当前用户的 admin_id 是否在协同人列表中
                    if (in_array($currentAdminId, $jointPersonIds)) {
                        $isCollaboratorCustomer = true;
                    }
                }
                
                // 如果客户既不是我的客户，也不是协同人客户，则不允许添加订单
                if (!$canManageAllOrders && !$isMyCustomer && !$isCollaboratorCustomer) {
                    $res['code'] = 0;
                    $res['msg'] = "该客户不属于您的客户或协同人客户，无法添加订单";
                    $this->success($res);
                    return;
                }
                
                // 获取来源端口和询盘来源渠道（通过端口反查渠道）
                $res['source_port'] = '';
                $portName = ''; // 用于显示在消息中的端口名称
                $sourceName = ''; // 询盘来源渠道名称
                
                // 优先从 source_port 字段获取端口名称
                try {
                    $columns = Db::query("SHOW COLUMNS FROM `crm_leads` LIKE 'source_port'");
                    if (!empty($columns) && isset($custinfo['source_port']) && !empty($custinfo['source_port'])) {
                        $res['source_port'] = $custinfo['source_port'];
                        $portName = $custinfo['source_port'];
                    }
                } catch (\Exception $e) {
                    // 忽略错误
                }
                
                // 如果 source_port 字段为空，尝试从 port_id 获取端口名称和渠道信息
                if (empty($portName) && !empty($custinfo['port_id'])) {
                    $portIds = array_filter(explode(',', $custinfo['port_id']));
                    if (!empty($portIds)) {
                        $firstPortId = trim($portIds[0]);
                        if ($firstPortId) {
                            // 查询端口信息，同时获取端口名称和渠道ID
                            $portInfo = Db::name('crm_inquiry_port')
                                ->where('id', $firstPortId)
                                ->field('port_name, inquiry_id')
                                ->find();
                            if ($portInfo) {
                                if (!empty($portInfo['port_name'])) {
                                    $portName = $portInfo['port_name'];
                                    $res['source_port'] = $portName;
                                }
                                // 通过端口的 inquiry_id 获取渠道名称
                                if (!empty($portInfo['inquiry_id'])) {
                                    $inquiryInfo = Db::name('crm_inquiry')
                                        ->where('id', $portInfo['inquiry_id'])
                                        ->field('inquiry_name')
                                        ->find();
                                    if ($inquiryInfo && !empty($inquiryInfo['inquiry_name'])) {
                                        $sourceName = $inquiryInfo['inquiry_name'];
                                    }
                                }
                            }
                        }
                    }
                }
                
                // 如果通过端口没有获取到渠道名称，尝试从 inquiry_id 字段获取
                if (empty($sourceName) && !empty($custinfo['inquiry_id'])) {
                    $inquiryInfo = Db::name('crm_inquiry')
                        ->where('id', $custinfo['inquiry_id'])
                        ->field('inquiry_name')
                        ->find();
                    if ($inquiryInfo && !empty($inquiryInfo['inquiry_name'])) {
                        $sourceName = $inquiryInfo['inquiry_name'];
                    }
                }
                
                // 如果还是没有渠道名称，尝试从 kh_status 获取（兼容旧数据）
                if (empty($sourceName)) {
                    $khStatusValue = $custinfo['kh_status'] ?? '';
                    if (!empty($khStatusValue)) {
                        // 先尝试作为 ID 查找
                        if (is_numeric($khStatusValue)) {
                            $inquiryInfo = Db::name('crm_inquiry')->where('id', $khStatusValue)->find();
                            if ($inquiryInfo) {
                                $sourceName = $inquiryInfo['inquiry_name'];
                            } else {
                                // 如果 crm_inquiry 表中找不到，尝试从 crm_client_status 表查找（兼容旧数据）
                                $statusInfo = Db::name('crm_client_status')->where('id', $khStatusValue)->find();
                                if ($statusInfo) {
                                    $sourceName = $statusInfo['status_name'];
                                }
                            }
                        } else {
                            // 如果已经是名称，先尝试从 crm_inquiry 表验证
                            $inquiryInfo = Db::name('crm_inquiry')->where('inquiry_name', $khStatusValue)->find();
                            if ($inquiryInfo) {
                                $sourceName = $inquiryInfo['inquiry_name'];
                            } else {
                                // 如果 crm_inquiry 表中找不到，直接使用原值（可能是 crm_client_status 的名称，兼容旧数据）
                                $sourceName = $khStatusValue;
                            }
                        }
                    }
                }
                
                // 如果还是没有渠道名称，使用默认值
                if (empty($sourceName)) {
                    $sourceName = '未设置';
                }
                
                // 如果还是没有端口名称，使用默认值
                if (empty($portName)) {
                    $portName = '未设置';
                }
                
                $res['code'] = 1;
                $res['leads_id'] = (int)$custinfo['id'];
                $titleCheck = OrderService::checkClientPhonePositionTitleComplete($custinfo['id']);
                $res['position_title_completed'] = !empty($titleCheck['ok']) ? 1 : 0;
                $displayCustName = (string)PhonePrivacyService::maskCustomerNameForClient($custinfo['kh_name'] ?? '', $custinfo);
                $res['custname'] = $displayCustName;
                $res['kh_username'] = $custinfo['kh_username'];
                $res['source'] = $sourceName;  // 返回来源名称（通过端口反查的渠道）
                $res['pr_user'] = $custinfo['pr_user'];
                $res['country'] = $custinfo['xs_area'];
                $res['oper_user'] = $custinfo['oper_user'];
                
                // 获取原负责人的 admin_id
                $prUserId = 0;
                if (!empty($custinfo['pr_user'])) {
                    $prUserAdminInfo = Db::name('admin')->where('username', $custinfo['pr_user'])->field('admin_id')->find();
                    if ($prUserAdminInfo && !empty($prUserAdminInfo['admin_id'])) {
                        $prUserId = $prUserAdminInfo['admin_id'];
                    }
                }
                $res['pr_user_id'] = $prUserId;
                
                // 返回当前登录人是否是协同人
                $res['is_login_collaborator'] = $isCollaboratorCustomer ? 1 : 0;
                
                // 获取协同人（joint_person）字段，解析为数组格式
                $jointPersonIds = [];
                if (!empty($custinfo['joint_person'])) {
                    $jp = $custinfo['joint_person'];
                    if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                        // JSON 数组格式
                        $tmp = json_decode($jp, true);
                        if (is_array($tmp)) {
                            $jointPersonIds = $tmp;
                        }
                    } else {
                        // 逗号分隔格式
                        $jointPersonIds = array_values(array_filter(explode(',', $jp)));
                    }
                }
                $res['joint_person'] = $jointPersonIds;
                
                // 获取团队名称（通过负责人 pr_user 查找）
                $teamName = '';
                if (!empty($custinfo['pr_user'])) {
                    $adminInfo = Db::name('admin')->where('username', $custinfo['pr_user'])->field('team_name')->find();
                    if ($adminInfo && !empty($adminInfo['team_name'])) {
                        $teamName = $adminInfo['team_name'];
                    }
                }
                $res['team_name'] = $teamName;
                
                // 无论客户是否成交，都不返回历史订单产品信息，让用户手动选择产品（创建新订单）
                $isSuccess = ($custinfo['issuccess'] == 1);
                $res['is_success'] = $isSuccess; // 标记客户是否已成交
                
                // 始终返回空的历史产品数组，不自动填充历史产品信息
                $res['history_products'] = [];
                
                // 构建提示信息（将"所属运营"改为"所属端口"）
                if ($isSuccess) {
                    $res['msg'] = "【该客户已成交，将创建新订单】客户名称:" . $displayCustName . "询盘来源：" . $sourceName . ",所属业务员:" . $custinfo['pr_user'] . ",所属端口:" . $portName;
                } else {
                    $res['msg'] = "客户名称:" . $displayCustName . "询盘来源：" . $sourceName . ",所属业务员:" . $custinfo['pr_user'] . ",所属端口:" . $portName;
                }
            } else {
                $res['code'] = 0;
                $res['msg'] = "该客户信息没用找到";
            }
        }


        $this->success($res);
    }

    /**
     * 接口：校验客户电话职位身份完整性
     * 入参：client_id（crm_leads.id）
     * 返回：
     * {
     *   code: 1/0,
     *   msg: '',
     *   data: { can_submit: true/false }
     * }
     */
    public function checkClientPhoneTitles()
    {
        $clientId = (int)Request::param('client_id/d', 0);
        if ($clientId <= 0) {
            return json([
                'code' => 0,
                'msg' => 'client_id不能为空',
                'data' => [
                    'can_submit' => false,
                ],
            ]);
        }

        $checkResult = OrderService::checkClientPhonePositionTitleComplete($clientId);
        return json([
            'code' => !empty($checkResult['ok']) ? 1 : 0,
            'msg' => (string)($checkResult['message'] ?? ''),
            'data' => [
                'can_submit' => !empty($checkResult['ok']),
            ],
        ]);
    }

    /**
     * AJAX：根据联系方式检查是否必须返单（添加/编辑页共用）
     *
     * 入参：
     * - contact: 联系方式
     * - order_id: 当前订单ID（编辑页传，排除自身）
     *
     * 返回：
     * {
     *   code: 1,
     *   msg: '',
     *   data: {...}
     * }
     */
    public function checkReturnOrderRule()
    {
        $contact = OrderService::normalizeContact(Request::param('contact', ''));
        $orderId = (int)Request::param('order_id/d', 0);
        if ($contact === '') {
            return json([
                'code' => 1,
                'msg' => '联系方式为空',
                'data' => [
                    'must_return' => false,
                    'leads_id' => 0,
                    'phones' => [],
                    'matched_contact' => '',
                    'suggest_source_name' => '返单',
                    'suggest_port_name' => '',
                    'suggest_source_id' => 0,
                    'suggest_port_id' => 0,
                    'message' => '联系方式为空，无法判定返单规则',
                ],
            ]);
        }

        if ($orderId > 0 && (PhonePrivacyService::containsMaskedPhone($contact) || !preg_match('/^\d{11}$/', $contact))) {
            $existOrder = PhonePrivacyService::loadOrderOwnerRow($orderId);
            if (!empty($existOrder['contact'])) {
                $contact = OrderService::normalizeContact((string)$existOrder['contact']);
            }
        }
        $rule = OrderService::getReturnOrderRuleByContact($contact, $orderId);
        $outputRule = $rule;
        $clientRow = null;
        if (!empty($rule['leads_id'])) {
            $clientRow = Db::name('crm_leads')->where('id', (int)$rule['leads_id'])->field('id,pr_user_id,status')->find();
        }
        if (!PhonePrivacyService::canViewFullClientPhone(is_array($clientRow) ? $clientRow : [])) {
            unset($outputRule['phones'], $outputRule['matched_contact']);
        }
        return json([
            'code' => 1,
            'msg' => (string)($rule['message'] ?? ''),
            'data' => $outputRule,
        ]);
    }

    /**
     * AJAX：检测“返单客户”是否缺少历史成交记录（新增/编辑订单页共用）
     *
     * 入参：
     * - contact: 客户手机号
     * - source: 当前表单选中的“询盘来源”名称（可选，用于判断触发条件2）
     *
     * 触发条件（满足任意一个即视为“返单客户”）：
     * 条件1：客户（crm_leads）原始登记的询盘来源渠道为“返单”
     * 条件2：当前订单表单选择的询盘来源为“返单”
     *
     * 不满足任何触发条件时，直接返回 is_return=false, missing=false，不提示补录。
     *
     * 满足触发条件后，使用手机号查询：
     * 1. crm_client_order 中 contact=手机号 且 check_status=2（审核通过）是否存在
     * 2. crm_client_history_order 中 client_phone=手机号 且 is_deleted=0 是否存在
     * 只要任意一张表存在记录，即视为“有历史成交”，missing=false；
     * 两张表都没有记录，则 missing=true，提示补录历史订单。
     *
     * 返回：
     * {
     *   code: 1,
     *   is_return: true|false, // 是否命中“返单客户”触发条件
     *   missing: true|false    // 是否缺少历史订单（仅 is_return=true 时才有意义）
     * }
     */
    public function checkHistoryOrderMissing()
    {
        $contact = OrderService::normalizeContact(Request::param('contact', ''));
        $currentSource = trim((string)Request::param('source', ''));
        $orderIdForPhone = (int)Request::param('order_id/d', 0);
        if ($orderIdForPhone > 0 && (PhonePrivacyService::containsMaskedPhone($contact) || $contact === '' || !preg_match('/^\d{11}$/', $contact))) {
            $existOrder = PhonePrivacyService::loadOrderOwnerRow($orderIdForPhone);
            if (!empty($existOrder['contact'])) {
                $contact = OrderService::normalizeContact((string)$existOrder['contact']);
            }
        }

        if ($contact === '') {
            return json(['code' => 1, 'is_return' => false, 'missing' => false]);
        }

        $isReturnBySelection = ($currentSource === '返单');
        $isReturnByClient = OrderService::isClientOriginalSourceReturn($contact);

        if (!$isReturnBySelection && !$isReturnByClient) {
            return json(['code' => 1, 'is_return' => false, 'missing' => false]);
        }

        $hasFormalOrder = Db::name('crm_client_order')
            ->where('contact', $contact)
            ->where('check_status', 2)
            ->where('is_deleted', 0)
            ->limit(1)
            ->find();

        if (!empty($hasFormalOrder)) {
            return json(['code' => 1, 'is_return' => true, 'missing' => false]);
        }

        $hasHistoryOrder = Db::name('crm_client_history_order')
            ->where('client_phone', $contact)
            ->where('is_deleted', 0)
            ->limit(1)
            ->find();

        if (!empty($hasHistoryOrder)) {
            return json(['code' => 1, 'is_return' => true, 'missing' => false]);
        }

        return json(['code' => 1, 'is_return' => true, 'missing' => true]);
    }

    /**
     * 校验"返单订单必须存在历史成交依据"（新增/编辑订单保存共用，后台强拦截）
     *
     * 触发条件（满足任意一个即视为"返单客户"，需要执行历史订单校验）：
     * 条件1：客户（crm_leads）原始登记的询盘来源渠道为"返单"
     * 条件2：当前订单表单选择的询盘来源为"返单"
     *
     * 不满足以上任何条件：直接放行（pass=true）。
     *
     * 满足条件后，复用 ClientOrderService 按客户联系方式（手机号/WhatsApp）查询：
     * 1. crm_client_order：check_status=2（审核通过订单）
     * 2. crm_client_history_order：历史成交订单
     * 两张表都没有匹配记录时，视为"返单客户缺少历史依据"，禁止提交（pass=false）。
     *
     * @param string $contact 客户联系方式（原始值即可，内部会统一清洗）
     * @param string $source 当前表单选择的询盘来源名称
     * @param int $excludeOrderId 编辑场景需排除的当前订单ID，避免订单自己算作自己的历史依据
     * @return array{pass:bool,msg:string}
     */
    private function checkReturnOrderHistoryRequired($contact, $source, $excludeOrderId = 0)
    {
        $contact = OrderService::normalizeContact($contact);
        $source = trim((string)$source);
        $excludeOrderId = (int)$excludeOrderId;

        if ($contact === '') {
            // 联系方式为空的场景由其他必填校验拦截，这里不重复处理
            return ['pass' => true, 'msg' => ''];
        }

        $isReturnBySelection = ($source === '返单');
        $isReturnByClient = OrderService::isClientOriginalSourceReturn($contact);

        // 非返单场景：不触发历史订单强制校验
        if (!$isReturnBySelection && !$isReturnByClient) {
            return ['pass' => true, 'msg' => ''];
        }

        $missingHistoryMsg = '当前订单来源为返单，但系统未找到历史成交记录，请先补录历史订单后再提交。';

        $leadsId = OrderService::getClientIdByContact($contact);
        if ($leadsId <= 0) {
            // 找不到客户档案，无法核实历史成交依据，按缺失处理
            return ['pass' => false, 'msg' => $missingHistoryMsg];
        }

        $clientOrderService = new ClientOrderService();

        // 1. crm_client_order：审核通过订单（编辑场景排除当前订单自身）
        $approvedOrders = $clientOrderService->getHistoryApprovedOrders($leadsId, 1, 1, $excludeOrderId);
        if ((int)($approvedOrders['count'] ?? 0) > 0) {
            return ['pass' => true, 'msg' => ''];
        }

        // 2. crm_client_history_order：补录的历史成交订单
        $historyOrders = $clientOrderService->getHistoryClientHistoryOrders($leadsId);
        if ((int)($historyOrders['count'] ?? 0) > 0) {
            return ['pass' => true, 'msg' => ''];
        }

        return ['pass' => false, 'msg' => $missingHistoryMsg];
    }

    // 根据 pr_user 获取团队名称
    public function getTeamByPrUser()
    {
        $prUser = Request::param('pr_user', '');
        if (empty($prUser)) {
            return json(['code' => -1, 'msg' => '']);
        }
        
        // 从 admin 表查询团队名称
        $adminInfo = Db::name('admin')->where('username', $prUser)->field('team_name')->find();
        $teamName = '';
        if ($adminInfo && !empty($adminInfo['team_name'])) {
            $teamName = $adminInfo['team_name'];
        } else {
            // fallback: 如果查不到，尝试从 session 获取
            $teamName = Session::get('team_name') ?: '';
        }
        
        return json(['code' => 0, 'msg' => $teamName]);
    }


    //编辑客户第3版
    public function edit()
    {
        if (request()->isPost()) {
            // 获取订单ID
            $id = Request::param('id/d');
            $submitLockKey = '';
            if (!$id) {
                return json(['code' => -200, 'msg' => '缺少订单ID参数']);
            }

            $existingOrderForPhone = Db::name('crm_client_order')->where('id', $id)->where('is_deleted', 0)->find();
            if (!$existingOrderForPhone) {
                return json(['code' => -200, 'msg' => '订单不存在或已移入订单回收']);
            }
            $canEditOrderPhone = PhonePrivacyService::canEditOrderPhone($existingOrderForPhone);

            // ====== 联系方式统一清洗与校验 ======
            $rawContact = Request::param('contact', '');
            $cleanContact = OrderService::normalizeContact($rawContact);
            if (!$canEditOrderPhone) {
                $cleanContact = OrderService::normalizeContact((string)($existingOrderForPhone['contact'] ?? ''));
            } elseif (
                !ctype_digit($cleanContact)
                || strlen($cleanContact) != 11
            ) {
                return json(['code' => 0, 'msg' => '请输入11位纯数字联系方式']);
            }

            // ====== 验证客户是否属于当前用户或协同人（与新增逻辑保持一致） ======
            $contact = $cleanContact;
            $leadsId = null;
            $custinfo = null;
            $adminInfo = \app\admin\model\Admin::getMyInfo();
            $canManageAllOrders = OrderService::canManageAllOrders($adminInfo);
            if (!empty($contact)) {
                $currentUsername = Session::get('username');
                $currentAdminId = Session::get('aid');
                $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $contact)->find();

                if ($coninfo) {
                    $custinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
                    if ($custinfo) {
                        $leadsId = $custinfo['id'];
                        $isMyCustomer = ($custinfo['pr_user'] == $currentUsername);

                        $isCollaboratorCustomer = false;
                        if (!empty($custinfo['joint_person'])) {
                            $jp = $custinfo['joint_person'];
                            $jointPersonIds = [];
                            if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                                $tmp = json_decode($jp, true);
                                if (is_array($tmp)) {
                                    $jointPersonIds = $tmp;
                                }
                            } else {
                                $jointPersonIds = array_values(array_filter(explode(',', $jp)));
                            }
                            if (in_array($currentAdminId, $jointPersonIds)) {
                                $isCollaboratorCustomer = true;
                            }
                        }

                        if (!$canManageAllOrders && !$isMyCustomer && !$isCollaboratorCustomer) {
                            return fail('该客户不属于您的客户或协同人客户，无法添加订单');
                        }

                        // 编辑订单保存前：客户电话职位身份必须完整（后端兜底）
                        $checkResult = OrderService::checkClientPhonePositionTitleComplete($leadsId);
                        if (!$checkResult['ok']) {
                            return json(['code' => -200, 'msg' => '客户电话职位身份未完善']);
                        }
                    }
                }
            }
            // ====== 读取并整理主表字段 ======
            $data = [];
            $data['contact']          = $cleanContact;        // 客户联系方式（已清洗）
            $data['cname']            = Request::param('cname', '');          // 客户名称
            $originalOrderCname       = (string)($existingOrderForPhone['cname'] ?? '');

            $trustedCustForName = $custinfo;
            if ((empty($trustedCustForName) || empty($trustedCustForName['kh_name'])) && !empty($contact)) {
                $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $contact)->find();
                if ($coninfo && !empty($coninfo['leads_id'])) {
                    $tempCustinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
                    if ($tempCustinfo && !empty($tempCustinfo['kh_name'])) {
                        $trustedCustForName = $tempCustinfo;
                    }
                }
            }

            if (!$canEditOrderPhone) {
                $data['cname'] = $originalOrderCname !== ''
                    ? $originalOrderCname
                    : (($trustedCustForName && !empty($trustedCustForName['kh_name'])) ? (string)$trustedCustForName['kh_name'] : $originalOrderCname);
            } elseif ($trustedCustForName && !empty($trustedCustForName['kh_name'])) {
                $data['cname'] = (string)$trustedCustForName['kh_name'];
            } elseif ($originalOrderCname !== '' && $data['cname'] === PhonePrivacyService::maskCustomerName($originalOrderCname)) {
                $data['cname'] = $originalOrderCname;
            }

            if (empty($data['cname'])) {
                return json(['code' => -200, 'msg' => '客户名称不能为空，请先输入联系方式并验证客户信息']);
            }

            // 用户属性：0=公司，1=个人
            $data['customer_type_flag'] = Request::param('customer_type_flag', 0);
            $data['customer_type_flag'] = in_array($data['customer_type_flag'], ['0', '1']) ? (int)$data['customer_type_flag'] : 0;
            
            // 客户公司：如果是公司（0）则必填，如果是个人（1）则可以为空
            $clientCompany = Request::param('client_company', '');
            if ($data['customer_type_flag'] == 0) {
                // 公司类型，客户公司必填
                $clientCompany = trim($clientCompany);
                if ($clientCompany === '') {
                    return json(['code' => -200, 'msg' => '客户公司名称不能为空']);
                }
                // 校验：允许中文 + 中文括号（），且不少于2个字符
                if (!preg_match('/^[\x{4e00}-\x{9fa5}（）]{2,}$/u', $clientCompany)) {
                    return json(['code' => -200, 'msg' => '客户公司名称只能填写中文（可包含中文括号），且不少于2个字']);
                }
                $data['client_company'] = $clientCompany;
            } else {
                // 个人类型，客户公司可以为空
                $data['client_company'] = '';
            }
            
            $data['province']         = Request::param('province', '');
            $data['city']             = Request::param('city', '');
            $data['country']          = Request::param('country');        // 发货地址
            $data['customer_type']    = Request::param('customer_type');  // 公司类别
            // 询盘来源：入库必须为原始名称，禁止把「（已停用）」展示后缀写入快照
            $data['source']           = $this->stripDisabledChannelLabel(trim((string)Request::param('source', '')));
            $data['bank_account']     = Request::param('bank_account');  // 收款账户 ID (as string)
            
            // 【收款账户快照模式】根据 bank_account ID 查询账户名称并更新快照字段
            // 先查出当前订单原来的快照字段做兜底；同时取出历史客户类别/公司类别供祖父条款判断
            $originalOrder = Db::name('crm_client_order')->where('id', $id)->where('is_deleted', 0)->field('bank_account_name,customer_type_flag,customer_type')->find();
            $originalBankAccountName = $originalOrder['bank_account_name'] ?? '';

            // 祖父条款：仅当客户类别或公司类别被主动修改时，才按新规则校验
            $originalTypeFlag = isset($originalOrder['customer_type_flag']) ? trim((string)$originalOrder['customer_type_flag']) : '';
            $originalCustomerType = isset($originalOrder['customer_type']) ? trim((string)$originalOrder['customer_type']) : '';
            $newTypeFlag = trim((string)$data['customer_type_flag']);
            $newCustomerType = trim((string)($data['customer_type'] ?? ''));
            if ($originalTypeFlag !== $newTypeFlag || $originalCustomerType !== $newCustomerType) {
                $typeComboMsg = $this->validateCustomerTypeCombination($data['customer_type_flag'], $data['customer_type']);
                if ($typeComboMsg !== '') {
                    return json(['code' => -200, 'msg' => $typeComboMsg]);
                }
            }
            
            if (!empty($data['bank_account'])) {
                // 根据本次提交的 bank_account 查询账户名称
                $data['bank_account_name'] = $this->resolveBankAccountName($data['bank_account']);
                // 若查不到（账户被删除/异常）：不要把快照写空，保留原来的 bank_account_name
                if (empty($data['bank_account_name']) && !empty($originalBankAccountName)) {
                    $data['bank_account_name'] = $originalBankAccountName;
                }
            } else {
                // 如果 bank_account 为空（用户清空）：bank_account_name 也置空
                $data['bank_account_name'] = '';
            }
            
            $data['pr_user']          = Request::param('pr_user') ?: Session::get('username'); // 客户负责人（默认当前用户）
            $data['team_name']        = Request::param('team_name');      // 团队名称
            
            // 处理运营端口：优先识别端口ID并反查名称；查不到时按名称兜底
            $sourcePortInput = $this->stripDisabledChannelLabel(trim((string)Request::param('source_port', '')));
            $sourcePortName = '';
            $resolvedPortRow = null;
            $data['source_port'] = '';
            if ($sourcePortInput !== '') {
                $isNumericId = ctype_digit($sourcePortInput) || (is_numeric($sourcePortInput) && (int)$sourcePortInput > 0);
                if ($isNumericId) {
                    $portInfo = Db::name('crm_inquiry_port')
                        ->where('id', (int)$sourcePortInput)
                        ->field('id, inquiry_id, port_name, status')
                        ->find();
                    if (!empty($portInfo['port_name'])) {
                        $resolvedPortRow = $portInfo;
                        $sourcePortName = $this->stripDisabledChannelLabel(trim((string)$portInfo['port_name']));
                    }
                }
                if ($sourcePortName === '') {
                    $sourcePortName = mb_substr($sourcePortInput, 0, 100, 'UTF-8');
                    $sourcePortName = $this->stripDisabledChannelLabel($sourcePortName);
                }
                $data['source_port'] = $sourcePortName;
            }

            // 编辑保存返单强规则（排除当前订单自身）
            $returnRuleCheck = OrderService::validateReturnOrderSelection(
                $data['contact'],
                $data['source'],
                $sourcePortInput,
                $id,
                $sourcePortName
            );
            if (empty($returnRuleCheck['ok'])) {
                return json([
                    'code' => -200,
                    'msg' => (string)($returnRuleCheck['message'] ?? '该客户已有审核通过订单，本次订单必须选择返单来源和对应返单运营端口，请勿选择非返单来源。'),
                ]);
            }

            // 返单订单必须存在历史成交依据（后台强拦截；排除当前订单自身，避免自己算作自己的历史依据）
            $historyCheck = $this->checkReturnOrderHistoryRequired($data['contact'], $data['source'], $id);
            if (empty($historyCheck['pass'])) {
                return json([
                    'code' => -200,
                    'msg' => (string)($historyCheck['msg'] ?? '当前订单来源为返单，但系统未找到历史成交记录，请先补录历史订单后再提交。'),
                ]);
            }
            // 最终入库前以后端规则统一修正 source / order_type
            $data = OrderService::applyOrderTypeByReturnRule($data, $id);
            
            $data['order_time']       = Request::param('order_time');     // 成交时间
            $data['shipping_cost']    = Request::param('shipping_cost');  // 估算运费
            // 票种性质（普票、专票、不开票）- 验证并保存
            $invoiceType = Request::param('invoice_type', '');
            if (in_array($invoiceType, ['普票', '专票', '不开票'])) {
                $data['invoice_type'] = $invoiceType;
            } else {
                $data['invoice_type'] = ''; // 如果值不正确，设为空
            }
            $data['invoice_amount']   = Request::param('invoice_amount'); // 开票金额
            $data['tax_amount']       = Request::param('tax_amount');     // 税费金额
            $data['debugging_cost']   = Request::param('debugging_cost'); // 调试费
            $data['sales_commission'] = Request::param('sales_commission'); // 佣金
            $data['split_remarks']    = Request::param('split_remarks');  // 分成备注
            $data['amount_received']  = Request::param('amount_received'); // 已收款金额
            //$data['remark']           = Request::param('remark');         // 备注
            
            // ====== 编辑场景：读取原订单并统一重算利润 + 凭证校验 ======
            $originalOrder = Db::name('crm_client_order')
                ->where('id', $id)
                ->where('is_deleted', 0)
                ->find();
            if (!$originalOrder) {
                return json(['code' => -200, 'msg' => '订单不存在或已移入订单回收']);
            }

            // P1：渠道启停用保存保护（保留原停用快照 / 拒绝主动改选其他停用渠道）
            // 不改动产品明细保存链路；仅拦截非法 source / source_port
            $channelGuard = $this->validateOrderEditChannelSnapshot(
                (string)($data['source'] ?? ''),
                (string)$sourcePortInput,
                (string)($data['source_port'] ?? ''),
                $resolvedPortRow,
                trim((string)($originalOrder['source'] ?? '')),
                trim((string)($originalOrder['source_port'] ?? ''))
            );
            if (empty($channelGuard['ok'])) {
                return json([
                    'code' => -200,
                    'msg' => (string)($channelGuard['msg'] ?? '询盘来源或运营端口校验失败，请重新选择'),
                ]);
            }
            // 未改渠道时强制回写原快照，防止空值/歧义解析清空历史
            if (!empty($channelGuard['preserve_source'])) {
                $data['source'] = (string)$channelGuard['preserve_source'];
            }
            if (!empty($channelGuard['preserve_source_port'])) {
                $data['source_port'] = (string)$channelGuard['preserve_source_port'];
            }

            // 口径：purchase_price = 【进价合计】（整行，非单价），统一走 Service
            $profitCalcParams = [
                'qty' => Request::param('qty/a'),
                'unit_price' => Request::param('unit_price/a'),
                'purchase_price' => Request::param('purchase_price/a'),
                'shipping_cost' => $data['shipping_cost'],
                'tax_amount' => $data['tax_amount'],
                'debugging_cost' => $data['debugging_cost'],
                'sales_commission' => $data['sales_commission'],
            ];

            $MAX_WECHAT_RECEIPT_IMAGES = 10;
            $MAX_INQUIRY_ASSIGN_IMAGES = 10;

            $clearWechatReceipt = (int)Request::param('clear_wechat_receipt_image', 0);
            $clearInquiryAssign = (int)Request::param('clear_inquiry_assign_image', 0);
            // 使用哨兵值判断“字段是否出现于本次 POST”，避免 '' / '[]' 被当作未提交
            $fieldNotExistsSentinel = '__FIELD_NOT_EXISTS__';
            $wechatReceiptRaw = Request::param('wechat_receipt_image', $fieldNotExistsSentinel);
            $inquiryAssignRaw = Request::param('inquiry_assign_image', $fieldNotExistsSentinel);
            // 以本次提交为准：字段出现即视为参与覆盖（包括 [] / ''）
            $hasWechatInput = $wechatReceiptRaw !== $fieldNotExistsSentinel;
            $hasInquiryInput = $inquiryAssignRaw !== $fieldNotExistsSentinel;

            $voucherValidationParams = $profitCalcParams;
            $voucherValidationParams['clear_wechat_receipt_image'] = $clearWechatReceipt;
            $voucherValidationParams['clear_inquiry_assign_image'] = $clearInquiryAssign;

            if ($hasWechatInput) {
                $voucherValidationParams['wechat_receipt_image'] = $wechatReceiptRaw;
            }
            if ($clearWechatReceipt === 1) {
                $data['wechat_receipt_image'] = '';
            } elseif ($hasWechatInput) {
                $wechatReceiptParsed = OrderService::parseImageList($wechatReceiptRaw);
                if (count($wechatReceiptParsed) > $MAX_WECHAT_RECEIPT_IMAGES) {
                    return json(['code' => -200, 'msg' => '微信沟通凭证图片数量不能超过 ' . $MAX_WECHAT_RECEIPT_IMAGES . ' 张']);
                }
                $wechatReceiptUrls = OrderService::normalizeVoucherImages($wechatReceiptParsed, $MAX_WECHAT_RECEIPT_IMAGES);
                $data['wechat_receipt_image'] = !empty($wechatReceiptUrls)
                    ? json_encode($wechatReceiptUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)
                    : '';
            }

            if ($hasInquiryInput) {
                $voucherValidationParams['inquiry_assign_image'] = $inquiryAssignRaw;
            }
            if ($clearInquiryAssign === 1) {
                $data['inquiry_assign_image'] = '';
            } elseif ($hasInquiryInput) {
                $inquiryAssignParsed = OrderService::parseImageList($inquiryAssignRaw);
                if (count($inquiryAssignParsed) > $MAX_INQUIRY_ASSIGN_IMAGES) {
                    return json(['code' => -200, 'msg' => '询盘来源凭证图片数量不能超过 ' . $MAX_INQUIRY_ASSIGN_IMAGES . ' 张']);
                }
                $inquiryAssignUrls = OrderService::normalizeVoucherImages($inquiryAssignParsed, $MAX_INQUIRY_ASSIGN_IMAGES);
                $data['inquiry_assign_image'] = !empty($inquiryAssignUrls)
                    ? json_encode($inquiryAssignUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)
                    : '';
            }

            $mustReturn = !empty($returnRuleCheck['rule']['must_return']);
            $voucherValidation = OrderService::validateVoucherRequirement($voucherValidationParams, $originalOrder, $mustReturn);
            if (empty($voucherValidation['ok'])) {
                return json(['code' => -200, 'msg' => $voucherValidation['message']]);
            }

            // 合同附件：编辑保存等同正式提交校验；未传字段保留历史，禁止无意清空
            // 此处只解析校验，文件提升与 Session 清理放到事务内/提交后，避免 DB 失败丢附件
            $contractResolve = $this->resolveContractAttachmentsForSave($profitCalcParams, $originalOrder, true, (int)$id);
            if (empty($contractResolve['ok'])) {
                return json(['code' => -200, 'msg' => $contractResolve['message']]);
            }
            $contractAttachPendingList = [];
            $contractAttachShouldWrite = !empty($contractResolve['should_write']);
            if ($contractAttachShouldWrite) {
                $contractAttachPendingList = $contractResolve['list'];
                // 先写入解析后的列表（可能仍含 tmp）；事务内再 promote 回写正式路径
                $data['contract_attachments'] = $contractResolve['encoded'];
            }

            $data['ut_time']          = date("Y-m-d H:i:s");              // 更新操作时间

            // 解析协同人 joint_person 字段（支持空字符串/单值/数组/JSON 数组/逗号分隔字符串）
            $jpRaw = Request::param('joint_person');
            $jpIds = [];
            if (is_array($jpRaw)) {
                $jpIds = $jpRaw;
            } else if (is_string($jpRaw)) {
                $jpRaw = trim($jpRaw);
                if ($jpRaw !== '') {
                    if ($jpRaw[0] === '[') {
                        $tmp = json_decode($jpRaw, true);
                        if (is_array($tmp)) $jpIds = $tmp;
                    } else {
                        $jpIds = strpos($jpRaw, ',') !== false ? explode(',', $jpRaw) : [$jpRaw];
                    }
                }
            }
            // 保留数字字符并去重、去空
            $jpIds = array_values(array_unique(array_filter(array_map(function ($v) {
                return preg_replace('/\D/', '', (string)$v);
            }, $jpIds), function ($v) {
                return $v !== '';
            })));

            if (count($jpIds) > 1) {
                return json(['code' => -200, 'msg' => '一个订单只能选择一个协同人，请重新选择后保存']);
            }
            $singleJointPerson = $jpIds[0] ?? '';
            $data['joint_person'] = $singleJointPerson;

            $allowedRates = [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
            $ownerRateRaw = Request::param('owner_profit_rate', 100);
            $collaboratorRateRaw = Request::param('collaborator_profit_rate', 0);

            $ownerRateText = trim(str_replace('%', '', (string)$ownerRateRaw));
            $collaboratorRateText = trim(str_replace('%', '', (string)$collaboratorRateRaw));
            if (!is_numeric($ownerRateText) || !is_numeric($collaboratorRateText)) {
                return json(['code' => -200, 'msg' => '利润占比只能按10%递增选择']);
            }
            $ownerRateFloat = (float)$ownerRateText;
            $collaboratorRateFloat = (float)$collaboratorRateText;
            if (abs($ownerRateFloat - round($ownerRateFloat)) > 0.000001 || abs($collaboratorRateFloat - round($collaboratorRateFloat)) > 0.000001) {
                return json(['code' => -200, 'msg' => '利润占比只能按10%递增选择']);
            }
            $ownerRate = (int)round($ownerRateFloat);
            $collaboratorRate = (int)round($collaboratorRateFloat);
            if (!in_array($ownerRate, $allowedRates, true) || !in_array($collaboratorRate, $allowedRates, true)) {
                return json(['code' => -200, 'msg' => '利润占比只能按10%递增选择']);
            }
            if ($singleJointPerson !== '' && $collaboratorRate < 10) {
                return json(['code' => -200, 'msg' => '您已经选择了协同人，请给协同人至少10%以上的占比。']);
            }
            if (($ownerRate + $collaboratorRate) !== 100) {
                return json(['code' => -200, 'msg' => '负责人占比和协同人占比之和必须等于100%。']);
            }
            if ($singleJointPerson === '' && ($ownerRate !== 100 || $collaboratorRate !== 0)) {
                return json(['code' => -200, 'msg' => '未选择协同人时，负责人占比必须为100%，协同人占比必须为0%']);
            }
            $data['owner_profit_rate'] = number_format($ownerRate, 2, '.', '');
            $data['collaborator_profit_rate'] = number_format($collaboratorRate, 2, '.', '');

            // ====== 获取并处理明细表字段（产品明细多行） ======
            $productIds     = Request::param('product_name/a');    // ★ 产品ID数组（对应每行产品）
            $managerIds     = Request::param('product_manager/a'); // ★ 产品经理ID数组（对应每行产品）
            $specModels     = Request::param('spec_model/a');
            $units          = Request::param('unit/a');
            $qtys           = Request::param('qty/a');
            $unitPrices     = Request::param('unit_price/a');
            $totalPrices    = Request::param('total_price/a');
            $purchasePrices = Request::param('purchase_price/a');
            $subProfits     = Request::param('sub_profit/a');
            $itemRemarks    = Request::param('item_remark/a');

            // 【订单快照改造】批量查询产品信息，构建产品名称、供应商ID、供应商名称的映射
            $idArr = [];
            if (!empty($productIds) && is_array($productIds)) {
                foreach ($productIds as $pid) {
                    $pid = (int)$pid;
                    if ($pid > 0) $idArr[] = $pid;
                }
                $idArr = array_values(array_unique($idArr));
            }
            $prodMap = [];      // product_id => product_name
            $supIdMap = [];     // product_id => category_id (供应商ID)
            $supNameMap = [];   // product_id => category_name (供应商名称)
            if (!empty($idArr)) {
                // 从产品表获取名称和分类，用于快照保存
                // 注意：这里不过滤 status，因为历史订单可能引用已删除的产品，需要保留产品名称
                $rows = Db::name('crm_products')->alias('p')
                    ->leftJoin('crm_product_category c', 'p.category_id = c.id')
                    ->where('p.id', 'in', $idArr)
                    ->field('p.id, p.product_name, p.category_id, c.category_name')
                    ->select();
                foreach ($rows as $r) {
                    $prodMap[$r['id']] = $r['product_name'];
                    $supIdMap[$r['id']] = $r['category_id'] ?? 0;
                    $supNameMap[$r['id']] = $r['category_name'] ?? '';
                }
                
                // 【兼容校验】如果某些产品ID查询不到（异常/被删/数据脏），直接返回错误
                $missingPids = [];
                foreach ($idArr as $pid) {
                    if (!isset($prodMap[$pid])) {
                        $missingPids[] = $pid;
                    }
                }
                if (!empty($missingPids)) {
                    return json(['code' => -200, 'msg' => '产品ID ' . implode(', ', $missingPids) . ' 不存在或已删除，无法保存']);
                }
            }

            // 统一由 Service 构造明细行 + 主表金额（唯一口径，禁止 Controller 自己再算一遍）
            $saveBundle = OrderService::buildOrderSaveData(
                [
                    'product_ids'      => $productIds,
                    'manager_ids'      => $managerIds,
                    'spec_models'      => $specModels,
                    'units'            => $units,
                    'qty'              => $qtys,
                    'unit_price'       => $unitPrices,
                    'purchase_price'   => $purchasePrices,
                    'item_remarks'     => $itemRemarks,
                    'shipping_cost'    => $data['shipping_cost'],
                    'tax_amount'       => $data['tax_amount'],
                    'debugging_cost'   => $data['debugging_cost'],
                    'sales_commission' => $data['sales_commission'],
                ],
                $prodMap,
                $supIdMap,
                $supNameMap,
                $id
            );
            $itemsData = $saveBundle['items'];

            // ★ 防御性补丁：无论 $data 之前从哪里取过值，在落库前强制剥掉
            // profit / margin_rate / money，杜绝前端 / 其他开发者后续改动带入污染值。
            unset($data['profit'], $data['margin_rate'], $data['money']);

            // 主表金额字段一律以 Service 计算结果为准（禁止信任前端 profit / margin_rate / money）
            $data['money']       = $saveBundle['money'];
            $data['profit']      = $saveBundle['profit'];
            $data['margin_rate'] = $saveBundle['margin_rate'];
            // 更新主表产品名称摘要（存入第一个产品名称，多个则加"等"字样）
            if ($saveBundle['product_name_summary'] !== '') {
                $data['product_name'] = $saveBundle['product_name_summary'];
            }

            // ===== 防重复提交：BEGIN =====
            $lockResult = OrderService::acquireSubmitLock([
                'aid' => Session::get('aid'),
                'username' => Session::get('username'),
                'contact' => $data['contact'] ?? '',
                'money' => $data['money'] ?? 0,
                'profit' => $data['profit'] ?? 0,
                'source' => $data['source'] ?? '',
                'source_port' => $data['source_port'] ?? '',
                'order_time' => $data['order_time'] ?? '',
                'order_id' => $id,
                'product_name' => is_array($productIds) ? $productIds : [],
                'qty' => is_array($qtys) ? $qtys : [],
                'unit_price' => is_array($unitPrices) ? $unitPrices : [],
                'purchase_price' => is_array($purchasePrices) ? $purchasePrices : [],
                'product_manager' => is_array($managerIds) ? $managerIds : [],
            ], 8);
            if (empty($lockResult['ok'])) {
                return json(['code' => -200, 'msg' => '请勿重复提交，订单正在处理中']);
            }
            $submitLockKey = (string)($lockResult['key'] ?? '');
            // ===== 防重复提交：END =====

            // ====== 草稿来源自动提审：校验提前到事务外，写入与保存合并进同一事务 ======
            $from = Request::param('from', '');
            $autoSubmitFromDraft = false;
            if ($from === 'draft' && !empty($originalOrder) && (int)($originalOrder['check_status'] ?? -1) === 0) {
                $orderTime = trim((string)($data['order_time'] ?? ''));
                $cname = trim((string)($data['cname'] ?? ''));
                $money = isset($data['money']) ? (float)$data['money'] : 0;
                $hasProduct = !empty($productIds) && is_array($productIds) && count(array_filter($productIds, function ($pid) { return (int)$pid > 0; })) > 0;
                if ($orderTime === '' || $cname === '' || $money <= 0 || !$hasProduct) {
                    if ($submitLockKey !== '') {
                        OrderService::releaseSubmitLock($submitLockKey);
                    }
                    return json(['code' => -200, 'msg' => '请先完善必填项后再提交审核']);
                }
                $autoSubmitFromDraft = true;
                $data['check_status'] = 1;
                $data['status'] = '待审核';
            }

            // 编辑页未重传附件、但库里仍是历史 tmp 路径时，提审前必须正式绑定
            if ($autoSubmitFromDraft && !$contractAttachShouldWrite
                && OrderContractAttachmentService::listHasTempStorage($originalOrder['contract_attachments'] ?? null)
            ) {
                $contractAttachShouldWrite = true;
                $contractAttachPendingList = OrderContractAttachmentService::parseList($originalOrder['contract_attachments'] ?? null);
            }

            // ====== 写入数据库（使用事务处理） ======
            Db::startTrans();
            try {
                // 合同附件：事务内 promote（仅 copy），失败则整单回滚
                if ($contractAttachShouldWrite) {
                    if (!empty($contractAttachPendingList)) {
                        $promoted = OrderContractAttachmentService::promoteListToOrder($contractAttachPendingList, (int)$id, false);
                        if (empty($promoted['ok'])) {
                            throw new \Exception($promoted['message'] ?: '合同附件绑定订单失败');
                        }
                        if (count($promoted['list']) !== count($contractAttachPendingList)) {
                            throw new \Exception('合同附件绑定不完整，已中止提交');
                        }
                        $encodedAttachments = OrderContractAttachmentService::encodeList($promoted['list']);
                        if ($encodedAttachments === null || OrderContractAttachmentService::listHasTempStorage($encodedAttachments)) {
                            throw new \Exception('合同附件仍处于临时目录，已中止提交');
                        }
                        $data['contract_attachments'] = $encodedAttachments;
                    } else {
                        $data['contract_attachments'] = null;
                    }
                }

                $lockedOrderForPhone = Db::name('crm_client_order')->where('id', $id)->lock(true)->find();
                if (empty($lockedOrderForPhone) || (int)($lockedOrderForPhone['is_deleted'] ?? 0) !== 0) {
                    throw new \Exception('订单不存在或已移入订单回收');
                }
                if ($autoSubmitFromDraft && OrderRecycleService::classifyOrderForDelete($lockedOrderForPhone) !== OrderRecycleService::CLASS_TRUE_DRAFT) {
                    throw new \Exception('提交审核失败，草稿保持原状态');
                }
                unset($data['pr_user_id']);
                if (!$canEditOrderPhone
                    || !PhonePrivacyService::canEditOrderPhone($lockedOrderForPhone)
                    || PhonePrivacyService::containsMaskedPhone($data['contact'] ?? '')
                ) {
                    $data['contact'] = (string)($lockedOrderForPhone['contact'] ?? '');
                    if (array_key_exists('cphone', $data)) {
                        $data['cphone'] = $lockedOrderForPhone['cphone'] ?? null;
                    }
                }

                // 事务锁内复核客户名称编辑权限：无权修改或并发丧失权限时强制保留订单原始 cname
                $lockedOrderCname = (string)($lockedOrderForPhone['cname'] ?? '');
                if (!$canEditOrderPhone || !PhonePrivacyService::canEditOrderName($lockedOrderForPhone)) {
                    $data['cname'] = $lockedOrderCname;
                } elseif ($trustedCustForName && !empty($trustedCustForName['kh_name'])) {
                    $data['cname'] = (string)$trustedCustForName['kh_name'];
                } elseif ($lockedOrderCname !== '' && (string)($data['cname'] ?? '') === PhonePrivacyService::maskCustomerName($lockedOrderCname)) {
                    $data['cname'] = $lockedOrderCname;
                }

                // 更新订单主表数据（含 from=draft 时的 check_status 提审字段，注意普通保存允许 MySQL 返回 0 表示值未变化）
                $mainUpdate = Db::name('crm_client_order')
                    ->where('id', $id)
                    ->where('is_deleted', 0);
                if ($autoSubmitFromDraft) {
                    $mainUpdate->where('check_status', 0);
                }
                $resMain = $mainUpdate->update($data);
                if ($resMain === false || ($autoSubmitFromDraft && (int)$resMain < 1)) {
                    throw new \Exception($autoSubmitFromDraft ? '提交审核失败，草稿保持原状态' : '主订单更新失败');
                }
                // 清除旧的明细行记录
                Db::name('crm_order_item')->where('order_id', $id)->delete();
                // 批量插入新的明细行数据
                if (!empty($itemsData)) {
                    $resItems = Db::name('crm_order_item')->insertAll($itemsData);
                    if ($resItems === false || $resItems != count($itemsData)) {
                        throw new \Exception('订单明细更新失败');
                    }
                }
                Db::commit();

                if ($contractAttachShouldWrite && !empty($contractAttachPendingList)) {
                    try {
                        OrderContractAttachmentService::cleanupTempSources($contractAttachPendingList, (int)$id);
                    } catch (\Exception $cleanupEx) {
                        // 订单已保存；清理失败只保留 tmp，不影响本次成功结果
                    }
                }

                if ($autoSubmitFromDraft) {
                    return json(['code' => 0, 'msg' => '保存成功，已提交审核']);
                }

                return json(['code' => 0, 'msg' => '编辑成功！']);
            } catch (\Throwable $e) {
                Db::rollback();
                // ===== 防重复提交：BEGIN =====
                if ($submitLockKey !== '') {
                    OrderService::releaseSubmitLock($submitLockKey);
                }
                // ===== 防重复提交：END =====
                $lockInfo = OrderRecycleService::detectLockException($e);
                if ($lockInfo['deadlock'] || $lockInfo['lock_timeout']) {
                    return json(['code' => -200, 'msg' => '当前订单正被其他操作处理中，请稍后重试']);
                }
                return json(['code' => -200, 'msg' => '编辑失败！' . $e->getMessage()]);
            }
        }

        // ====== GET 请求：加载编辑页面 ======
        $orderId = Request::param('id/d');
        $order = Db::name('crm_client_order')->where('id', $orderId)->where('is_deleted', 0)->find();
        if (!$order) {
            $this->error('该订单不存在或已移入订单回收');
        }
        // 编辑页占比回显字段兜底，确保 orderInfo 中不会丢失
        if (!array_key_exists('owner_profit_rate', $order) || $order['owner_profit_rate'] === null || $order['owner_profit_rate'] === '') {
            $order['owner_profit_rate'] = '100.00';
        }
        if (!array_key_exists('collaborator_profit_rate', $order) || $order['collaborator_profit_rate'] === null || $order['collaborator_profit_rate'] === '') {
            $order['collaborator_profit_rate'] = '0.00';
        }
        if (!array_key_exists('joint_person', $order) || $order['joint_person'] === null) {
            $order['joint_person'] = '';
        }
        $order['contract_attachment_list'] = OrderContractAttachmentService::enrichForView(
            $order['contract_attachments'] ?? null,
            (int)$orderId
        );
        // 读取该订单的所有产品明细行
        $items = Db::name('crm_order_item')->where('order_id', $orderId)->select();

        // 准备下拉选项数据（团队列表、来源列表、客户性质列表、运营人员列表等）
        $teamList   = $this->getTeamList();
        
        // ====== 解析收款账户展示名（与 details() 方法保持一致） ======
        // 优先使用 crm_receive_account 的最新账户名，而不是订单快照
        // 先保存原始快照名，避免在更新后被覆盖
        $originalSnapshotName = $order['bank_account_name'] ?? '';
        $currentAccountInfoForDisplay = null;
        if (!empty($order['bank_account'])) {
            $currentAccountId = $order['bank_account'];
            // 按 ID 查询账户表（不加 is_deleted 条件），获取最新账户信息
            $currentAccountInfoForDisplay = Db::name('crm_receive_account')
                ->where('id', $currentAccountId)
                ->field('id, account, is_deleted')
                ->find();
            
            $displayName = '';
            if ($currentAccountInfoForDisplay) {
                // 查到账户记录：使用最新的账户名，并根据 is_deleted 决定是否追加"（已删除）"
                $displayName = $currentAccountInfoForDisplay['account'] ?? '';
                if (isset($currentAccountInfoForDisplay['is_deleted']) && $currentAccountInfoForDisplay['is_deleted'] == 1) {
                    $displayName .= '（已删除）';
                }
            } else {
                // 查不到账户记录（被物理删除/异常）：回退使用订单快照名，并显示"（已删除）"
                $snapshotName = $originalSnapshotName;
                // 去掉可能已有的"（已删除）"标记，避免重复
                $snapshotName = str_replace('（已删除）', '', $snapshotName);
                $displayName = $snapshotName . '（已删除）';
            }
            
            // 覆盖订单的 bank_account_name 为计算后的展示名，供模板使用
            $order['bank_account_name'] = $displayName;
        }
        
        // ====== 构建 accountList（与 details() 方法保持一致） ======
        // 【收款账户快照模式】只显示未删除的账户（is_deleted=0）
        $accountList = Db::name('crm_receive_account')->where('is_deleted', 0)->field('id, account')->select();
        
        // 【收款账户快照模式】兼容已删除账户：如果当前订单的 bank_account 对应账户不在列表中，补充到列表头部
        if (!empty($order['bank_account'])) {
            $currentAccountId = $order['bank_account'];
            $foundInList = false;
            foreach ($accountList as $acc) {
                if ($acc['id'] == $currentAccountId) {
                    $foundInList = true;
                    break;
                }
            }
            // 如果当前订单的账户不在列表中（因为 is_deleted=1 或查不到），需要补充一个选项
            if (!$foundInList) {
                $displayAccountName = '';
                $statusSuffix = '';
                
                // 复用上面查询的结果，避免重复查询
                if ($currentAccountInfoForDisplay) {
                    // 若能按 ID 查到：用其最新 account 名，并按 is_deleted 决定是否加"（已删除）"
                    $displayAccountName = $currentAccountInfoForDisplay['account'] ?? '';
                    if (isset($currentAccountInfoForDisplay['is_deleted']) && $currentAccountInfoForDisplay['is_deleted'] == 1) {
                        $statusSuffix = '（已删除）';
                    }
                } else {
                    // 若查不到：用订单原始快照 bank_account_name（去掉可能已有的标记） + "（已删除）"
                    $snapshotName = $originalSnapshotName;
                    // 去掉可能已有的"（已删除）"标记，避免重复
                    $displayAccountName = str_replace('（已删除）', '', $snapshotName);
                    $statusSuffix = '（已删除）';
                }
                
                // 如果最终显示名称为空，使用订单原始快照名作为最后兜底
                if (empty($displayAccountName)) {
                    $snapshotName = $originalSnapshotName;
                    // 去掉可能已有的"（已删除）"标记，重新追加
                    $displayAccountName = str_replace('（已删除）', '', $snapshotName);
                    $statusSuffix = '（已删除）';
                }
                
                // 将该选项添加到列表头部，保证下拉框能正常选中
                if (!empty($displayAccountName)) {
                    array_unshift($accountList, [
                        'id' => $currentAccountId,
                        'account' => $displayAccountName . $statusSuffix
                    ]);
                }
            }
        }
        
        $this->assign('accountList', $accountList);
        $this->assign('teamList', $teamList);
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        $this->assign('personalCustomerTypes', self::CUSTOMER_TYPE_PERSONAL);
        $this->assign('companyCustomerTypes', self::CUSTOMER_TYPE_COMPANY);
        // 当前登录用户信息
        $currentAdmin = \app\admin\model\Admin::getMyInfo();
        $this->assign('username', $currentAdmin['username'] ?? Session::get('username'));
        $this->assign('team_name', $currentAdmin['team_name'] ?? Session::get('team_name'));

        // 从 crm_inquiry 表获取询盘来源列表（客户渠道）
        // 编辑页：启用集 + 仅追加当前订单历史停用渠道（名称作 value，展示可带「已停用」）
        $inquiryWhere = [];
        if ($currentAdmin['org'] && strpos($currentAdmin['org'], 'admin') === false) {
            $inquiryWhere[] = $this->getOrgWhere($currentAdmin['org']);
        }
        $inquiryQuery = Db::name('crm_inquiry');
        if (!empty($inquiryWhere)) {
            $inquiryQuery->where($inquiryWhere);
        }
        $inquiryList = $inquiryQuery
            ->where('status', '=', 0)
            ->field('id, inquiry_name, status')
            ->order('inquiry_name', 'asc')
            ->select();

        // 订单自身渠道快照（优先于客户 leads，避免客户改渠道覆盖历史订单回显）
        $orderSourceName = $this->stripDisabledChannelLabel(trim((string)($order['source'] ?? '')));
        $orderSourcePortSnapshot = $this->stripDisabledChannelLabel(trim((string)($order['source_port'] ?? '')));

        // 按名称反查历史询盘（含停用）；同名时用端口父子关系消歧，无法唯一则不强行取第一条
        $historicalInquiry = null;
        $historicalInquiryAmbiguous = false;
        if ($orderSourceName !== '') {
            $histInquiryQuery = Db::name('crm_inquiry')->where('inquiry_name', $orderSourceName);
            if (!empty($inquiryWhere)) {
                $histInquiryQuery->where($inquiryWhere);
            }
            $histCandidates = $histInquiryQuery->field('id, inquiry_name, status')->select();
            $histCount = is_array($histCandidates) ? count($histCandidates) : 0;
            if ($histCount === 1) {
                $historicalInquiry = $histCandidates[0];
            } elseif ($histCount > 1) {
                $resolved = false;
                if ($orderSourcePortSnapshot !== '') {
                    $candidateIds = array_map('intval', array_column($histCandidates, 'id'));
                    $portHits = Db::name('crm_inquiry_port')
                        ->where('port_name', $orderSourcePortSnapshot)
                        ->whereIn('inquiry_id', $candidateIds)
                        ->field('id, inquiry_id')
                        ->select();
                    $hitInquiryIds = array_values(array_unique(array_map('intval', array_column($portHits ?: [], 'inquiry_id'))));
                    if (count($hitInquiryIds) === 1) {
                        foreach ($histCandidates as $cand) {
                            if ((int)$cand['id'] === $hitInquiryIds[0]) {
                                $historicalInquiry = $cand;
                                $resolved = true;
                                break;
                            }
                        }
                    }
                }
                if (!$resolved) {
                    $disabledOnly = [];
                    foreach ($histCandidates as $cand) {
                        if ((int)($cand['status'] ?? 0) !== 0) {
                            $disabledOnly[] = $cand;
                        }
                    }
                    if (count($disabledOnly) === 1) {
                        $historicalInquiry = $disabledOnly[0];
                    } else {
                        $historicalInquiryAmbiguous = true;
                    }
                }
            }
        }

        // sourceList：value/text 分离；键与 value 永不为带后缀的展示名
        $sourceList = [];
        $enabledSourceNames = [];
        foreach ($inquiryList as $inquiry) {
            $name = (string)($inquiry['inquiry_name'] ?? '');
            if ($name === '') {
                continue;
            }
            $sourceList[] = ['value' => $name, 'text' => $name];
            $enabledSourceNames[$name] = true;
        }
        if ($orderSourceName !== '' && !isset($enabledSourceNames[$orderSourceName])) {
            $sourceList[] = [
                'value' => $orderSourceName,
                'text'  => $orderSourceName . '（已停用）',
            ];
        }
        $this->assign('sourceList', $sourceList);

        // 获取运营人员列表（以及按询盘来源分类的映射，用于联动下拉）
        $yyData = $this->getYyList();
        $operUserList = $yyData['_yyList'];
        $this->assign('operUserList', $operUserList);
        $this->assign('yyList', json_encode($yyData['yyList'], JSON_UNESCAPED_UNICODE));

        // 产品列表（含分类名）。无组织限制时查询所有产品
        $productQuery = Db::name('crm_products')->alias('p')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id');
        if (!empty($currentAdmin['org']) && strpos($currentAdmin['org'], 'admin') === false) {
            // 有组织限制时构造过滤条件
            $productQuery->where($this->getOrgWhere($currentAdmin['org'], 'p'));
        }
        // 使用新的软删除字段：只获取未删除的产品和供应商（is_deleted = 0）
        $productQuery->where([
            'p.is_deleted' => 0,
            'c.is_deleted' => 0,
        ]);
        $productRows = $productQuery
            ->group('p.product_name, c.category_name')
            ->field('MIN(p.id) as id, p.product_name, c.category_name')
            ->order('p.product_name', 'asc')
            ->select();
        
        // 处理已删除产品的回显：如果当前订单绑定的产品已删除，需要追加到列表中
        if (isset($items) && !empty($items)) {
            $existingProductIds = [];
            foreach ($items as $item) {
                if (!empty($item['product_id'])) {
                    $existingProductIds[] = (int)$item['product_id'];
                }
            }
            $existingProductIds = array_unique($existingProductIds);
            
            // 检查订单中的产品是否在未删除列表中
            if (!empty($existingProductIds)) {
                // 获取未删除列表中的产品ID
                $activeProductIds = array_column($productRows, 'id');
                
                // 查询订单中所有产品（包括已删除的），不加 is_deleted 限制
                $allProducts = Db::name('crm_products')->alias('p')
                    ->leftJoin('crm_product_category c', 'p.category_id = c.id')
                    ->where('p.id', 'in', $existingProductIds)
                    ->field('p.id, p.product_name, c.category_name, p.is_deleted as p_deleted, c.is_deleted as c_deleted')
                    ->select();
                
                // 找出已删除的产品（is_deleted = 1），追加到列表中用于回显
                foreach ($allProducts as $product) {
                    $productId = $product['id'];
                    // 如果产品不在未删除列表中，说明已被删除
                    if (!in_array($productId, $activeProductIds)) {
                        // 标记为已删除，并在分类名称中添加标识
                        $categoryName = $product['category_name'] ?: '无';
                        if (isset($product['p_deleted']) && $product['p_deleted'] == 1) {
                            $categoryName = '【已删除】' . $categoryName;
                        } elseif (isset($product['c_deleted']) && $product['c_deleted'] == 1) {
                            $categoryName = '【已删除】' . $categoryName;
                        }
                        $product['category_name'] = $categoryName;
                        $product['is_deleted'] = true; // 标记为已删除
                        // 将已删除的产品插入到列表开头，确保能回显
                        array_unshift($productRows, $product);
                    }
                }
                
                // 对于在订单中存在但查询不到的产品（可能已被物理删除），从订单明细中获取产品名称
                $foundProductIds = array_column($allProducts, 'id');
                foreach ($items as $item) {
                    if (!empty($item['product_id']) && !in_array($item['product_id'], $foundProductIds)) {
                        // 产品不存在于产品表中，但从订单明细中获取信息
                        if (!empty($item['product_name'])) {
                            $deletedProduct = [
                                'id' => $item['product_id'],
                                'product_name' => $item['product_name'],
                                'category_name' => '【已删除】无',
                                'is_deleted' => true
                            ];
                            // 将已删除的产品插入到列表开头
                            array_unshift($productRows, $deletedProduct);
                        }
                    }
                }
            }
        }
        
        $this->assign('productList', $productRows);

        // 协同人列表（历史代码保留；详情页不再使用 xm-select）
        $teamName = $currentAdmin['team_name'] ?? Session::get('team_name') ?: '';
        $adminList = Db::name('admin')
            ->where('group_id', '<>', 1)
            ->whereIn('group_id', [10, 11, 14, 17, 18, 19, 21, 22])
            ->field('admin_id, username')
            ->select();
        $collaboratorData = [];
        $currentJpIds = [];
        if (!empty($order['joint_person'])) {
            $currentJpIds = explode(',', $order['joint_person']);
        }
        foreach ($adminList as $admin) {
            $item = ['name' => $admin['username'], 'value' => $admin['admin_id']];
            if (in_array($admin['admin_id'], $currentJpIds)) {
                $item['selected'] = true;  // 默认选中已有协同人
            }
            $collaboratorData[] = $item;
        }
        $this->assign('collaboratorList', json_encode($collaboratorData, JSON_UNESCAPED_UNICODE));

        // 详情页专用展示字段（只读）：协同人 + 占比
        $order['joint_person_display'] = $this->buildJointPersonDisplay($order['joint_person'] ?? '');
        $order['owner_profit_rate_display'] = $this->formatRateDisplay($order['owner_profit_rate'] ?? null, 100);
        $order['collaborator_profit_rate_display'] = $this->formatRateDisplay($order['collaborator_profit_rate'] ?? null, 0);

        // 产品经理列表（group_id = 13/14）
        $extraManagerIds = []; // 李营，可为空数组 [] 表示不额外包含任何人
        $managerList = Db::name('admin')
            ->where(function($q) use ($extraManagerIds){
                $q->whereIn('group_id', [13, 14, 18, 19, 22]);
                if (!empty($extraManagerIds)) {
                    $q->whereOr('admin_id', 'in', $extraManagerIds);   // ✅ TP5.1 兼容
                }
            })
            ->field('admin_id, username')
            ->order('username', 'asc')
            ->select();
        
        $this->assign('managerList', $managerList);


        // 获取来源端口列表（按来源名称分组；shopList 键必须为原始来源名）
        $shopList = [];
        $shopPortRowsBySource = []; // 原始名 => [['id','port_name','status'], ...]
        foreach ($inquiryList as $inquiry) {
            $inquiryName = $inquiry['inquiry_name'];
            $inquiryId = $inquiry['id'];

            $ports = Db::name('crm_inquiry_port')
                ->where('inquiry_id', $inquiryId)
                ->where('status', '=', 0)
                ->field('id, port_name, status')
                ->order('port_name', 'asc')
                ->select();

            $rows = [];
            $shops = [];
            foreach ($ports as $port) {
                $rows[] = [
                    'id' => $port['id'],
                    'port_name' => $port['port_name'],
                    'status' => (int)($port['status'] ?? 0),
                ];
                $shops[] = [
                    'id' => $port['id'],
                    'name' => $port['port_name']
                ];
            }

            if (!empty($shops)) {
                $shopList[$inquiryName] = $shops;
                $shopPortRowsBySource[$inquiryName] = $rows;
            }
        }

        // 端口回显：优先订单自身 source_port 快照，仅在订单为空时才回退 leads（避免客户改渠道抢占）
        $orderSourcePort = $orderSourcePortSnapshot;
        if ($orderSourcePort === '' && !empty($order['contact'])) {
            try {
                $custphone = OrderService::normalizeContact($order['contact']);
                $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $custphone)->find();
                if ($coninfo && !empty($coninfo['leads_id'])) {
                    $custinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
                    if ($custinfo) {
                        $columns = Db::query("SHOW COLUMNS FROM `crm_leads` LIKE 'source_port'");
                        if (!empty($columns) && isset($custinfo['source_port']) && !empty($custinfo['source_port'])) {
                            $orderSourcePort = $this->stripDisabledChannelLabel(trim((string)$custinfo['source_port']));
                        }
                    }
                }
            } catch (\Exception $e) {
                // 忽略错误，保持为空
            }
        }

        // 历史端口 ID：限定父来源后按名反查；无法唯一确定时不任意取第一条
        $orderSourcePortId = '';
        $historicalPortRow = null;
        if ($orderSourcePort !== '') {
            $portLookup = Db::name('crm_inquiry_port')->where('port_name', $orderSourcePort);
            if ($historicalInquiry && !empty($historicalInquiry['id'])) {
                $portLookup->where('inquiry_id', (int)$historicalInquiry['id']);
            } elseif ($orderSourceName !== '' && !$historicalInquiryAmbiguous) {
                // 无唯一历史 inquiry 行时，仍可按「父来源名」收窄，避免跨来源同名端口误绑
                $nameScopedIds = Db::name('crm_inquiry')->where('inquiry_name', $orderSourceName);
                if (!empty($inquiryWhere)) {
                    $nameScopedIds->where($inquiryWhere);
                }
                $scoped = $nameScopedIds->column('id');
                if (!empty($scoped)) {
                    $portLookup->whereIn('inquiry_id', $scoped);
                }
            }
            $portHits = $portLookup->field('id, inquiry_id, port_name, status')->select();
            $portHitCount = is_array($portHits) ? count($portHits) : 0;
            if ($portHitCount === 1) {
                $historicalPortRow = $portHits[0];
                $orderSourcePortId = (string)$historicalPortRow['id'];
                if (!$historicalInquiry && !empty($historicalPortRow['inquiry_id'])) {
                    $historicalInquiry = Db::name('crm_inquiry')
                        ->where('id', (int)$historicalPortRow['inquiry_id'])
                        ->field('id, inquiry_name, status')
                        ->find();
                }
            }
            // portHitCount!==1：保持空 ID，前端仍可用名称兜底匹配；不误绑
        }

        // 仅把「当前订单所需」的历史停用端口并入对应来源分组（不把全部停用端口灌进下拉）
        if ($orderSourceName !== '' && $orderSourcePortId !== '') {
            $svc = new \app\admin\service\InquiryChannelStatusService();
            $baseRows = $shopPortRowsBySource[$orderSourceName] ?? [];
            // 若历史来源本身不在启用集，先把其启用子端口载入（通常为空），再 merge 当前停用端口
            if (empty($baseRows) && $historicalInquiry && !empty($historicalInquiry['id'])) {
                $extraEnabled = Db::name('crm_inquiry_port')
                    ->where('inquiry_id', (int)$historicalInquiry['id'])
                    ->where('status', '=', 0)
                    ->field('id, port_name, status')
                    ->order('port_name', 'asc')
                    ->select();
                foreach ($extraEnabled ?: [] as $ep) {
                    $baseRows[] = [
                        'id' => $ep['id'],
                        'port_name' => $ep['port_name'],
                        'status' => (int)($ep['status'] ?? 0),
                    ];
                }
            }
            $mergedRows = $svc->mergeDisabledPortsByIds($baseRows, [(int)$orderSourcePortId]);
            $shops = [];
            foreach ($mergedRows as $row) {
                $shops[] = [
                    'id' => $row['id'],
                    'name' => $row['port_name'], // merge 已对停用端口追加「（已停用）」展示名；id 不变
                ];
            }
            if (!empty($shops)) {
                $shopList[$orderSourceName] = $shops;
            }
        } elseif ($orderSourceName !== '' && $orderSourcePort !== '' && $orderSourcePortId === '') {
            // 无法唯一反查端口 ID：仍保证 shopList 有该来源键，用名称作 value 兜底回显（POST 侧按名称保留）
            $shops = $shopList[$orderSourceName] ?? [];
            $exists = false;
            foreach ($shops as $shop) {
                if ((string)($shop['name'] ?? '') === $orderSourcePort
                    || (string)($shop['id'] ?? '') === $orderSourcePort) {
                    $exists = true;
                    break;
                }
            }
            if (!$exists) {
                $shops[] = [
                    'id' => $orderSourcePort,
                    'name' => $orderSourcePort . '（已停用）',
                ];
                $shopList[$orderSourceName] = $shops;
            }
        }

        $this->assign('shopList', json_encode($shopList, JSON_UNESCAPED_UNICODE));

        // 将 source_port 值（端口名称）和 source_port_id（端口ID，用于前端回显）添加到订单信息中
        // 强制回写订单快照名，避免被 leads 覆盖后前端 form.val 与 option 对不上
        $order['source'] = $orderSourceName !== '' ? $orderSourceName : ($order['source'] ?? '');
        $order['source_port'] = $orderSourcePort;
        $order['source_port_id'] = $orderSourcePortId;

        $canEditPhone = PhonePrivacyService::canEditOrderPhone($order) ? 1 : 0;
        $order = PhonePrivacyService::maskOrderRow($order);
        $this->assign('canEditPhone', $canEditPhone);
        $this->assign('canViewFullPhone', $canEditPhone);
        // 将订单主表和明细数据分配给模板
        $this->assign('orderInfo', $order);
        $this->assign('orderItems', $items);
        return $this->fetch('order/edit');
    }


    // 显示订单详情（仅限未软删除订单；已移入订单回收的订单须走 Order/recycleDetails）
    public function details()
    {
        if (request()->isPost()) {
            return json([
                'code' => 0,
                'msg'  => '订单详情页为只读页面，不允许保存修改',
            ]);
        }

        // ====== GET 请求：加载只读详情页面 ======
        $orderId = Request::param('id/d');
        $order = Db::name('crm_client_order')
            ->where('id', $orderId)
            ->where('is_deleted', 0)
            ->find();
        if (!$order) {
            $this->error('该订单不存在或已移入订单回收');
        }

        return $this->renderOrderReadonlyDetail($order, false, []);
    }

    /**
     * 订单回收只读详情（仅 admin 与白名单账号可访问，且仅允许查看 is_deleted=1 订单）
     */
    public function recycleDetails()
    {
        if (request()->isPost()) {
            return json([
                'code' => -200,
                'msg'  => '订单回收详情页为只读页面，不允许保存修改',
            ], 405);
        }

        $orderId = Request::param('id/d', 0);
        $res = OrderRecycleService::getRecycleOrderForReadonlyDetail((int)$orderId);
        if (empty($res['ok'])) {
            $httpStatus = (int)($res['http_status'] ?? 403);
            if (request()->isAjax()) {
                return json(['code' => -200, 'msg' => $res['msg']], $httpStatus);
            }
            $this->error($res['msg']);
        }

        return $this->renderOrderReadonlyDetail($res['order'], true, $res['meta'] ?? []);
    }

    /**
     * 渲染只读订单详情模板（普通订单详情与订单回收只读详情共用）
     *
     * @param array $order
     * @param bool $isRecycled
     * @param array $recycleMeta
     * @return mixed
     */
    protected function renderOrderReadonlyDetail(array $order, bool $isRecycled = false, array $recycleMeta = [])
    {
        $orderId = (int)($order['id'] ?? 0);
        // 询盘来源等字段规范化，避免前后空格导致下拉无法选中
        $order['source'] = trim((string)($order['source'] ?? ''));
        if (isset($order['source_port'])) {
            $order['source_port'] = trim((string)($order['source_port'] ?? ''));
        }
        if (isset($order['province'])) {
            $order['province'] = trim((string)($order['province'] ?? ''));
        }
        if (isset($order['city'])) {
            $order['city'] = trim((string)($order['city'] ?? ''));
        }

        $order = OrderImageService::enrichOrderForEditView($order);
        $order['contract_attachment_list'] = OrderContractAttachmentService::enrichForView(
            $order['contract_attachments'] ?? null,
            (int)$orderId
        );

        // 读取该订单的所有产品明细行
        $items = Db::name('crm_order_item')->where('order_id', $orderId)->select();

        // 准备下拉选项数据（团队列表、来源列表、客户性质列表、运营人员列表等）
        $teamList   = $this->getTeamList();
        $sourceList = Db::name('crm_client_status')->distinct(true)->column('status_name');
        // 使用 array_map 和 trim 去除每个值的前后空格
        $sourceList = array_map('trim', $sourceList);
        // 兜底：当前订单的询盘来源若不在列表中（被删/改名），塞入列表头部，保证详情页能正确选中
        if (!empty($order['source']) && !in_array($order['source'], $sourceList, true)) {
            array_unshift($sourceList, $order['source']);
        }
        //var_dump($sourceList);
        // ====== 解析收款账户展示名（与 edit() 方法保持一致） ======
        // 优先使用 crm_receive_account 的最新账户名，而不是订单快照
        // 先保存原始快照名，避免在更新后被覆盖
        $originalSnapshotName = $order['bank_account_name'] ?? '';
        $currentAccountInfoForDisplay = null;
        if (!empty($order['bank_account'])) {
            $currentAccountId = $order['bank_account'];
            // 按 ID 查询账户表（不加 is_deleted 条件），获取最新账户信息
            $currentAccountInfoForDisplay = Db::name('crm_receive_account')
                ->where('id', $currentAccountId)
                ->field('id, account, is_deleted')
                ->find();
            
            $displayName = '';
            if ($currentAccountInfoForDisplay) {
                // 查到账户记录：使用最新的账户名，并根据 is_deleted 决定是否追加"（已删除）"
                $displayName = $currentAccountInfoForDisplay['account'] ?? '';
                if (isset($currentAccountInfoForDisplay['is_deleted']) && $currentAccountInfoForDisplay['is_deleted'] == 1) {
                    $displayName .= '（已删除）';
                }
            } else {
                // 查不到账户记录（被物理删除/异常）：回退使用订单快照名，并显示"（已删除）"
                $snapshotName = $originalSnapshotName;
                // 去掉可能已有的"（已删除）"标记，避免重复
                $snapshotName = str_replace('（已删除）', '', $snapshotName);
                $displayName = $snapshotName . '（已删除）';
            }
            
            // 覆盖订单的 bank_account_name 为计算后的展示名，供模板使用
            $order['bank_account_name'] = $displayName;
        }
        
        // ====== 构建 accountList（与 edit() 方法保持一致） ======
        // 【收款账户快照模式】只显示未删除的账户（is_deleted=0）
        $accountList = Db::name('crm_receive_account')->where('is_deleted', 0)->field('id, account')->select();
        
        // 【收款账户快照模式】兼容已删除账户：如果当前订单的 bank_account 对应账户不在列表中，补充到列表头部
        if (!empty($order['bank_account'])) {
            $currentAccountId = $order['bank_account'];
            $foundInList = false;
            foreach ($accountList as $acc) {
                if ($acc['id'] == $currentAccountId) {
                    $foundInList = true;
                    break;
                }
            }
            // 如果当前订单的账户不在列表中（因为 is_deleted=1 或查不到），需要补充一个选项
            if (!$foundInList) {
                $displayAccountName = '';
                $statusSuffix = '';
                
                // 复用上面查询的结果，避免重复查询
                if ($currentAccountInfoForDisplay) {
                    // 若能按 ID 查到：用其最新 account 名，并按 is_deleted 决定是否加"（已删除）"
                    $displayAccountName = $currentAccountInfoForDisplay['account'] ?? '';
                    if (isset($currentAccountInfoForDisplay['is_deleted']) && $currentAccountInfoForDisplay['is_deleted'] == 1) {
                        $statusSuffix = '（已删除）';
                    }
                } else {
                    // 若查不到：用订单原始快照 bank_account_name（去掉可能已有的标记） + "（已删除）"
                    $snapshotName = $originalSnapshotName;
                    // 去掉可能已有的"（已删除）"标记，避免重复
                    $displayAccountName = str_replace('（已删除）', '', $snapshotName);
                    $statusSuffix = '（已删除）';
                }
                
                // 如果最终显示名称为空，使用订单原始快照名作为最后兜底
                if (empty($displayAccountName)) {
                    $snapshotName = $originalSnapshotName;
                    // 去掉可能已有的"（已删除）"标记，重新追加
                    $displayAccountName = str_replace('（已删除）', '', $snapshotName);
                    $statusSuffix = '（已删除）';
                }
                
                // 将该选项添加到列表头部，保证下拉框能正常选中
                if (!empty($displayAccountName)) {
                    array_unshift($accountList, [
                        'id' => $currentAccountId,
                        'account' => $displayAccountName . $statusSuffix
                    ]);
                }
            }
        }
        
        $this->assign('accountList', $accountList);
        $this->assign('teamList', $teamList);
        $this->assign('sourceList', $sourceList);
        $this->assign('customer_type', self::CUSTOMER_TYPE);
        // 当前登录用户信息
        $currentAdmin = \app\admin\model\Admin::getMyInfo();
        $this->assign('username', $currentAdmin['username'] ?? Session::get('username'));
        $this->assign('team_name', $currentAdmin['team_name'] ?? Session::get('team_name'));
        // 获取运营人员列表（以及按询盘来源分类的映射，用于联动下拉）
        $yyData = $this->getYyList();
        $operUserList = $yyData['_yyList'];
        $this->assign('operUserList', $operUserList);
        $this->assign('yyList', json_encode($yyData['yyList'], JSON_UNESCAPED_UNICODE));

        // 产品列表（含分类名）。详情页需要显示所有产品（包括已删除的），用于展示历史订单
        // 详情页查询所有产品（不加 is_deleted 限制），用于显示历史数据
        $productQuery = Db::name('crm_products')->alias('p')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id');
        if (!empty($currentAdmin['org']) && strpos($currentAdmin['org'], 'admin') === false) {
            // 有组织限制时构造过滤条件
            $productQuery->where($this->getOrgWhere($currentAdmin['org'], 'p'));
        }
        $productRows = $productQuery
            ->group('p.product_name, c.category_name')
            ->field('MIN(p.id) as id, p.product_name, c.category_name, MAX(p.is_deleted) as p_deleted, MAX(c.is_deleted) as c_deleted')
            ->order('p.product_name', 'asc')
            ->select();
        
        // 标记已删除的产品（is_deleted = 1）
        foreach ($productRows as &$product) {
            if ((isset($product['p_deleted']) && $product['p_deleted'] == 1) || 
                (isset($product['c_deleted']) && $product['c_deleted'] == 1)) {
                $product['is_deleted'] = true; // 标记为已删除
            }
        }
        unset($product); // 释放引用
        
        // 获取订单中已有的产品ID，检查是否有已被物理删除的产品
        // 如果产品不存在于产品表中，从订单明细中获取产品名称
        if (isset($items) && !empty($items)) {
            $existingProductIds = [];
            foreach ($items as $item) {
                if (!empty($item['product_id'])) {
                    $existingProductIds[] = (int)$item['product_id'];
                }
            }
            $existingProductIds = array_unique($existingProductIds);
            
            // 检查订单中的产品是否都在产品列表中
            if (!empty($existingProductIds)) {
                $foundProductIds = array_column($productRows, 'id');
                foreach ($items as $item) {
                    if (!empty($item['product_id']) && !in_array($item['product_id'], $foundProductIds)) {
                        // 产品不存在于产品表中（可能已被物理删除），从订单明细中获取信息
                        if (!empty($item['product_name'])) {
                            $productRows[] = [
                                'id' => $item['product_id'],
                                'product_name' => $item['product_name'],
                                'category_name' => '无',
                                'p_deleted' => 1,
                                'c_deleted' => 1,
                                'is_deleted' => true
                            ];
                        }
                    }
                }
            }
        }
        
        $this->assign('productList', $productRows);

        // 协同人列表（xm-select 数据格式）
        $teamName = $currentAdmin['team_name'] ?? Session::get('team_name') ?: '';
        $adminList = Db::name('admin')
            ->where('group_id', '<>', 1)
            ->whereIn('group_id', [10, 11, 14, 17, 18, 19, 21, 22])
            ->field('admin_id, username')
            ->select();
        $collaboratorData = [];
        $currentJpIds = [];
        if (!empty($order['joint_person'])) {
            $currentJpIds = explode(',', $order['joint_person']);
        }
        foreach ($adminList as $admin) {
            $item = ['name' => $admin['username'], 'value' => $admin['admin_id']];
            if (in_array($admin['admin_id'], $currentJpIds)) {
                $item['selected'] = true;  // 默认选中已有协同人
            }
            $collaboratorData[] = $item;
        }
        $this->assign('collaboratorList', json_encode($collaboratorData, JSON_UNESCAPED_UNICODE));

        // 详情页专用展示字段（只读）：协同人 + 占比
        $order['joint_person_display'] = $this->buildJointPersonDisplay($order['joint_person'] ?? '');
        $order['owner_profit_rate_display'] = $this->formatRateDisplay($order['owner_profit_rate'] ?? null, 100);
        $order['collaborator_profit_rate_display'] = $this->formatRateDisplay($order['collaborator_profit_rate'] ?? null, 0);

        // 产品经理列表（group_id = 14）
        $extraManagerIds = []; // 李营，可为空数组 [] 表示不额外包含任何人
        $managerList = Db::name('admin')
            ->where(function($q) use ($extraManagerIds){
                $q->whereIn('group_id', [13, 14, 18, 19, 22]);
                if (!empty($extraManagerIds)) {
                    $q->whereOr('admin_id', 'in', $extraManagerIds);   // ✅ TP5.1 兼容
                }
            })
            ->field('admin_id, username')
            ->order('username', 'asc')
            ->select();
        
        $this->assign('managerList', $managerList);


        $this->assign('canViewFullPhone', PhonePrivacyService::canViewFullOrderPhone($order) ? 1 : 0);
        $order = PhonePrivacyService::maskOrderRow($order);
        // 将订单主表和明细数据分配给模板
        $this->assign('orderInfo', $order);
        $this->assign('orderItems', $items);
        $this->assign('isRecycledOrder', $isRecycled ? 1 : 0);
        $this->assign('recycleMeta', [
            'deleted_by_name' => (string)($recycleMeta['deleted_by_name'] ?? ''),
            'deleted_at'      => (string)($recycleMeta['deleted_at'] ?? ''),
            'delete_reason'   => (string)($recycleMeta['delete_reason'] ?? ''),
        ]);
        return $this->fetch('order/details');
    }


    /**
     * 删除订单（仅 POST + CSRF + 服务端白名单与状态从严分流）：
     * - 审核通过 → 软删除进入订单回收
     * - 真正审核失败 → 关联阻断检查通过后物理删除
     * - 待审核 / 草稿 / 未知冲突状态 → 拒绝
     */
    public function del()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求，仅支持 POST 提交'], 405);
        }

        $csrfCheck = OrderRecycleService::validateCsrfToken(Request::post('csrf_token'));
        if (empty($csrfCheck['ok'])) {
            return json(['code' => -200, 'msg' => $csrfCheck['msg']]);
        }

        $id = (int)Request::post('id', 0);
        $reason = (string)Request::post('delete_reason', Request::post('reason', ''));

        $res = OrderRecycleService::deleteOrder($id, $reason);
        $httpStatus = (int)($res['http_status'] ?? 200);
        unset($res['http_status']);
        if ($httpStatus === 401 || $httpStatus === 403) {
            return json($res, $httpStatus);
        }
        return json($res);
    }

    /**
     * 业绩订单 → 订单回收页面与分页检索接口（仅 admin 与白名单账号可访问）
     */
    public function recycleindex()
    {
        $op = OrderRecycleService::resolveCurrentOperator();
        if (empty($op['valid']) || !OrderRecycleService::canAccessRecycleBin($op)) {
            if (request()->isPost() || request()->isAjax()) {
                return json(['code' => 403, 'msg' => '您无权访问订单回收', 'count' => 0, 'data' => []], 403);
            }
            $this->error('您无权访问订单回收');
        }

        if (request()->isPost() || request()->isAjax()) {
            $res = OrderRecycleService::searchRecycleList(Request::param());
            $httpStatus = (int)($res['http_status'] ?? 200);
            unset($res['http_status']);
            if ($httpStatus === 401 || $httpStatus === 403) {
                return json($res, $httpStatus);
            }
            return json($res);
        }

        $teamList = $this->getTeamList();
        $this->assign('teamList', $teamList);
        $this->assign('canForceDeleteRecycle', OrderRecycleService::canForceDeleteOrder($op) ? 1 : 0);
        $this->assign('canSearchRecyclePhone', PhonePrivacyService::hasFullPhonePrivilege() ? 1 : 0);
        $this->assign('orderRecycleCsrfToken', OrderRecycleService::ensureCsrfToken());
        return $this->fetch('order/recycleindex');
    }

    /**
     * 订单回收 → 恢复已软删除订单（仅 POST + CSRF + 白名单）
     */
    public function restore()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求，仅支持 POST 提交'], 405);
        }

        $csrfCheck = OrderRecycleService::validateCsrfToken(Request::post('csrf_token'));
        if (empty($csrfCheck['ok'])) {
            return json(['code' => -200, 'msg' => $csrfCheck['msg']]);
        }

        $id = (int)Request::post('id', 0);
        $note = (string)Request::post('restore_note', Request::post('note', ''));

        $res = OrderRecycleService::restoreOrder($id, $note);
        $httpStatus = (int)($res['http_status'] ?? 200);
        unset($res['http_status']);
        if ($httpStatus === 401 || $httpStatus === 403) {
            return json($res, $httpStatus);
        }
        return json($res);
    }

    /**
     * 订单回收 → 永久删除（仅 POST + CSRF + 超级管理员 admin(1) + 完整订单号二次确认 + 关联硬阻断）
     */
    public function forceDelete()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求，仅支持 POST 提交'], 405);
        }

        if (!OrderRecycleService::canForceDeleteOrder()) {
            return json(['code' => -200, 'msg' => '仅超级管理员可执行永久删除操作'], 403);
        }

        $csrfCheck = OrderRecycleService::validateCsrfToken(Request::post('csrf_token'));
        if (empty($csrfCheck['ok'])) {
            return json(['code' => -200, 'msg' => $csrfCheck['msg']]);
        }

        $id = (int)Request::post('id', 0);
        $confirmOrderNo = (string)Request::post('confirm_order_no', '');
        $note = (string)Request::post('note', '');

        $res = OrderRecycleService::forceDeleteOrder($id, $confirmOrderNo, $note);
        $httpStatus = (int)($res['http_status'] ?? 200);
        unset($res['http_status']);
        if ($httpStatus === 401 || $httpStatus === 403) {
            return json($res, $httpStatus);
        }
        return json($res);
    }


    //订单审核通过的处理
    public function passIndex()
    {
        $id = (int)Request::param('id');
        $auditUserId = (int)Session::get('aid');
        $res = $this->doPassOrder($id, $auditUserId);
        return json([
            'code' => $res['success'] ? 0 : -200,
            'msg'  => $res['msg'],
            'data' => $res['data'] ?? [],
        ]);
    }

    /**
     * 批量审核通过（待审核订单）
     * 支持 ids=[1,2,3] 或 ids="1,2,3"
     */
    public function passBatchIndex()
    {
        if (!request()->isPost()) {
            return json(['code' => 0, 'msg' => '非法请求']);
        }

        $ids = input('post.ids');
        $idsArr = [];
        if (is_array($ids)) {
            $idsArr = $ids;
        } elseif (is_string($ids)) {
            $idsArr = explode(',', $ids);
        }

        $idsArr = array_values(array_unique(array_filter(array_map(function ($v) {
            $v = is_string($v) ? trim($v) : $v;
            if ($v === '' || $v === null) return null;
            if (is_numeric($v)) return (int)$v;
            return null;
        }, $idsArr), function ($v) {
            return !empty($v) && (int)$v > 0;
        })));

        if (empty($idsArr)) {
            return json(['code' => 0, 'msg' => '请选择要审核的订单']);
        }

        $auditUserId = (int)session('aid');
        $succ = 0;
        $fail = 0;
        $failReasons = [];

        foreach ($idsArr as $orderId) {
            $r = $this->doPassOrder((int)$orderId, $auditUserId);
            if (!empty($r['success'])) {
                $succ++;
            } else {
                $fail++;
                $reason = $r['msg'] ?? '失败';
                if (!isset($failReasons[$reason])) $failReasons[$reason] = 0;
                $failReasons[$reason]++;
            }
        }

        if ($succ > 0 && $fail === 0) {
            return json(['code' => 0, 'msg' => '批量审核成功，共通过 ' . $succ . ' 条订单']);
        }
        if ($succ > 0 && $fail > 0) {
            $reasonText = '';
            if (!empty($failReasons)) {
                $parts = [];
                foreach ($failReasons as $k => $n) $parts[] = $k . ' ' . $n . ' 条';
                $reasonText = '（失败原因：' . implode('；', $parts) . '）';
            }
            return json(['code' => 0, 'msg' => '成功通过 ' . $succ . ' 条，失败 ' . $fail . ' 条' . $reasonText]);
        }

        $reasonText = '';
        if (!empty($failReasons)) {
            $parts = [];
            foreach ($failReasons as $k => $n) $parts[] = $k . ' ' . $n . ' 条';
            $reasonText = '（' . implode('；', $parts) . '）';
        }
        return json(['code' => 0, 'msg' => '批量审核失败，全部失败' . $reasonText]);
    }

    /**
     * 单条订单审核通过的通用逻辑（供 passIndex / passBatchIndex 复用）
     * @return array ['success'=>bool,'msg'=>string,'data'=>array]
     */
    private function doPassOrder($orderId, $auditUserId)
    {
        $orderId = (int)$orderId;
        $auditUserId = (int)$auditUserId;

        if ($orderId <= 0) {
            return ['success' => false, 'msg' => '参数错误', 'data' => []];
        }

        $orderinfo = Db::table('crm_client_order')->where('id', $orderId)->where('is_deleted', 0)->find();
        if (!$orderinfo) {
            return ['success' => false, 'msg' => '订单不存在或已移入订单回收', 'data' => []];
        }

        // 权限校验：与 pendingClientSearch 可见规则保持一致
        $aid = (int)session('aid');
        $username = session('username') ?? '';
        $groupId = (int)Db::name('admin')->where('admin_id', $aid)->value('group_id');
        $canViewAll = ($aid === 1) || in_array($groupId, [13, 15], true);
        if (!$canViewAll) {
            if (empty($username) || (($orderinfo['pr_user'] ?? '') != $username && ($orderinfo['at_user'] ?? '') != $username)) {
                return ['success' => false, 'msg' => '无权限审核该订单', 'data' => []];
            }
        }

        // 只允许处理待审核订单
        if ((int)($orderinfo['check_status'] ?? 0) !== 1) {
            return ['success' => false, 'msg' => '订单状态不是待审核', 'data' => []];
        }

        // 根据联系方式找到线索并更新成交状态
        $custphone = trim(preg_replace('/[+\-\s]/', '', (string)($orderinfo['contact'] ?? '')));
        if ($custphone === '') {
            return ['success' => false, 'msg' => '联系方式为空', 'data' => []];
        }

        $coninfo = Db::name('crm_contacts')
            ->where('is_delete', 0)
            ->where('contact_value', $custphone)
            ->find();

        if (!$coninfo) {
            return ['success' => false, 'msg' => '该客户信息没有找到', 'data' => []];
        }

        $custinfo = Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
        if (!$custinfo) {
            return ['success' => false, 'msg' => '客户线索不存在', 'data' => []];
        }

        $now = date('Y-m-d H:i:s');

        Db::startTrans();
        try {
            // 防并发：带上 check_status=1 且 is_deleted=0，避免重复审核或审核已删除订单
            $result = Db::table('crm_client_order')
                ->where('id', $orderId)
                ->where('check_status', 1)
                ->where('is_deleted', 0)
                ->update([
                    'check_status'  => 2,
                    'audit_user_id' => $auditUserId,
                    'audit_time'    => $now,
                    'audit_remark'  => '审核通过',
                ]);

            if (!$result) {
                Db::rollback();
                return ['success' => false, 'msg' => '订单通过失败', 'data' => []];
            }

            Db::table('crm_leads')->where('id', $custinfo['id'])->update(['issuccess' => 1]);

            // 插入审核通过通知（保持与现有 passIndex 风格一致）
            Db::name('crm_order_notifications')->insert([
                'order_id'     => $orderId,
                'order_no'     => $orderinfo['order_no'],
                'contact'      => $orderinfo['contact'],
                'type'         => 1, // 1=审核通过
                'message'      => '订单编号为' . $orderinfo['order_no'] . '的订单已经通过审核',
                'target_user'  => $orderinfo['pr_user'], // 订单负责人
                'is_read'      => 0,
                'create_time'  => $now,
            ]);

            Db::commit();
        } catch (\Throwable $e) {
            Db::rollback();
            return ['success' => false, 'msg' => '批量审核异常：' . $e->getMessage(), 'data' => []];
        }

        // 插入通知后，执行自动归档/软删除（避免影响主事务）
        try {
            $this->autoTrimNotifications($orderinfo['pr_user']);
        } catch (\Throwable $e) {
            // 静默
        }

        return ['success' => true, 'msg' => '订单通过成功', 'data' => []];
    }

    /**
     * 审核拒绝接口的登录与角色校验。
     * 与待审核页拒绝按钮一致：超级管理员，或产品总监、财务专员。
     * 身份只取服务端会话，不读取前端传入的审核人。
     *
     * @return \think\response\Json|null 通过时返回 null
     */
    private function rejectAuditorDeniedResponse()
    {
        $aid = (int)session('aid');
        if ($aid <= 0) {
            return json(['code' => 0, 'msg' => '请先登录']);
        }
        if (!OrderService::canAuditRejectOrder()) {
            return json(['code' => 0, 'msg' => '您没有审核拒绝权限']);
        }
        return null;
    }

    //订单审核拒绝的处理
    public function rejectIndex()
    {
        if (!request()->isPost()) {
            return json(['code' => 0, 'msg' => '非法请求']);
        }

        $denied = $this->rejectAuditorDeniedResponse();
        if ($denied !== null) {
            return $denied;
        }

        $id = input('post.id/d', 0);
        $rawReason = input('post.audit_remark', '');
        if (!is_scalar($rawReason)) {
            return json(['code' => 0, 'msg' => '拒绝理由格式不正确']);
        }

        $result = OrderService::rejectPendingOrder($id, (string)$rawReason, (int)session('aid'));
        if (empty($result['success'])) {
            return json(['code' => 0, 'msg' => isset($result['msg']) ? (string)$result['msg'] : '操作失败，请重试']);
        }

        // 通知修剪放在拒绝事务提交之后，修剪失败不能把已成功的拒绝报成失败
        $targetUser = isset($result['target_user']) ? (string)$result['target_user'] : '';
        try {
            $this->autoTrimNotifications($targetUser);
        } catch (\Throwable $e) {
            try {
                \think\facade\Log::write('[OrderReject] 通知修剪失败：' . $e->getMessage(), 'error');
            } catch (\Throwable $logError) {
            }
        }

        return json(['code' => 1, 'msg' => '已拒绝该订单']);
    }

    /**
     * 拒绝弹窗：最近 10 条不重复的历史拒绝理由（只读）
     */
    public function rejectReasonOptions()
    {
        if (!request()->isPost()) {
            return json(['code' => 0, 'msg' => '非法请求', 'data' => []]);
        }

        $denied = $this->rejectAuditorDeniedResponse();
        if ($denied !== null) {
            return $denied;
        }

        $result = OrderService::listRecentRejectReasons();
        if (empty($result['success'])) {
            return json([
                'code' => 0,
                'msg'  => isset($result['msg']) ? (string)$result['msg'] : '历史理由暂时无法加载',
                'data' => [],
            ]);
        }

        return json([
            'code' => 1,
            'msg'  => '获取成功',
            'data' => isset($result['data']) && is_array($result['data']) ? $result['data'] : [],
        ]);
    }

    
    /**
     * ★★★ 新增：审核失败订单重新提交到“待审核” ★★★
     */
    public function resubmitIndex()
    {
        if (!request()->isPost()) {
            return json(['code' => 0, 'msg' => '非法请求']);
        }

        $id = input('post.id/d', 0);
        if (!$id) {
            return json(['code' => 0, 'msg' => '参数错误']);
        }

        // 【修改】A. 获取当前登录用户信息
        $adminId = (int)session('aid');
        $currentUsername = (string)Session::get('username');  // 当前登录用户名，用于对比 pr_user/at_user

        // 【修改】B. 查询订单时补充 pr_user、at_user、is_deleted 字段
        // 先确认这条订单确实是未软删的"审核失败"状态，并获取 pr_user 和 at_user
        $order = Db::name('crm_client_order')
            ->where('id', $id)
            ->where('is_deleted', 0)
            ->field('id,check_status,is_deleted,pr_user,at_user,create_time,first_create_time')
            ->find();

        if (!$order) {
            return json(['code' => 0, 'msg' => '订单不存在或已删除']);
        }

        if ((int)$order['check_status'] !== 3) {
            return json(['code' => 0, 'msg' => '只有审核失败的订单才能重新提交']);
        }

        // 【修改】C. 权限判断逻辑（替换原 admin/group 判断）
        // 【删除】原来的判断：if ($adminId !== 1 && $groupId !== 15)
        // 【新增】新的权限规则：
        // 1. 超级管理员(aid==1)可以放行
        // 2. 否则必须满足：order.pr_user == 当前用户 或 order.at_user == 当前用户（或包含当前用户）
        $hasPermission = false;
        if ($adminId === 1) {
            // 超级管理员可以放行
            $hasPermission = true;
        } else {
            // 检查 pr_user 是否等于当前用户
            if (!empty($order['pr_user']) && $order['pr_user'] == $currentUsername) {
                $hasPermission = true;
            }
            // 检查 at_user 是否等于当前用户或包含当前用户（支持多人字符串，如逗号分隔）
            if (!$hasPermission && !empty($order['at_user'])) {
                if ($order['at_user'] == $currentUsername) {
                    $hasPermission = true;
                } elseif (strpos($order['at_user'], $currentUsername) !== false) {
                    // 支持 at_user 为多人字符串的情况（如："user1,user2,user3"）
                    // 使用精确匹配避免部分匹配问题（例如 "user1" 不应该匹配 "user10"）
                    $atUserArray = array_map('trim', explode(',', $order['at_user']));
                    if (in_array($currentUsername, $atUserArray)) {
                        $hasPermission = true;
                    }
                }
            }
        }

        if (!$hasPermission) {
            return json(['code' => 0, 'msg' => '您没有重新提交该订单的权限']);
        }

        // 【修改】D. 重新提交更新逻辑，加入 create_time / first_create_time 处理
        // 生成当前时间
        $now = date('Y-m-d H:i:s');
        
        // 构造更新数据
        $updateData = [
            'check_status'  => 1,                 // 待审核
            'status'        => '待审核',          // 文本字段，兼容历史逻辑
            // 重新提交时，可以清空审核人和审核时间，让下一次审核更干净
            'audit_user_id' => null,
            'audit_time'    => null,
            // 是否清空上一次的审核意见，看你业务需求：
            // 想保留历史就不要清空；想让下一次审核写新的理由就清空
            'audit_remark'  => null,
            'create_time'   => $now,              // 更新为当前时间
        ];
        
        // 处理 first_create_time：如果为空，则把旧的 create_time 写入 first_create_time
        if (empty($order['first_create_time'])) {
            // 如果 first_create_time 为空，把旧的 create_time 写入 first_create_time
            if (!empty($order['create_time'])) {
                $updateData['first_create_time'] = $order['create_time'];
            } else {
                // 如果旧的 create_time 也为空，则使用当前时间
                $updateData['first_create_time'] = $now;
            }
        }
        // 如果 first_create_time 不为空，则不修改它（只更新 create_time）

        // 使用数据库事务 + 行锁包裹更新操作，与审核失败物理删除严格串行化
        Db::startTrans();
        try {
            $lockedOrder = Db::name('crm_client_order')
                ->where('id', $id)
                ->lock(true)
                ->find();
            if (empty($lockedOrder) || (int)($lockedOrder['is_deleted'] ?? 0) !== 0) {
                Db::rollback();
                return json(['code' => 0, 'msg' => '订单不存在或已删除']);
            }
            if ((int)($lockedOrder['check_status'] ?? -1) !== 3) {
                Db::rollback();
                return json(['code' => 0, 'msg' => '订单状态已变化，无法重新提交']);
            }

            $res = Db::name('crm_client_order')
                ->where('id', $id)
                ->where('check_status', 3)
                ->where('is_deleted', 0)
                ->update($updateData);

            if ($res !== false && (int)$res === 1) {
                Db::commit();
                return json(['code' => 1, 'msg' => '重新提交成功，该订单已回到待审核列表']);
            } else {
                Db::rollback();
                return json(['code' => 0, 'msg' => '订单状态已变化，重新提交未生效']);
            }
        } catch (\Throwable $e) {
            Db::rollback();
            $lockInfo = OrderRecycleService::detectLockException($e);
            if ($lockInfo['deadlock'] || $lockInfo['lock_timeout']) {
                return json(['code' => 0, 'msg' => '当前订单正被其他操作处理中，请稍后重试']);
            }
            return json(['code' => 0, 'msg' => '重新提交失败：' . $e->getMessage()]);
        }
    }

    /**
     * 【新增】获取审核失败信息（给“原因”按钮用）
     */
    public function auditInfo()
    {
        if (!request()->isAjax()) {
            return json(['code' => 0, 'msg' => '非法请求']);
        }

        $id = input('id/d', 0);
        if (!$id) {
            return json(['code' => 0, 'msg' => '参数错误']);
        }

        $currentUsername = (string)Session::get('username');
        // 关联 admin 表，取审核人名字。同时取出归属字段，只用于服务端权限判断。
        $info = Db::name('crm_client_order')
            ->alias('o')
            ->leftJoin('admin a', 'a.admin_id = o.audit_user_id')
            ->field('o.id,o.check_status,o.pr_user,o.at_user,o.audit_remark,o.audit_time,a.username as audit_user_name')
            ->where('o.id', $id)
            ->where('o.is_deleted', 0)
            ->find();

        if (!$info) {
            return json(['code' => 0, 'msg' => '订单不存在或已删除']);
        }
        if (!OrderService::canViewFailedOrderAudit($info, $currentUsername)) {
            return json(['code' => 0, 'msg' => '您没有查看该订单审核信息的权限']);
        }

        $historyMap = OrderService::loadLatestRejectHistoryMap([$id]);
        $snapshot = OrderService::buildRejectSnapshot($info, isset($historyMap[$id]) ? $historyMap[$id] : null, time());
        if ((int)$snapshot['history_id'] > 0) {
            $info['audit_remark'] = (string)$snapshot['reject_reason'];
            if ($snapshot['reject_time_text'] !== '') {
                $info['audit_time'] = $snapshot['reject_time_text'];
            }
        } elseif (!empty($snapshot['reject_known'])) {
            $info['audit_remark'] = (string)$snapshot['reject_reason'];
            $info['audit_time'] = $snapshot['reject_time_text'];
        }
        unset($info['pr_user'], $info['at_user']);

        // 状态文字
        $statusMap = [
            1 => '待审核',
            2 => '审核通过',
            3 => '审核失败',
        ];
        $info['check_status_text'] = isset($statusMap[$info['check_status']])
            ? $statusMap[$info['check_status']]
            : '未知状态';

        return json([
            'code' => 1,
            'msg'  => '获取成功',
            'data' => $info,
        ]);
    }


    

    public function shenhe()
    {
        $id = (int)Request::param('id');

        $orderinfo = Db::table('crm_client_order')->where('id', $id)->where('is_deleted', 0)->find();
        if (empty($orderinfo)) {
            return json(['code' => -200, 'msg' => '订单不存在或已移入订单回收', 'data' => []]);
        }
        $custphone = OrderService::normalizeContact($orderinfo['cphone'] ?? '');
        $coninfo = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $custphone)->find();
        if (!$coninfo) {
            $msg['code'] = -200;
            $msg['msg'] = "该客户信息没用找到";
            return json($msg);
        }
        $custinfo =  Db::name('crm_leads')->where('id', $coninfo['leads_id'])->find();
        // $custinfo = Db::table('crm_leads')->where('phone', $custphone)->find();
        if ($custinfo['issuccess'] == 1) {
            $msg = ['code' => -200, 'msg' => '该客户已成交,业绩请勿重复添加', 'data' => []];
            return json($msg);
        }
        $updatearr = [];
        $updatearr['issuccess'] = 1;

        Db::startTrans();
        try {
            $lockedOrder = Db::table('crm_client_order')->where('id', $id)->lock(true)->find();
            if (empty($lockedOrder) || (int)($lockedOrder['is_deleted'] ?? 1) !== 0) {
                Db::rollback();
                return json(['code' => -200, 'msg' => '订单不存在或已移入订单回收', 'data' => []]);
            }

            $result = Db::table('crm_client_order')->where('id', $id)->where('is_deleted', 0)->update(['status' => '审核通过']);
            Db::table('crm_leads')->where('id', $custinfo['id'])->update($updatearr);
            Db::commit();
        } catch (\Throwable $e) {
            Db::rollback();
            $lockInfo = OrderRecycleService::detectLockException($e);
            if (!empty($lockInfo['deadlock']) || !empty($lockInfo['lock_timeout'])) {
                return json(['code' => -200, 'msg' => '当前订单正被其他操作处理中，请稍后重试', 'data' => []]);
            }
            return json(['code' => -200, 'msg' => '审核失败，请稍后重试', 'data' => []]);
        }

        if ($result) {
            $msg = ['code' => 0, 'msg' => '审核成功', 'data' => []];
            return json($msg);
        } else {
            $msg = ['code' => -200, 'msg' => '审核已成功', 'data' => []];
            return json($msg);
        }
    }

    //客户搜索
    public function clientSearch()
    {
        $where = [];
        $client_where = [];
        //判断权限
        $user = \app\admin\model\Admin::getMyInfo();
        $canManageAllOrders = OrderService::canManageAllOrders($user);
        $team_name = $canManageAllOrders ? '' : ($user['team_name'] ?? '');
        if ($team_name) $where[] = ['team_name', '=', $team_name];
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);
        
        // 兼容旧的时间查询字段（timebucket/at_time），优先使用新的字段
        if (isset($keyword['timebucket']) || isset($keyword['at_time'])) {
            // 如果没有设置新的成交时间查询，则使用旧的字段
            if (!isset($keyword['order_timebucket']) && !isset($keyword['order_time'])) {
                $keyword['order_timebucket'] = isset($keyword['timebucket']) ? $keyword['timebucket'] : $keyword['at_time'];
            }
        }
        
        $where[] = ['check_status', '=', 2];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        
        // 处理成交时间查询（order_timebucket 或 order_time）
        if (isset($keyword['order_timebucket']) && $keyword['order_timebucket'] !== '') {
            // 使用快捷时间选择
            $where[] = $this->buildTimeWhere($keyword['order_timebucket'], 'order_time');
            $timeWhere['at_time'] = $this->buildTimeWhere($keyword['order_timebucket'], 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($keyword['order_timebucket'], 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        } elseif (isset($keyword['order_time']) && $keyword['order_time'] !== '') {
            // 使用自定义时间范围
            $where[] = $this->buildTimeWhere($keyword['order_time'], 'order_time');
            $timeWhere['at_time'] = $this->buildTimeWhere($keyword['order_time'], 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($keyword['order_time'], 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        }
        
        // 处理创建时间查询（create_timebucket 或 create_time）
        if (isset($keyword['create_timebucket']) && $keyword['create_timebucket'] !== '') {
            // 使用快捷时间选择
            $where[] = $this->buildTimeWhere($keyword['create_timebucket'], 'create_time');
        } elseif (isset($keyword['create_time']) && $keyword['create_time'] !== '') {
            // 使用自定义时间范围
            $where[] = $this->buildTimeWhere($keyword['create_time'], 'create_time');
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
            // $client_where[] = ['kh_name', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['customer_type_flag']) && $keyword['customer_type_flag'] !== '') {
            $where[] = ['customer_type_flag', '=', $keyword['customer_type_flag']];
        }
        // 产品名称 / 供应商：走订单明细快照 EXISTS，不再用主表 product_name，也不写入 $client_where
        $productName = isset($keyword['product_name']) ? trim((string)$keyword['product_name']) : '';
        $supplierName = isset($keyword['supplier_name']) ? trim((string)$keyword['supplier_name']) : '';
        if (!$team_name && isset($keyword['team_name'])) {
            $where[] = ['team_name', '=', $keyword['team_name']];
            $team_name = $keyword['team_name'];
        }
        $org_where = [];
        if (!$canManageAllOrders && $user['org']) {
            $org_where[] =  $this->getOrgWhere($user['org']);
        }
        if (!empty($keyword['org'])) {
            $org_where[] =  $this->getOrgWhere($keyword['org']);
        }
        if ($team_name) {
            $usernames = Db::table('admin')->where('team_name', $team_name)->where($org_where)->column('username');
        } else {
            if (!empty($org_where)) {
                $usernames = Db::table('admin')->where($org_where)->column('username');
            }
        }
        if (isset($usernames)) {
            if (!$usernames) {
                $client_where[] = ['pr_user', '=', time()];
                $where[] = ['pr_user', '=', time()];
            } else {
                $client_where[] = ['pr_user', 'in', $usernames];

                $where[] = ['pr_user', 'in', $usernames];
            }
        }
        if (isset($keyword['source'])) {
            $sourceName = trim((string)$keyword['source']);
            $where[] = ['source', '=', $sourceName];
            $client_where[] = $this->buildLeadsSourceWhereCondition($sourceName);
        }
        if (isset($keyword['pr_user'])) {
            $where[] = ['pr_user', '=', $keyword['pr_user']];
            $client_where[] = ['pr_user', '=', $keyword['pr_user']];
        }
        $where[] = ['is_deleted', '=', 0];

        $listQuery = Db::table('crm_client_order')->where($where);
        $this->applyOrderItemSnapshotSearch($listQuery, $productName, $supplierName);
        $list = $listQuery
            ->order('create_time desc,id desc')
            ->paginate([
                'list_rows' => $limit,
                'page' => $page
            ])
            ->toArray();

        // 收集所有需要查询的admin_id（收款账户和协同人）
        $allAdminIds = [];
        foreach ($list['data'] as $order) {
            // 收集协同人ID
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (is_numeric($id)) {
                        $allAdminIds[] = $id;
                    }
                }
            }
        }
        $allAdminIds = array_unique($allAdminIds);

        // 批量查询admin表获取用户名映射
        $adminMap = [];
        if (!empty($allAdminIds)) {
            $admins = Db::name('admin')
                ->whereIn('admin_id', $allAdminIds)
                ->column('username', 'admin_id');
            $adminMap = $admins;
        }

        // 【订单快照模式】查询订单对应的产品明细，统一使用快照字段
        $orderIds = array_column($list['data'], 'id');
        $orderItemsMap = $this->buildOrderItemsSnapshotMap($orderIds);
        
        // 【收款账户快照模式】优先使用 bank_account_name 快照字段，仅在为空时补齐
        // 转换协同人ID为用户名
        foreach ($list['data'] as &$order) {
            if (!array_key_exists('owner_profit_rate', $order) || $order['owner_profit_rate'] === null || $order['owner_profit_rate'] === '') {
                $order['owner_profit_rate'] = 100;
            }
            if (!array_key_exists('collaborator_profit_rate', $order) || $order['collaborator_profit_rate'] === null || $order['collaborator_profit_rate'] === '') {
                $order['collaborator_profit_rate'] = 0;
            }

            // 【收款账户快照模式】优先使用 bank_account_name（快照），仅在 bank_account 有值且 bank_account_name 为空时实时查询补齐
            if (!empty($order['bank_account']) && empty($order['bank_account_name'])) {
                $accountName = $this->resolveBankAccountName($order['bank_account']);
                if (!empty($accountName)) {
                    $order['bank_account_name'] = $accountName;
                    // 可选：写回数据库补齐（一次性补齐老数据）
                    // Db::name('crm_client_order')->where('id', $order['id'])->update(['bank_account_name' => $accountName]);
                }
            }
            
            // 转换协同人ID为用户名
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                $names = [];
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (isset($adminMap[$id])) {
                        $names[] = $adminMap[$id];
                    }
                }
                if (!empty($names)) {
                    $order['joint_person_names'] = implode(',', $names);
                }
            }

            // 绑定订单的产品明细（快照数据），便于前端一次渲染
            $order['order_items'] = $orderItemsMap[$order['id']] ?? [];
            // 如果订单主表的 product_name 为空，从明细快照中取第一个产品名称
            if (empty($order['product_name']) && !empty($order['order_items'])) {
                $order['product_name'] = $order['order_items'][0]['product_name'] ?? '';
            }
        }
        unset($order);

        $list['data'] = OrderImageService::appendOrderImageFields($list['data'] ?? []);

        //成单率

        //询盘数 
        //每个月的询盘数=当月录入询盘数-当月录入的询盘丢入公海数（仅当月）+当月从公海拾取数
        $totalInquiries = Db::table('crm_leads')->where('status', 1)->where($client_where)->count();

        $successOrders = $list['total'];
        $successRate = $totalInquiries > 0 ? ($successOrders / $totalInquiries * 100) : 0;
        $totalMoney = $this->getSum($where, 'money', $productName, $supplierName);
        $totalProfit = $this->getSum($where, 'profit', $productName, $supplierName);
        return $result = [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalInquiries' => $totalInquiries,
            'successRate' => number_format($successRate, 2),
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
            'totalProfitRate' => $totalMoney > 0 ? number_format($totalProfit / $totalMoney * 100, 2) : 0,
            'totalCount' => $successOrders,
        ];
    }


    /**
     * 历史订单查询下拉：返回全量询盘来源（启用排前，已停用排后并标注“（已停用）”），
     * 并补齐历史订单中已存在但字典表缺失的快照来源名。
     *
     * @return array<int, array{id:int,value:string,label:string,status:int}>
     */
    private function getHistorySourceFilterOptions(): array
    {
        $historySnapshots = Db::table('crm_client_order')
            ->where('is_deleted', 0)
            ->whereNotNull('source')
            ->where('source', '<>', '')
            ->distinct(true)
            ->column('source');
        return CrmInquiry::listAllForFilter(is_array($historySnapshots) ? $historySnapshots : []);
    }

    /**
     * 过滤订单高级查询 keyword，仅剔除空字符串与 null，保留 '0' 与数字 0。
     *
     * @param mixed $keyword
     * @return array
     */
    private function filterOrderSearchKeyword($keyword): array
    {
        if (!is_array($keyword)) {
            return [];
        }
        return array_filter($keyword, function ($v) {
            return $v !== '' && $v !== null;
        });
    }

    /**
     * 按询盘来源名称反查 crm_inquiry.id（含已停用 status=1），生成 crm_leads 筛选条件。
     * 若未匹配到任何渠道 ID，则返回永假条件，避免忽略筛选返回全量询盘。
     *
     * @param string $sourceName
     * @return array
     */
    private function buildLeadsSourceWhereCondition(string $sourceName): array
    {
        $inquiryIds = CrmInquiry::findIdsByName($sourceName);
        if (!empty($inquiryIds)) {
            return ['inquiry_id', 'in', $inquiryIds];
        }
        return ['id', '=', 0];
    }

    /**
     * 获取指定字段的总和
     * @param array $where 查询条件
     * @param string $field 要统计的字段
     * @param string $productName 订单明细产品名称（快照模糊搜，可选）
     * @param string $supplierName 订单明细供应商名称（快照模糊搜，可选）
     * @return float 字段总和
     */
    private function getSum($where, $field, $productName = '', $supplierName = '')
    {
        $query = Db::table('crm_client_order')->where('is_deleted', 0)->where($where);
        $this->applyOrderItemSnapshotSearch($query, $productName, $supplierName);
        return $query->sum($field);
    }

    /**
     * 按订单明细快照追加产品名称 / 供应商筛选（同一 EXISTS，同一明细行）
     * 仅处理查询条件，不改权限/统计/保存逻辑。
     * @param \think\db\Query $query crm_client_order 查询对象（无主表 alias）
     * @param string $productName
     * @param string $supplierName
     * @return \think\db\Query
     */
    private function applyOrderItemSnapshotSearch($query, $productName = '', $supplierName = '')
    {
        $productName = trim((string)$productName);
        $supplierName = trim((string)$supplierName);
        if ($productName === '' && $supplierName === '') {
            return $query;
        }

        $conditions = [];
        $bind = [];
        if ($productName !== '') {
            $conditions[] = 'oi.product_name LIKE :item_product_name';
            $bind['item_product_name'] = '%' . $productName . '%';
        }
        if ($supplierName !== '') {
            $conditions[] = 'oi.supplier_name LIKE :item_supplier_name';
            $bind['item_supplier_name'] = '%' . $supplierName . '%';
        }

        $sql = 'EXISTS (SELECT 1 FROM crm_order_item oi WHERE oi.order_id = crm_client_order.id AND '
            . implode(' AND ', $conditions)
            . ')';

        return $query->whereRaw($sql, $bind);
    }

    /**
     * 订单明细快照聚合方法（核心）
     * 统一从 crm_order_item 表读取快照字段，禁止从 crm_products、crm_product_category 动态 JOIN
     * @param array $orderIds 订单ID数组
     * @return array 返回格式：$map[order_id] = [ ['product_name'=>..., 'supplier_name'=>..., ...], ... ]
     */
    private function buildOrderItemsSnapshotMap(array $orderIds): array
    {
        if (empty($orderIds)) {
            return [];
        }

        // 只查询 crm_order_item 表，使用快照字段
        $items = Db::table('crm_order_item')
            ->whereIn('order_id', $orderIds)
            ->order('order_id asc, line_no asc, id asc')
            ->field('order_id, product_name, supplier_name, spec_model, unit, qty, unit_price, total_price, purchase_price, remark, manager_id, line_no')
            ->select();
        // 组装产品经理映射
        $managerIds = [];
        foreach ($items as $item) {
            if (!empty($item['manager_id'])) {
                $managerIds[] = $item['manager_id'];
            }
        }
        $managerIds = array_unique($managerIds);
        $managerMap = [];
        if (!empty($managerIds)) {
            $managers = Db::table('admin')
                ->whereIn('admin_id', $managerIds)
                ->field('admin_id, username')
                ->select();
            foreach ($managers as $manager) {
                $managerMap[$manager['admin_id']] = $manager['username'];
            }
        }

        // 按 order_id 聚合，并添加产品经理名称
        $orderItemsMap = [];
        foreach ($items as $item) {
            $item['manager_name'] = isset($managerMap[$item['manager_id']]) ? $managerMap[$item['manager_id']] : '';
            // 为了兼容前端，将 supplier_name 也映射为 supplier
            $item['supplier'] = $item['supplier_name'] ?? '';
            $orderItemsMap[$item['order_id']][] = $item;
        }

        return $orderItemsMap;
    }

    /**
     * 根据收款账户ID获取账户名称（用于快照保存）
     * @param int|string $bankAccountId 收款账户ID
     * @return string 账户名称，如果查不到或ID为空则返回空字符串
     */
    private function resolveBankAccountName($bankAccountId)
    {
        if (empty($bankAccountId)) {
            return '';
        }
        
        $accountInfo = Db::name('crm_receive_account')
            ->where('id', $bankAccountId)
            ->field('account')
            ->find();
        
        return $accountInfo ? ($accountInfo['account'] ?? '') : '';
    }


    //（我的客户）搜索
    public function personClientSearchOld()
    {
        $page = input('page') ? input('page') : 1;
        $limit = input('limit') ? input('limit') : config('pageSize');
        $keyword = Request::param('keyword');

        $mapAtTime = []; //添加时间
        $mapKhName = []; //客户名称
        $mapXsSource = []; //线索/客户来源
        $mapPrUser = []; //业务员/负责人
        if ($keyword['create_time'] != '') {
            $at = $keyword['create_time']; //日期
            $end_at = date('Y-m-d', strtotime("$at+1day"));
            $mapAtTime = [['create_time', 'between time', [strtotime($at), strtotime($end_at)]]];
        }
        if ($keyword['cname'] != '') {
            $mapKhName = [['cname', 'like', '%' . $keyword['cname'] . '%']];
        }

        if ($keyword['status'] != '') {

            $mapXsSource =  ['status' => $keyword['status']];
        }

        // if ($keyword['uname'] != ''){
        //     $mapPrUser = [['uname','like','%'.$keyword['uname'].'%']];
        // }
        $mapPrUser['pr_user'] =  Session::get('username');
        $list  = Db::table('crm_client_order')
            ->where('is_deleted', 0)
            ->where($mapKhName)
            ->where($mapXsSource)
            ->where($mapPrUser)
            ->where($mapAtTime)
            ->whereTime('create_time', $keyword['timebucket'] ? $keyword['timebucket'] : null)
            ->order('create_time desc')
            ->paginate(array('list_rows' => $limit, 'page' => $page))
            ->toArray();
        //var_dump($list);
        $list['data'] = PhonePrivacyService::maskOrderList($list['data'] ?? []);
        return $result = ['code' => 0, 'msg' => '获取成功!', 'data' => $list['data'], 'count' => $list['total'], 'rel' => 1];
    }

    public function personClientSearch()
    {
        $where = [];
        $client_where = [];
        $pr_user = Session::get('username') ?? '';
        
        // 确保只显示当前用户的订单：自己创建的或自己是负责人的
        if (!empty($pr_user)) {
            $where[] = function($query) use ($pr_user) {
                $query->where('at_user', '=', $pr_user)
                      ->whereOr('pr_user', '=', $pr_user);
            };
        } else {
            // 如果没有用户名，返回空结果
            $where[] = ['id', '=', 0];
        }
        
        $client_where[] = ['pr_user', '=', $pr_user];
        //判断权限
        // $team_name = session('team_name') ?? '';
        // if ($team_name) {
        //     $where[] = ['team_name', '=', $team_name];
        //     $usernames = Db::table('admin')->where('team_name', $team_name)->column('username');
        //     $client_where[] = ['pr_user', 'in', $usernames];
        // }
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);

        $where[] = ['check_status', '=', 2];
        $where[] = ['is_deleted', '=', 0];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        // 时间筛选优先级：非空 timebucket > 非空 at_time（自定义日期范围）
        $timeCondition = null;
        if (isset($keyword['timebucket']) && $keyword['timebucket'] !== '') {
            $timeCondition = $keyword['timebucket'];
        } elseif (isset($keyword['at_time']) && $keyword['at_time'] !== '') {
            $timeCondition = $keyword['at_time'];
        }
        if ($timeCondition !== null) {
            $where[] = $this->buildTimeWhere($timeCondition, 'order_time');

            $timeWhere['at_time'] = $this->buildTimeWhere($timeCondition, 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($timeCondition, 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
            // $client_where[] = ['kh_name', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['product_name'])) {
            $where[] = ['product_name', 'like', "%{$keyword['product_name']}%"];
        }
        if (isset($keyword['source'])) {
            $sourceName = trim((string)$keyword['source']);
            $where[] = ['source', '=', $sourceName];
            $client_where[] = $this->buildLeadsSourceWhereCondition($sourceName);
        }
        $list = Db::table('crm_client_order')
            ->where($where)
            ->order('create_time desc,id desc')
            ->paginate([
                'list_rows' => $limit,
                'page' => $page
            ])
            ->toArray();
        
        // 收集所有需要查询的admin_id（协同人）
        $allAdminIds = [];
        foreach ($list['data'] as $order) {
            // 收集协同人ID
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (is_numeric($id)) {
                        $allAdminIds[] = $id;
                    }
                }
            }
        }
        $allAdminIds = array_unique($allAdminIds);

        // 批量查询admin表获取用户名映射
        $adminMap = [];
        if (!empty($allAdminIds)) {
            $admins = Db::name('admin')
                ->whereIn('admin_id', $allAdminIds)
                ->column('username', 'admin_id');
            $adminMap = $admins;
        }

        // 【订单快照模式】查询订单对应的产品明细，统一使用快照字段
        $orderIds = array_column($list['data'], 'id');
        $orderItemsMap = $this->buildOrderItemsSnapshotMap($orderIds);
        
        // 转换收款账户ID为账户名称 和 协同人ID为用户名
        foreach ($list['data'] as &$order) {
            // 转换收款账户
            if (!empty($order['bank_account'])) {
                $accountInfo = Db::name('crm_receive_account')
                    ->where('id', $order['bank_account'])
                    ->field('account')
                    ->find();
                if ($accountInfo) {
                    $order['bank_account_name'] = $accountInfo['account'];
                }
            }
            
            // 转换协同人ID为用户名
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                $names = [];
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (isset($adminMap[$id])) {
                        $names[] = $adminMap[$id];
                    }
                }
                if (!empty($names)) {
                    $order['joint_person_names'] = implode(',', $names);
                }
            }

            // 占比字段兜底（历史空值订单）
            $ownerProfitRate = $order['owner_profit_rate'] ?? null;
            $collaboratorProfitRate = $order['collaborator_profit_rate'] ?? null;
            if ($ownerProfitRate === '' || $ownerProfitRate === null || !is_numeric($ownerProfitRate)) {
                $ownerProfitRate = 100;
            }
            if ($collaboratorProfitRate === '' || $collaboratorProfitRate === null || !is_numeric($collaboratorProfitRate)) {
                $collaboratorProfitRate = 0;
            }
            $order['owner_profit_rate'] = number_format((float)$ownerProfitRate, 2, '.', '');
            $order['collaborator_profit_rate'] = number_format((float)$collaboratorProfitRate, 2, '.', '');

            // 绑定订单的产品明细（快照数据）
            $order['order_items'] = $orderItemsMap[$order['id']] ?? [];
            // 如果订单主表的 product_name 为空，从明细快照中取第一个产品名称
            if (empty($order['product_name']) && !empty($order['order_items'])) {
                $order['product_name'] = $order['order_items'][0]['product_name'] ?? '';
            }
        }
        unset($order);


        //成单率

        $totalInquiries = Db::table('crm_leads')->where('status', 1)->where($client_where)->count();

        $successOrders = $list['total'];
        $successRate = $totalInquiries > 0 ? ($successOrders / $totalInquiries * 100) : 0;
        $totalMoney = $this->getSum($where, 'money');
        $totalProfit = $this->getSum($where, 'profit');
        return $result = [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalInquiries' => $totalInquiries,
            'successRate' => number_format($successRate, 2),
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
        ];
    }

    /**
     * 我的订单：按 order_id 解析可跟进的唯一客户（不信任前端 leads_id）
     */
    public function resolveOrderClientForFollow()
    {
        $orderId = (int)Request::param('order_id', 0);
        $username = trim((string)(Session::get('username') ?? ''));
        $operatorInfo = [
            'admin_id' => (int)Session::get('aid'),
            'username' => $username,
            'group_id' => (int)Session::get('group_id'),
            'team_name' => (string)(Session::get('team_name') ?? ''),
        ];

        if ($operatorInfo['admin_id'] <= 0 || $username === '') {
            return json(['code' => 1, 'msg' => '登录状态已失效，请重新登录', 'data' => []]);
        }

        $result = OrderService::resolveOrderClientForFollow($orderId, $username, $operatorInfo);
        return json($result);
    }

    /**
     * 待审核订单：按 order_id 解析可跟进的唯一客户（独立入口，不复用我的订单 resolver）
     */
    public function resolvePendingOrderClientForFollow()
    {
        $orderId = (int)Request::param('order_id', 0);
        $myInfo = \app\admin\model\Admin::getMyInfo();
        if (empty($myInfo) || (int)($myInfo['admin_id'] ?? 0) <= 0) {
            return json(['code' => 1, 'msg' => '登录状态已失效，请重新登录', 'data' => []]);
        }

        $username = trim((string)($myInfo['username'] ?? ''));
        if ($username === '') {
            return json(['code' => 1, 'msg' => '登录状态已失效，请重新登录', 'data' => []]);
        }

        $operatorInfo = [
            'admin_id' => (int)($myInfo['admin_id'] ?? 0),
            'username' => $username,
            'group_id' => (int)($myInfo['group_id'] ?? 0),
            'team_name' => (string)($myInfo['team_name'] ?? ''),
        ];

        $result = OrderService::resolvePendingOrderClientForFollow($orderId, $username, $operatorInfo);
        return json($result);
    }

    //订单草稿搜索接口
    public function draftClientSearch()
    {
        $where = [];
        $client_where = [];
        $pr_user = Session::get('username') ?? '';
        
        // 确保只显示当前用户的订单：自己创建的或自己是负责人的
        if (!empty($pr_user)) {
            $where[] = function($query) use ($pr_user) {
                $query->where('at_user', '=', $pr_user)
                      ->whereOr('pr_user', '=', $pr_user);
            };
        } else {
            // 如果没有用户名，返回空结果
            $where[] = ['id', '=', 0];
        }
        
        $client_where[] = ['pr_user', '=', $pr_user];
        //判断权限
        // $team_name = session('team_name') ?? '';
        // if ($team_name) {
        //     $where[] = ['team_name', '=', $team_name];
        //     $usernames = Db::table('admin')->where('team_name', $team_name)->column('username');
        //     $client_where[] = ['pr_user', 'in', $usernames];
        // }
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);

        $where[] = ['check_status', '=', 0];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        if (isset($keyword['timebucket'])) {
            $where[] = $this->buildTimeWhere($keyword['timebucket'], 'create_time');

            $timeWhere['at_time'] = $this->buildTimeWhere($keyword['timebucket'], 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($keyword['timebucket'], 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
            // $client_where[] = ['kh_name', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['product_name'])) {
            $where[] = ['product_name', 'like', "%{$keyword['product_name']}%"];
        }
        if (isset($keyword['source'])) {
            $sourceName = trim((string)$keyword['source']);
            $where[] = ['source', '=', $sourceName];
            $client_where[] = $this->buildLeadsSourceWhereCondition($sourceName);
        }
        $where[] = ['is_deleted', '=', 0];
        $list = Db::table('crm_client_order')
            ->where($where)
            ->order('create_time desc,id desc')
            ->paginate([
                'list_rows' => $limit,
                'page' => $page
            ])
            ->toArray();

        // #region agent log
        // $lastSql = Db::getLastSql();
        // $logPath = dirname(__DIR__, 5) . DIRECTORY_SEPARATOR . '.cursor' . DIRECTORY_SEPARATOR . 'debug.log';
        // file_put_contents(
        //     $logPath,
        //     json_encode([
        //         'message' => 'draftClientSearch paginate SQL',
        //         'data' => ['sql' => $lastSql, 'page' => $page, 'limit' => $limit],
        //         'timestamp' => round(microtime(true) * 1000),
        //         'location' => 'Order.php:draftClientSearch',
        //         'sessionId' => 'debug-session',
        //         'hypothesisId' => 'SQL_DEBUG'
        //     ], JSON_UNESCAPED_UNICODE) . "\n",
        //     FILE_APPEND
        // );
        // #endregion

        // 收集所有需要查询的admin_id（协同人）
        $allAdminIds = [];
        foreach ($list['data'] as $order) {
            // 收集协同人ID
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (is_numeric($id)) {
                        $allAdminIds[] = $id;
                    }
                }
            }
        }
        $allAdminIds = array_unique($allAdminIds);

        // 批量查询admin表获取用户名映射
        $adminMap = [];
        if (!empty($allAdminIds)) {
            $admins = Db::name('admin')
                ->whereIn('admin_id', $allAdminIds)
                ->column('username', 'admin_id');
            $adminMap = $admins;
        }

        // 【订单快照模式】查询订单对应的产品明细，统一使用快照字段
        $orderIds = array_column($list['data'], 'id');
        $orderItemsMap = $this->buildOrderItemsSnapshotMap($orderIds);
        
        // 转换收款账户ID为账户名称 和 协同人ID为用户名
        foreach ($list['data'] as &$order) {
            // 转换收款账户
            if (!empty($order['bank_account'])) {
                $accountInfo = Db::name('crm_receive_account')
                    ->where('id', $order['bank_account'])
                    ->field('account')
                    ->find();
                if ($accountInfo) {
                    $order['bank_account_name'] = $accountInfo['account'];
                }
            }
            
            // 转换协同人ID为用户名
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                $names = [];
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (isset($adminMap[$id])) {
                        $names[] = $adminMap[$id];
                    }
                }
                if (!empty($names)) {
                    $order['joint_person_names'] = implode(',', $names);
                }
            }

            // 绑定订单的产品明细（快照数据）
            $order['order_items'] = $orderItemsMap[$order['id']] ?? [];
            // 如果订单主表的 product_name 为空，从明细快照中取第一个产品名称
            if (empty($order['product_name']) && !empty($order['order_items'])) {
                $order['product_name'] = $order['order_items'][0]['product_name'] ?? '';
            }
        }
        unset($order);


        //成单率

        $totalInquiries = Db::table('crm_leads')->where('status', 1)->where($client_where)->count();

        $successOrders = $list['total'];
        $successRate = $totalInquiries > 0 ? ($successOrders / $totalInquiries * 100) : 0;
        $totalMoney = $this->getSum($where, 'money');
        $totalProfit = $this->getSum($where, 'profit');
        return $result = [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalInquiries' => $totalInquiries,
            'successRate' => number_format($successRate, 2),
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
        ];
    }

    /**
     * 草稿提交审核：仅允许 check_status=0 的订单，更新为待审核（check_status=1）
     * 提交前校验草稿必填项（与 add.html 对齐），缺失则返回 missing 列表与 edit_url
     */
    public function submitDraft()
    {
        $id = (int)Request::param('id');
        if ($id <= 0) {
            return json(['code' => 2, 'msg' => '参数错误']);
        }
        $pr_user = Session::get('username') ?? '';
        $order = Db::table('crm_client_order')->where('id', $id)->where('is_deleted', 0)->find();
        if (!$order) {
            return json(['code' => 2, 'msg' => '订单不存在']);
        }
        if (OrderRecycleService::classifyOrderForDelete($order) !== OrderRecycleService::CLASS_TRUE_DRAFT) {
            return json(['code' => 2, 'msg' => '仅草稿可提交审核']);
        }
        if ($pr_user && $order['at_user'] !== $pr_user && $order['pr_user'] !== $pr_user) {
            return json(['code' => 2, 'msg' => '无权限操作该订单']);
        }

        // 草稿必填校验（与 add.html 的 lay-verify required 及条件必填一致）
        $missing = $this->validateDraftRequired($order, $id);
        if (!empty($missing)) {
            return json([
                'code'     => 1,
                'msg'      => '请先完善必填项后再提交审核',
                'missing'  => $missing,
                'edit_url' => url('Order/edit', ['id' => $id]),
            ]);
        }

        // 历史草稿可能只存了 tmp 路径。提审前先 copy 到正式目录；失败则不改 check_status。
        // 复制发生在事务外（文件系统无法回滚）；仅在提交成功后才清理 tmp 与 Session。
        $originalAttachmentList = OrderContractAttachmentService::parseList($order['contract_attachments'] ?? null);
        $formalEncoded = null;
        if (!empty($originalAttachmentList)) {
            $promoted = OrderContractAttachmentService::promoteListToOrder($originalAttachmentList, $id, false);
            if (empty($promoted['ok'])) {
                return json(['code' => 2, 'msg' => $promoted['message'] ?: '合同附件绑定订单失败，草稿未提交']);
            }
            if (count($promoted['list']) !== count($originalAttachmentList)) {
                return json(['code' => 2, 'msg' => '合同附件绑定不完整，草稿未提交']);
            }
            $formalEncoded = OrderContractAttachmentService::encodeList($promoted['list']);
            if ($formalEncoded === null || OrderContractAttachmentService::listHasTempStorage($formalEncoded)) {
                return json(['code' => 2, 'msg' => '合同附件仍处于临时目录，草稿未提交']);
            }
        }

        Db::startTrans();
        try {
            $fresh = Db::table('crm_client_order')
                ->where('id', $id)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->lock(true)
                ->find();
            if (!$fresh || OrderRecycleService::classifyOrderForDelete($fresh) !== OrderRecycleService::CLASS_TRUE_DRAFT) {
                throw new \Exception('提交审核失败，草稿保持原状态');
            }
            $freshEncoded = OrderContractAttachmentService::encodeList(
                OrderContractAttachmentService::parseList($fresh['contract_attachments'] ?? null)
            );
            $loadedEncoded = OrderContractAttachmentService::encodeList($originalAttachmentList);
            if ((string)$freshEncoded !== (string)$loadedEncoded) {
                throw new \Exception('草稿附件已变化，请重新提交审核');
            }
            $update = [
                'check_status' => 1,
                'status'       => '待审核',
            ];
            if ($formalEncoded !== null) {
                $update['contract_attachments'] = $formalEncoded;
            }
            $affected = Db::table('crm_client_order')
                ->where('id', $id)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->update($update);
            if ($affected === false || (int)$affected < 1) {
                throw new \Exception('提交审核失败，草稿保持原状态');
            }
            Db::commit();
        } catch (\Exception $e) {
            Db::rollback();
            $msg = (string)$e->getMessage();
            $safeMessages = [
                '提交审核失败，草稿保持原状态',
                '草稿附件已变化，请重新提交审核',
            ];
            if (!in_array($msg, $safeMessages, true)) {
                $msg = '提交审核失败，草稿保持原状态';
            }
            return json(['code' => 2, 'msg' => $msg]);
        }

        if (!empty($originalAttachmentList)) {
            try {
                OrderContractAttachmentService::cleanupTempSources($originalAttachmentList, $id);
            } catch (\Exception $e) {
                // 正式 JSON 已提交成功；tmp 清理失败只保留临时文件，允许之后重试
            }
        }
        return json(['code' => 0, 'msg' => '已提交审核']);
    }

    /**
     * 草稿必填项校验（与 add.html 必填及条件必填对齐）
     * @param array $order 订单主表一条记录
     * @param int   $orderId 订单ID（用于查 crm_order_item）
     * @return array 缺失项中文名称列表，如 ['成交时间','产品明细']
     */
    private function validateDraftRequired($order, $orderId)
    {
        $missing = [];
        $isEmpty = function ($v) {
            if ($v === null) {
                return true;
            }
            $v = trim((string)$v);
            return $v === '';
        };

        // 基础信息必填
        if ($isEmpty($order['contact'] ?? null)) {
            $missing[] = '联系方式';
        }
        if ($isEmpty($order['province'] ?? null)) {
            $missing[] = '所在省';
        }
        if ($isEmpty($order['city'] ?? null)) {
            $missing[] = '所在市';
        }
        if ($isEmpty($order['country'] ?? null)) {
            $missing[] = '收货地址';
        }
        if ($isEmpty($order['customer_type_flag'] ?? null)) {
            $missing[] = '用户属性';
        }
        // 客户公司：仅当 customer_type_flag != '1'（个人）时必填
        $customerTypeFlag = trim((string)($order['customer_type_flag'] ?? ''));
        if ($customerTypeFlag !== '1') {
            $clientCompany = $order['client_company'] ?? $order['cname'] ?? null;
            if ($isEmpty($clientCompany)) {
                $missing[] = '客户公司';
            }
        }
        if ($isEmpty($order['customer_type'] ?? null)) {
            $missing[] = '客户性质';
        }
        if ($isEmpty($order['pr_user'] ?? null)) {
            $missing[] = '客户负责人';
        }
        if ($isEmpty($order['source'] ?? null)) {
            $missing[] = '询盘来源';
        }
        if ($isEmpty($order['source_port'] ?? null)) {
            $missing[] = '运营端口';
        }
        if ($isEmpty($order['bank_account'] ?? null)) {
            $missing[] = '收款账户';
        }
        if ($isEmpty($order['team_name'] ?? null)) {
            $missing[] = '团队名称';
        }
        if ($isEmpty($order['order_time'] ?? null)) {
            $missing[] = '成交时间';
        }
        if ($isEmpty($order['shipping_cost'] ?? null)) {
            $missing[] = '估算运费';
        }
        if ($isEmpty($order['invoice_type'] ?? null)) {
            $missing[] = '票种性质';
        }
        // 条件必填：普票/专票时 invoice_amount 必填
        $invoiceType = trim((string)($order['invoice_type'] ?? ''));
        if ($invoiceType === '普票' || $invoiceType === '专票') {
            if ($isEmpty($order['invoice_amount'] ?? null)) {
                $missing[] = '票种/票金额';
            }
        }
        if ($isEmpty($order['tax_amount'] ?? null)) {
            $missing[] = '税费金额';
        }
        if ($isEmpty($order['debugging_cost'] ?? null)) {
            $missing[] = '调试费';
        }
        if ($isEmpty($order['sales_commission'] ?? null)) {
            $missing[] = '佣金';
        }
        if ($isEmpty($order['split_remarks'] ?? null)) {
            $missing[] = '备注';
        }
        if ($isEmpty($order['amount_received'] ?? null)) {
            $missing[] = '已收款金额';
        }
        if ($isEmpty($order['money'] ?? null)) {
            $missing[] = '订单金额';
        }
        if ($isEmpty($order['profit'] ?? null)) {
            $missing[] = '利润';
        }
        if ($isEmpty($order['margin_rate'] ?? null)) {
            $missing[] = '利润率';
        }
        // 利润>=2000 时，两个凭证必须存在
        $profit = floatval($order['profit'] ?? 0);
        if ($this->isVoucherRequired($profit)) {
            $wechatImages = OrderService::parseImageList($order['wechat_receipt_image'] ?? null);
            if (count($wechatImages) < 1) {
                $missing[] = '微信沟通及付款凭证';
            }
            $inquiryImages = OrderService::parseImageList($order['inquiry_assign_image'] ?? null);
            if (count($inquiryImages) < 1) {
                $missing[] = '询盘来源凭证';
            }
        }
        // 利润>=3000 时，合同附件至少 1 个且文件真实存在（与两类凭证阈值独立）
        if (OrderContractAttachmentService::isRequiredByProfit($profit)) {
            if (OrderContractAttachmentService::countExistingValid($order['contract_attachments'] ?? null) < 1) {
                $missing[] = '合同附件';
            }
        }

        // 产品明细：至少 1 行，每行含 product_name / product_manager(manager_id) / unit / qty / unit_price / purchase_price
        $items = Db::table('crm_order_item')->where('order_id', $orderId)->order('line_no asc, id asc')->select();
        $productMissing = false;
        if (empty($items)) {
            $productMissing = true;
        } else {
            $requiredItemKeys = ['product_name', 'unit', 'qty', 'unit_price', 'purchase_price'];
            foreach ($items as $row) {
                foreach ($requiredItemKeys as $key) {
                    if ($isEmpty($row[$key] ?? null)) {
                        $productMissing = true;
                        break 2;
                    }
                }
                // 产品经理：表存 manager_id，空则视为缺失
                if ($isEmpty($row['manager_id'] ?? null)) {
                    $productMissing = true;
                    break;
                }
            }
        }
        if ($productMissing) {
            $missing[] = '产品明细';
        }

        return $missing;
    }

    /**
     * 返回当前登录人 id（草稿归属用）
     * @return int 0 表示未登录/参数异常
     */
    private function getDraftOwnerId()
    {
        $aid = Session::get('aid');
        return $aid !== null && $aid !== '' ? (int)$aid : 0;
    }

    /**
     * 查询该用户在 crm_client_order 表中的唯一草稿 id
     * 条件：check_status=0，pr_user_id=$aid，按 COALESCE(ut_time, create_time) 倒序取最新一条
     * @param int $aid 当前用户 id（admin_id）
     * @return int 草稿 id 或 0
     */
    private function findUserDraftId($aid)
    {
        if ($aid <= 0) {
            return 0;
        }
        $row = Db::name('crm_client_order')
            ->where('check_status', 0)
            ->where('is_deleted', 0)
            ->where('pr_user_id', $aid)
            ->orderRaw('COALESCE(ut_time, create_time) DESC, id DESC')
            ->find();
        return $row && !empty($row['id']) ? (int)$row['id'] : 0;
    }

    /**
     * 获取当前用户最新一条草稿（钉钉式断点恢复）
     * 按 aid 唯一草稿：findUserDraftId；没草稿返回 code=0, data=null
     */
    public function getLatestDraft()
    {
        $aid = $this->getDraftOwnerId();
        if ($aid <= 0) {
            return json(['code' => 1, 'msg' => '未登录']);
        }
        $draftId = $this->findUserDraftId($aid);
        if ($draftId <= 0) {
            return json(['code' => 0, 'msg' => 'ok', 'data' => null]);
        }
        $order = Db::table('crm_client_order')->where('id', $draftId)->where('is_deleted', 0)->find();
        if (!$order) {
            return json(['code' => 0, 'msg' => 'ok', 'data' => null]);
        }
        $id = (int)$order['id'];
        // 只返回 add 表单用到的字段
        $formData = [
            'contact'           => $order['contact'] ?? '',
            'cname'             => $order['cname'] ?? '',
            'customer_type_flag'=> (int)($order['customer_type_flag'] ?? 0),
            'client_company'    => $order['client_company'] ?? '',
            'province'          => $order['province'] ?? '',
            'city'              => $order['city'] ?? '',
            'country'           => $order['country'] ?? '',
            'customer_type'     => $order['customer_type'] ?? '',
            'source'            => $order['source'] ?? '',
            'source_port'       => $order['source_port'] ?? '',
            'bank_account'      => $order['bank_account'] ?? '',
            'order_time'        => $order['order_time'] ?? '',
            'shipping_cost'     => $order['shipping_cost'] ?? '',
            'invoice_type'      => $order['invoice_type'] ?? '',
            'invoice_amount'    => $order['invoice_amount'] ?? '',
            'tax_amount'        => $order['tax_amount'] ?? '',
            'debugging_cost'    => $order['debugging_cost'] ?? '',
            'sales_commission'  => $order['sales_commission'] ?? '',
            'split_remarks'     => $order['split_remarks'] ?? '',
            'amount_received'   => $order['amount_received'] ?? '',
            'money'             => $order['money'] ?? '',
            'profit'            => $order['profit'] ?? '',
            'margin_rate'       => $order['margin_rate'] ?? '',
            'remark'            => $order['remark'] ?? '',
            'wechat_receipt_image' => $order['wechat_receipt_image'] ?? '',
            'inquiry_assign_image' => $order['inquiry_assign_image'] ?? '',
            'contract_attachments' => $order['contract_attachments'] ?? '',
            'contract_attachment_list' => OrderContractAttachmentService::enrichForView(
                $order['contract_attachments'] ?? null,
                $id
            ),
        ];
        // joint_person：库中可能是逗号分隔或 JSON，统一转为数组供前端 xmSelect
        $jp = $order['joint_person'] ?? '';
        if (is_string($jp) && $jp !== '') {
            if (preg_match('/^\s*\[.*\]\s*$/', $jp)) {
                $tmp = json_decode($jp, true);
                $formData['joint_person'] = is_array($tmp) ? $tmp : array_filter(explode(',', $jp));
            } else {
                $formData['joint_person'] = array_values(array_filter(array_map('trim', explode(',', $jp))));
            }
        } else {
            $formData['joint_person'] = [];
        }
        // source_port 存的是端口名称，add 页下拉是 id；若有端口表可反查 id，这里先传名称供回填
        $formData['source_port_text'] = $order['source_port'] ?? '';
        // 产品明细行
        $items = Db::name('crm_order_item')->where('order_id', $id)->order('line_no asc')->select();
        $formData['order_items'] = [];
        if ($items) {
            foreach ($items as $row) {
                $formData['order_items'][] = [
                    'product_id'     => $row['product_id'] ?? '',
                    'product_name'   => $row['product_name'] ?? '',
                    'manager_id'     => $row['manager_id'] ?? 0,
                    'spec_model'     => $row['spec_model'] ?? '',
                    'unit'           => $row['unit'] ?? '',
                    'qty'            => $row['qty'] ?? 0,
                    'unit_price'     => $row['unit_price'] ?? '',
                    'total_price'    => $row['total_price'] ?? '',
                    'purchase_price' => $row['purchase_price'] ?? '',
                    'sub_profit'     => $row['sub_profit'] ?? '',
                    'remark'         => $row['remark'] ?? '',
                ];
            }
        }
        $draftRow = is_array($order) ? $order : [];
        if (!PhonePrivacyService::canViewFullOrderPhone($draftRow)) {
            $formData['contact'] = PhonePrivacyService::maskPhoneListValue($formData['contact'] ?? '');
            $formData['cname'] = PhonePrivacyService::maskCustomerName($formData['cname'] ?? '');
        } elseif (!empty($formData['cname']) && !empty($formData['contact'])) {
            $linkedClient = PhonePrivacyService::resolveClientRowByContactValue($formData['contact']);
            if (is_array($linkedClient) && !PhonePrivacyService::canViewFullClientPhone($linkedClient)) {
                $formData['cname'] = PhonePrivacyService::maskCustomerName($formData['cname']);
            }
        }
        return json(['code' => 0, 'msg' => 'ok', 'data' => ['id' => $id, 'formData' => $formData]]);
    }

    /**
     * 创建草稿：先找唯一草稿，有则返回 id（reused=1），没有才 insert；事务内再查一次防并发多草稿
     */
    public function createDraft()
    {
        $aid = $this->getDraftOwnerId();
        if ($aid <= 0) {
            return json(['code' => 1, 'msg' => '未登录']);
        }
        $draftId = $this->findUserDraftId($aid);
        if ($draftId > 0) {
            return json(['code' => 0, 'msg' => 'ok', 'draft_id' => $draftId, 'reused' => 1]);
        }
        $now = date('Y-m-d H:i:s');
        $currentUsername = Session::get('username') ?: '';
        $adminInfo = Db::name('admin')->where('admin_id', $aid)->field('team_name')->find();
        $teamName = ($adminInfo && !empty($adminInfo['team_name'])) ? $adminInfo['team_name'] : '';
        $data = [
            'check_status'       => 0,
            'status'             => '草稿',
            'create_time'        => $now,
            'first_create_time'  => $now,
            'ut_time'            => $now,
            'order_no'           => 'DR' . date('YmdHis') . rand(100, 999),
            'pr_user'            => $currentUsername,
            'pr_user_id'         => $aid,
            'at_user'            => $currentUsername,
            'at_user_id'         => $aid,
            // ★ 空草稿金额字段统一置 0，杜绝任何脏默认值
            'money'              => 0,
            'profit'             => 0,
            'margin_rate'        => 0,
            'source_port'        => '',
            'cname'              => '',
            'customer_type_flag' => 0,
            'team_name'          => $teamName,
            'bank_account'       => '',
            'bank_account_name'  => '',
        ];
        Db::startTrans();
        try {
            $draftId = $this->findUserDraftId($aid);
            if ($draftId > 0) {
                Db::commit();
                return json(['code' => 0, 'msg' => 'ok', 'draft_id' => $draftId, 'reused' => 1]);
            }
            $id = Db::name('crm_client_order')->insertGetId($data);
            if (!$id) {
                Db::rollback();
                return json(['code' => 1, 'msg' => '创建草稿失败']);
            }
            Db::commit();
            return json(['code' => 0, 'msg' => 'ok', 'draft_id' => (int)$id]);
        } catch (\Exception $e) {
            Db::rollback();
            return json(['code' => 1, 'msg' => '创建草稿失败']);
        }
    }

    /**
     * 30 秒更新草稿：有 draft_id 更新；没传也能找唯一草稿或创建后更新；严禁改 check_status
     */
    public function autosaveDraft()
    {
        $aid = $this->getDraftOwnerId();
        if ($aid <= 0) {
            return json(['code' => 1, 'msg' => '未登录']);
        }
        $draftId = (int)Request::param('draft_id', 0);
        if ($draftId <= 0) {
            $draftId = $this->findUserDraftId($aid);
            if ($draftId <= 0) {
                Db::startTrans();
                try {
                    $draftId = $this->findUserDraftId($aid);
                    if ($draftId <= 0) {
                        $now = date('Y-m-d H:i:s');
                        $currentUsername = Session::get('username') ?: '';
                        $adminInfo = Db::name('admin')->where('admin_id', $aid)->field('team_name')->find();
                        $teamName = ($adminInfo && !empty($adminInfo['team_name'])) ? $adminInfo['team_name'] : '';
                        $dataInsert = [
                            'check_status' => 0, 'status' => '草稿', 'create_time' => $now,
                            'first_create_time' => $now, 'ut_time' => $now,
                            'order_no' => 'DR' . date('YmdHis') . rand(100, 999),
                            'pr_user' => $currentUsername, 'pr_user_id' => $aid,
                            'at_user' => $currentUsername, 'at_user_id' => $aid,
                            // ★ 空草稿：money/profit/margin_rate 统一置 0
                            'money' => 0, 'profit' => 0, 'margin_rate' => 0,
                            'source_port' => '', 'cname' => '', 'customer_type_flag' => 0,
                            'team_name' => $teamName, 'bank_account' => '', 'bank_account_name' => '',
                        ];
                        $newId = Db::name('crm_client_order')->insertGetId($dataInsert);
                        if ($newId) {
                            $draftId = (int)$newId;
                        }
                    }
                    Db::commit();
                } catch (\Exception $e) {
                    Db::rollback();
                    return json(['code' => 1, 'msg' => '创建草稿失败']);
                }
                if ($draftId <= 0) {
                    return json(['code' => 1, 'msg' => '创建草稿失败']);
                }
            }
        }
        $order = Db::table('crm_client_order')->where('id', $draftId)->where('is_deleted', 0)->find();
        if (!$order || OrderRecycleService::classifyOrderForDelete($order) !== OrderRecycleService::CLASS_TRUE_DRAFT || (int)($order['pr_user_id'] ?? 0) !== $aid) {
            $draftId = $this->findUserDraftId($aid);
            if ($draftId <= 0) {
                Db::startTrans();
                try {
                    $draftId = $this->findUserDraftId($aid);
                    if ($draftId <= 0) {
                        $now = date('Y-m-d H:i:s');
                        $currentUsername = Session::get('username') ?: '';
                        $adminInfo = Db::name('admin')->where('admin_id', $aid)->field('team_name')->find();
                        $teamName = ($adminInfo && !empty($adminInfo['team_name'])) ? $adminInfo['team_name'] : '';
                        $dataInsert = [
                            'check_status' => 0, 'status' => '草稿', 'create_time' => $now,
                            'first_create_time' => $now, 'ut_time' => $now,
                            'order_no' => 'DR' . date('YmdHis') . rand(100, 999),
                            'pr_user' => $currentUsername, 'pr_user_id' => $aid,
                            'at_user' => $currentUsername, 'at_user_id' => $aid,
                            // ★ 空草稿：money/profit/margin_rate 统一置 0
                            'money' => 0, 'profit' => 0, 'margin_rate' => 0,
                            'source_port' => '', 'cname' => '', 'customer_type_flag' => 0,
                            'team_name' => $teamName, 'bank_account' => '', 'bank_account_name' => '',
                        ];
                        $newId = Db::name('crm_client_order')->insertGetId($dataInsert);
                        if ($newId) {
                            $draftId = (int)$newId;
                        }
                    }
                    Db::commit();
                } catch (\Exception $e) {
                    Db::rollback();
                    return json(['code' => 1, 'msg' => '创建草稿失败']);
                }
            }
            if ($draftId <= 0) {
                return json(['code' => 1, 'msg' => '创建草稿失败']);
            }
        }
        $now = date('Y-m-d H:i:s');
        $data = [];
        $submittedContact = OrderService::normalizeContact(Request::param('contact', ''));
        $draftOrderForPhone = Db::table('crm_client_order')->where('id', $draftId)->where('is_deleted', 0)->find();
        $originalDraftContact = (string)(($draftOrderForPhone['contact'] ?? ''));
        $canEditDraftPhone = $draftOrderForPhone ? PhonePrivacyService::canEditOrderPhone($draftOrderForPhone) : true;
        if (!$canEditDraftPhone || PhonePrivacyService::containsMaskedPhone($submittedContact) || PhonePrivacyService::containsMaskedPhone(Request::param('contact', ''))) {
            $data['contact'] = $originalDraftContact;
        } else {
            $data['contact'] = $submittedContact;
        }
        if (PhonePrivacyService::containsMaskedPhone($data['contact'])) {
            $data['contact'] = $originalDraftContact;
        }
        $originalDraftCname = (string)($draftOrderForPhone['cname'] ?? '');
        $submittedDraftCname = (string)Request::param('cname', '');
        $trustedDraftCustName = '';
        if (!empty($data['contact']) && !PhonePrivacyService::containsMaskedPhone($data['contact'])) {
            $draftCon = Db::name('crm_contacts')->where('is_delete', 0)->where('contact_value', $data['contact'])->field('leads_id')->find();
            if (!empty($draftCon['leads_id'])) {
                $draftLead = Db::name('crm_leads')->where('id', (int)$draftCon['leads_id'])->field('id,kh_name')->find();
                if (!empty($draftLead['kh_name'])) {
                    $trustedDraftCustName = (string)$draftLead['kh_name'];
                }
            }
        }
        if (!$canEditDraftPhone) {
            $data['cname'] = $originalDraftCname;
        } elseif ($trustedDraftCustName !== '') {
            $data['cname'] = $trustedDraftCustName;
        } elseif ($originalDraftCname !== '' && $submittedDraftCname === PhonePrivacyService::maskCustomerName($originalDraftCname)) {
            $data['cname'] = $originalDraftCname;
        } else {
            $data['cname'] = $submittedDraftCname;
        }
        $data['customer_type_flag'] = in_array(Request::param('customer_type_flag'), ['0', '1']) ? (int)Request::param('customer_type_flag') : 0;
        $data['client_company']   = Request::param('client_company', '');
        $data['province']         = Request::param('province', '');
        $data['city']             = Request::param('city', '');
        $data['country']          = Request::param('country', '');
        $data['customer_type']    = Request::param('customer_type', '');
        $data['source']           = Request::param('source', '');
        $data['oper_user']        = Request::param('oper_user', '');
        $data['bank_account']     = Request::param('bank_account', '');
        $sourcePortId = trim((string)Request::param('source_port', ''));
        $data['source_port'] = '';
        if ($sourcePortId !== '') {
            $isNumericId = ctype_digit($sourcePortId) || (is_numeric($sourcePortId) && (int)$sourcePortId > 0);
            if ($isNumericId) {
                $portInfo = Db::name('crm_inquiry_port')->where('id', $sourcePortId)->field('port_name')->find();
                if ($portInfo && !empty($portInfo['port_name'])) $data['source_port'] = $portInfo['port_name'];
            }
            if ($data['source_port'] === '' && $sourcePortId !== '') {
                $data['source_port'] = mb_substr($sourcePortId, 0, 100, 'UTF-8');
            }
        }
        $currentUsername = Session::get('username');
        $adminInfo = Db::name('admin')->where('username', $currentUsername)->field('team_name')->find();
        $data['team_name'] = ($adminInfo && !empty($adminInfo['team_name'])) ? $adminInfo['team_name'] : (Session::get('team_name') ?: '');
        $orderTime = trim((string)Request::param('order_time', ''));
        $data['order_time'] = $orderTime === '' ? null : $orderTime;
        $data['shipping_cost']    = Request::param('shipping_cost', '');
        $invoiceType = Request::param('invoice_type', '');
        $data['invoice_type'] = in_array($invoiceType, ['普票', '专票', '不开票']) ? $invoiceType : '';
        $data['invoice_amount']   = Request::param('invoice_amount', '');
        $data['tax_amount']       = Request::param('tax_amount', '');
        $data['debugging_cost']   = Request::param('debugging_cost', '');
        $data['sales_commission'] = Request::param('sales_commission', '');
        $data['split_remarks']    = Request::param('split_remarks', '');
        $data['amount_received']  = Request::param('amount_received', '');
        // 凭证图片：以本次提交的最终状态为准（支持显式清空、空数组覆盖旧值）
        $clearInq = (int)Request::param('clear_inquiry_assign_image', 0);
        $inquiryAssignRaw = Request::param('inquiry_assign_image', null);
        $hasInquiryInput = $inquiryAssignRaw !== null;
        if ($clearInq === 1) {
            $data['inquiry_assign_image'] = '';
        } elseif ($hasInquiryInput) {
            $inquiryAssignParsed = OrderService::parseImageList($inquiryAssignRaw);
            $inquiryAssignUrls = OrderService::normalizeVoucherImages($inquiryAssignParsed, 10);
            if (count($inquiryAssignUrls) > 10) {
                return json(['code' => 1, 'msg' => '询盘来源凭证图片数量不能超过 10 张']);
            }
            $data['inquiry_assign_image'] = !empty($inquiryAssignUrls)
                ? json_encode($inquiryAssignUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)
                : '';
        }
        // 微信沟通凭证：以本次提交的最终状态为准（支持显式清空、空数组覆盖旧值）
        $wechatReceiptRaw = Request::param('wechat_receipt_image', null);
        $hasWechatInput = $wechatReceiptRaw !== null;
        $clearWr = (int)Request::param('clear_wechat_receipt_image', 0);
        if ($clearWr === 1) {
            $data['wechat_receipt_image'] = '';
        } elseif ($hasWechatInput) {
            $wechatReceiptParsed = OrderService::parseImageList($wechatReceiptRaw);
            $wechatReceiptUrls = OrderService::normalizeVoucherImages($wechatReceiptParsed, 10);
            if (count($wechatReceiptUrls) > 10) {
                return json(['code' => 1, 'msg' => '微信沟通凭证图片数量不能超过 10 张']);
            }
            $data['wechat_receipt_image'] = !empty($wechatReceiptUrls)
                ? json_encode($wechatReceiptUrls, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)
                : '';
        }
        // 合同附件：草稿允许为空，写入但不做 >=3000 必填拦截
        $draftProfitParams = [
            'qty' => Request::param('qty/a'),
            'unit_price' => Request::param('unit_price/a'),
            'purchase_price' => Request::param('purchase_price/a'),
            'shipping_cost' => $data['shipping_cost'] ?? 0,
            'tax_amount' => $data['tax_amount'] ?? 0,
            'debugging_cost' => $data['debugging_cost'] ?? 0,
            'sales_commission' => $data['sales_commission'] ?? 0,
        ];
        $draftOrderForContract = Db::table('crm_client_order')->where('id', $draftId)->where('is_deleted', 0)->find();
        if (!$draftOrderForContract || OrderRecycleService::classifyOrderForDelete($draftOrderForContract) !== OrderRecycleService::CLASS_TRUE_DRAFT) {
            return json(['code' => 1, 'msg' => '草稿不存在']);
        }
        $contractResolve = $this->resolveContractAttachmentsForSave(
            $draftProfitParams,
            $draftOrderForContract,
            false,
            (int)$draftId
        );
        if (empty($contractResolve['ok'])) {
            return json(['code' => 1, 'msg' => $contractResolve['message']]);
        }
        if (!empty($contractResolve['should_write'])) {
            $data['contract_attachments'] = $contractResolve['encoded'];
        }
        $jpRaw = Request::param('joint_person');
        $jpIds = [];
        if (is_array($jpRaw)) {
            $jpIds = $jpRaw;
        } elseif (is_string($jpRaw)) {
            $jpRaw = trim($jpRaw);
            if ($jpRaw !== '') {
                if (isset($jpRaw[0]) && $jpRaw[0] === '[') {
                    $tmp = json_decode($jpRaw, true);
                    if (is_array($tmp)) $jpIds = $tmp;
                } else {
                    $jpIds = explode(',', $jpRaw);
                }
            }
        }
        $jpIds = array_values(array_unique(array_filter(array_map(function ($v) {
            return preg_replace('/\D/', '', (string)$v);
        }, $jpIds), function ($v) { return $v !== ''; })));
        $data['joint_person'] = implode(',', $jpIds);
        if (!empty($data['bank_account'])) {
            $data['bank_account_name'] = $this->resolveBankAccountName($data['bank_account']);
        } else {
            $data['bank_account_name'] = '';
        }
        $productIds = Request::param('product_name/a');
        $specModels = Request::param('spec_model/a');
        $units = Request::param('unit/a');
        $qtys = Request::param('qty/a');
        $unitPrices = Request::param('unit_price/a');
        $purchasePrices = Request::param('purchase_price/a');
        $itemRemarks = Request::param('item_remark/a');
        $managerIds = Request::param('product_manager/a');
        $idArr = [];
        if (!empty($productIds) && is_array($productIds)) {
            foreach ($productIds as $pid) {
                $pid = (int)$pid;
                if ($pid > 0) $idArr[] = $pid;
            }
            $idArr = array_values(array_unique($idArr));
        }
        $prodMap = []; $supIdMap = []; $supNameMap = [];
        if (!empty($idArr)) {
            $rows = Db::name('crm_products')->alias('p')
                ->leftJoin('crm_product_category c', 'p.category_id = c.id')
                ->where('p.id', 'in', $idArr)
                ->field('p.id, p.product_name, p.category_id, c.category_name')
                ->select();
            foreach ($rows as $r) {
                $prodMap[$r['id']] = $r['product_name'];
                $supIdMap[$r['id']] = $r['category_id'] ?? 0;
                $supNameMap[$r['id']] = $r['category_name'] ?? '';
            }
        }
        // 统一由 Service 构造明细行 + 主表金额（与 add/edit/details 同一口径）
        $saveBundle = OrderService::buildOrderSaveData(
            [
                'product_ids'      => $productIds,
                'manager_ids'      => $managerIds,
                'spec_models'      => $specModels,
                'units'            => $units,
                'qty'              => $qtys,
                'unit_price'       => $unitPrices,
                'purchase_price'   => $purchasePrices,
                'item_remarks'     => $itemRemarks,
                'shipping_cost'    => Request::param('shipping_cost', 0),
                'tax_amount'       => Request::param('tax_amount', 0),
                'debugging_cost'   => Request::param('debugging_cost', 0),
                'sales_commission' => Request::param('sales_commission', 0),
            ],
            $prodMap,
            $supIdMap,
            $supNameMap,
            $draftId
        );
        $itemsData = $saveBundle['items'];

        // ★ 防御性补丁：草稿自动保存同样剥掉 profit / margin_rate / money，
        // 确保只有 Service 的计算结果能写进主表，杜绝前端污染。
        unset($data['profit'], $data['margin_rate'], $data['money']);

        $data['money']       = $saveBundle['money'];
        $data['profit']      = $saveBundle['profit'];
        $data['margin_rate'] = $saveBundle['margin_rate'];

        // 主表 product_name 摘要（草稿若无产品行，也写空串保持与旧行为一致）
        $data['product_name'] = $saveBundle['product_name_summary'];
        $data['ut_time'] = $now;
        $data['oper_user'] = Session::get('username');
        $data['status'] = '草稿';
        // 严禁修改 check_status，不写入 $data。更新必须仍是草稿，避免覆盖刚刚提审成功的正式 JSON。
        unset($data['pr_user_id']);
        Db::startTrans();
        try {
            $lockedDraft = Db::name('crm_client_order')
                ->where('id', $draftId)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->lock(true)
                ->find();
            if (empty($lockedDraft)
                || OrderRecycleService::classifyOrderForDelete($lockedDraft) !== OrderRecycleService::CLASS_TRUE_DRAFT
                || (int)($lockedDraft['pr_user_id'] ?? 0) !== (int)$aid
            ) {
                throw new \Exception('draft_already_submitted');
            }
            if (!PhonePrivacyService::canEditOrderPhone($lockedDraft)
                || PhonePrivacyService::containsMaskedPhone($data['contact'] ?? '')
            ) {
                $data['contact'] = (string)($lockedDraft['contact'] ?? '');
            }
            $lockedDraftCname = (string)($lockedDraft['cname'] ?? '');
            if (!PhonePrivacyService::canEditOrderName($lockedDraft)) {
                $data['cname'] = $lockedDraftCname;
            } elseif ($trustedDraftCustName !== '') {
                $data['cname'] = $trustedDraftCustName;
            } elseif ($lockedDraftCname !== '' && (string)($data['cname'] ?? '') === PhonePrivacyService::maskCustomerName($lockedDraftCname)) {
                $data['cname'] = $lockedDraftCname;
            }
            $affected = Db::name('crm_client_order')
                ->where('id', $draftId)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->update($data);
            if ($affected === false) {
                throw new \Exception('autosave_failed');
            }
            $stillDraft = (int)Db::name('crm_client_order')
                ->where('id', $draftId)
                ->where('check_status', 0)
                ->where('is_deleted', 0)
                ->value('id');
            if ($stillDraft !== (int)$draftId) {
                throw new \Exception('draft_already_submitted');
            }
            Db::name('crm_order_item')->where('order_id', $draftId)->delete();
            if (!empty($itemsData)) {
                Db::name('crm_order_item')->insertAll($itemsData);
            }
            Db::commit();
            return json(['code' => 0, 'msg' => 'ok', 'draft_id' => $draftId]);
        } catch (\Throwable $e) {
            Db::rollback();
            return json(['code' => 1, 'msg' => 'autosave_failed']);
        }
    }

    /**
     * 删除草稿（仅 POST + CSRF + 事务锁内二次确认本人、真正草稿、未软删、无异常关联）：
     * 传 id / draft_id 时校验 owner=aid 且 CLASS_TRUE_DRAFT；未传 id 则兼容回退 findUserDraftId 唯一草稿
     */
    public function deleteDraft()
    {
        if (!request()->isPost()) {
            return json(['code' => 1, 'msg' => '非法请求，仅支持 POST 提交'], 405);
        }

        $csrfCheck = OrderRecycleService::validateCsrfToken(Request::post('csrf_token'));
        if (empty($csrfCheck['ok'])) {
            return json(['code' => 1, 'msg' => $csrfCheck['msg']]);
        }

        $aid = $this->getDraftOwnerId();
        if ($aid <= 0) {
            return json(['code' => 1, 'msg' => '未登录'], 401);
        }
        $id = (int)Request::post('id', Request::param('id', 0));
        if ($id <= 0) {
            $id = (int)Request::post('draft_id', Request::param('draft_id', 0));
        }
        if ($id <= 0) {
            $id = $this->findUserDraftId($aid);
        }
        if ($id <= 0) {
            return json(['code' => 0, 'msg' => '已删除']);
        }

        $res = OrderRecycleService::deleteDraft($id);
        $httpStatus = (int)($res['http_status'] ?? 200);
        unset($res['http_status']);
        if ($httpStatus === 401 || $httpStatus === 403) {
            return json($res, $httpStatus);
        }
        return json($res);
    }

    // 协同人订单搜索接口（已改造为只展示协同人订单）
    public function collaboratorClientSearch()
    {
        $where = [];
        
        // 获取当前登录用户的 admin_id
        $aid = (int)Session::get('aid');
        
        // 协同人过滤：只取"我在 joint_person 里"的订单
        $where[] = ['joint_person', '<>', ''];
        $where[] = Db::raw("FIND_IN_SET($aid, joint_person)");
        
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);

        // 筛选条件复用现有的 keyword 过滤逻辑
        $where[] = ['check_status', '=', 2];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        if (isset($keyword['timebucket'])) {
            // 方案A：timebucket 仅保留订单表字段 order_time 的筛选
            $where[] = $this->buildTimeWhere($keyword['timebucket'], 'order_time');
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['product_name'])) {
            $where[] = ['product_name', 'like', "%{$keyword['product_name']}%"];
        }
        if (isset($keyword['source'])) {
            $where[] = ['source', '=', $keyword['source']];
        }
        
        // 列表查询保持不变（crm_client_order，排除已软删除订单）
        $where[] = ['is_deleted', '=', 0];
        $list = Db::table('crm_client_order')
            ->where($where)
            ->order('create_time desc,id desc')
            ->paginate([
                'list_rows' => $limit,
                'page' => $page
            ])
            ->toArray();
        
        // 收集所有需要查询的admin_id（协同人）
        $allAdminIds = [];
        foreach ($list['data'] as $order) {
            // 收集协同人ID
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (is_numeric($id)) {
                        $allAdminIds[] = $id;
                    }
                }
            }
        }
        $allAdminIds = array_unique($allAdminIds);

        // 批量查询admin表获取用户名映射
        $adminMap = [];
        if (!empty($allAdminIds)) {
            $admins = Db::name('admin')
                ->whereIn('admin_id', $allAdminIds)
                ->column('username', 'admin_id');
            $adminMap = $admins;
        }

        // 【订单快照模式】查询订单对应的产品明细，统一使用快照字段
        $orderIds = array_column($list['data'], 'id');
        $orderItemsMap = $this->buildOrderItemsSnapshotMap($orderIds);
        
        // 转换收款账户ID为账户名称 和 协同人ID为用户名
        foreach ($list['data'] as &$order) {
            if (!isset($order['owner_profit_rate']) || $order['owner_profit_rate'] === null || $order['owner_profit_rate'] === '') {
                $order['owner_profit_rate'] = '100.00';
            }
            if (!isset($order['collaborator_profit_rate']) || $order['collaborator_profit_rate'] === null || $order['collaborator_profit_rate'] === '') {
                $order['collaborator_profit_rate'] = '0.00';
            }

            // 转换收款账户
            if (!empty($order['bank_account'])) {
                $accountInfo = Db::name('crm_receive_account')
                    ->where('id', $order['bank_account'])
                    ->field('account')
                    ->find();
                if ($accountInfo) {
                    $order['bank_account_name'] = $accountInfo['account'];
                }
            }
            
            // 转换协同人ID为用户名
            if (!empty($order['joint_person'])) {
                $ids = explode(',', $order['joint_person']);
                $names = [];
                foreach ($ids as $id) {
                    $id = trim($id);
                    if (isset($adminMap[$id])) {
                        $names[] = $adminMap[$id];
                    }
                }
                if (!empty($names)) {
                    $order['joint_person_names'] = implode(',', $names);
                }
            }

            // 绑定订单的产品明细（快照数据）
            $order['order_items'] = $orderItemsMap[$order['id']] ?? [];
            // 如果订单主表的 product_name 为空，从明细快照中取第一个产品名称
            if (empty($order['product_name']) && !empty($order['order_items'])) {
                $order['product_name'] = $order['order_items'][0]['product_name'] ?? '';
            }
        }
        unset($order);

        // 统计字段：只保留金额/利润/订单数（方案A不需要询盘数和成单率）
        $totalMoney = $this->getSum($where, 'money');
        $totalProfit = $this->getSum($where, 'profit');
        
        return [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
        ];
    }

    public function pendingClientSearch()
    {
        $where = [];
        $client_where = [];
        $aid = Session::get('aid');
        $pr_user = Session::get('username') ?? '';
        
        // 判断是否"可看全部"
        $groupId = Db::name('admin')->where('admin_id', $aid)->value('group_id');
        $canViewAll = ($aid == 1) || in_array(intval($groupId), [13, 15]);
        
        // 如果 $pr_user 为空：直接让 where 返回空（保持现有逻辑 id=0）
        if (empty($pr_user)) {
            $where[] = ['id', '=', 0];
        } else {
            // 如果不是 $canViewAll（普通用户）：在 $where 里追加闭包条件，限制只能看到自己的订单
            if (!$canViewAll) {
                $where[] = function($q) use ($pr_user) {
                    $q->where('pr_user', '=', $pr_user)
                      ->whereOr('at_user', '=', $pr_user);
                };
                // $client_where 维持只统计自己
                $client_where[] = ['pr_user', '=', $pr_user];
            }
            // 如果是 $canViewAll（aid=1 或 group_id=13/15）：不要加 pr_user/at_user 限制，$client_where 也不要加 pr_user 限制
        }
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);

        // 表头排序：只允许白名单字段和 asc/desc，否则默认 create_time desc, id desc
        $sortField = input('field/s', '');
        $sortOrder = input('order/s', '');
        $sortFieldWhitelist = ['order_no', 'cname', 'contact', 'money', 'profit', 'margin_rate', 'order_time', 'create_time'];
        $sortOrderWhitelist = ['asc', 'desc'];
        $numericSortFields = ['money', 'profit', 'margin_rate'];

        $sortOrderLower = strtolower($sortOrder);
        $isFieldAllowed = $sortField !== '' && in_array($sortField, $sortFieldWhitelist, true);
        $isOrderAllowed = $sortOrderLower !== '' && in_array($sortOrderLower, $sortOrderWhitelist, true);
        $isNumericField = $isFieldAllowed && in_array($sortField, $numericSortFields, true);

        $where[] = ['check_status', '=', 1];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        if (isset($keyword['timebucket'])) {
            $where[] = $this->buildTimeWhere($keyword['timebucket'], 'order_time');

            $timeWhere['at_time'] = $this->buildTimeWhere($keyword['timebucket'], 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($keyword['timebucket'], 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
            // $client_where[] = ['kh_name', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['product_name'])) {
            $where[] = ['product_name', 'like', "%{$keyword['product_name']}%"];
        }
        if (isset($keyword['source'])) {
            $sourceName = trim((string)$keyword['source']);
            $where[] = ['source', '=', $sourceName];
            $client_where[] = $this->buildLeadsSourceWhereCondition($sourceName);
        }
        // 构造基础查询（防御性排除已软删除订单）
        $where[] = ['is_deleted', '=', 0];
        $query = Db::table('crm_client_order')->where($where);

        // 应用排序：数值字段使用 CAST + orderRaw，普通字段使用链式 order
        if ($isFieldAllowed && $isOrderAllowed) {
            $sortOrderUpper = strtoupper($sortOrderLower); // ASC / DESC
            if ($isNumericField) {
                // 数值字段：按数值排序，避免字符串比较；字段名来自白名单，避免注入
                $query->orderRaw("CAST(`{$sortField}` AS DECIMAL(18,2)) {$sortOrderUpper}, id DESC");
            } else {
                // 普通字段：正常字段排序，再按 id 降序保证稳定性
                $query->order($sortField, $sortOrderLower)->order('id', 'desc');
            }
        } else {
            // 非法字段或方向：使用默认排序
            $query->order('create_time', 'desc')->order('id', 'desc');
        }

        $list = $query->paginate([
                'list_rows' => $limit,
                'page' => $page
            ])->toArray();

        // 本页订单ID，批量查 crm_order_item 聚合成 item_* 多行字符串（避免 N+1）
        $orderIds = array_column($list['data'], 'id');
        $itemMap = [];
        if (!empty($orderIds)) {
            $itemRows = Db::table('crm_order_item')
                ->whereIn('order_id', $orderIds)
                ->order('line_no asc, id asc')
                ->field('order_id, product_name, spec_model, unit, qty, unit_price, total_price, purchase_price, sub_profit, supplier_name, manager_id')
                ->select();
            $managerIds = array_unique(array_filter(array_column($itemRows, 'manager_id')));
            $managerMap = [];
            if (!empty($managerIds)) {
                $managerMap = Db::name('admin')->whereIn('admin_id', $managerIds)->column('username', 'admin_id');
            }
            foreach ($itemRows as $row) {
                $row['product_manager'] = isset($managerMap[$row['manager_id']]) ? $managerMap[$row['manager_id']] : '';
                $itemMap[$row['order_id']][] = $row;
            }
        }
        
        // 协同人：收集 joint_person 中的 admin_id，批量查 admin 表得到 username 映射
        $allAdminIds = [];
        foreach ($list['data'] as $order) {
            if (!empty($order['joint_person'])) {
                $ids = array_filter(array_map('trim', explode(',', $order['joint_person'])));
                foreach ($ids as $id) {
                    if (is_numeric($id)) $allAdminIds[] = $id;
                }
            }
        }
        $allAdminIds = array_unique($allAdminIds);
        $adminMap = [];
        if (!empty($allAdminIds)) {
            $adminMap = Db::name('admin')->whereIn('admin_id', $allAdminIds)->column('username', 'admin_id');
        }
        
        $pageContacts = [];
        foreach ($list['data'] as $order) {
            $contactValue = trim((string)($order['contact'] ?? ''));
            if ($contactValue !== '') {
                $pageContacts[] = $contactValue;
            }
        }
        $pageContacts = array_values(array_unique($pageContacts));
        $clientIdMap = OrderService::getClientIdMapByContacts($pageContacts);
        foreach ($list['data'] as &$order) {
            $rows = $itemMap[$order['id']] ?? [];
            $contactKey = trim((string)($order['contact'] ?? ''));
            $contactNormalizedKey = $contactKey === '' ? '' : OrderService::normalizeContact($contactKey);
            if ($contactKey !== '' && isset($clientIdMap[$contactKey])) {
                $order['client_id'] = (int)$clientIdMap[$contactKey];
            } elseif ($contactNormalizedKey !== '' && isset($clientIdMap[$contactNormalizedKey])) {
                $order['client_id'] = (int)$clientIdMap[$contactNormalizedKey];
            } else {
                $order['client_id'] = 0;
            }

            // 待审核列表：补充前端预览图结构字段，不影响原有图片字段
            $order['wechat_images'] = OrderService::buildPreviewImageItems($order['wechat_receipt_image'] ?? '');
            $order['inquiry_images'] = OrderService::buildPreviewImageItems($order['inquiry_assign_image'] ?? '');
            // 与图片字段一一对应的列宽，供前端表格动态渲染
            $order['wechat_width'] = OrderService::calcImageColumnWidth($order['wechat_receipt_image'] ?? '');
            $order['inquiry_width'] = OrderService::calcImageColumnWidth($order['inquiry_assign_image'] ?? '');

            // 回填子表聚合字段（多行用 \n 连接，前端 renderMultiline 换行展示）
            $order['item_product_name'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['product_name'] ?? ''); }, $rows)) : '';
            $order['item_spec_model'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['spec_model'] ?? ''); }, $rows)) : '';
            $order['item_unit'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['unit'] ?? ''); }, $rows)) : '';
            $order['item_qty'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['qty'] ?? ''); }, $rows)) : '';
            $order['item_unit_price'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['unit_price'] ?? ''); }, $rows)) : '';
            $order['item_total_price'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['total_price'] ?? ''); }, $rows)) : '';
            $order['item_purchase_price'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['purchase_price'] ?? ''); }, $rows)) : '';
            $order['item_sub_profit'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['sub_profit'] ?? ''); }, $rows)) : '';
            $order['item_supplier_name'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['supplier_name'] ?? ''); }, $rows)) : '';
            $order['item_product_manager'] = $rows ? implode("\n", array_map(function ($r) { return (string)($r['product_manager'] ?? ''); }, $rows)) : '';

            // 主表 product_name 为空时，用本页已查出的明细第一行产品名（不再 N+1 查库）
            if (empty($order['product_name']) && !empty($rows)) {
                foreach ($rows as $r) {
                    if (!empty($r['product_name'])) {
                        $order['product_name'] = $r['product_name'];
                        break;
                    }
                }
            }
            
            // 转换收款账户ID为账户名称
            if (!empty($order['bank_account'])) {
                $accountInfo = Db::name('crm_receive_account')
                    ->where('id', $order['bank_account'])
                    ->field('account')
                    ->find();
                if ($accountInfo) {
                    $order['bank_account_name'] = $accountInfo['account'];
                }
            }
            
            // 协同人ID转 username（assist_username 供前端“协同人”列展示，空则前端显示 --）
            if (!empty($order['joint_person'])) {
                $names = [];
                foreach (array_filter(array_map('trim', explode(',', $order['joint_person']))) as $id) {
                    if (is_numeric($id) && isset($adminMap[$id])) $names[] = $adminMap[$id];
                }
                $order['assist_username'] = $names ? implode(',', $names) : '';
            }
        }
        unset($order);


        //成单率

        $totalInquiries = Db::table('crm_leads')->where('status', 1)->where($client_where)->count();

        $successOrders = $list['total'];
        $successRate = $totalInquiries > 0 ? ($successOrders / $totalInquiries * 100) : 0;
        $totalMoney = $this->getSum($where, 'money');
        $totalProfit = $this->getSum($where, 'profit');
        return $result = [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalInquiries' => $totalInquiries,
            'successRate' => number_format($successRate, 2),
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
        ];
    }


    public function failedClientSearch()
    {
        $where = [];
        $client_where = [];
        $aid = Session::get('aid');
        $pr_user = Session::get('username') ?? '';
        
        // 判断是否"可看全部"
        $groupId = Db::name('admin')->where('admin_id', $aid)->value('group_id');
        $canViewAll = ($aid == 1) || in_array(intval($groupId), [13, 15]);
        
        // 如果 $pr_user 为空：直接让 where 返回空（保持现有逻辑 id=0）
        if (empty($pr_user)) {
            $where[] = ['id', '=', 0];
        } else {
            // 如果不是 $canViewAll（普通用户）：在 $where 里追加闭包条件，限制只能看到自己的订单
            if (!$canViewAll) {
                $where[] = function($q) use ($pr_user) {
                    $q->where('pr_user', '=', $pr_user)
                      ->whereOr('at_user', '=', $pr_user);
                };
                // $client_where 维持只统计自己
                $client_where[] = ['pr_user', '=', $pr_user];
            }
            // 如果是 $canViewAll（aid=1 或 group_id=13/15）：不要加 pr_user/at_user 限制，$client_where 也不要加 pr_user 限制
        }
        $page = input('page') ?? 1;
        $limit = input('limit') ?? config('pageSize');
        $keyword = Request::param('keyword');
        // 仅过滤空串与 null，保留 '0' 与 0（如 customer_type_flag='0' 公司、金额/利润区间 0）
        $keyword = $this->filterOrderSearchKeyword($keyword);

        $where[] = ['check_status', '=', 3];
        if (isset($keyword['order_no'])) $where[] = ['order_no', 'like', "%{$keyword['order_no']}%"];
        if (isset($keyword['timebucket'])) {
            $where[] = $this->buildTimeWhere($keyword['timebucket'], 'order_time');

            $timeWhere['at_time'] = $this->buildTimeWhere($keyword['timebucket'], 'at_time');
            $timeWhere['to_kh_time'] = $this->buildTimeWhere($keyword['timebucket'], 'to_kh_time');
            $client_where[] =  function ($query) use ($timeWhere) {
                $query->where(...$timeWhere['at_time']);
                $query->whereOr(...$timeWhere['to_kh_time']);
            };
        }
        if (isset($keyword['min_money'])) $where[] = ['money', '>', $keyword['min_money']];
        if (isset($keyword['max_money'])) $where[] = ['money', '<', $keyword['max_money']];
        if (isset($keyword['min_profit'])) $where[] = ['profit', '>', $keyword['min_profit']];
        if (isset($keyword['max_profit'])) $where[] = ['profit', '<', $keyword['max_profit']];
        if (isset($keyword['min_margin_rate'])) $where[] = ['margin_rate', '>', $keyword['min_margin_rate']];
        if (isset($keyword['max_margin_rate'])) $where[] = ['margin_rate', '<', $keyword['max_margin_rate']];
        if (isset($keyword['cname'])) {
            $where[] = ['cname', 'like', "%{$keyword['cname']}%"];
            // $client_where[] = ['kh_name', 'like', "%{$keyword['cname']}%"];
        }
        if (isset($keyword['contact'])) {
            $where[] = ['contact', 'like', "%{$keyword['contact']}%"];
        }
        if (isset($keyword['customer_type'])) {
            $where[] = ['customer_type', '=', $keyword['customer_type']];
        }
        if (isset($keyword['product_name'])) {
            $where[] = ['product_name', 'like', "%{$keyword['product_name']}%"];
        }
        if (isset($keyword['source'])) {
            $sourceName = trim((string)$keyword['source']);
            $where[] = ['source', '=', $sourceName];
            $client_where[] = $this->buildLeadsSourceWhereCondition($sourceName);
        }
        $where[] = ['is_deleted', '=', 0];
        $metaRows = Db::table('crm_client_order')
            ->where($where)
            ->field('id,audit_time,audit_remark')
            ->select();
        if ($metaRows instanceof \think\Collection) {
            $metaRows = $metaRows->toArray();
        }
        $snapshots = OrderService::buildSortedRejectSnapshots(is_array($metaRows) ? $metaRows : []);
        $page = max(1, (int)$page);
        $limit = (int)$limit;
        if ($limit < 1) {
            $limit = (int)config('pageSize');
            if ($limit < 1) {
                $limit = 10;
            }
        }
        $pageSnapshots = array_slice($snapshots, ($page - 1) * $limit, $limit);
        $orderedIds = [];
        $snapshotMap = [];
        foreach ($pageSnapshots as $snapshot) {
            $orderId = (int)$snapshot['order_id'];
            $orderedIds[] = $orderId;
            $snapshotMap[$orderId] = $snapshot;
        }
        $fullMap = [];
        if ($orderedIds) {
            $fullRows = Db::table('crm_client_order')->where('is_deleted', 0)->whereIn('id', $orderedIds)->select();
            if ($fullRows instanceof \think\Collection) {
                $fullRows = $fullRows->toArray();
            }
            foreach (is_array($fullRows) ? $fullRows : [] as $fullRow) {
                $fullMap[(int)$fullRow['id']] = $fullRow;
            }
        }
        $pageData = [];
        foreach ($orderedIds as $orderId) {
            if (!isset($fullMap[$orderId], $snapshotMap[$orderId])) {
                continue;
            }
            $orderRow = $fullMap[$orderId];
            $snapshot = $snapshotMap[$orderId];
            $orderRow['latest_reject_time'] = (int)$snapshot['reject_ts'];
            $orderRow['latest_reject_time_text'] = $snapshot['reject_time_text'] !== '' ? $snapshot['reject_time_text'] : '未知';
            $orderRow['is_overdue'] = !empty($snapshot['is_overdue']) ? 1 : 0;
            $orderRow['failed_handle_text'] = !empty($snapshot['is_overdue']) ? '超时未处理' : '审核失败';
            $orderRow['latest_reject_reason'] = (string)$snapshot['reject_reason'];
            $orderRow['reject_event_key'] = (string)$snapshot['event_key'];
            $pageData[] = $orderRow;
        }
        $list = [
            'data' => $pageData,
            'total' => count($snapshots),
        ];
        
        // 如果订单主表的 product_name 为空，尝试从订单明细表中获取产品名称
        // 这样可以确保即使产品被删除，订单的产品名称仍然可以显示
        foreach ($list['data'] as &$order) {
            if (empty($order['product_name'])) {
                $firstItem = Db::name('crm_order_item')
                    ->where('order_id', $order['id'])
                    ->where('product_name', '<>', '')
                    ->order('line_no asc')
                    ->field('product_name')
                    ->find();
                if ($firstItem && !empty($firstItem['product_name'])) {
                    $order['product_name'] = $firstItem['product_name'];
                }
            }
            
            // 转换收款账户ID为账户名称
            if (!empty($order['bank_account'])) {
                $accountInfo = Db::name('crm_receive_account')
                    ->where('id', $order['bank_account'])
                    ->field('account')
                    ->find();
                if ($accountInfo) {
                    $order['bank_account_name'] = $accountInfo['account'];
                }
            }
        }
        unset($order);


        //成单率

        $totalInquiries = Db::table('crm_leads')->where('status', 1)->where($client_where)->count();

        $successOrders = $list['total'];
        $successRate = $totalInquiries > 0 ? ($successOrders / $totalInquiries * 100) : 0;
        $totalMoney = $this->getSum($where, 'money');
        $totalProfit = $this->getSum($where, 'profit');
        return $result = [
            'code' => 0,
            'msg' => '获取成功!',
            'data' => PhonePrivacyService::maskOrderList($list['data'] ?? []),
            'count' => $list['total'],
            'rel' => 1,
            'totalInquiries' => $totalInquiries,
            'successRate' => number_format($successRate, 2),
            'totalMoney' => number_format($totalMoney, 2),
            'totalProfit' => number_format($totalProfit, 2),
        ];
    }



    /**
     * 业绩订单服务端分批流式导出（单次请求返回完整单文件 .xlsx）。
     * - 校验「导出订单」菜单权限（Order/exportindex）与实时订单可见范围；
     * - 仅接收筛选条件，不接收数千 order_ids，彻底规避 max_input_vars 截断；
     * - 按用户隔离非阻塞文件锁防连点重复导出，流式分块下载并在结束后立即清理临时文件。
     */
    public function exportOrders()
    {
        $adminId = (int)session('aid');
        $userCtx = OrderExportService::resolveOrderUserContext($adminId);
        if (empty($userCtx['valid']) || empty($userCtx['has_export_menu_permission'])) {
            return json([
                'code' => 403,
                'msg' => '您无导出订单权限，请联系管理员授权',
                'data' => [],
            ], 403);
        }

        $keyword = OrderExportService::extractKeywordFromRequest(Request::param(), Request::getInput());

        // 鉴权与参数解析完毕后立即释放 PHP Session 锁，避免导出期间阻塞同用户其他页面
        if (session_status() === PHP_SESSION_ACTIVE) {
            @session_write_close();
        }

        $tmpDir = OrderExportService::getExportTmpDir();
        $lockHandle = null;
        $targetFile = '';
        $cleaned = false;

        $cleanup = function () use (&$targetFile, &$lockHandle, &$cleaned) {
            if ($cleaned) {
                return;
            }
            $cleaned = true;
            if ($targetFile !== '' && is_file($targetFile)) {
                @unlink($targetFile);
            }
            if ($lockHandle !== null) {
                OrderExportService::releaseUserExportLock($lockHandle);
                $lockHandle = null;
            }
        };
        register_shutdown_function($cleanup);

        try {
            $lockHandle = OrderExportService::acquireUserExportLock($adminId, $tmpDir);
            if ($lockHandle === null) {
                $cleanup();
                return json([
                    'code' => 429,
                    'msg' => '您已有订单导出任务正在执行中，请勿重复点击，等待当前导出完成后再试',
                    'data' => [],
                ], 429);
            }

            // 顺带清理超 1 小时的遗留孤儿临时文件（活动锁用户文件受保护；当前用户已持锁且尚未创建本次文件，可安全清理自身历史孤儿）
            OrderExportService::cleanupOrphanTempFiles($tmpDir, OrderExportService::ORPHAN_TTL_SECONDS, $adminId);

            $uniqueToken = date('YmdHis') . '_' . bin2hex(random_bytes(4));
            $targetFile = $tmpDir . DIRECTORY_SEPARATOR . 'order_export_' . $adminId . '_' . $uniqueToken . '.xlsx';

            $result = OrderExportService::exportToXlsxFile($adminId, $keyword, $targetFile);

            if (empty($result['has_file']) || (int)($result['exported_orders'] ?? 0) <= 0 || !is_file($targetFile)) {
                $cleanup();
                return json([
                    'code' => 1,
                    'msg' => '没有可导出的数据',
                    'data' => [],
                ], 200);
            }
        } catch (\Throwable $e) {
            Log::write(
                '[OrderExport] exportOrders failed admin_id=' . $adminId . ' err=' . $e->getMessage(),
                'error'
            );
            $cleanup();
            $mapped = OrderExportService::mapExportException($e);
            return json([
                'code' => $mapped['code'],
                'msg' => $mapped['msg'],
                'data' => [],
            ], $mapped['http_status']);
        }

        $this->streamOrderExportXlsxFile($targetFile, $result, $cleanup);
    }

    /**
     * 64KB 分块流式输出订单导出 .xlsx 文件，完成后立即删除临时文件并释放用户锁。
     * - 校验文件实际字节数与预期大小一致；首块读取成功前若发生异常且尚未发送响应头，返回 HTTP 500 JSON；
     * - 响应头与部分二进制发出后若 fread 提前失败/截断或客户端中断，严禁向 XLSX 尾部拼接 JSON，
     *   仅记录异常并直接终止传输，由 Content-Length / X-Export-File-Size 与前端完整性校验拦截不完整文件；
     * - 正常完成、读取异常、客户端断开均保证关闭句柄、删除临时文件并释放用户锁。
     *
     * @param string   $filePath
     * @param array    $meta
     * @param callable $cleanup
     * @return void
     */
    private function streamOrderExportXlsxFile(string $filePath, array $meta, callable $cleanup): void
    {
        $fileName = (string)($meta['file_name'] ?? ('订单导出_' . date('Ymd') . '.xlsx'));
        $asciiFileName = (string)($meta['ascii_file_name'] ?? ('order_export_' . date('Ymd') . '.xlsx'));
        $metaSize = isset($meta['file_size']) ? (int)$meta['file_size'] : 0;
        $orderCount = (int)($meta['exported_orders'] ?? 0);
        $rowCount = (int)($meta['exported_rows'] ?? 0);

        @clearstatcache(true, $filePath);
        $fp = @fopen($filePath, 'rb');
        $stat = is_resource($fp) ? @fstat($fp) : false;
        $diskSize = (is_array($stat) && isset($stat['size'])) ? (int)$stat['size'] : 0;
        $expectedSize = $diskSize;

        if ($fp === false || $expectedSize <= 0 || ($metaSize > 0 && $diskSize !== $metaSize)) {
            Log::write(
                '[OrderExport] streamOrderExportXlsxFile invalid file before headers file=' . basename($filePath)
                . ' disk_size=' . $diskSize . ' meta_size=' . $metaSize,
                'error'
            );
            if (is_resource($fp)) {
                @fclose($fp);
            }
            $cleanup();
            if (!headers_sent()) {
                http_response_code(500);
                header('Content-Type: application/json; charset=utf-8');
                echo json_encode([
                    'code' => 500,
                    'msg' => '导出文件读取或校验失败，已清理临时文件，请稍后重试',
                    'data' => [],
                ], JSON_UNESCAPED_UNICODE);
            }
            exit;
        }

        $prevIgnoreAbort = ignore_user_abort(true);
        try {
            // 清理所有输出缓冲，防止污染 XLSX 二进制流
            $rounds = 0;
            while (ob_get_level() > 0 && $rounds < 32) {
                $before = ob_get_level();
                $cleanedBuf = @ob_end_clean();
                $rounds++;
                if ($cleanedBuf === false && ob_get_level() >= $before) {
                    break;
                }
            }

            if (headers_sent($sentFile, $sentLine)) {
                Log::write(
                    '[OrderExport] streamOrderExportXlsxFile aborted: headers already sent at '
                    . $sentFile . ':' . $sentLine . ' file=' . basename($filePath),
                    'error'
                );
            } else {
                // 发送响应头前先尝试读取首块，若首块即失败仍可返回明确的非成功 JSON 响应
                $chunkSize = 65536;
                $firstReadLen = min($chunkSize, $expectedSize);
                $firstChunk = @fread($fp, $firstReadLen);
                if ($firstChunk === false || $firstChunk === '') {
                    Log::write(
                        '[OrderExport] streamOrderExportXlsxFile first fread failed before headers file=' . basename($filePath)
                        . ' expected_size=' . $expectedSize . ' feof=' . (feof($fp) ? '1' : '0'),
                        'error'
                    );
                    http_response_code(500);
                    header('Content-Type: application/json; charset=utf-8');
                    echo json_encode([
                        'code' => 500,
                        'msg' => '导出文件读取失败，已清理临时文件，请稍后重试',
                        'data' => [],
                    ], JSON_UNESCAPED_UNICODE);
                } else {
                    $encodedFileName = rawurlencode($fileName);
                    header('Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
                    header("Content-Disposition: attachment; filename=\"{$asciiFileName}\"; filename*=UTF-8''{$encodedFileName}");
                    header('Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0');
                    header('Pragma: no-cache');
                    header('Expires: 0');
                    header('X-Content-Type-Options: nosniff');
                    header('Content-Length: ' . (string)$expectedSize);
                    header('X-Export-File-Size: ' . (string)$expectedSize);
                    header('X-Export-Order-Count: ' . (string)$orderCount);
                    header('X-Export-Row-Count: ' . (string)$rowCount);

                    $bytesSent = 0;
                    $readError = false;
                    $clientAborted = false;

                    echo $firstChunk;
                    $bytesSent += strlen($firstChunk);
                    @flush();
                    if (connection_aborted()) {
                        $clientAborted = true;
                    }

                    while (!$clientAborted && $bytesSent < $expectedSize) {
                        $remaining = $expectedSize - $bytesSent;
                        $toRead = min($chunkSize, $remaining);
                        $buf = @fread($fp, $toRead);
                        if ($buf === false || $buf === '') {
                            $readError = true;
                            break;
                        }
                        echo $buf;
                        $bytesSent += strlen($buf);
                        @flush();
                        if (connection_aborted()) {
                            $clientAborted = true;
                            break;
                        }
                    }

                    if ($clientAborted) {
                        Log::write(
                            '[OrderExport] streamOrderExportXlsxFile client aborted file=' . basename($filePath)
                            . ' bytes_sent=' . $bytesSent . ' expected_size=' . $expectedSize,
                            'error'
                        );
                    } elseif ($readError || $bytesSent !== $expectedSize) {
                        // 响应头与部分二进制内容已发送：严禁向 XLSX 尾部拼接 JSON，直接终止响应并记录异常
                        Log::write(
                            '[OrderExport] streamOrderExportXlsxFile incomplete stream file=' . basename($filePath)
                            . ' bytes_sent=' . $bytesSent . ' expected_size=' . $expectedSize
                            . ' read_error=' . ($readError ? '1' : '0') . ' feof=' . (feof($fp) ? '1' : '0'),
                            'error'
                        );
                    }
                }
            }
        } finally {
            ignore_user_abort($prevIgnoreAbort);
            if (is_resource($fp)) {
                @fclose($fp);
            }
            $cleanup();
        }
        exit;
    }

    // 获取订单明细数据（已加固：校验登录态、订单模块菜单权限与当前用户订单可见范围，封堵 IDOR 越权）
    public function getOrderItems()
    {
        $adminId = (int)session('aid');
        $rawOrderIds = Request::param('order_ids/a', []);
        if (empty($rawOrderIds)) {
            $rawBody = Request::getInput();
            if (is_string($rawBody) && trim($rawBody) !== '') {
                $decoded = json_decode($rawBody, true);
                if (json_last_error() === JSON_ERROR_NONE && is_array($decoded) && isset($decoded['order_ids']) && is_array($decoded['order_ids'])) {
                    $rawOrderIds = $decoded['order_ids'];
                }
            }
        }

        $check = OrderExportService::filterVisibleOrderIdsForAdmin($adminId, is_array($rawOrderIds) ? $rawOrderIds : []);
        if (empty($check['ok'])) {
            return json([
                'code' => (int)$check['code'],
                'msg' => (string)$check['msg'],
                'data' => [],
            ], (int)$check['http_status']);
        }

        $visibleIds = $check['visible_ids'];
        if (empty($visibleIds)) {
            return json(['code' => 0, 'msg' => '获取成功', 'data' => []]);
        }

        // 【订单快照模式】仅查询当前用户有权查看的订单明细快照
        $orderItemsMap = OrderExportService::buildOrderItemsSnapshotMap($visibleIds);

        // 将 map 转换为扁平数组返回（保持合法调用方响应结构兼容）
        $items = [];
        foreach ($orderItemsMap as $orderId => $orderItems) {
            foreach ($orderItems as $item) {
                $item['supplier'] = $item['supplier_name'] ?? '';
                $items[] = $item;
            }
        }

        return json(['code' => 0, 'msg' => '获取成功', 'data' => $items]);
    }

    // 新增：根据关键词通过启信开放平台模糊搜索企业名称
    public function searchCompany()
    {
        // 获取关键词参数
        $keyword = Request::param('keyword', '');
        $keyword = trim($keyword);
        
        // 调试模式：如果传入debug=1参数，返回原始API响应
        $debug = Request::param('debug', 0);
        
        if (empty($keyword)) {
            // 如果关键词为空，返回空列表
            return json(['code' => 0, 'msg' => '无关键词', 'data' => []]);
        }
        
        // 如果关键词长度小于2，返回空列表
        if (mb_strlen($keyword) < 2) {
            return json(['code' => 0, 'msg' => '关键词至少需要2个字符', 'data' => []]);
        }
        
        try {
            // 签名验证：获取当前时间戳并生成签名 Token
            $appkey = config('qixin_appkey');
            $secretKey = config('qixin_secret_key');
            
            // 检查配置是否存在
            if (empty($appkey) || empty($secretKey)) {
                return json(['code' => 500, 'msg' => '启信API配置缺失，请联系管理员', 'data' => []]);
            }
            
            // 生成毫秒级时间戳（13位）
            $timestamp = round(microtime(true) * 1000);
            
            // 生成签名：md5(appkey + timestamp + secret_key)，注意是不带+号的字符串拼接
            $sign = md5($appkey . $timestamp . $secretKey);
            
            // 构造启信开放平台 API 请求 URL（只有keyword参数在URL中）
            $url = "https://api.qixin.com/APIService/v2/search/advSearch?keyword=" . urlencode($keyword);
            
            // 使用 cURL 发起 GET 请求
            $ch = curl_init();
            curl_setopt($ch, CURLOPT_URL, $url);
            curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
            curl_setopt($ch, CURLOPT_TIMEOUT, 10); // 增加超时时间到10秒
            curl_setopt($ch, CURLOPT_CONNECTTIMEOUT, 5); // 连接超时5秒
            curl_setopt($ch, CURLOPT_SSL_VERIFYPEER, false); // 如果SSL证书有问题，可以设置为false
            curl_setopt($ch, CURLOPT_SSL_VERIFYHOST, false);
            
            // 设置HTTP Headers（根据文档要求）
            curl_setopt($ch, CURLOPT_HTTPHEADER, [
                'Auth-Version: 2.0',  // 固定值2.0
                'appkey: ' . $appkey,
                'timestamp: ' . $timestamp,
                'sign: ' . $sign,
                'User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
            ]);
            
            $response = curl_exec($ch);
            $httpCode = curl_getinfo($ch, CURLINFO_HTTP_CODE);
            
            if (curl_errno($ch)) {
                // 请求失败，返回错误信息
                $error = curl_error($ch);
                curl_close($ch);
                return json(['code' => 500, 'msg' => "启信API请求失败: {$error}", 'data' => []]);
            }
            
            curl_close($ch);
            
            // 检查HTTP状态码
            if ($httpCode != 200) {
                return json(['code' => 500, 'msg' => "启信API返回错误，HTTP状态码: {$httpCode}", 'data' => []]);
            }
            
            // 解析 JSON 响应数据
            $data = json_decode($response, true);
            if ($data === null && json_last_error() !== JSON_ERROR_NONE) {
                // 调试：记录原始响应
                \think\facade\Log::write('启信API原始响应: ' . $response, 'error');
                return json(['code' => 500, 'msg' => '启信API返回数据格式错误: ' . json_last_error_msg(), 'data' => []]);
            }
            
            // 调试：记录解析后的数据结构（仅在调试模式下）
            if (config('app.app_debug')) {
                \think\facade\Log::write('启信API响应数据: ' . json_encode($data, JSON_UNESCAPED_UNICODE), 'info');
            }
            
            // 检查API返回的错误
            if (isset($data['code']) && $data['code'] != 0) {
                $errorMsg = isset($data['message']) ? $data['message'] : (isset($data['msg']) ? $data['msg'] : '未知错误');
                return json(['code' => 500, 'msg' => "启信API错误: {$errorMsg}", 'data' => []]);
            }
            
            // 检查是否有status字段且不为成功（根据文档，status是字符串类型）
            if (isset($data['status'])) {
                $status = (string)$data['status'];
                // status为"200"或"0"表示成功
                if ($status !== '200' && $status !== '0') {
                    $errorMsg = isset($data['message']) ? $data['message'] : (isset($data['msg']) ? $data['msg'] : '查询失败');
                    return json(['code' => 500, 'msg' => "启信API错误: {$errorMsg} (status: {$status})", 'data' => []]);
                }
            }
            
            // 提取企业名称列表 - 根据文档，数据在 data.items 中
            $nameList = [];
            
            // 方式1: 检查 data.items 字段（根据文档的标准格式）
            if (isset($data['data']['items']) && is_array($data['data']['items'])) {
                foreach ($data['data']['items'] as $item) {
                    if (isset($item['name']) && !empty(trim($item['name']))) {
                        $nameList[] = trim($item['name']);
                    }
                }
            }
            
            // 方式2: 兼容直接 items 字段（数组格式）
            if (empty($nameList) && isset($data['items']) && is_array($data['items'])) {
                foreach ($data['items'] as $item) {
                    // 支持多种字段名：name, companyName, entName, enterpriseName
                    $companyName = '';
                    if (isset($item['name'])) {
                        $companyName = $item['name'];
                    } elseif (isset($item['companyName'])) {
                        $companyName = $item['companyName'];
                    } elseif (isset($item['entName'])) {
                        $companyName = $item['entName'];
                    } elseif (isset($item['enterpriseName'])) {
                        $companyName = $item['enterpriseName'];
                    } elseif (isset($item['title'])) {
                        $companyName = $item['title'];
                    }
                    
                    if (!empty(trim($companyName))) {
                        $nameList[] = trim($companyName);
                    }
                }
            }
            
            // 方式2: 检查 data 字段（如果items为空）
            if (empty($nameList) && isset($data['data']) && is_array($data['data'])) {
                foreach ($data['data'] as $item) {
                    $companyName = '';
                    if (isset($item['name'])) {
                        $companyName = $item['name'];
                    } elseif (isset($item['companyName'])) {
                        $companyName = $item['companyName'];
                    } elseif (isset($item['entName'])) {
                        $companyName = $item['entName'];
                    } elseif (isset($item['enterpriseName'])) {
                        $companyName = $item['enterpriseName'];
                    } elseif (isset($item['title'])) {
                        $companyName = $item['title'];
                    }
                    
                    if (!empty(trim($companyName))) {
                        $nameList[] = trim($companyName);
                    }
                }
            }
            
            // 方式3: 检查 result 字段
            if (empty($nameList) && isset($data['result']) && is_array($data['result'])) {
                foreach ($data['result'] as $item) {
                    $companyName = '';
                    if (isset($item['name'])) {
                        $companyName = $item['name'];
                    } elseif (isset($item['companyName'])) {
                        $companyName = $item['companyName'];
                    } elseif (isset($item['entName'])) {
                        $companyName = $item['entName'];
                    } elseif (isset($item['enterpriseName'])) {
                        $companyName = $item['enterpriseName'];
                    } elseif (isset($item['title'])) {
                        $companyName = $item['title'];
                    }
                    
                    if (!empty(trim($companyName))) {
                        $nameList[] = trim($companyName);
                    }
                }
            }
            
            // 方式4: 如果data本身就是数组
            if (empty($nameList) && is_array($data) && isset($data[0])) {
                foreach ($data as $item) {
                    if (is_array($item)) {
                        $companyName = '';
                        if (isset($item['name'])) {
                            $companyName = $item['name'];
                        } elseif (isset($item['companyName'])) {
                            $companyName = $item['companyName'];
                        } elseif (isset($item['entName'])) {
                            $companyName = $item['entName'];
                        } elseif (isset($item['enterpriseName'])) {
                            $companyName = $item['enterpriseName'];
                        } elseif (isset($item['title'])) {
                            $companyName = $item['title'];
                        }
                        
                        if (!empty(trim($companyName))) {
                            $nameList[] = trim($companyName);
                        }
                    }
                }
            }
            
            // 去重
            $nameList = array_unique($nameList);
            $nameList = array_values($nameList);
            
            // 限制返回数量，最多返回20条
            $nameList = array_slice($nameList, 0, 20);
            
            // 如果仍然没有数据，记录调试信息
            if (empty($nameList) && config('app.app_debug')) {
                \think\facade\Log::write('启信API未找到企业数据，响应结构: ' . json_encode($data, JSON_UNESCAPED_UNICODE), 'info');
            }
            
            // 调试模式：返回原始响应数据
            if ($debug == 1) {
                return json([
                    'code' => 0,
                    'msg' => '调试模式',
                    'data' => $nameList,
                    'debug' => [
                        'keyword' => $keyword,
                        'api_url' => $url,
                        'headers' => [
                            'Auth-Version' => '2.0',
                            'appkey' => $appkey,
                            'timestamp' => $timestamp,
                            'sign' => $sign
                        ],
                        'raw_response' => $response,
                        'parsed_data' => $data,
                        'http_code' => $httpCode
                    ]
                ]);
            }
            
            // 返回企业名称列表（JSON 格式）
            return json(['code' => 0, 'msg' => empty($nameList) ? '未找到匹配的企业' : '获取成功', 'data' => $nameList]);
            
        } catch (\Exception $e) {
            // 捕获异常
            return json(['code' => 500, 'msg' => '搜索企业名称时发生异常: ' . $e->getMessage(), 'data' => []]);
        }
    }

    /**
     * 合同附件独立上传（不走 UpFiles/upload 图片白名单）
     * 文件落入 runtime 私有目录，元数据登记到 Session，保存订单时再绑定。
     */
    public function uploadContractAttachment()
    {
        if (!request()->isPost()) {
            return json(['code' => 0, 'msg' => '请求方式错误']);
        }
        $aid = (int)Session::get('aid');
        if ($aid <= 0) {
            return json(['code' => 0, 'msg' => '未登录']);
        }
        $orderId = (int)Request::param('order_id', 0);
        if ($orderId > 0) {
            $order = Db::name('crm_client_order')->where('id', $orderId)->where('is_deleted', 0)->find();
            if (!$order) {
                return json(['code' => 0, 'msg' => '订单不存在或已移入订单回收']);
            }
            // 上传需编辑权限；同团队只读可预览但不可上传
            if (!OrderContractAttachmentService::canEditOrder($order)) {
                return json(['code' => 0, 'msg' => '无权限上传该订单合同附件']);
            }
        }

        $file = request()->file('file');
        if (!$file) {
            $files = request()->file();
            if (is_array($files) && !empty($files)) {
                $keys = array_keys($files);
                $file = request()->file($keys[0]);
            }
        }
        $result = OrderContractAttachmentService::storeUploadedFile($file, $aid, $orderId);
        if (empty($result['ok'])) {
            return json(['code' => 0, 'msg' => $result['message'] ?? '上传失败']);
        }
        $item = $result['item'];
        return json([
            'code' => 1,
            'msg'  => '上传成功',
            'data' => [
                'id'           => $item['id'],
                'name'         => $item['name'],
                'ext'          => $item['ext'],
                'size'         => $item['size'],
                'mime'         => $item['mime'],
                'uploaded_at'  => $item['uploaded_at'],
                'preview_url'  => $result['preview_url'],
                'download_url' => $result['download_url'],
                'is_image'     => in_array($item['ext'], ['jpg', 'jpeg', 'png'], true),
                'is_pdf'       => $item['ext'] === 'pdf',
                'is_office'    => in_array($item['ext'], ['doc', 'docx'], true),
            ],
        ]);
    }

    /**
     * 合同附件受控预览/下载（校验登录 + 订单权限或临时上传归属）
     */
    public function serveContractAttachment()
    {
        $aid = (int)Session::get('aid');
        if ($aid <= 0) {
            return json(['code' => 0, 'msg' => '未登录']);
        }
        $fileId = (string)Request::param('file_id', '');
        $orderId = (int)Request::param('order_id', 0);
        $disposition = (string)Request::param('disposition', 'inline');
        $order = null;
        if ($orderId > 0) {
            $order = Db::name('crm_client_order')->where('id', $orderId)->find();
        }
        $resolved = OrderContractAttachmentService::resolveAccessibleFile($fileId, $orderId, $order, $aid);
        if (empty($resolved['ok'])) {
            return json(['code' => 0, 'msg' => $resolved['message'] ?? '无权访问']);
        }
        OrderContractAttachmentService::outputFile(
            $resolved['path'],
            $resolved['item'],
            $disposition
        );
    }
}
