<?php

namespace app\admin\service;

use think\Db;
use think\Exception;

/**
 * 厂家清单生成、完整性核验、只读查看与取消作废（M4-3）
 *
 * 不自行提交外层事务。生成不等于下发、接单或实发。
 */
class ShippingFactoryBillService
{
    const BILL_STATUS_ACTIVE = 10;
    const BILL_STATUS_VOIDED = 60;

    const LINE_MONEY_MAX = '9999999999.99';
    const TOTAL_MONEY_MAX = '9999999999999999.99';
    const BILL_NO_MAX = 40;

    const DENY_MSG = '无权查看或记录不存在';

    /** 测试可注入：第二厂家写入失败 */
    public $failOnFactoryId = 0;

    /** 测试可注入：第 N 条明细写入后失败（0 表示不注入） */
    public $failAfterItemInserts = 0;

    /** @var int */
    protected $itemInsertCount = 0;

    /**
     * @param array $apply
     * @param array $header
     * @param array $snapshotItems
     * @param array $lockedItems
     * @return array
     * @throws Exception
     */
    public function buildExpectedBills(array $apply, array $header, array $snapshotItems, array $lockedItems)
    {
        $applyId = (int)($apply['id'] ?? 0);
        $round = (int)($apply['approval_round'] ?? 0);
        if ($applyId <= 0 || $round < 1) {
            throw new Exception('清单生成缺少申请或轮次');
        }
        $this->assertApplyMatchesSnapshotHeader($apply, $header);
        $this->assertSnapshotMatchesLockedItems($applyId, $snapshotItems, $lockedItems);

        $groups = [];
        foreach ($snapshotItems as $item) {
            if (!is_array($item)) {
                throw new Exception('快照明细无效，不能生成厂家清单');
            }
            $itemId = (int)($item['shipping_apply_item_id'] ?? 0);
            $factoryId = (int)($item['factory_id'] ?? 0);
            $factoryName = trim((string)($item['factory_name'] ?? ''));
            $productName = trim((string)($item['apply_product_name'] ?? ''));
            if ($itemId <= 0) {
                throw new Exception('快照明细缺少申请行主键，不能生成厂家清单');
            }
            if ($factoryId <= 0 || $factoryName === '') {
                throw new Exception('缺少可靠厂家信息，不能凭现价补历史');
            }
            if ($productName === '') {
                throw new Exception('缺少本次发货品名，不能生成厂家清单');
            }
            $qty = (int)($item['apply_qty'] ?? 0);
            if ($qty <= 0) {
                throw new Exception('申请数量无效，不能生成厂家清单');
            }
            $unit = $this->requireMoney($item['apply_purchase_unit_price'] ?? null, '采购单价');
            $amount = $this->requireMoney($item['apply_purchase_amount'] ?? null, '采购金额');
            $calc = bcmul((string)$qty, $unit, 2);
            if (bccomp($calc, $amount, 2) !== 0) {
                throw new Exception('采购金额与数量单价不一致，不能生成厂家清单');
            }
            if (bccomp($unit, self::LINE_MONEY_MAX, 2) > 0 || bccomp($amount, self::LINE_MONEY_MAX, 2) > 0) {
                throw new Exception('行金额超出清单明细字段上限');
            }
            if (!isset($groups[$factoryId])) {
                $groups[$factoryId] = [
                    'factory_id' => $factoryId,
                    'factory_name' => $factoryName,
                    'factory_master_invalid' => $this->isFactoryMasterInvalid($factoryId),
                    'items' => [],
                    'purchase_amount_total' => '0.00',
                ];
            } elseif ($groups[$factoryId]['factory_name'] !== $factoryName) {
                throw new Exception('同一厂家名称快照不一致，不能生成厂家清单');
            }
            $groups[$factoryId]['items'][] = [
                'shipping_apply_item_id' => $itemId,
                'order_item_id' => (int)($item['order_item_id'] ?? 0),
                'apply_line_no' => (int)($item['apply_line_no'] ?? 0),
                'product_name' => $productName,
                'spec_model' => $item['apply_spec_model'] ?? null,
                'unit' => $item['unit'] ?? null,
                'apply_qty' => $qty,
                'purchase_unit_price' => $unit,
                'purchase_amount' => $amount,
                'remark' => (string)($item['remark'] ?? ''),
            ];
            $groups[$factoryId]['purchase_amount_total'] = bcadd($groups[$factoryId]['purchase_amount_total'], $amount, 2);
            if (bccomp($groups[$factoryId]['purchase_amount_total'], self::TOTAL_MONEY_MAX, 2) > 0) {
                throw new Exception('清单合计超出字段上限');
            }
        }
        if (empty($groups)) {
            throw new Exception('没有可生成的厂家清单');
        }
        ksort($groups, SORT_NUMERIC);

        $applyNo = trim((string)($apply['apply_no'] ?? $header['apply_no'] ?? ''));
        $bills = [];
        foreach ($groups as $factoryId => $group) {
            usort($group['items'], function ($a, $b) {
                return ((int)$a['shipping_apply_item_id']) - ((int)$b['shipping_apply_item_id']);
            });
            $billNo = $this->buildBillNo($applyNo, $round, (int)$factoryId);
            $bills[] = [
                'bill_no' => $billNo,
                'shipping_apply_id' => $applyId,
                'apply_no' => $applyNo,
                'approval_round' => $round,
                'order_id' => (int)($apply['order_id'] ?? 0),
                'factory_id' => (int)$factoryId,
                'factory_name' => $group['factory_name'],
                'factory_master_invalid' => !empty($group['factory_master_invalid']) ? 1 : 0,
                'receiver_name' => (string)($header['receiver_name'] ?? $apply['receiver_name'] ?? ''),
                'receiver_phone' => (string)($header['receiver_phone'] ?? $apply['receiver_phone'] ?? ''),
                'receiver_address' => (string)($header['receiver_address'] ?? $apply['receiver_address'] ?? ''),
                'shipping_date' => $header['shipping_date'] ?? $apply['shipping_date'] ?? null,
                'shipping_method' => (string)($header['shipping_method'] ?? $apply['shipping_method'] ?? ''),
                'shipping_remark' => (string)($header['shipping_remark'] ?? $apply['shipping_remark'] ?? ''),
                'item_count' => count($group['items']),
                'purchase_amount_total' => $group['purchase_amount_total'],
                'items' => $group['items'],
            ];
        }
        return $bills;
    }

    /**
     * @param array $expectedBills
     * @param int $operatorId
     * @param string $now
     * @return array{inserted:int}
     * @throws Exception
     */
    public function persistExpectedBillsInCurrentTx(array $expectedBills, $operatorId, $now)
    {
        $operatorId = (int)$operatorId;
        $now = (string)$now;
        if ($operatorId <= 0 || $now === '') {
            throw new Exception('清单生成操作人无效');
        }
        $this->itemInsertCount = 0;
        $inserted = 0;
        foreach ($expectedBills as $bill) {
            $applyId = (int)$bill['shipping_apply_id'];
            $round = (int)$bill['approval_round'];
            $factoryId = (int)$bill['factory_id'];
            if ((int)$this->failOnFactoryId > 0 && $factoryId === (int)$this->failOnFactoryId) {
                throw new Exception('厂家清单写入失败');
            }
            $existing = Db::name('crm_shipping_factory_bill')
                ->where('shipping_apply_id', $applyId)
                ->where('approval_round', $round)
                ->where('factory_id', $factoryId)
                ->lock(true)
                ->find();
            if (!empty($existing)) {
                $this->fillMissingItemsOnExistingBill($existing, $bill, $now);
                continue;
            }
            try {
                $billId = (int)Db::name('crm_shipping_factory_bill')->insertGetId([
                    'bill_no' => (string)$bill['bill_no'],
                    'shipping_apply_id' => $applyId,
                    'apply_no' => (string)$bill['apply_no'],
                    'approval_round' => $round,
                    'order_id' => (int)$bill['order_id'],
                    'factory_id' => $factoryId,
                    'factory_name' => mb_substr((string)$bill['factory_name'], 0, 200, 'UTF-8'),
                    'receiver_name' => mb_substr((string)$bill['receiver_name'], 0, 100, 'UTF-8'),
                    'receiver_phone' => mb_substr((string)$bill['receiver_phone'], 0, 100, 'UTF-8'),
                    'receiver_address' => mb_substr((string)$bill['receiver_address'], 0, 500, 'UTF-8'),
                    'shipping_date' => $bill['shipping_date'] !== '' && $bill['shipping_date'] !== null ? $bill['shipping_date'] : null,
                    'shipping_method' => mb_substr((string)$bill['shipping_method'], 0, 100, 'UTF-8'),
                    'shipping_remark' => mb_substr((string)$bill['shipping_remark'], 0, 1000, 'UTF-8'),
                    'item_count' => (int)$bill['item_count'],
                    'purchase_amount_total' => (string)$bill['purchase_amount_total'],
                    'bill_status' => self::BILL_STATUS_ACTIVE,
                    'generated_by' => $operatorId,
                    'generated_at' => $now,
                    'voided_by' => null,
                    'voided_at' => null,
                    'void_reason' => '',
                    'create_time' => $now,
                    'update_time' => $now,
                ]);
            } catch (\Throwable $e) {
                if ($this->isUniqueConflict($e)) {
                    $again = Db::name('crm_shipping_factory_bill')
                        ->where('shipping_apply_id', $applyId)
                        ->where('approval_round', $round)
                        ->where('factory_id', $factoryId)
                        ->lock(true)
                        ->find();
                    if (empty($again)) {
                        throw new Exception('厂家清单编号冲突且无法核验已有记录');
                    }
                    $this->fillMissingItemsOnExistingBill($again, $bill, $now);
                    continue;
                }
                throw new Exception('厂家清单写入失败');
            }
            if ($billId <= 0) {
                throw new Exception('厂家清单写入失败');
            }
            foreach ($bill['items'] as $item) {
                $this->insertBillItem($billId, $applyId, $item, $now);
            }
            $fresh = $this->loadLockedBillWithItems((int)$billId);
            $this->assertExistingBillMatches($fresh, $bill, false);
            $inserted++;
        }
        return ['inserted' => $inserted];
    }

    /**
     * @param int $applyId
     * @param int $round
     * @param array $expectedBills
     * @param bool $allowVoided 已取消后核验作废清单
     * @return void
     * @throws Exception
     */
    public function assertPersistedBillsComplete($applyId, $round, array $expectedBills, $allowVoided = false)
    {
        $stored = $this->loadBillsWithItems($applyId, $round, true);
        if (count($stored) !== count($expectedBills)) {
            throw new Exception('厂家清单数量与应生成集合不一致');
        }
        $byFactory = [];
        foreach ($stored as $bill) {
            $fid = (int)$bill['factory_id'];
            if (isset($byFactory[$fid])) {
                throw new Exception('同一厂家存在重复清单');
            }
            $byFactory[$fid] = $bill;
        }
        foreach ($expectedBills as $expected) {
            $fid = (int)$expected['factory_id'];
            if (!isset($byFactory[$fid])) {
                throw new Exception('厂家清单缺失');
            }
            $bill = $byFactory[$fid];
            $status = (int)$bill['bill_status'];
            if ($allowVoided) {
                if ($status !== self::BILL_STATUS_ACTIVE && $status !== self::BILL_STATUS_VOIDED) {
                    throw new Exception('厂家清单状态无法识别');
                }
            } elseif ($status !== self::BILL_STATUS_ACTIVE) {
                throw new Exception('存在已作废或未知状态清单，不能视为生成完成');
            }
            $this->assertExistingBillMatches($bill, $expected, $allowVoided);
        }
    }

    /**
     * @param int $applyId
     * @return array
     */
    public function lockBillsForApply($applyId)
    {
        $bills = Db::name('crm_shipping_factory_bill')
            ->where('shipping_apply_id', (int)$applyId)
            ->order('id', 'asc')
            ->lock(true)
            ->select();
        $bills = (array)$bills;
        if (!empty($bills)) {
            $ids = [];
            foreach ($bills as $bill) {
                $ids[] = (int)$bill['id'];
            }
            Db::name('crm_shipping_factory_bill_item')
                ->where('factory_bill_id', 'in', $ids)
                ->order('id', 'asc')
                ->lock(true)
                ->select();
        }
        return $bills;
    }

    /**
     * 取消资格：无清单可取消；仅 10/60 可识别；有效未下发允许取消。
     *
     * @param array $bills
     * @return array{ok:bool,reason:string,active_count:int,voided_count:int,unknown:int}
     */
    public function classifyCancelBillEligibility(array $bills)
    {
        $active = 0;
        $voided = 0;
        $unknown = 0;
        foreach ($bills as $bill) {
            if (!is_array($bill)) {
                return ['ok' => false, 'reason' => 'bill_row_invalid', 'active_count' => 0, 'voided_count' => 0, 'unknown' => 1];
            }
            $status = (int)($bill['bill_status'] ?? 0);
            if ($status === self::BILL_STATUS_ACTIVE) {
                $active++;
            } elseif ($status === self::BILL_STATUS_VOIDED) {
                $voided++;
            } else {
                $unknown++;
            }
        }
        if ($unknown > 0) {
            return ['ok' => false, 'reason' => 'bill_status_unknown', 'active_count' => $active, 'voided_count' => $voided, 'unknown' => $unknown];
        }
        return ['ok' => true, 'reason' => '', 'active_count' => $active, 'voided_count' => $voided, 'unknown' => 0];
    }

    /**
     * 同事务作废全部有效未下发清单。已作废保留。
     *
     * @param array $bills 已锁定
     * @param int $operatorId
     * @param string $now
     * @param string $reason
     * @return int 本次作废张数
     * @throws Exception
     */
    public function voidActiveBillsInCurrentTx(array $bills, $operatorId, $now, $reason)
    {
        $voided = 0;
        $reason = mb_substr(trim((string)$reason), 0, 500, 'UTF-8');
        foreach ($bills as $bill) {
            $status = (int)($bill['bill_status'] ?? 0);
            if ($status === self::BILL_STATUS_VOIDED) {
                continue;
            }
            if ($status !== self::BILL_STATUS_ACTIVE) {
                throw new Exception('厂家清单状态无法确认，不能取消');
            }
            $affected = Db::name('crm_shipping_factory_bill')
                ->where('id', (int)$bill['id'])
                ->where('shipping_apply_id', (int)$bill['shipping_apply_id'])
                ->where('bill_status', self::BILL_STATUS_ACTIVE)
                ->update([
                    'bill_status' => self::BILL_STATUS_VOIDED,
                    'voided_by' => (int)$operatorId,
                    'voided_at' => (string)$now,
                    'void_reason' => $reason,
                    'update_time' => (string)$now,
                ]);
            if ((int)$affected !== 1) {
                throw new Exception('厂家清单作废失败');
            }
            $voided++;
        }
        return $voided;
    }

    /**
     * @param int $applyId
     * @param int $round
     * @param array $perm
     * @return array
     */
    public function listBillsForApplyInternal($applyId, $round, array $perm)
    {
        $bills = $this->loadBillsWithItems($applyId, $round, false);
        $out = [];
        foreach ($bills as $bill) {
            $out[] = $this->filterBillForInternalView($bill, $perm);
        }
        return $out;
    }

    /**
     * @param int $viewerId
     * @param int $billId
     * @return array
     */
    public function getBillDetailForViewer($viewerId, $billId)
    {
        $viewerId = (int)$viewerId;
        $billId = (int)$billId;
        if ($viewerId <= 0) {
            return ['code' => -200, 'msg' => '请先登录', 'data' => []];
        }
        if ($billId <= 0) {
            return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
        }
        try {
            $bill = Db::name('crm_shipping_factory_bill')->where('id', $billId)->find();
            if (empty($bill)) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }
            $apply = Db::name('crm_shipping_apply')->where('id', (int)$bill['shipping_apply_id'])->find();
            if (empty($apply) || (int)($apply['is_deleted'] ?? 1) !== 0) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }
            $applyService = new ShippingApplyService();
            $original = $applyService->resolveApplyViewAccessPublic($apply, $viewerId);
            $ccRows = (array)Db::name('crm_shipping_cc')
                ->where('shipping_apply_id', (int)$apply['id'])
                ->where('approval_round', (int)$bill['approval_round'])
                ->where('user_id', $viewerId)
                ->select();
            $isDesignated = $applyService->isDesignatedFailedApplyAdmin($viewerId);
            if (empty($original['ok']) && empty($ccRows) && !$isDesignated) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }
            $ccTypes = [];
            foreach ($ccRows as $row) {
                $ccTypes[] = (string)$row['cc_type'];
            }
            $ccService = new ShippingCcService();
            $perm = $ccService->resolveCcReadPermission($viewerId, $ccTypes, $original);
            $full = $this->loadBillWithItemsById($billId);
            $view = $this->filterBillForInternalView($full, $perm);
            $view['apply_status'] = (int)$apply['status'];
            $view['is_frozen'] = (int)($apply['is_frozen'] ?? 0);
            $view['bill_status_notice'] = ((int)$bill['bill_status'] === self::BILL_STATUS_VOIDED)
                ? '该厂家清单已作废，仅供追溯。'
                : '已生成，未下发。本页不代表已接单或已实发。';
            $view['factory_master_invalid'] = $this->isFactoryMasterInvalid((int)$bill['factory_id']) ? 1 : 0;
            return ['code' => 0, 'msg' => '获取成功', 'data' => $view];
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '清单详情加载失败', 'data' => []];
        }
    }

    /**
     * 指定管理员全部清单只读列表
     *
     * @param int $viewerId
     * @param array $params
     * @return array
     */
    public function listAllBillsForAdmin($viewerId, array $params = [])
    {
        $applyService = new ShippingApplyService();
        if (!$applyService->isDesignatedFailedApplyAdmin((int)$viewerId)) {
            return ['code' => -200, 'msg' => self::DENY_MSG, 'count' => 0, 'data' => []];
        }
        $page = max(1, (int)($params['page'] ?? 1));
        $limit = (int)($params['limit'] ?? 20);
        if ($limit < 1 || $limit > 100) {
            $limit = 20;
        }
        try {
            $keyword = trim((string)($params['keyword'] ?? ''));
            $buildQuery = function () use ($keyword) {
                $query = Db::name('crm_shipping_factory_bill');
                if ($keyword !== '') {
                    $like = '%' . addcslashes($keyword, '%_\\') . '%';
                    $query->where(function ($q) use ($like) {
                        $q->where('bill_no', 'like', $like)
                            ->whereOr('apply_no', 'like', $like)
                            ->whereOr('factory_name', 'like', $like);
                    });
                }
                return $query;
            };
            $count = (int)$buildQuery()->count();
            $rows = $buildQuery()->order('id', 'desc')->page($page, $limit)->select();
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '清单列表加载失败', 'count' => 0, 'data' => []];
        }
        $data = [];
        foreach ((array)$rows as $row) {
            $data[] = [
                'id' => (int)$row['id'],
                'bill_no' => (string)$row['bill_no'],
                'apply_id' => (int)$row['shipping_apply_id'],
                'apply_no' => (string)$row['apply_no'],
                'approval_round' => (int)$row['approval_round'],
                'factory_id' => (int)$row['factory_id'],
                'factory_name' => (string)$row['factory_name'],
                'item_count' => (int)$row['item_count'],
                'purchase_amount_total' => (string)$row['purchase_amount_total'],
                'bill_status' => (int)$row['bill_status'],
                'bill_status_text' => $this->billStatusText((int)$row['bill_status']),
                'generated_at' => (string)$row['generated_at'],
            ];
        }
        return ['code' => 0, 'msg' => '获取成功', 'count' => $count, 'data' => $data];
    }

    public function m43TablesReady()
    {
        try {
            $rows = Db::query("SHOW TABLES LIKE 'crm_shipping_factory_bill'");
            $rows2 = Db::query("SHOW TABLES LIKE 'crm_shipping_factory_bill_item'");
            return !empty($rows) && !empty($rows2);
        } catch (\Throwable $e) {
            return false;
        }
    }

    protected function loadBillsWithItems($applyId, $round, $forUpdate)
    {
        $query = Db::name('crm_shipping_factory_bill')
            ->where('shipping_apply_id', (int)$applyId)
            ->where('approval_round', (int)$round)
            ->order('id', 'asc');
        if ($forUpdate) {
            $query->lock(true);
        }
        $bills = (array)$query->select();
        foreach ($bills as &$bill) {
            $itemQuery = Db::name('crm_shipping_factory_bill_item')
                ->where('factory_bill_id', (int)$bill['id'])
                ->order('id', 'asc');
            if ($forUpdate) {
                $itemQuery->lock(true);
            }
            $bill['items'] = (array)$itemQuery->select();
        }
        unset($bill);
        return $bills;
    }

    protected function loadBillWithItemsById($billId)
    {
        $bill = Db::name('crm_shipping_factory_bill')->where('id', (int)$billId)->find();
        if (empty($bill)) {
            return [];
        }
        $bill['items'] = (array)Db::name('crm_shipping_factory_bill_item')
            ->where('factory_bill_id', (int)$billId)
            ->order('id', 'asc')
            ->select();
        return $bill;
    }

    protected function filterBillForInternalView(array $bill, array $perm)
    {
        $items = [];
        foreach ((array)($bill['items'] ?? []) as $item) {
            $line = [
                'id' => (int)$item['id'],
                'shipping_apply_item_id' => (int)$item['shipping_apply_item_id'],
                'apply_line_no' => (int)$item['apply_line_no'],
                'product_name' => (string)$item['product_name'],
                'spec_model' => $item['spec_model'],
                'unit' => $item['unit'],
                'apply_qty' => (int)$item['apply_qty'],
                'remark' => (string)$item['remark'],
            ];
            if (!empty($perm['can_view_purchase'])) {
                $line['purchase_unit_price'] = (string)$item['purchase_unit_price'];
                $line['purchase_amount'] = (string)$item['purchase_amount'];
            }
            $items[] = $line;
        }
        $out = [
            'id' => (int)$bill['id'],
            'bill_no' => (string)$bill['bill_no'],
            'shipping_apply_id' => (int)$bill['shipping_apply_id'],
            'apply_no' => (string)$bill['apply_no'],
            'approval_round' => (int)$bill['approval_round'],
            'order_id' => (int)$bill['order_id'],
            'factory_id' => (int)$bill['factory_id'],
            'factory_name' => (string)$bill['factory_name'],
            'receiver_name' => (string)$bill['receiver_name'],
            'receiver_phone' => (string)$bill['receiver_phone'],
            'receiver_address' => (string)$bill['receiver_address'],
            'shipping_date' => $bill['shipping_date'],
            'shipping_method' => (string)$bill['shipping_method'],
            'shipping_remark' => (string)$bill['shipping_remark'],
            'item_count' => (int)$bill['item_count'],
            'bill_status' => (int)$bill['bill_status'],
            'bill_status_text' => $this->billStatusText((int)$bill['bill_status']),
            'generated_at' => (string)$bill['generated_at'],
            'voided_at' => $bill['voided_at'],
            'void_reason' => (string)$bill['void_reason'],
            'items' => $items,
        ];
        if (!empty($perm['can_view_purchase'])) {
            $out['purchase_amount_total'] = (string)$bill['purchase_amount_total'];
        }
        return $out;
    }

    protected function assertApplyMatchesSnapshotHeader(array $apply, array $header)
    {
        if ((int)($apply['id'] ?? 0) !== (int)($header['shipping_apply_id'] ?? 0)) {
            throw new Exception('申请主表与快照不一致：申请身份');
        }
        if ((string)($apply['apply_no'] ?? '') !== (string)($header['apply_no'] ?? '')) {
            throw new Exception('申请主表与快照不一致：申请编号');
        }
        if ((int)($apply['approval_round'] ?? 0) !== (int)($header['approval_round'] ?? 0)) {
            throw new Exception('申请主表与快照不一致：轮次');
        }
        if ((int)($apply['order_id'] ?? 0) !== (int)($header['order_id'] ?? 0)) {
            throw new Exception('申请主表与快照不一致：订单关联');
        }
        $pairs = [
            'receiver_name' => '收货人',
            'receiver_phone' => '收货电话',
            'receiver_address' => '收货地址',
            'shipping_method' => '发货方式',
            'shipping_remark' => '发货备注',
        ];
        foreach ($pairs as $field => $label) {
            if (!$this->sameExactText($apply[$field] ?? '', $header[$field] ?? '')) {
                throw new Exception('申请主表与快照不一致：' . $label);
            }
        }
        if (!$this->sameShippingDate($apply['shipping_date'] ?? null, $header['shipping_date'] ?? null)) {
            throw new Exception('申请主表与快照不一致：预计发货日期');
        }
    }

    protected function assertSnapshotMatchesLockedItems($applyId, array $snapshotItems, array $lockedItems)
    {
        $lockedMap = [];
        foreach ($lockedItems as $row) {
            $id = (int)($row['id'] ?? 0);
            if ($id <= 0) {
                throw new Exception('申请明细主键无效');
            }
            if (isset($lockedMap[$id])) {
                throw new Exception('申请明细存在重复主键');
            }
            $lockedMap[$id] = $row;
        }
        if (count($lockedMap) !== count($snapshotItems)) {
            throw new Exception('申请明细与提交快照行数不一致');
        }
        foreach ($snapshotItems as $item) {
            $id = (int)($item['shipping_apply_item_id'] ?? 0);
            if ($id <= 0 || !isset($lockedMap[$id])) {
                throw new Exception('申请明细与提交快照主键不一致');
            }
            $locked = $lockedMap[$id];
            if ((int)($locked['shipping_apply_id'] ?? 0) !== (int)$applyId) {
                throw new Exception('申请明细归属异常');
            }
            if ((int)($locked['order_item_id'] ?? 0) !== (int)($item['order_item_id'] ?? 0)) {
                throw new Exception('申请明细与快照不一致：订单产品行');
            }
            if ((int)($locked['apply_line_no'] ?? 0) !== (int)($item['apply_line_no'] ?? 0)) {
                throw new Exception('申请明细与快照不一致：申请行号');
            }
            if ((int)($locked['factory_id'] ?? 0) !== (int)($item['factory_id'] ?? 0)) {
                throw new Exception('申请明细厂家与快照不一致');
            }
            if (!$this->sameExactText($locked['apply_product_name'] ?? '', $item['apply_product_name'] ?? '')) {
                throw new Exception('申请明细与快照不一致：产品名称');
            }
            if (!$this->sameNullableText($locked['apply_spec_model'] ?? null, $item['apply_spec_model'] ?? null)) {
                throw new Exception('申请明细与快照不一致：规格');
            }
            if (!$this->sameNullableText($locked['unit'] ?? null, $item['unit'] ?? null)) {
                throw new Exception('申请明细与快照不一致：单位');
            }
            if ((int)($locked['apply_qty'] ?? 0) !== (int)($item['apply_qty'] ?? 0)) {
                throw new Exception('申请明细数量与快照不一致');
            }
            $lockedPrice = $this->requireMoney($locked['apply_purchase_unit_price'] ?? null, '明细采购单价');
            $snapPrice = $this->requireMoney($item['apply_purchase_unit_price'] ?? null, '快照采购单价');
            if (bccomp($lockedPrice, $snapPrice, 2) !== 0) {
                throw new Exception('申请明细采购单价与快照不一致');
            }
            $lockedAmount = $this->requireMoney($locked['apply_purchase_amount'] ?? null, '明细采购金额');
            $snapAmount = $this->requireMoney($item['apply_purchase_amount'] ?? null, '快照采购金额');
            if (bccomp($lockedAmount, $snapAmount, 2) !== 0) {
                throw new Exception('申请明细与快照不一致：采购金额');
            }
            if (!$this->sameRemarkText($locked['remark'] ?? '', $item['remark'] ?? '')) {
                throw new Exception('申请明细与快照不一致：备注');
            }
        }
    }

    protected function assertExistingBillMatches(array $existing, array $expected, $allowVoided = false)
    {
        $this->assertBillHeaderMatches($existing, $expected, $allowVoided);
        $items = $this->loadBillItemsForMatch($existing, true);
        $classified = $this->classifyExistingBillItems($items, $expected, (int)$existing['shipping_apply_id']);
        if (!empty($classified['missing'])) {
            throw new Exception('已有厂家清单缺少明细行');
        }
    }

    /**
     * 已有主表时核验身份与汇总，仅补确实缺失且快照可确定的明细。
     *
     * @param array $existing
     * @param array $expected
     * @param string $now
     * @return void
     * @throws Exception
     */
    protected function fillMissingItemsOnExistingBill(array $existing, array $expected, $now)
    {
        $existing['items'] = $this->loadBillItemsForMatch($existing, true);
        $this->assertBillHeaderMatches($existing, $expected, false);
        $classified = $this->classifyExistingBillItems($existing['items'], $expected, (int)$existing['shipping_apply_id']);
        foreach ($classified['missing'] as $item) {
            $this->insertBillItem((int)$existing['id'], (int)$existing['shipping_apply_id'], $item, $now);
        }
        $fresh = $this->loadLockedBillWithItems((int)$existing['id']);
        $this->assertExistingBillMatches($fresh, $expected, false);
    }

    protected function assertBillHeaderMatches(array $existing, array $expected, $allowVoided = false)
    {
        if ((string)$existing['bill_no'] !== (string)$expected['bill_no']) {
            throw new Exception('已有厂家清单与预期不一致：清单编号');
        }
        if ((int)$existing['shipping_apply_id'] !== (int)$expected['shipping_apply_id']) {
            throw new Exception('已有厂家清单与预期不一致：申请身份');
        }
        if ((string)$existing['apply_no'] !== (string)$expected['apply_no']) {
            throw new Exception('已有厂家清单与预期不一致：申请编号');
        }
        if ((int)$existing['approval_round'] !== (int)$expected['approval_round']) {
            throw new Exception('已有厂家清单与预期不一致：轮次');
        }
        if ((int)$existing['order_id'] !== (int)$expected['order_id']) {
            throw new Exception('已有厂家清单与预期不一致：订单关联');
        }
        if ((int)$existing['factory_id'] !== (int)$expected['factory_id']) {
            throw new Exception('已有厂家清单与预期不一致：厂家身份');
        }
        if (!$this->sameExactText($existing['factory_name'] ?? '', $expected['factory_name'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：厂家名称');
        }
        if (!$this->sameExactText($existing['receiver_name'] ?? '', $expected['receiver_name'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：收货人');
        }
        if (!$this->sameExactText($existing['receiver_phone'] ?? '', $expected['receiver_phone'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：收货电话');
        }
        if (!$this->sameExactText($existing['receiver_address'] ?? '', $expected['receiver_address'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：收货地址');
        }
        if (!$this->sameShippingDate($existing['shipping_date'] ?? null, $expected['shipping_date'] ?? null)) {
            throw new Exception('已有厂家清单与预期不一致：预计发货日期');
        }
        if (!$this->sameExactText($existing['shipping_method'] ?? '', $expected['shipping_method'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：发货方式');
        }
        if (!$this->sameExactText($existing['shipping_remark'] ?? '', $expected['shipping_remark'] ?? '')) {
            throw new Exception('已有厂家清单与预期不一致：发货备注');
        }
        if ((int)$existing['item_count'] !== (int)$expected['item_count']) {
            throw new Exception('已有厂家清单与预期不一致：明细行数');
        }
        $existTotal = $this->requireMoney($existing['purchase_amount_total'] ?? null, '已有清单合计');
        $expTotal = $this->requireMoney($expected['purchase_amount_total'] ?? null, '预期清单合计');
        if (bccomp($existTotal, $expTotal, 2) !== 0) {
            throw new Exception('已有厂家清单与预期不一致：采购金额合计');
        }
        $status = (int)$existing['bill_status'];
        if ($allowVoided) {
            if ($status !== self::BILL_STATUS_ACTIVE && $status !== self::BILL_STATUS_VOIDED) {
                throw new Exception('已有厂家清单状态无法识别');
            }
        } elseif ($status !== self::BILL_STATUS_ACTIVE) {
            throw new Exception('已有厂家清单不是有效未下发状态');
        }
    }

    /**
     * @param array $items
     * @param array $expected
     * @param int $applyId
     * @return array{missing:array}
     * @throws Exception
     */
    protected function classifyExistingBillItems(array $items, array $expected, $applyId)
    {
        $expectedMap = [];
        foreach ($expected['items'] as $exp) {
            $id = (int)$exp['shipping_apply_item_id'];
            if ($id <= 0) {
                throw new Exception('预期厂家清单明细主键无效');
            }
            if (isset($expectedMap[$id])) {
                throw new Exception('预期厂家清单明细重复关联');
            }
            $expectedMap[$id] = $exp;
        }
        $seen = [];
        foreach ($items as $got) {
            $id = (int)($got['shipping_apply_item_id'] ?? 0);
            if ($id <= 0) {
                throw new Exception('已有厂家清单明细关联无效');
            }
            if (isset($seen[$id])) {
                throw new Exception('已有厂家清单明细重复关联');
            }
            $seen[$id] = true;
            if (!isset($expectedMap[$id])) {
                throw new Exception('已有厂家清单存在多余明细行');
            }
            $this->assertBillItemMatches($got, $expectedMap[$id], $applyId);
        }
        $missing = [];
        foreach ($expectedMap as $id => $exp) {
            if (!isset($seen[$id])) {
                $missing[] = $exp;
            }
        }
        return ['missing' => $missing];
    }

    protected function assertBillItemMatches(array $got, array $exp, $applyId)
    {
        if ((int)($got['shipping_apply_id'] ?? 0) !== (int)$applyId) {
            throw new Exception('已有厂家清单明细与预期不一致：所属申请');
        }
        if ((int)($got['shipping_apply_item_id'] ?? 0) !== (int)$exp['shipping_apply_item_id']) {
            throw new Exception('已有厂家清单明细与预期不一致：申请明细主键');
        }
        if ((int)($got['order_item_id'] ?? 0) !== (int)$exp['order_item_id']) {
            throw new Exception('已有厂家清单明细与预期不一致：订单产品行');
        }
        if ((int)($got['apply_line_no'] ?? 0) !== (int)$exp['apply_line_no']) {
            throw new Exception('已有厂家清单明细与预期不一致：申请行号');
        }
        if (!$this->sameExactText($got['product_name'] ?? '', $exp['product_name'] ?? '')) {
            throw new Exception('已有厂家清单明细与预期不一致：产品名称');
        }
        if (!$this->sameNullableText($got['spec_model'] ?? null, $exp['spec_model'] ?? null)) {
            throw new Exception('已有厂家清单明细与预期不一致：规格');
        }
        if (!$this->sameNullableText($got['unit'] ?? null, $exp['unit'] ?? null)) {
            throw new Exception('已有厂家清单明细与预期不一致：单位');
        }
        if ((int)($got['apply_qty'] ?? 0) !== (int)$exp['apply_qty']) {
            throw new Exception('已有厂家清单明细与预期不一致：数量');
        }
        $gotPrice = $this->requireMoney($got['purchase_unit_price'] ?? null, '已有明细采购单价');
        $expPrice = $this->requireMoney($exp['purchase_unit_price'] ?? null, '预期明细采购单价');
        if (bccomp($gotPrice, $expPrice, 2) !== 0) {
            throw new Exception('已有厂家清单明细与预期不一致：采购单价');
        }
        $gotAmount = $this->requireMoney($got['purchase_amount'] ?? null, '已有明细采购金额');
        $expAmount = $this->requireMoney($exp['purchase_amount'] ?? null, '预期明细采购金额');
        if (bccomp($gotAmount, $expAmount, 2) !== 0) {
            throw new Exception('已有厂家清单明细与预期不一致：采购金额');
        }
        if (!$this->sameRemarkText($got['remark'] ?? '', $exp['remark'] ?? '')) {
            throw new Exception('已有厂家清单明细与预期不一致：备注');
        }
    }

    protected function loadBillItemsForMatch(array $existing, $forUpdate)
    {
        if (isset($existing['items']) && is_array($existing['items']) && !$forUpdate) {
            return $existing['items'];
        }
        $query = Db::name('crm_shipping_factory_bill_item')
            ->where('factory_bill_id', (int)$existing['id'])
            ->order('id', 'asc');
        if ($forUpdate) {
            $query->lock(true);
        }
        return (array)$query->select();
    }

    protected function loadLockedBillWithItems($billId)
    {
        $bill = Db::name('crm_shipping_factory_bill')->where('id', (int)$billId)->lock(true)->find();
        if (empty($bill)) {
            throw new Exception('厂家清单写入后无法核验');
        }
        $bill['items'] = (array)Db::name('crm_shipping_factory_bill_item')
            ->where('factory_bill_id', (int)$billId)
            ->order('id', 'asc')
            ->lock(true)
            ->select();
        return $bill;
    }

    protected function insertBillItem($billId, $applyId, array $item, $now)
    {
        if ((int)$this->failAfterItemInserts > 0 && $this->itemInsertCount >= (int)$this->failAfterItemInserts) {
            throw new Exception('厂家清单明细写入失败');
        }
        try {
            $itemId = (int)Db::name('crm_shipping_factory_bill_item')->insertGetId([
                'factory_bill_id' => (int)$billId,
                'shipping_apply_id' => (int)$applyId,
                'shipping_apply_item_id' => (int)$item['shipping_apply_item_id'],
                'order_item_id' => (int)$item['order_item_id'],
                'apply_line_no' => (int)$item['apply_line_no'],
                'product_name' => mb_substr((string)$item['product_name'], 0, 200, 'UTF-8'),
                'spec_model' => $item['spec_model'],
                'unit' => $item['unit'],
                'apply_qty' => (int)$item['apply_qty'],
                'purchase_unit_price' => (string)$item['purchase_unit_price'],
                'purchase_amount' => (string)$item['purchase_amount'],
                'remark' => mb_substr((string)$item['remark'], 0, 500, 'UTF-8'),
                'create_time' => (string)$now,
            ]);
        } catch (\Throwable $e) {
            if ($this->isUniqueConflict($e)) {
                $again = Db::name('crm_shipping_factory_bill_item')
                    ->where('factory_bill_id', (int)$billId)
                    ->where('shipping_apply_item_id', (int)$item['shipping_apply_item_id'])
                    ->lock(true)
                    ->find();
                if (empty($again)) {
                    throw new Exception('厂家清单明细冲突且无法核验已有记录');
                }
                $this->assertBillItemMatches($again, $item, $applyId);
                return;
            }
            throw new Exception('厂家清单明细写入失败');
        }
        if ($itemId <= 0) {
            throw new Exception('厂家清单明细写入失败');
        }
        $this->itemInsertCount++;
        if ((int)$this->failAfterItemInserts > 0 && $this->itemInsertCount >= (int)$this->failAfterItemInserts) {
            throw new Exception('厂家清单明细写入失败');
        }
    }

    protected function sameExactText($left, $right)
    {
        return (string)$left === (string)$right;
    }

    /**
     * 仅规格、单位等既有可空文本：NULL 与空字符串视为等价。
     *
     * @param mixed $left
     * @param mixed $right
     * @return bool
     */
    protected function sameNullableText($left, $right)
    {
        $a = ($left === null) ? '' : (string)$left;
        $b = ($right === null) ? '' : (string)$right;
        return $a === $b;
    }

    protected function sameRemarkText($left, $right)
    {
        $a = ($left === null) ? '' : (string)$left;
        $b = ($right === null) ? '' : (string)$right;
        return $a === $b;
    }

    protected function sameShippingDate($left, $right)
    {
        $a = $this->normalizeShippingDate($left);
        $b = $this->normalizeShippingDate($right);
        return $a === $b;
    }

    protected function normalizeShippingDate($raw)
    {
        if ($raw === null || $raw === '') {
            return '';
        }
        $text = trim((string)$raw);
        if (preg_match('/^(\d{4}-\d{2}-\d{2})/', $text, $m)) {
            return $m[1];
        }
        return $text;
    }

    protected function buildBillNo($applyNo, $round, $factoryId)
    {
        $applyNo = trim((string)$applyNo);
        $billNo = 'QD' . $applyNo . 'R' . (int)$round . 'F' . (int)$factoryId;
        if ($applyNo === '' || strlen($billNo) > self::BILL_NO_MAX) {
            throw new Exception('厂家清单编号超出40字符或申请编号无效');
        }
        return $billNo;
    }

    protected function requireMoney($raw, $label)
    {
        if ($raw === null || $raw === '') {
            throw new Exception($label . '缺失，不能生成厂家清单');
        }
        if (is_float($raw) || is_bool($raw) || is_array($raw) || is_object($raw)) {
            throw new Exception($label . '格式无效');
        }
        $text = trim((string)$raw);
        if (!preg_match('/^-?\d+(\.\d{1,2})?$/', $text)) {
            throw new Exception($label . '格式无效');
        }
        if (strpos($text, '-') === 0) {
            throw new Exception($label . '不能为负数');
        }
        return bcadd($text, '0', 2);
    }

    protected function isFactoryMasterInvalid($factoryId)
    {
        $factoryId = (int)$factoryId;
        if ($factoryId <= 0) {
            return true;
        }
        try {
            $row = Db::name('crm_product_category')->where('id', $factoryId)->field('id,is_deleted')->find();
        } catch (\Throwable $e) {
            return true;
        }
        if (empty($row)) {
            return true;
        }
        return (int)($row['is_deleted'] ?? 0) !== 0;
    }

    protected function billStatusText($status)
    {
        if ((int)$status === self::BILL_STATUS_ACTIVE) {
            return '已生成，未下发';
        }
        if ((int)$status === self::BILL_STATUS_VOIDED) {
            return '已作废';
        }
        return '状态未知';
    }

    protected function isUniqueConflict(\Throwable $e)
    {
        $msg = $e->getMessage();
        return strpos($msg, '1062') !== false || stripos($msg, 'Duplicate') !== false;
    }
}
