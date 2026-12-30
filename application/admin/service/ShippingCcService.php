<?php

namespace app\admin\service;

use think\Db;
use think\Exception;

/**
 * 发货申请抄送落库、阅读、已读与受控补充确认（M4-3）
 *
 * 不自行开启/提交外层事务；不发送短信、微信或邮件。
 * 抄送记录存在不等于外部消息已送达。
 */
class ShippingCcService
{
    const TYPE_PRODUCT_DIRECTOR = 'product_director';
    const TYPE_SUPER_ADMIN = 'super_admin';
    const TYPE_TEAM_LEADER = 'team_leader';
    const TYPE_FINANCE = 'finance';

    const DESIGNATED_SUPER_ADMIN_ID = 1;

    const AUDIT_SWITCH_CONFIRM = 'cc_switch_confirm';
    const AUDIT_RECIPIENT_CONFIRM = 'cc_recipient_confirm';

    const OPINION_MAX = 1000;

    const DENY_MSG = '无权查看或记录不存在';

    /** 测试可注入：提交结果不确定（Mock，非真实断线） */
    public $hooks = [];
    public $fail = [];

    /**
     * @param mixed $raw
     * @return int|null 0/1；无法识别返回 null（含历史 NULL）
     */
    public function parseNullableSwitch($raw)
    {
        if ($raw === 0 || $raw === '0') {
            return 0;
        }
        if ($raw === 1 || $raw === '1') {
            return 1;
        }
        return null;
    }

    /**
     * 从该轮快照与合法补充确认解析开关。NULL 不得按当前配置解释。
     *
     * @param array $apply
     * @param array $header
     * @param array $snapshotRow
     * @param bool $currentRead 写事务内取确认依据时使用当前读
     * @return array{cc_super_admin:?int,cc_team_leader:?int,source:string,confirm_log_id:int}
     * @throws Exception
     */
    public function resolveRoundSwitches(array $apply, array $header, array $snapshotRow, $currentRead = false)
    {
        $fromHeaderSuper = array_key_exists('cc_super_admin', $header)
            ? $this->parseNullableSwitch($header['cc_super_admin']) : null;
        $fromHeaderLeader = array_key_exists('cc_team_leader', $header)
            ? $this->parseNullableSwitch($header['cc_team_leader']) : null;
        if ($fromHeaderSuper !== null && $fromHeaderLeader !== null) {
            return [
                'cc_super_admin' => $fromHeaderSuper,
                'cc_team_leader' => $fromHeaderLeader,
                'source' => 'snapshot',
                'confirm_log_id' => 0,
            ];
        }

        $confirm = $this->findValidSwitchConfirm($apply, $snapshotRow, $currentRead);
        if ($confirm !== null) {
            return [
                'cc_super_admin' => (int)$confirm['cc_super_admin'],
                'cc_team_leader' => (int)$confirm['cc_team_leader'],
                'source' => 'switch_confirm',
                'confirm_log_id' => (int)$confirm['log_id'],
            ];
        }

        return [
            'cc_super_admin' => null,
            'cc_team_leader' => null,
            'source' => 'missing',
            'confirm_log_id' => 0,
        ];
    }

    /**
     * 解析应落库抄送集合。必要收件人无效时抛错，不静默跳过。
     *
     * @param array $apply
     * @param array $header
     * @param array $snapshotRow
     * @param array $switches
     * @param bool $currentRead 写事务内取确认依据时使用当前读
     * @return array{rows:array,skipped_team_leader:bool,recipient_confirm_log_id:int}
     * @throws Exception
     */
    public function resolveExpectedCcRows(array $apply, array $header, array $snapshotRow, array $switches, $currentRead = false)
    {
        $applyId = (int)($apply['id'] ?? 0);
        $round = (int)($apply['approval_round'] ?? 0);
        $route = (int)($header['approval_route'] ?? $apply['approval_route'] ?? 0);
        if ($applyId <= 0 || $round < 1) {
            throw new Exception('抄送解析缺少申请或轮次');
        }
        if ($route !== 1 && $route !== 2) {
            throw new Exception('审批路线快照无效，不能落库抄送');
        }
        if ($switches['cc_super_admin'] === null || $switches['cc_team_leader'] === null) {
            throw new Exception('该轮抄送开关尚未确认，不能落库抄送');
        }

        $recipientConfirm = $this->findValidRecipientConfirm($apply, $snapshotRow, $currentRead);
        $rows = [];

        if ($route === 1) {
            $director = $this->resolveRequiredRecipient(
                'product_director',
                $header['product_director_id'] ?? null,
                $header['product_director_name'] ?? '',
                $recipientConfirm,
                '产品总监'
            );
            $rows[] = $this->buildCcRow($applyId, $round, $director['user_id'], $director['user_name'], self::TYPE_PRODUCT_DIRECTOR);
        }

        if ((int)$switches['cc_super_admin'] === 1) {
            $super = $this->resolveRequiredRecipient(
                'super_admin',
                self::DESIGNATED_SUPER_ADMIN_ID,
                '',
                $recipientConfirm,
                '超级管理员'
            );
            if ((int)$super['user_id'] !== self::DESIGNATED_SUPER_ADMIN_ID) {
                throw new Exception('超级管理员抄送对象必须为启用中的指定管理员');
            }
            $rows[] = $this->buildCcRow($applyId, $round, $super['user_id'], $super['user_name'], self::TYPE_SUPER_ADMIN);
        }

        $skippedLeader = false;
        if ((int)$switches['cc_team_leader'] === 1) {
            $leaderId = $this->normalizePositiveInt($header['team_leader_id'] ?? null);
            $leaderName = trim((string)($header['team_leader_name'] ?? ''));
            if ($leaderId <= 0) {
                $skippedLeader = true;
            } else {
                $leaderRow = $this->lookupAdmin($leaderId);
                if ($leaderRow === null
                    || trim((string)($leaderRow['username'] ?? '')) === ''
                    || (int)($leaderRow['is_open'] ?? 0) !== 1
                ) {
                    $skippedLeader = true;
                } else {
                    $rows[] = $this->buildCcRow(
                        $applyId,
                        $round,
                        $leaderId,
                        $leaderName !== '' ? $leaderName : trim((string)$leaderRow['username']),
                        self::TYPE_TEAM_LEADER
                    );
                }
            }
        } else {
            $skippedLeader = true;
        }

        $finance = $this->resolveRequiredRecipient(
            'finance',
            $header['finance_cc_user_id'] ?? null,
            $header['finance_cc_user_name'] ?? '',
            $recipientConfirm,
            '财务抄送人'
        );
        $rows[] = $this->buildCcRow($applyId, $round, $finance['user_id'], $finance['user_name'], self::TYPE_FINANCE);

        return [
            'rows' => $rows,
            'skipped_team_leader' => $skippedLeader,
            'recipient_confirm_log_id' => $recipientConfirm ? (int)$recipientConfirm['log_id'] : 0,
        ];
    }

    /**
     * 在外层事务内写入抄送。已有完整一致集合则幂等返回；冲突拒绝；部分缺失仅补缺。
     *
     * @param int $applyId
     * @param int $round
     * @param array $expectedRows
     * @return array{inserted:int,existing:int}
     * @throws Exception
     */
    public function persistExpectedRowsInCurrentTx($applyId, $round, array $expectedRows)
    {
        $applyId = (int)$applyId;
        $round = (int)$round;
        $existing = $this->lockCcRows($applyId, $round);
        $existingMap = [];
        foreach ($existing as $row) {
            $key = $this->ccRowKey($row);
            if (isset($existingMap[$key])) {
                throw new Exception('抄送记录存在重复，拒绝继续');
            }
            $existingMap[$key] = $row;
        }

        $expectedMap = [];
        foreach ($expectedRows as $row) {
            $key = $this->ccRowKey($row);
            if (isset($expectedMap[$key])) {
                throw new Exception('应抄送集合存在重复角色行');
            }
            $expectedMap[$key] = $row;
        }

        foreach ($existingMap as $key => $row) {
            if (!isset($expectedMap[$key])) {
                throw new Exception('已有抄送记录与应有集合冲突，拒绝覆盖');
            }
            if ((int)($row['user_id'] ?? 0) !== (int)$expectedMap[$key]['user_id']
                || (string)($row['cc_type'] ?? '') !== (string)$expectedMap[$key]['cc_type']
            ) {
                throw new Exception('已有抄送记录与应有集合冲突，拒绝覆盖');
            }
        }

        $inserted = 0;
        foreach ($expectedMap as $key => $row) {
            if (isset($existingMap[$key])) {
                continue;
            }
            try {
                $id = (int)Db::name('crm_shipping_cc')->insertGetId([
                    'shipping_apply_id' => $applyId,
                    'approval_round' => $round,
                    'user_id' => (int)$row['user_id'],
                    'user_name' => mb_substr((string)$row['user_name'], 0, 100, 'UTF-8'),
                    'cc_type' => (string)$row['cc_type'],
                    'is_read' => 0,
                    'read_time' => null,
                    'create_time' => date('Y-m-d H:i:s'),
                ]);
            } catch (\Throwable $e) {
                if ($this->isUniqueConflict($e)) {
                    $again = $this->lockCcRows($applyId, $round);
                    $this->assertCcSetMatches($again, $expectedRows);
                    return ['inserted' => 0, 'existing' => count($again)];
                }
                throw new Exception('抄送落库失败');
            }
            if ($id <= 0) {
                throw new Exception('抄送落库失败');
            }
            $inserted++;
        }

        $stored = $this->lockCcRows($applyId, $round);
        $this->assertCcSetMatches($stored, $expectedRows);
        return ['inserted' => $inserted, 'existing' => count($existingMap)];
    }

    /**
     * @param int $applyId
     * @param int $round
     * @param array $expectedRows
     * @return void
     * @throws Exception
     */
    public function assertPersistedCcComplete($applyId, $round, array $expectedRows)
    {
        $stored = Db::name('crm_shipping_cc')
            ->where('shipping_apply_id', (int)$applyId)
            ->where('approval_round', (int)$round)
            ->order('id', 'asc')
            ->select();
        $this->assertCcSetMatches((array)$stored, $expectedRows);
    }

    /**
     * @param int $applyId
     * @param int $round
     * @return array
     */
    public function lockCcRows($applyId, $round)
    {
        $rows = Db::name('crm_shipping_cc')
            ->where('shipping_apply_id', (int)$applyId)
            ->where('approval_round', (int)$round)
            ->order('id', 'asc')
            ->lock(true)
            ->select();
        return (array)$rows;
    }

    /**
     * 我的抄送列表：仅当前登录人。按申请+轮次聚合，不重复计数。
     *
     * @param int $viewerId
     * @param array $params
     * @return array
     */
    public function listMyCc($viewerId, array $params = [])
    {
        $viewerId = (int)$viewerId;
        if ($viewerId <= 0) {
            return ['code' => -200, 'msg' => '请先登录', 'count' => 0, 'data' => []];
        }
        $page = max(1, (int)($params['page'] ?? 1));
        $limit = (int)($params['limit'] ?? 20);
        if ($limit < 1) {
            $limit = 20;
        }
        if ($limit > 100) {
            $limit = 100;
        }
        $keyword = trim((string)($params['keyword'] ?? ''));

        try {
            $query = Db::name('crm_shipping_cc')->alias('c')
                ->join('crm_shipping_apply a', 'a.id = c.shipping_apply_id', 'INNER')
                ->where('c.user_id', $viewerId)
                ->where('a.is_deleted', 0);
            if ($keyword !== '') {
                $like = '%' . addcslashes($keyword, '%_\\') . '%';
                $query->where(function ($q) use ($like) {
                    $q->where('a.apply_no', 'like', $like)
                        ->whereOr('a.order_no', 'like', $like)
                        ->whereOr('a.customer_name', 'like', $like);
                });
            }
            $groups = $query
                ->field('c.shipping_apply_id,c.approval_round,MIN(c.id) AS first_cc_id,MIN(c.is_read) AS min_read,MAX(c.is_read) AS max_read,GROUP_CONCAT(c.cc_type ORDER BY c.id SEPARATOR ",") AS cc_types,MAX(c.create_time) AS cc_time,a.apply_no,a.order_no,a.customer_name,a.status,a.is_frozen,a.order_id')
                ->group('c.shipping_apply_id,c.approval_round,a.apply_no,a.order_no,a.customer_name,a.status,a.is_frozen,a.order_id')
                ->order('cc_time', 'desc')
                ->select();
            $groups = (array)$groups;
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '抄送列表加载失败', 'count' => 0, 'data' => []];
        }

        $count = count($groups);
        $slice = array_slice($groups, ($page - 1) * $limit, $limit);
        $data = [];
        foreach ($slice as $row) {
            $status = (int)($row['status'] ?? 0);
            $data[] = [
                'apply_id' => (int)$row['shipping_apply_id'],
                'approval_round' => (int)$row['approval_round'],
                'cc_id' => (int)$row['first_cc_id'],
                'apply_no' => (string)$row['apply_no'],
                'order_no' => (string)$row['order_no'],
                'order_id' => (int)$row['order_id'],
                'customer_name' => (string)$row['customer_name'],
                'status' => $status,
                'status_text' => $this->statusText($status),
                'is_frozen' => (int)($row['is_frozen'] ?? 0) === 1 ? 1 : 0,
                'cc_types' => (string)$row['cc_types'],
                'cc_type_text' => $this->formatCcTypes((string)$row['cc_types']),
                'is_read' => ((int)$row['min_read'] === 1 && (int)$row['max_read'] === 1) ? 1 : 0,
                'cc_time' => (string)$row['cc_time'],
                'notice' => '抄送记录仅表示系统内知会，不代表短信、微信或邮件已送达',
            ];
        }

        return ['code' => 0, 'msg' => '获取成功', 'count' => $count, 'data' => $data];
    }

    /**
     * 抄送只读详情。GET 不写已读。
     *
     * @param int $viewerId
     * @param int $applyId
     * @param int $round
     * @param int $ccId
     * @return array
     */
    public function getCcDetailForViewer($viewerId, $applyId, $round = 0, $ccId = 0)
    {
        $viewerId = (int)$viewerId;
        $applyId = (int)$applyId;
        $round = (int)$round;
        $ccId = (int)$ccId;
        if ($viewerId <= 0) {
            return ['code' => -200, 'msg' => '请先登录', 'data' => []];
        }

        try {
            if ($ccId > 0) {
                $ccRow = Db::name('crm_shipping_cc')->where('id', $ccId)->find();
                if (empty($ccRow) || (int)$ccRow['user_id'] !== $viewerId) {
                    return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
                }
                $applyId = (int)$ccRow['shipping_apply_id'];
                $round = (int)$ccRow['approval_round'];
            }
            if ($applyId <= 0) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }
            $apply = Db::name('crm_shipping_apply')->where('id', $applyId)->find();
            if (empty($apply) || (int)($apply['is_deleted'] ?? 1) !== 0) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }
            if ($round <= 0) {
                $round = (int)($apply['approval_round'] ?? 0);
            }
            $mine = Db::name('crm_shipping_cc')
                ->where('shipping_apply_id', $applyId)
                ->where('approval_round', $round)
                ->where('user_id', $viewerId)
                ->order('id', 'asc')
                ->select();
            $mine = (array)$mine;
            $isDesignated = $this->isDesignatedAdmin($viewerId);
            if (empty($mine) && !$isDesignated) {
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
            }

            $applyService = new ShippingApplyService();
            $originalAccess = $applyService->resolveApplyViewAccessPublic($apply, $viewerId);
            $ccTypes = [];
            foreach ($mine as $row) {
                $ccTypes[] = (string)$row['cc_type'];
            }
            $perm = $this->resolveCcReadPermission($viewerId, $ccTypes, $originalAccess);

            $items = Db::name('crm_shipping_apply_item')
                ->where('shipping_apply_id', $applyId)
                ->order('apply_line_no', 'asc')
                ->order('id', 'asc')
                ->select();
            $itemRows = [];
            foreach ((array)$items as $item) {
                $line = [
                    'id' => (int)$item['id'],
                    'apply_line_no' => (int)$item['apply_line_no'],
                    'apply_product_name' => trim((string)($item['apply_product_name'] ?: $item['product_name'])),
                    'apply_spec_model' => trim((string)($item['apply_spec_model'] ?: $item['spec_model'])),
                    'apply_qty' => (int)$item['apply_qty'],
                    'unit' => trim((string)($item['unit'] ?? '')),
                    'factory_id' => (int)($item['factory_id'] ?? 0),
                    'factory_name' => trim((string)($item['factory_name'] ?? '')),
                    'remark' => trim((string)($item['remark'] ?? '')),
                ];
                if (!empty($perm['can_view_purchase'])) {
                    $line['apply_purchase_unit_price'] = $item['apply_purchase_unit_price'];
                    $line['apply_purchase_amount'] = $item['apply_purchase_amount'];
                }
                if (!empty($perm['can_view_sales'])) {
                    $line['apply_unit_price'] = $item['apply_unit_price'];
                    $line['apply_sales_amount'] = $item['apply_sales_amount'];
                }
                $itemRows[] = $line;
            }

            $billService = new ShippingFactoryBillService();
            $bills = $billService->listBillsForApplyInternal($applyId, $round, $perm);

            $allCc = [];
            if ($isDesignated || !empty($originalAccess['ok'])) {
                $allCc = (array)Db::name('crm_shipping_cc')
                    ->where('shipping_apply_id', $applyId)
                    ->where('approval_round', $round)
                    ->order('id', 'asc')
                    ->select();
            }

            $unread = 0;
            foreach ($mine as $row) {
                if ((int)$row['is_read'] !== 1) {
                    $unread++;
                }
            }

            return [
                'code' => 0,
                'msg' => '获取成功',
                'data' => [
                    'apply' => [
                        'id' => $applyId,
                        'apply_no' => (string)$apply['apply_no'],
                        'order_id' => (int)$apply['order_id'],
                        'order_no' => (string)$apply['order_no'],
                        'customer_name' => (string)$apply['customer_name'],
                        'customer_phone' => (string)($apply['customer_phone'] ?? ''),
                        'receiver_name' => (string)$apply['receiver_name'],
                        'receiver_phone' => (string)$apply['receiver_phone'],
                        'receiver_address' => (string)$apply['receiver_address'],
                        'shipping_date' => (string)$apply['shipping_date'],
                        'shipping_method' => (string)$apply['shipping_method'],
                        'shipping_remark' => (string)$apply['shipping_remark'],
                        'status' => (int)$apply['status'],
                        'status_text' => $this->statusText((int)$apply['status']),
                        'approval_round' => (int)$apply['approval_round'],
                        'view_round' => $round,
                        'approval_route' => (int)$apply['approval_route'],
                        'is_frozen' => (int)($apply['is_frozen'] ?? 0),
                    ],
                    'items' => $itemRows,
                    'bills' => $bills,
                    'my_cc_types' => $ccTypes,
                    'my_cc_type_text' => $this->formatCcTypes(implode(',', $ccTypes)),
                    'cc_records' => $this->formatCcRecordsForView($allCc, $isDesignated || !empty($originalAccess['ok'])),
                    'can_mark_read' => !empty($mine) ? 1 : 0,
                    'is_read' => (!empty($mine) && $unread === 0) ? 1 : 0,
                    'can_view_purchase' => !empty($perm['can_view_purchase']) ? 1 : 0,
                    'can_view_sales' => !empty($perm['can_view_sales']) ? 1 : 0,
                    'can_approve' => 0,
                    'can_cancel' => 0,
                    'can_freeze' => 0,
                    'bill_status_notice' => '厂家清单已生成，未下发。本页不代表已接单或已实发。',
                    'cc_notice' => '抄送记录仅表示系统内知会，不代表短信、微信或邮件已送达。打开本页不会自动标记已读。',
                ],
            ];
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '抄送详情加载失败', 'data' => []];
        }
    }

    /**
     * 本人将该申请该轮次全部角色行标已读。重复标记不覆盖第一次 read_time。
     *
     * @param int $viewerId
     * @param int $applyId
     * @param int $round
     * @return array
     */
    public function markMyCcRead($viewerId, $applyId, $round)
    {
        $viewerId = (int)$viewerId;
        $applyId = (int)$applyId;
        $round = (int)$round;
        if ($viewerId <= 0) {
            return ['code' => -200, 'msg' => '请先登录', 'data' => []];
        }
        if ($applyId <= 0 || $round < 1) {
            return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => []];
        }

        try {
            $this->beginOwnedTransaction('cc_read_nested_transaction');
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '标记已读失败，请稍后重试', 'data' => ['result_uncertain' => false]];
        }
        try {
            $rows = Db::name('crm_shipping_cc')
                ->where('shipping_apply_id', $applyId)
                ->where('approval_round', $round)
                ->where('user_id', $viewerId)
                ->order('id', 'asc')
                ->lock(true)
                ->select();
            $rows = (array)$rows;
            if (empty($rows)) {
                $this->safeRollbackOwnedTransaction();
                return ['code' => -200, 'msg' => self::DENY_MSG, 'data' => ['result_uncertain' => false]];
            }
            $now = date('Y-m-d H:i:s');
            foreach ($rows as $row) {
                if ((int)$row['is_read'] === 1 && !empty($row['read_time'])) {
                    continue;
                }
                $affected = Db::name('crm_shipping_cc')
                    ->where('id', (int)$row['id'])
                    ->where('user_id', $viewerId)
                    ->where('is_read', 0)
                    ->update([
                        'is_read' => 1,
                        'read_time' => $now,
                    ]);
                if ((int)$affected === 0) {
                    $fresh = Db::name('crm_shipping_cc')->where('id', (int)$row['id'])->find();
                    if (empty($fresh) || (int)$fresh['user_id'] !== $viewerId || (int)$fresh['is_read'] !== 1) {
                        throw new Exception('标记已读失败');
                    }
                }
            }
        } catch (\Throwable $e) {
            $this->safeRollbackOwnedTransaction();
            return ['code' => -200, 'msg' => '标记已读失败，请稍后重试', 'data' => ['result_uncertain' => false]];
        }
        if (!empty($this->fail['before_commit'])) {
            $this->safeRollbackOwnedTransaction();
            return ['code' => -200, 'msg' => '标记已读失败，请稍后重试', 'data' => ['result_uncertain' => false]];
        }
        try {
            $this->commitOwnedTransaction();
        } catch (\Throwable $commitErr) {
            $this->writeDiagLog('markMyCcRead.commit_uncertain', $applyId);
            return [
                'code' => -200,
                'msg' => '已读结果待确认，请刷新后核验，勿重复操作',
                'data' => [
                    'apply_id' => $applyId,
                    'approval_round' => $round,
                    'reason' => 'result_uncertain',
                    'result_uncertain' => true,
                ],
            ];
        }
        return ['code' => 0, 'msg' => '已标记为已读', 'data' => ['apply_id' => $applyId, 'approval_round' => $round, 'result_uncertain' => false]];
    }

    /**
     * @param array $apply
     * @param array $snapshotRow
     * @return array|null
     */
    public function findValidSwitchConfirm(array $apply, array $snapshotRow, $currentRead = false)
    {
        return $this->findValidConfirmLog($apply, $snapshotRow, self::AUDIT_SWITCH_CONFIRM, ['cc_super_admin', 'cc_team_leader'], $currentRead);
    }

    /**
     * @param array $apply
     * @param array $snapshotRow
     * @return array|null
     */
    public function findValidRecipientConfirm(array $apply, array $snapshotRow, $currentRead = false)
    {
        $found = $this->findValidConfirmLog($apply, $snapshotRow, self::AUDIT_RECIPIENT_CONFIRM, ['recipients'], $currentRead);
        return $found;
    }

    /**
     * 预览历史开关与当前配置（仅展示，不写库）
     *
     * @param int $applyId
     * @return array
     */
    public function previewSwitchConfirm($applyId)
    {
        $ctx = $this->loadConfirmContext($applyId);
        if (empty($ctx['ok'])) {
            return $ctx;
        }
        $config = (new ShippingConfigService())->getConfigMapForSubmit();
        $map = $config['map'];
        return [
            'code' => 0,
            'msg' => '预览成功',
            'data' => [
                'apply_id' => (int)$ctx['apply']['id'],
                'apply_no' => (string)$ctx['apply']['apply_no'],
                'approval_round' => (int)$ctx['apply']['approval_round'],
                'status' => (int)$ctx['apply']['status'],
                'snapshot_id' => (int)$ctx['snapshot']['id'],
                'payload_hash' => (string)$ctx['snapshot']['payload_hash'],
                'schema_version' => (int)$ctx['snapshot']['snapshot_schema_version'],
                'header_cc_super_admin' => array_key_exists('cc_super_admin', $ctx['header']) ? $ctx['header']['cc_super_admin'] : null,
                'header_cc_team_leader' => array_key_exists('cc_team_leader', $ctx['header']) ? $ctx['header']['cc_team_leader'] : null,
                'current_config_cc_super_admin' => $this->parseNullableSwitch($map['cc_super_admin'] ?? null),
                'current_config_cc_team_leader' => $this->parseNullableSwitch($map['cc_team_leader'] ?? null),
                'existing_confirm' => $this->findValidSwitchConfirm($ctx['apply'], $ctx['snapshot']),
                'note' => '当前配置仅供对照，确认后才会作为该轮抄送开关证据，不会改写原提交快照。',
            ],
        ];
    }

    /**
     * @param int $applyId
     * @param mixed $ccSuperAdmin
     * @param mixed $ccTeamLeader
     * @param mixed $reason
     * @param mixed $secondConfirm
     * @return array
     */
    public function saveSwitchConfirm($applyId, $ccSuperAdmin, $ccTeamLeader, $reason, $secondConfirm)
    {
        $admin = $this->requireDesignatedAdmin();
        if ($admin === null) {
            return ['code' => -200, 'msg' => '无权操作或记录不存在', 'data' => []];
        }
        if ($secondConfirm !== 1 && $secondConfirm !== '1') {
            return ['code' => -200, 'msg' => '请完成二次确认', 'data' => []];
        }
        $super = $this->parseNullableSwitch($ccSuperAdmin);
        $leader = $this->parseNullableSwitch($ccTeamLeader);
        if ($super === null || $leader === null) {
            return ['code' => -200, 'msg' => '抄送开关只能确认为开启或关闭', 'data' => []];
        }
        try {
            $reason = $this->normalizeReason($reason);
        } catch (Exception $e) {
            return ['code' => -200, 'msg' => $e->getMessage(), 'data' => []];
        }

        $ctx = $this->loadConfirmContext($applyId);
        if (empty($ctx['ok'])) {
            return $ctx;
        }
        if (array_key_exists('cc_super_admin', $ctx['header']) && array_key_exists('cc_team_leader', $ctx['header'])) {
            return ['code' => -200, 'msg' => '该轮快照已包含抄送开关，无需补充确认', 'data' => []];
        }

        $previewRecipients = $this->previewResolvedRecipientsSafe($ctx, [
            'cc_super_admin' => $super,
            'cc_team_leader' => $leader,
            'source' => 'switch_confirm',
            'confirm_log_id' => 0,
        ]);

        $payload = [
            'apply_id' => (int)$ctx['apply']['id'],
            'apply_no' => (string)$ctx['apply']['apply_no'],
            'approval_round' => (int)$ctx['apply']['approval_round'],
            'snapshot_id' => (int)$ctx['snapshot']['id'],
            'payload_hash' => strtolower((string)$ctx['snapshot']['payload_hash']),
            'schema_version' => (int)$ctx['snapshot']['snapshot_schema_version'],
            'cc_super_admin' => $super,
            'cc_team_leader' => $leader,
            'original_header_cc_super_admin' => array_key_exists('cc_super_admin', $ctx['header']) ? $ctx['header']['cc_super_admin'] : null,
            'original_header_cc_team_leader' => array_key_exists('cc_team_leader', $ctx['header']) ? $ctx['header']['cc_team_leader'] : null,
            'reason' => $reason,
            'operator_admin_id' => (int)$admin['admin_id'],
            'preview_cc_count' => is_array($previewRecipients) ? count($previewRecipients) : 0,
        ];
        try {
            $opinion = $this->encodeOpinion($payload);
        } catch (Exception $e) {
            return ['code' => -200, 'msg' => $e->getMessage(), 'data' => []];
        }

        return $this->insertConfirmAudit($ctx['apply'], $ctx['snapshot'], $admin, self::AUDIT_SWITCH_CONFIRM, $payload, '抄送开关补充确认已保存');
    }

    /**
     * @param int $applyId
     * @return array
     */
    public function previewRecipientConfirm($applyId)
    {
        $ctx = $this->loadConfirmContext($applyId, true);
        if (empty($ctx['ok'])) {
            return $ctx;
        }
        try {
            $switches = $this->resolveRoundSwitches($ctx['apply'], $ctx['header'], $ctx['snapshot']);
        } catch (Exception $e) {
            return ['code' => -200, 'msg' => $e->getMessage(), 'data' => []];
        }
        return [
            'code' => 0,
            'msg' => '预览成功',
            'data' => [
                'apply_id' => (int)$ctx['apply']['id'],
                'apply_no' => (string)$ctx['apply']['apply_no'],
                'approval_round' => (int)$ctx['apply']['approval_round'],
                'snapshot_id' => (int)$ctx['snapshot']['id'],
                'payload_hash' => (string)$ctx['snapshot']['payload_hash'],
                'switches' => $switches,
                'original' => [
                    'product_director_id' => $ctx['header']['product_director_id'] ?? null,
                    'product_director_name' => $ctx['header']['product_director_name'] ?? '',
                    'finance_cc_user_id' => $ctx['header']['finance_cc_user_id'] ?? null,
                    'finance_cc_user_name' => $ctx['header']['finance_cc_user_name'] ?? '',
                    'super_admin_id' => self::DESIGNATED_SUPER_ADMIN_ID,
                    'team_leader_id' => $ctx['header']['team_leader_id'] ?? null,
                    'team_leader_name' => $ctx['header']['team_leader_name'] ?? '',
                ],
                'existing_confirm' => $this->findValidRecipientConfirm($ctx['apply'], $ctx['snapshot']),
                'note' => '补充确认仅影响抄送对象，不改变审批任务、审批路线或历史审批人。',
            ],
        ];
    }

    /**
     * @param int $applyId
     * @param array $recipients [role => admin_id]
     * @param mixed $reason
     * @param mixed $secondConfirm
     * @return array
     */
    public function saveRecipientConfirm($applyId, array $recipients, $reason, $secondConfirm)
    {
        $admin = $this->requireDesignatedAdmin();
        if ($admin === null) {
            return ['code' => -200, 'msg' => '无权操作或记录不存在', 'data' => []];
        }
        if ($secondConfirm !== 1 && $secondConfirm !== '1') {
            return ['code' => -200, 'msg' => '请完成二次确认', 'data' => []];
        }
        try {
            $reason = $this->normalizeReason($reason);
        } catch (Exception $e) {
            return ['code' => -200, 'msg' => $e->getMessage(), 'data' => []];
        }
        $ctx = $this->loadConfirmContext($applyId, true);
        if (empty($ctx['ok'])) {
            return $ctx;
        }

        $normalized = [];
        foreach (['product_director', 'super_admin', 'finance'] as $role) {
            if (!array_key_exists($role, $recipients)) {
                continue;
            }
            $uid = $this->normalizePositiveInt($recipients[$role]);
            if ($uid <= 0) {
                return ['code' => -200, 'msg' => '拟采用抄送对象无效', 'data' => []];
            }
            if ($role === 'super_admin' && $uid !== self::DESIGNATED_SUPER_ADMIN_ID) {
                return ['code' => -200, 'msg' => '超级管理员抄送对象必须为指定管理员', 'data' => []];
            }
            $check = $this->assertSelectableAdmin($uid, $role);
            if ($check !== null) {
                return $check;
            }
            $row = $this->lookupAdmin($uid);
            $normalized[$role] = [
                'user_id' => $uid,
                'user_name' => trim((string)$row['username']),
            ];
        }
        if (empty($normalized)) {
            return ['code' => -200, 'msg' => '请提供需要补充确认的抄送对象', 'data' => []];
        }

        $payload = [
            'apply_id' => (int)$ctx['apply']['id'],
            'apply_no' => (string)$ctx['apply']['apply_no'],
            'approval_round' => (int)$ctx['apply']['approval_round'],
            'snapshot_id' => (int)$ctx['snapshot']['id'],
            'payload_hash' => strtolower((string)$ctx['snapshot']['payload_hash']),
            'schema_version' => (int)$ctx['snapshot']['snapshot_schema_version'],
            'original' => [
                'product_director_id' => $ctx['header']['product_director_id'] ?? null,
                'finance_cc_user_id' => $ctx['header']['finance_cc_user_id'] ?? null,
                'super_admin_id' => self::DESIGNATED_SUPER_ADMIN_ID,
            ],
            'recipients' => $normalized,
            'reason' => $reason,
            'operator_admin_id' => (int)$admin['admin_id'],
        ];
        try {
            $opinion = $this->encodeOpinion($payload);
        } catch (Exception $e) {
            return ['code' => -200, 'msg' => $e->getMessage(), 'data' => []];
        }
        return $this->insertConfirmAudit($ctx['apply'], $ctx['snapshot'], $admin, self::AUDIT_RECIPIENT_CONFIRM, $payload, '抄送对象补充确认已保存');
    }

    /**
     * @param int $viewerId
     * @param string[] $ccTypes
     * @param array $originalAccess
     * @return array{can_view_purchase:bool,can_view_sales:bool}
     */
    public function resolveCcReadPermission($viewerId, array $ccTypes, array $originalAccess)
    {
        $canPurchase = false;
        $canSales = false;
        if (!empty($originalAccess['ok'])) {
            $canPurchase = !empty($originalAccess['can_view_all_purchase']);
            $role = (string)($originalAccess['role'] ?? '');
            $canSales = in_array($role, ['applicant', 'designated_all_apply_admin'], true);
        }
        if ($this->isDesignatedAdmin($viewerId)) {
            $canPurchase = true;
            $canSales = true;
        }
        foreach ($ccTypes as $type) {
            if ($type === self::TYPE_FINANCE || $type === self::TYPE_PRODUCT_DIRECTOR || $type === self::TYPE_SUPER_ADMIN) {
                $canPurchase = true;
            }
        }
        return [
            'can_view_purchase' => $canPurchase,
            'can_view_sales' => $canSales,
        ];
    }

    /**
     * @param array $payload
     * @return string
     * @throws Exception
     */
    public function encodeOpinion(array $payload)
    {
        $json = json_encode($payload, JSON_UNESCAPED_UNICODE);
        if ($json === false || !is_string($json) || $json === '') {
            throw new Exception('审计信息编码失败');
        }
        if (!mb_check_encoding($json, 'UTF-8')) {
            throw new Exception('审计信息编码失败');
        }
        $charLen = mb_strlen($json, 'UTF-8');
        if ($charLen === false || $charLen > self::OPINION_MAX || strlen($json) > (self::OPINION_MAX * 4)) {
            throw new Exception('审计信息过长');
        }
        return $json;
    }

    /**
     * @param mixed $reason
     * @return string
     * @throws Exception
     */
    public function normalizeReason($reason)
    {
        if (!is_string($reason)) {
            throw new Exception('原因无效');
        }
        $text = trim(strip_tags($reason));
        $len = mb_strlen($text, 'UTF-8');
        if ($len < 1) {
            throw new Exception('请填写原因');
        }
        if ($len > 200) {
            throw new Exception('原因不能超过200个字符');
        }
        return $text;
    }

    protected function resolveRequiredRecipient($role, $rawId, $rawName, $confirm, $label)
    {
        $id = $this->normalizePositiveInt($rawId);
        $name = trim((string)$rawName);
        if ($confirm && isset($confirm['recipients'][$role]['user_id'])) {
            $id = (int)$confirm['recipients'][$role]['user_id'];
            $name = trim((string)($confirm['recipients'][$role]['user_name'] ?? ''));
        }
        if ($id <= 0) {
            throw new Exception($label . '快照缺失，不能静默跳过，请先完成抄送对象补充确认');
        }
        $row = $this->lookupAdmin($id);
        if ($row === null || trim((string)($row['username'] ?? '')) === '') {
            throw new Exception($label . '账号不存在，不能静默跳过，请先完成抄送对象补充确认');
        }
        if ((int)($row['is_open'] ?? 0) !== 1) {
            throw new Exception($label . '账号已停用，不能静默跳过，请先完成抄送对象补充确认');
        }
        if ($role === 'super_admin' && $id !== self::DESIGNATED_SUPER_ADMIN_ID) {
            throw new Exception('超级管理员抄送对象无效');
        }
        $useName = $name !== '' ? $name : trim((string)$row['username']);
        return ['user_id' => $id, 'user_name' => $useName];
    }

    protected function buildCcRow($applyId, $round, $userId, $userName, $ccType)
    {
        return [
            'shipping_apply_id' => (int)$applyId,
            'approval_round' => (int)$round,
            'user_id' => (int)$userId,
            'user_name' => (string)$userName,
            'cc_type' => (string)$ccType,
        ];
    }

    protected function ccRowKey(array $row)
    {
        return (int)($row['shipping_apply_id'] ?? 0) . ':'
            . (int)($row['approval_round'] ?? 0) . ':'
            . (int)($row['user_id'] ?? 0) . ':'
            . (string)($row['cc_type'] ?? '');
    }

    protected function assertCcSetMatches(array $stored, array $expectedRows)
    {
        $storedMap = [];
        foreach ($stored as $row) {
            $key = $this->ccRowKey($row);
            if (isset($storedMap[$key])) {
                throw new Exception('抄送记录重复');
            }
            $storedMap[$key] = $row;
        }
        if (count($storedMap) !== count($expectedRows)) {
            throw new Exception('抄送集合不完整');
        }
        foreach ($expectedRows as $row) {
            $key = $this->ccRowKey($row);
            if (!isset($storedMap[$key])) {
                throw new Exception('抄送集合不完整');
            }
        }
    }

    protected function findValidConfirmLog(array $apply, array $snapshotRow, $action, array $requiredKeys, $currentRead = false)
    {
        $applyId = (int)($apply['id'] ?? 0);
        $round = (int)($apply['approval_round'] ?? 0);
        $hash = strtolower(trim((string)($snapshotRow['payload_hash'] ?? '')));
        $snapshotId = (int)($snapshotRow['id'] ?? 0);
        if ($applyId <= 0 || $round < 1 || $hash === '' || $snapshotId <= 0) {
            return null;
        }
        $query = Db::name('crm_shipping_approval_log')
            ->where('shipping_apply_id', $applyId)
            ->where('action', $action)
            ->order('id', 'desc');
        if ($currentRead) {
            // 写路径当前读：申请行已锁定后读取最新已提交确认，避免 REPEATABLE-READ 旧快照
            $query->lock(true);
        }
        $logs = $query->select();
        foreach ((array)$logs as $log) {
            $decoded = json_decode((string)($log['opinion'] ?? ''), true);
            if (!is_array($decoded)) {
                continue;
            }
            if ((int)($decoded['apply_id'] ?? 0) !== $applyId) {
                continue;
            }
            if ((int)($decoded['approval_round'] ?? 0) !== $round) {
                continue;
            }
            if ((int)($decoded['snapshot_id'] ?? 0) !== $snapshotId) {
                continue;
            }
            if (strtolower((string)($decoded['payload_hash'] ?? '')) !== $hash) {
                continue;
            }
            $ok = true;
            foreach ($requiredKeys as $key) {
                if (!array_key_exists($key, $decoded)) {
                    $ok = false;
                    break;
                }
            }
            if (!$ok) {
                continue;
            }
            if ($action === self::AUDIT_SWITCH_CONFIRM) {
                $super = $this->parseNullableSwitch($decoded['cc_super_admin'] ?? null);
                $leader = $this->parseNullableSwitch($decoded['cc_team_leader'] ?? null);
                if ($super === null || $leader === null) {
                    continue;
                }
                $decoded['cc_super_admin'] = $super;
                $decoded['cc_team_leader'] = $leader;
            }
            $decoded['log_id'] = (int)$log['id'];
            return $decoded;
        }
        return null;
    }

    protected function loadConfirmContext($applyId, $allowMissingSwitch = false)
    {
        $admin = $this->requireDesignatedAdmin();
        if ($admin === null) {
            return ['code' => -200, 'msg' => '无权操作或记录不存在', 'ok' => false, 'data' => []];
        }
        $applyId = (int)$applyId;
        $apply = Db::name('crm_shipping_apply')->where('id', $applyId)->find();
        if (empty($apply) || (int)($apply['is_deleted'] ?? 1) !== 0) {
            return ['code' => -200, 'msg' => '无权操作或记录不存在', 'ok' => false, 'data' => []];
        }
        $status = (int)($apply['status'] ?? 0);
        if (!in_array($status, [10, 30, 50], true)) {
            return ['code' => -200, 'msg' => '当前申请状态不能做抄送补充确认', 'ok' => false, 'data' => []];
        }
        $round = (int)($apply['approval_round'] ?? 0);
        $snapService = new ShippingApplyRoundSnapshotService();
        $snapshot = $snapService->findSubmitRoundSnapshot($applyId, $round);
        if ($snapshot === null) {
            return ['code' => -200, 'msg' => '缺少该轮提交快照，不能补充确认', 'ok' => false, 'data' => []];
        }
        $verify = $snapService->verifyStoredSnapshotIntegrity($snapshot);
        if (empty($verify['ok']) || !is_array($verify['header'])) {
            return ['code' => -200, 'msg' => '该轮提交快照无法核验，不能补充确认', 'ok' => false, 'data' => []];
        }
        return [
            'ok' => true,
            'apply' => $apply,
            'snapshot' => $snapshot,
            'header' => $verify['header'],
            'items' => $verify['items'],
        ];
    }

    protected function previewResolvedRecipientsSafe(array $ctx, array $switches)
    {
        try {
            $resolved = $this->resolveExpectedCcRows($ctx['apply'], $ctx['header'], $ctx['snapshot'], $switches);
            return $resolved['rows'];
        } catch (\Throwable $e) {
            return [];
        }
    }

    protected function insertConfirmAudit(array $apply, array $snapshot, array $admin, $action, array $payload, $okMsg)
    {
        try {
            $this->beginOwnedTransaction('cc_confirm_nested_transaction');
        } catch (\Throwable $e) {
            return ['code' => -200, 'msg' => '保存失败，请稍后重试', 'data' => ['result_uncertain' => false]];
        }
        $logId = 0;
        $idempotent = false;
        try {
            $this->runConfirmHook('before_apply_lock');
            $locked = Db::name('crm_shipping_apply')->where('id', (int)$apply['id'])->lock(true)->find();
            if (empty($locked) || (int)$locked['is_deleted'] !== 0) {
                throw new Exception('申请状态已变化，请刷新后重试');
            }
            $lockedAdmin = $this->requireDesignatedAdmin(true);
            if ($lockedAdmin === null || (int)$lockedAdmin['admin_id'] !== (int)$admin['admin_id']) {
                throw new Exception('无权操作或记录不存在');
            }
            $status = (int)$locked['status'];
            if (!in_array($status, [10, 30, 50], true)) {
                throw new Exception('当前申请状态不能做抄送补充确认');
            }
            if ((int)$locked['approval_round'] !== (int)$apply['approval_round']
                || (int)$locked['approval_round'] !== (int)($payload['approval_round'] ?? 0)
            ) {
                throw new Exception('申请轮次已变化，请刷新后重试');
            }
            $snapService = new ShippingApplyRoundSnapshotService();
            $lockedSnap = $snapService->findSubmitRoundSnapshot((int)$locked['id'], (int)$locked['approval_round']);
            if ($lockedSnap === null) {
                throw new Exception('缺少该轮提交快照，不能补充确认');
            }
            $verify = $snapService->verifyStoredSnapshotIntegrity($lockedSnap);
            if (empty($verify['ok'])) {
                throw new Exception('该轮提交快照无法核验，不能补充确认');
            }
            if ((int)$lockedSnap['id'] !== (int)$snapshot['id']
                || (int)$lockedSnap['id'] !== (int)($payload['snapshot_id'] ?? 0)
                || (int)$lockedSnap['snapshot_schema_version'] !== (int)$snapshot['snapshot_schema_version']
                || (int)$lockedSnap['snapshot_schema_version'] !== (int)($payload['schema_version'] ?? 0)
                || strtolower((string)$lockedSnap['payload_hash']) !== strtolower((string)$snapshot['payload_hash'])
                || strtolower((string)$lockedSnap['payload_hash']) !== strtolower((string)($payload['payload_hash'] ?? ''))
            ) {
                throw new Exception('该轮提交快照已变化，请刷新后重试');
            }
            $lockedCc = $this->lockCcRows((int)$locked['id'], (int)$locked['approval_round']);
            $lockedBills = [];
            $billService = new ShippingFactoryBillService();
            if ($billService->m43TablesReady()) {
                $lockedBills = $billService->lockBillsForApply((int)$locked['id']);
            }
            $roundBills = [];
            foreach ((array)$lockedBills as $billRow) {
                if ((int)($billRow['approval_round'] ?? 0) === (int)$locked['approval_round']) {
                    $roundBills[] = $billRow;
                }
            }
            $hasResults = !empty($lockedCc) || !empty($roundBills);
            $existing = ($action === self::AUDIT_SWITCH_CONFIRM)
                ? $this->findValidSwitchConfirm($locked, $lockedSnap, true)
                : $this->findValidRecipientConfirm($locked, $lockedSnap, true);
            if ($existing !== null && $this->confirmContentEquals($action, $existing, $payload)) {
                $idempotent = true;
                $logId = (int)$existing['log_id'];
            } else {
                if ($hasResults) {
                    throw new Exception('该轮抄送或厂家清单已生成，不能再改变补充确认依据');
                }
                if ($existing !== null) {
                    $payload['previous_log_id'] = (int)$existing['log_id'];
                    $payload['supersedes_log_id'] = (int)$existing['log_id'];
                } else {
                    $payload['previous_log_id'] = 0;
                    $payload['supersedes_log_id'] = 0;
                }
                $opinion = $this->encodeOpinion($payload);
                if (!empty($this->fail['audit'])) {
                    throw new Exception('审计写入失败');
                }
                $logId = (int)Db::name('crm_shipping_approval_log')->insertGetId([
                    'shipping_apply_id' => (int)$locked['id'],
                    'task_id' => null,
                    'operator_id' => (int)$lockedAdmin['admin_id'],
                    'operator_name' => mb_substr(trim((string)$lockedAdmin['username']), 0, 100, 'UTF-8'),
                    'operator_role' => 'system_admin',
                    'action' => $action,
                    'before_status' => $status,
                    'after_status' => $status,
                    'opinion' => $opinion,
                    'create_time' => date('Y-m-d H:i:s'),
                ]);
                if ($logId <= 0) {
                    throw new Exception('审计写入失败');
                }
            }
        } catch (\Throwable $e) {
            $this->safeRollbackOwnedTransaction();
            $msg = $e instanceof Exception ? $e->getMessage() : '保存失败，请稍后重试';
            return ['code' => -200, 'msg' => $msg, 'data' => ['result_uncertain' => false]];
        }
        if (!empty($this->fail['before_commit'])) {
            $this->safeRollbackOwnedTransaction();
            return ['code' => -200, 'msg' => '保存失败，请稍后重试', 'data' => ['result_uncertain' => false]];
        }
        try {
            $this->commitOwnedTransaction();
        } catch (\Throwable $commitErr) {
            $this->writeDiagLog('insertConfirmAudit.commit_uncertain', (int)$apply['id']);
            return [
                'code' => -200,
                'msg' => '补充确认结果待确认，请刷新后核验，勿重复操作',
                'data' => [
                    'apply_id' => (int)$apply['id'],
                    'reason' => 'result_uncertain',
                    'result_uncertain' => true,
                ],
            ];
        }
        if ($idempotent) {
            return ['code' => 0, 'msg' => '该轮补充确认此前已保存', 'data' => ['log_id' => $logId, 'idempotent' => true, 'result_uncertain' => false]];
        }
        return ['code' => 0, 'msg' => $okMsg, 'data' => ['log_id' => $logId, 'idempotent' => false, 'result_uncertain' => false]];
    }

    /**
     * @param int $applyId
     * @param int $round
     * @return bool
     */
    public function hasRoundGenerationResults($applyId, $round)
    {
        $applyId = (int)$applyId;
        $round = (int)$round;
        $ccCount = (int)Db::name('crm_shipping_cc')
            ->where('shipping_apply_id', $applyId)
            ->where('approval_round', $round)
            ->count();
        if ($ccCount > 0) {
            return true;
        }
        try {
            $billCount = (int)Db::name('crm_shipping_factory_bill')
                ->where('shipping_apply_id', $applyId)
                ->where('approval_round', $round)
                ->count();
        } catch (\Throwable $e) {
            throw new Exception('无法确认该轮厂家清单结果');
        }
        return $billCount > 0;
    }

    protected function confirmContentEquals($action, array $existing, array $payload)
    {
        if ($action === self::AUDIT_SWITCH_CONFIRM) {
            return $this->parseNullableSwitch($existing['cc_super_admin'] ?? null) === $this->parseNullableSwitch($payload['cc_super_admin'] ?? null)
                && $this->parseNullableSwitch($existing['cc_team_leader'] ?? null) === $this->parseNullableSwitch($payload['cc_team_leader'] ?? null);
        }
        $left = isset($existing['recipients']) && is_array($existing['recipients']) ? $existing['recipients'] : [];
        $right = isset($payload['recipients']) && is_array($payload['recipients']) ? $payload['recipients'] : [];
        if (count($left) !== count($right)) {
            return false;
        }
        foreach ($right as $role => $row) {
            if (!isset($left[$role]['user_id']) || (int)$left[$role]['user_id'] !== (int)($row['user_id'] ?? 0)) {
                return false;
            }
        }
        return true;
    }

    protected function beginOwnedTransaction($nestedCode)
    {
        $pdo = Db::connect()->getConnection()->getPdo();
        if ($pdo && $pdo->inTransaction()) {
            throw new \RuntimeException((string)$nestedCode);
        }
        Db::name('crm_shipping_apply')->getFieldsType();
        Db::startTrans();
    }

    protected function commitOwnedTransaction()
    {
        if (!empty($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        Db::commit();
        if (!empty($this->fail['commit'])) {
            throw new \RuntimeException('simulated commit');
        }
    }

    protected function safeRollbackOwnedTransaction()
    {
        try {
            Db::rollback();
        } catch (\Throwable $ignore) {
        }
    }

    protected function writeDiagLog($event, $applyId)
    {
        try {
            if (class_exists('\\think\\facade\\Log')) {
                \think\facade\Log::write(
                    '[ShippingCcService] ' . $event . ' apply_id=' . (int)$applyId,
                    'error'
                );
            }
        } catch (\Throwable $e) {
            // 诊断日志失败不得覆盖原业务结果
        }
    }

    protected function requireDesignatedAdmin($currentRead = false)
    {
        $adminId = (int)session('aid');
        if ($adminId !== self::DESIGNATED_SUPER_ADMIN_ID) {
            return null;
        }
        if (!$currentRead) {
            $svc = new ShippingApplyService();
            if (!$svc->isDesignatedFailedApplyAdmin()) {
                return null;
            }
        }
        $query = Db::name('admin')->where('admin_id', $adminId)->field('admin_id,username,is_open');
        if ($currentRead) {
            // 申请行已锁定后再共享锁读取管理员当前状态。本入口不先锁管理员，避免与订单→申请锁序相反。
            $query->lock('LOCK IN SHARE MODE');
        }
        $row = $query->find();
        if (empty($row) || (int)$row['admin_id'] !== self::DESIGNATED_SUPER_ADMIN_ID || (int)$row['is_open'] !== 1) {
            return null;
        }
        return $row;
    }

    /**
     * @param string $name
     * @return void
     */
    protected function runConfirmHook($name)
    {
        if (!empty($this->hooks[$name]) && is_callable($this->hooks[$name])) {
            call_user_func($this->hooks[$name]);
        }
    }

    protected function isDesignatedAdmin($adminId)
    {
        $svc = new ShippingApplyService();
        return $svc->isDesignatedFailedApplyAdmin((int)$adminId);
    }

    protected function assertSelectableAdmin($adminId, $role)
    {
        $label = '抄送对象';
        if ($role === 'product_director') {
            $label = '产品总监';
        } elseif ($role === 'finance') {
            $label = '财务抄送人';
        } elseif ($role === 'super_admin') {
            $label = '超级管理员';
        }
        $row = $this->lookupAdmin($adminId);
        if ($row === null || trim((string)($row['username'] ?? '')) === '') {
            return ['code' => -200, 'msg' => $label . '管理员不存在或用户名为空', 'data' => []];
        }
        if ((int)($row['is_open'] ?? 0) !== 1) {
            return ['code' => -200, 'msg' => $label . '所选项已被禁用，请重新选择有效管理员', 'data' => []];
        }
        return null;
    }

    protected function lookupAdmin($adminId)
    {
        $adminId = (int)$adminId;
        if ($adminId <= 0) {
            return null;
        }
        $row = Db::name('admin')
            ->where('admin_id', $adminId)
            ->field('admin_id,username,is_open,group_id')
            ->find();
        return empty($row) ? null : $row;
    }

    protected function normalizePositiveInt($raw)
    {
        if (is_int($raw) && $raw > 0) {
            return $raw;
        }
        if (is_string($raw) && preg_match('/^[1-9]\d*$/', trim($raw))) {
            return (int)trim($raw);
        }
        return 0;
    }

    protected function isUniqueConflict(\Throwable $e)
    {
        $msg = $e->getMessage();
        return strpos($msg, '1062') !== false || stripos($msg, 'Duplicate') !== false;
    }

    protected function statusText($status)
    {
        $map = [10 => '待产品经理审核', 20 => '产品经理驳回', 30 => '待产品总监审核', 40 => '产品总监驳回', 50 => '审批通过', 60 => '已取消'];
        return isset($map[$status]) ? $map[$status] : ('状态' . $status);
    }

    protected function formatCcTypes($csv)
    {
        $map = [
            'product_director' => '产品总监',
            'super_admin' => '超级管理员',
            'team_leader' => '销售主管',
            'finance' => '财务',
        ];
        $parts = [];
        foreach (explode(',', (string)$csv) as $type) {
            $type = trim($type);
            if ($type === '') {
                continue;
            }
            $parts[] = isset($map[$type]) ? $map[$type] : $type;
        }
        return implode('、', $parts);
    }

    protected function formatCcRecordsForView(array $rows, $allowed)
    {
        if (!$allowed) {
            return [];
        }
        $out = [];
        foreach ($rows as $row) {
            $out[] = [
                'id' => (int)$row['id'],
                'user_id' => (int)$row['user_id'],
                'user_name' => (string)$row['user_name'],
                'cc_type' => (string)$row['cc_type'],
                'cc_type_text' => $this->formatCcTypes((string)$row['cc_type']),
                'is_read' => (int)$row['is_read'],
                'read_time' => $row['read_time'],
            ];
        }
        return $out;
    }
}
