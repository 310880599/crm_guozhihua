<?php
/**
 * 内贸 CRM「仅审核通过订单软删除与订单回收」第二阶段隔离本地自动化测试
 *
 * 隔离保证：
 * - 不修改数据库结构，不执行任何 DDL；
 * - 所有数据库写入用例均包裹在外层 MySQL 事务（TP5.1 SAVEPOINT 嵌套事务）内并在 finally 中回滚；
 * - 前后校验相关业务表行数与汇总指纹，确保现有本地业务数据 0 变动。
 *
 * 运行方式：
 *   F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_recycle_phase2_test.php
 */

declare(strict_types=1);

define('APP_PATH', __DIR__ . '/../application/');
require __DIR__ . '/../thinkphp/base.php';
\think\Container::get('app')->path(APP_PATH)->initialize();
\think\facade\Session::init();

use think\Db;
use think\facade\Session;
use app\admin\service\OrderRecycleService;
use app\admin\service\OrderService;
use app\admin\service\PhonePrivacyService;
use app\admin\service\OrderExportService;
use app\admin\service\CheckOrderService;
use app\admin\service\OrderContractAttachmentService;
use app\admin\service\ShippingApplyService;
use app\admin\service\OrderProfitAchievementService;
use app\admin\service\AutumnBattleConfigService;
use app\admin\service\AutumnBattleService;
use app\admin\service\AchievementConfigService;
use app\admin\service\WangchunAchievementService;
use app\admin\model\ClientOrder;

$passed = 0;
$failed = 0;
$results = [];

function assertTrue($cond, string $name, string $detail = ''): void
{
    global $passed, $failed, $results;
    if ($cond) {
        $passed++;
        $results[] = ['ok' => true, 'name' => $name];
        echo "[PASS] {$name}\n";
    } else {
        $failed++;
        $msg = $detail !== '' ? "{$name} :: {$detail}" : $name;
        $results[] = ['ok' => false, 'name' => $name, 'detail' => $detail];
        echo "[FAIL] {$msg}\n";
    }
}

function assertSame($expected, $actual, string $name): void
{
    if ($expected === $actual) {
        assertTrue(true, $name);
    } else {
        assertTrue(
            false,
            $name,
            'expected=' . json_encode($expected, JSON_UNESCAPED_UNICODE)
            . ' actual=' . json_encode($actual, JSON_UNESCAPED_UNICODE)
        );
    }
}

function snapshotTables(): array
{
    $tables = [
        'crm_client_order'           => 'id',
        'crm_order_item'             => 'id',
        'crm_order_reject_history'   => 'id',
        'crm_order_notifications'    => 'id',
        'crm_shipping_apply'         => 'id',
        'crm_shipping_apply_item'    => 'id',
        'crm_shipping_pm_substitute' => 'id',
        'crm_operation_log'          => 'id',
        'admin'                      => 'admin_id',
    ];
    $snap = [];
    foreach ($tables as $t => $pk) {
        $row = Db::query("SELECT COUNT(*) AS cnt, COALESCE(SUM(`{$pk}`), 0) AS sum_pk FROM `{$t}`");
        $snap[$t] = $row[0] ?? ['cnt' => 0, 'sum_pk' => 0];
    }
    $delRow = Db::query("SELECT COUNT(*) AS cnt FROM `crm_client_order` WHERE is_deleted = 1");
    $snap['crm_client_order_is_deleted_1'] = (int)($delRow[0]['cnt'] ?? 0);
    return $snap;
}

function setActiveOperator(int $aid, string $username, int $gid): void
{
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    Session::set('aid', $aid);
    Session::set('username', $username);
    Session::set('gid', $gid);
}

function resetOperator(): void
{
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    Session::delete('aid');
    Session::delete('username');
    Session::delete('gid');
}

function insertSyntheticOrder(array $overrides = []): int
{
    $now = date('Y-m-d H:i:s');
    $base = [
        'order_no'            => 'TEST_OREC_' . uniqid('', true),
        'cname'               => '测试客户公司',
        'contact'             => '13812345678',
        'cphone'              => '13812345678',
        'pr_user'             => '宋秀丽',
        'pr_user_id'          => 325,
        'at_user'             => '宋秀丽',
        'team_name'           => '勇敢者',
        'source'              => '测试来源',
        'source_port'         => '测试端口',
        'money'               => 10000.00,
        'profit'              => 3000.00,
        'check_status'        => 2,
        'status'              => '待审核',
        'order_time'          => $now,
        'create_time'         => $now,
        'ut_time'             => $now,
        'is_deleted'          => 0,
        'deleted_by'          => null,
        'deleted_at'          => null,
        'delete_reason'       => null,
        'contract_attachments'=> null,
    ];
    $data = array_merge($base, $overrides);
    return (int)Db::name('crm_client_order')->insertGetId($data);
}

function insertSyntheticItem(int $orderId, array $overrides = []): int
{
    $base = [
        'order_id'     => $orderId,
        'product_name' => '测试设备A',
        'spec_model'   => 'YG-100',
        'qty'          => 1,
        'unit_price'   => 10000.00,
        'total_price'  => 10000.00,
        'sub_profit'   => 3000.00,
    ];
    return (int)Db::name('crm_order_item')->insertGetId(array_merge($base, $overrides));
}

function runInRollbackTx(callable $fn): void
{
    Db::startTrans();
    try {
        $fn();
    } finally {
        resetOperator();
        Db::rollback();
    }
}

echo "=== Snapshot BEFORE ===\n";
$beforeSnap = snapshotTables();
echo json_encode($beforeSnap, JSON_UNESCAPED_UNICODE) . "\n\n";

// =========================================================================
// Group 1: 从严状态分类与历史状态组合（纯逻辑）
// =========================================================================
echo "--- Group 1: State Classification ---\n";
assertSame(
    OrderRecycleService::CLASS_APPROVED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 2, 'status' => '待审核']),
    'check_status=2 + status=待审核 -> APPROVED'
);
assertSame(
    OrderRecycleService::CLASS_APPROVED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 2, 'status' => '审核通过']),
    'check_status=2 + status=审核通过 -> APPROVED'
);
assertSame(
    OrderRecycleService::CLASS_APPROVED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 0, 'status' => '审核通过']),
    'legacy check_status=0 + status=审核通过 -> APPROVED (never physical delete)'
);
assertSame(
    OrderRecycleService::CLASS_APPROVED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 0, 'status' => '3']),
    'legacy check_status=0 + status=3 -> APPROVED (never physical delete)'
);
assertSame(
    OrderRecycleService::CLASS_APPROVED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 3, 'status' => '审核通过']),
    'legacy check_status=3 + status=审核通过 -> APPROVED (never physical delete)'
);
assertSame(
    OrderRecycleService::CLASS_TRUE_DRAFT,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 0, 'status' => '草稿']),
    'check_status=0 + status=草稿 -> TRUE_DRAFT'
);
assertSame(
    OrderRecycleService::CLASS_TRUE_DRAFT,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 0, 'status' => '']),
    'check_status=0 + status="" -> TRUE_DRAFT'
);
assertSame(
    OrderRecycleService::CLASS_PENDING,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 1, 'status' => '待审核']),
    'check_status=1 + status=待审核 -> PENDING'
);
assertSame(
    OrderRecycleService::CLASS_TRUE_FAILED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 3, 'status' => '待审核']),
    'check_status=3 + status=待审核 -> TRUE_FAILED'
);
assertSame(
    OrderRecycleService::CLASS_TRUE_FAILED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 3, 'status' => '审核不通过']),
    'check_status=3 + status=审核不通过 -> TRUE_FAILED'
);
assertSame(
    OrderRecycleService::CLASS_TRUE_FAILED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 3, 'status' => '2']),
    'check_status=3 + status=2 -> TRUE_FAILED'
);
assertSame(
    OrderRecycleService::CLASS_ALREADY_DELETED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 1, 'check_status' => 3, 'status' => '审核不通过']),
    'is_deleted=1 prioritized over legacy check_status=3 -> ALREADY_DELETED'
);
assertSame(
    OrderRecycleService::CLASS_ALREADY_DELETED,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 1, 'check_status' => 0, 'status' => '草稿']),
    'is_deleted=1 prioritized over draft status -> ALREADY_DELETED'
);
assertSame(
    OrderRecycleService::CLASS_UNKNOWN_CONFLICT,
    OrderRecycleService::classifyOrderForDelete(['check_status' => 2, 'status' => '审核通过']),
    'missing is_deleted key -> UNKNOWN_CONFLICT (no silent default to 0)'
);
assertSame(
    OrderRecycleService::CLASS_UNKNOWN_CONFLICT,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 0, 'status' => '待审核']),
    'conflict check_status=0 + status=待审核 -> UNKNOWN_CONFLICT'
);
assertSame(
    OrderRecycleService::CLASS_UNKNOWN_CONFLICT,
    OrderRecycleService::classifyOrderForDelete(['is_deleted' => 0, 'check_status' => 9, 'status' => '']),
    'unknown check_status=9 -> UNKNOWN_CONFLICT'
);

// =========================================================================
// Group 2: CSRF 校验、锁异常识别与死锁重试
// =========================================================================
echo "\n--- Group 2: CSRF & Lock Retry ---\n";
setActiveOperator(1, 'admin', 1);
$csrf = OrderRecycleService::ensureCsrfToken();
assertTrue(strlen($csrf) >= 32, 'CSRF token generated for logged-in user');
assertTrue(OrderRecycleService::validateCsrfToken($csrf)['ok'], 'Valid CSRF passes');
assertTrue(!OrderRecycleService::validateCsrfToken('')['ok'], 'Empty CSRF rejected');
assertTrue(!OrderRecycleService::validateCsrfToken('invalid_token')['ok'], 'Invalid CSRF rejected');
resetOperator();
assertSame('', OrderRecycleService::ensureCsrfToken(), 'Unauthenticated user gets empty CSRF token');

$deadlockErr = OrderRecycleService::detectLockException(new \RuntimeException('SQLSTATE[40001]: Serialization failure: 1213 Deadlock found'));
assertTrue(!empty($deadlockErr['deadlock']) && empty($deadlockErr['lock_timeout']), 'MySQL 1213 detected as deadlock');
$timeoutErr = OrderRecycleService::detectLockException(new \RuntimeException('SQLSTATE[HY000]: General error: 1205 Lock wait timeout exceeded'));
assertTrue(empty($timeoutErr['deadlock']) && !empty($timeoutErr['lock_timeout']), 'MySQL 1205 detected as lock_wait_timeout');

$attempts = 0;
$refRetry = new \ReflectionMethod(OrderRecycleService::class, 'runWithDeadlockRetry');
$refRetry->setAccessible(true);
$retryRes = $refRetry->invoke(null, function () use (&$attempts) {
    $attempts++;
    if ($attempts === 1) {
        throw new \RuntimeException('SQLSTATE[40001]: 1213 Deadlock found when trying to get lock');
    }
    return ['code' => 0, 'attempts' => $attempts];
}, '测试死锁重试');
assertSame(2, $attempts, 'Deadlock retried and succeeded on attempt 2');
assertSame(0, $retryRes['code'] ?? -1, 'Deadlock retry returned success payload');

// =========================================================================
// Group 3: 权限矩阵与共享功能保护（事务回滚隔离）
// =========================================================================
echo "\n--- Group 3: Permission Matrix & Shared Protection ---\n";
runInRollbackTx(function () {
    // 1. admin(1)
    setActiveOperator(1, 'admin', 1);
    assertTrue(OrderRecycleService::canDeleteApprovedOrder(), 'admin canDeleteApprovedOrder');
    assertTrue(OrderRecycleService::canDeleteFailedOrder(), 'admin canDeleteFailedOrder');
    assertTrue(OrderRecycleService::canAccessRecycleBin(), 'admin canAccessRecycleBin');
    assertTrue(OrderRecycleService::canForceDeleteOrder(), 'admin canForceDeleteOrder');

    // 2. 郭海波(393)
    setActiveOperator(393, '郭海波', 15);
    assertTrue(OrderRecycleService::canDeleteApprovedOrder(), 'Guo Haibo(393) canDeleteApprovedOrder');
    assertTrue(OrderRecycleService::canDeleteFailedOrder(), 'Guo Haibo(393) canDeleteFailedOrder');
    assertTrue(OrderRecycleService::canAccessRecycleBin(), 'Guo Haibo(393) canAccessRecycleBin');
    assertTrue(!OrderRecycleService::canForceDeleteOrder(), 'Guo Haibo(393) CANNOT forceDelete');

    // 3. 产品总监 叶诗龙(392, group_id=13)
    setActiveOperator(392, '叶诗龙', 13);
    assertTrue(!OrderRecycleService::canDeleteApprovedOrder(), 'Product Director(392) CANNOT delete approved');
    assertTrue(!OrderRecycleService::canDeleteFailedOrder(), 'Product Director(392) CANNOT delete failed');
    assertTrue(!OrderRecycleService::canAccessRecycleBin(), 'Product Director(392) CANNOT access recycle bin');
    assertTrue(!OrderRecycleService::canForceDeleteOrder(), 'Product Director(392) CANNOT forceDelete');

    // 4. 普通业务员 宋秀丽(325, group_id=10)
    setActiveOperator(325, '宋秀丽', 10);
    assertTrue(!OrderRecycleService::canDeleteApprovedOrder(), 'Salesperson(325) CANNOT delete approved');
    assertTrue(!OrderRecycleService::canDeleteFailedOrder(), 'Salesperson(325) CANNOT delete failed');
    assertTrue(!OrderRecycleService::canAccessRecycleBin(), 'Salesperson(325) CANNOT access recycle bin');

    // 5. 其他财务账号（事务内构造新 group_id=15 账号，验证绝不回退为整个财务组授权）
    $otherFinId = (int)Db::name('admin')->insertGetId([
        'username' => '测试财务乙_' . uniqid(),
        'pwd'      => md5('test'),
        'group_id' => 15,
        'is_open'  => 1,
        'add_time' => time(),
    ]);
    OrderRecycleService::useOperatorForTest(null);
    Session::set('aid', $otherFinId);
    Session::set('username', '测试财务乙');
    Session::set('gid', 15);
    assertTrue(!OrderRecycleService::canDeleteApprovedOrder(), 'Other Finance(group=15, id!=393) CANNOT delete approved');
    assertTrue(!OrderRecycleService::canDeleteFailedOrder(), 'Other Finance(group=15, id!=393) CANNOT delete failed');
    assertTrue(!OrderRecycleService::canAccessRecycleBin(), 'Other Finance(group=15, id!=393) CANNOT access recycle bin');

    // 5b. 停用白名单账号（is_open=0）实时生效阻断
    Db::name('admin')->where('admin_id', 393)->update(['is_open' => 0]);
    setActiveOperator(393, '郭海波', 15);
    assertTrue(!OrderRecycleService::canDeleteApprovedOrder(), 'Disabled whitelist account (is_open=0) immediately denied');
    assertTrue(!OrderRecycleService::canAccessRecycleBin(), 'Disabled whitelist account cannot access recycle bin');
    Db::name('admin')->where('admin_id', 393)->update(['is_open' => 1]);
    setActiveOperator(393, '郭海波', 15);
    assertTrue(OrderRecycleService::canDeleteApprovedOrder(), 'Re-enabled whitelist account (is_open=1) restored');

    // 6. 原共享权限保护校验
    assertTrue(OrderService::canManageAllOrders(['admin_id' => 392, 'group_id' => 13]), 'Shared OrderService::canManageAllOrders preserved for Product Director(13)');
    assertTrue(OrderService::canManageAllOrders(['admin_id' => 393, 'group_id' => 15]), 'Shared OrderService::canManageAllOrders preserved for Finance(15)');
    assertSame([1, 395], PhonePrivacyService::FULL_PHONE_ACCESS_ADMIN_IDS, 'PhonePrivacyService full phone whitelist unchanged');
    assertTrue(!PhonePrivacyService::hasFullPhonePrivilegeForIdentity(['admin_id' => 393, 'group_id' => 15]), 'Guo Haibo still has NO full phone privilege');
});

// =========================================================================
// Group 4: 审核通过软删、保留明细附件、脱敏日志、重复删除、恢复不重审不发通知
// =========================================================================
echo "\n--- Group 4: Approved Soft Delete & Restore ---\n";
runInRollbackTx(function () {
    $attachments = json_encode([[
        'id'          => 'att_test_001',
        'name'        => 'contract_test.pdf',
        'storage_key' => 'orders/test/contract_test.pdf',
        'ext'         => 'pdf',
        'size'        => 1024,
        'mime'        => 'application/pdf',
        'uploaded_at' => date('Y-m-d H:i:s'),
    ]], JSON_UNESCAPED_UNICODE);

    $orderId = insertSyntheticOrder([
        'cname'                => '客户张13812345678公司',
        'contact'              => '13812345678',
        'cphone'               => '13812345678',
        'check_status'         => 2,
        'status'               => '待审核',
        'contract_attachments' => $attachments,
    ]);
    $itemId = insertSyntheticItem($orderId);

    // 非白名单（负责人自己 & 产品总监）尝试删除审核通过单 -> 403
    setActiveOperator(325, '宋秀丽', 10);
    $rOwner = OrderRecycleService::deleteOrder($orderId, '本人越权测试');
    assertTrue($rOwner['code'] !== 0 && ($rOwner['http_status'] ?? 0) === 403, 'Owner cannot soft-delete own approved order');

    setActiveOperator(392, '叶诗龙', 13);
    $rPd = OrderRecycleService::deleteOrder($orderId, '总监越权测试');
    assertTrue($rPd['code'] !== 0 && ($rPd['http_status'] ?? 0) === 403, 'Product Director cannot soft-delete approved order');

    // 郭海波(393) 软删审核通过单
    setActiveOperator(393, '郭海波', 15);
    $logBefore = (int)Db::name('crm_operation_log')->count();
    $rDel = OrderRecycleService::deleteOrder($orderId, '重复录入联系13987654321核实');
    assertSame(0, $rDel['code'], 'Guo Haibo soft-deletes approved order successfully');
    assertSame('soft_delete', $rDel['action'] ?? '', 'Action is soft_delete');

    $row = Db::name('crm_client_order')->where('id', $orderId)->find();
    assertSame(1, (int)$row['is_deleted'], 'Order marked is_deleted=1');
    assertSame(393, (int)$row['deleted_by'], 'deleted_by=393');
    assertTrue(!empty($row['deleted_at']), 'deleted_at populated');
    assertSame($attachments, $row['contract_attachments'], 'contract_attachments preserved on soft delete');
    assertSame(1, (int)Db::name('crm_order_item')->where('id', $itemId)->count(), 'Order item preserved on soft delete');

    // 审计日志脱敏校验
    $logAfter = (int)Db::name('crm_operation_log')->count();
    assertSame($logBefore + 1, $logAfter, 'Soft delete wrote 1 audit log in same transaction');
    $softLog = Db::name('crm_operation_log')->order('id', 'desc')->find();
    assertSame('订单软删除', $softLog['oper_type'], 'Audit oper_type is 订单软删除');
    assertTrue($softLog['main_phone'] === null, 'Audit main_phone is NULL');
    $logDump = json_encode($softLog, JSON_UNESCAPED_UNICODE);
    assertTrue(strpos($logDump, '13812345678') === false, 'Audit log leaks NO plaintext customer phone');
    assertTrue(strpos($logDump, '13987654321') === false, 'Audit log leaks NO plaintext phone from delete_reason');

    // 重复删除已回收单
    $rDup = OrderRecycleService::deleteOrder($orderId, '重复删除测试');
    assertTrue($rDup['code'] !== 0, 'Duplicate soft delete rejected');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $orderId)->count(), 'Duplicate delete does NOT physically delete');

    // 郭海波恢复订单
    $notifBefore = (int)Db::name('crm_order_notifications')->count();
    $rRestore = OrderRecycleService::restoreOrder($orderId, '核实有效恢复');
    assertSame(0, $rRestore['code'], 'Guo Haibo restores recycled order');

    $restored = Db::name('crm_client_order')->where('id', $orderId)->find();
    assertSame(0, (int)$restored['is_deleted'], 'Restored is_deleted=0');
    assertTrue($restored['deleted_by'] === null && $restored['deleted_at'] === null && $restored['delete_reason'] === null, 'Deleted fields cleared on restore');
    assertSame(2, (int)$restored['check_status'], 'Restored check_status stays 2 (no re-audit)');
    assertSame('待审核', (string)$restored['status'], 'Restored legacy status stays unchanged');
    assertSame(1, (int)Db::name('crm_order_item')->where('id', $itemId)->count(), 'Order item still intact after restore');
    assertSame($notifBefore, (int)Db::name('crm_order_notifications')->count(), 'Restore sends NO new notification');

    $restoreLog = Db::name('crm_operation_log')->order('id', 'desc')->find();
    assertSame('订单恢复', $restoreLog['oper_type'], 'Restore wrote 订单恢复 audit log');
    $restorePayload = json_decode((string)$restoreLog['description'], true);
    assertSame(393, (int)($restorePayload['prev_deleted_by'] ?? 0), 'Restore log preserved prev_deleted_by=393');
    assertTrue(!empty($restorePayload['prev_deleted_at']), 'Restore log preserved prev_deleted_at');
    assertTrue(strpos((string)($restorePayload['prev_delete_reason'] ?? ''), '13987654321') === false, 'Restore log prev_delete_reason masked');

    // 重复恢复被拒
    $rDupRestore = OrderRecycleService::restoreOrder($orderId);
    assertTrue($rDupRestore['code'] !== 0, 'Duplicate restore rejected');
});

// =========================================================================
// Group 5: 待审/草稿/冲突拒删、失败单物理删、发货关联硬阻断与永久删除
// =========================================================================
echo "\n--- Group 5: Pending/Conflict Reject, Failed Physical Delete, Shipping Blockers & Force Delete ---\n";
runInRollbackTx(function () {
    setActiveOperator(1, 'admin', 1);

    // 1. 待审核拒删（即使 admin）
    $pendingId = insertSyntheticOrder(['check_status' => 1, 'status' => '待审核']);
    $rPending = OrderRecycleService::deleteOrder($pendingId);
    assertTrue($rPending['code'] !== 0, 'Pending order rejected even for admin');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $pendingId)->count(), 'Pending order untouched');

    // 2. 草稿不能走 del()
    $draftId = insertSyntheticOrder(['check_status' => 0, 'status' => '草稿']);
    $rDraft = OrderRecycleService::deleteOrder($draftId);
    assertTrue($rDraft['code'] !== 0, 'Draft rejected on del() entry');

    // 3. 冲突状态拒删
    $conflictId = insertSyntheticOrder(['check_status' => 0, 'status' => '待审核']);
    $rConflict = OrderRecycleService::deleteOrder($conflictId);
    assertTrue($rConflict['code'] !== 0, 'Conflict state rejected on del()');

    // 4. 遗留已审核(check_status=0, status='审核通过') -> 走软删而非物理删
    $legacyApprovedId = insertSyntheticOrder(['check_status' => 0, 'status' => '审核通过']);
    $rLegacy = OrderRecycleService::deleteOrder($legacyApprovedId, '遗留已审核测试');
    assertSame(0, $rLegacy['code'], 'Legacy approved order accepted');
    assertSame('soft_delete', $rLegacy['action'] ?? '', 'Legacy approved order goes to soft_delete, NEVER physical');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $legacyApprovedId)->value('is_deleted'), 'Legacy approved marked is_deleted=1');

    // 5. 失败单有已取消且已软删的发货申请 -> 硬阻断
    $failedBlockedId = insertSyntheticOrder(['check_status' => 3, 'status' => '待审核']);
    $failedBlockedItemId = insertSyntheticItem($failedBlockedId);
    Db::name('crm_shipping_apply')->insertGetId([
        'apply_no'     => 'TEST_SA_' . uniqid(),
        'order_id'     => $failedBlockedId,
        'order_no'     => 'TEST_ORD_BLOCK',
        'applicant_id' => 325,
        'status'       => 99,
        'is_deleted'   => 1,
    ]);
    $rBlocked = OrderRecycleService::deleteOrder($failedBlockedId);
    assertTrue($rBlocked['code'] !== 0 && strpos($rBlocked['msg'], '发货') !== false, 'Failed order with cancelled/soft-deleted shipping apply is HARD BLOCKED');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $failedBlockedId)->count(), 'Blocked failed order stays in DB');
    assertSame(1, (int)Db::name('crm_order_item')->where('id', $failedBlockedItemId)->count(), 'Blocked failed order item stays in DB');

    // 5b. 仅 crm_shipping_apply_item 或 crm_shipping_pm_substitute 关联也必须硬阻断
    $failedSubId = insertSyntheticOrder(['check_status' => 3, 'status' => '待审核']);
    $failedSubItemId = insertSyntheticItem($failedSubId);
    Db::name('crm_shipping_pm_substitute')->insert([
        'shipping_apply_id'     => 999999,
        'order_item_id'         => $failedSubItemId,
        'invalid_reason'        => 1,
        'substitute_manager_id' => 392,
        'authorized_by'         => 1,
    ]);
    $rSubBlocked = OrderRecycleService::deleteOrder($failedSubId);
    assertTrue($rSubBlocked['code'] !== 0 && strpos($rSubBlocked['msg'], '发货') !== false, 'Failed order with crm_shipping_pm_substitute link is HARD BLOCKED');

    // 6. 干净失败单（含拒绝历史与通知） -> 郭海波(393) 物理删除
    $failedCleanId = insertSyntheticOrder(['check_status' => 3, 'status' => '审核不通过']);
    $failedCleanItemId = insertSyntheticItem($failedCleanId);
    Db::name('crm_order_reject_history')->insert([
        'order_id'      => $failedCleanId,
        'reject_reason' => '金额有误请核对13711112222',
        'audit_user_id' => 1,
        'audit_time'    => date('Y-m-d H:i:s'),
    ]);
    $notifId = (int)Db::name('crm_order_notifications')->insertGetId([
        'order_id'    => $failedCleanId,
        'order_no'    => 'TEST_FAIL_CLEAN',
        'contact'     => '13812345678',
        'type'        => 2,
        'message'     => '订单审核拒绝',
        'target_user' => '宋秀丽',
        'is_read'     => 0,
        'is_deleted'  => 0,
        'create_time' => date('Y-m-d H:i:s'),
    ]);
    setActiveOperator(393, '郭海波', 15);
    $rFailDel = OrderRecycleService::deleteOrder($failedCleanId, '清理失败单');
    assertSame(0, $rFailDel['code'], 'Guo Haibo physically deletes clean failed order');
    assertSame('physical_delete_failed', $rFailDel['action'] ?? '', 'Failed order action is physical_delete_failed');
    assertSame(0, (int)Db::name('crm_client_order')->where('id', $failedCleanId)->count(), 'Clean failed order physically removed');
    assertSame(0, (int)Db::name('crm_order_item')->where('id', $failedCleanItemId)->count(), 'Clean failed order items removed');
    assertSame(0, (int)Db::name('crm_order_reject_history')->where('order_id', $failedCleanId)->count(), 'Clean failed reject history removed');
    $notifRow = Db::name('crm_order_notifications')->where('id', $notifId)->find();
    assertSame(1, (int)$notifRow['is_deleted'], 'Related notification soft-deleted (no dangling unread notice)');
    $failLog = Db::name('crm_operation_log')->order('id', 'desc')->find();
    assertSame('审核失败订单物理删除', $failLog['oper_type'], 'Failed delete audit log recorded');
    assertTrue(strpos((string)$failLog['description'], '13711112222') === false, 'Reject history summary in audit log is masked');
    assertTrue(strpos((string)$failLog['description'], '金额有误') !== false, 'Reject history summary preserved in audit log');

    // 7. 永久删除测试：仅 admin + 必须在回收站 + 订单号二次确认 + 发货硬阻断 + 不删磁盘文件
    $recOrderNo = 'TEST_FORCE_' . uniqid();
    $recId = insertSyntheticOrder(['order_no' => $recOrderNo, 'check_status' => 2, 'status' => '待审核']);
    $recItemId = insertSyntheticItem($recId);
    // 先尝试对未软删单永久删除
    setActiveOperator(1, 'admin', 1);
    $rForceActive = OrderRecycleService::forceDeleteOrder($recId, $recOrderNo);
    assertTrue($rForceActive['code'] !== 0, 'forceDelete rejected on active (is_deleted=0) order');

    // 软删进入回收站
    OrderRecycleService::deleteOrder($recId, '移入回收测试');

    // 郭海波(393)尝试永久删除 -> 403
    setActiveOperator(393, '郭海波', 15);
    $rForceGuo = OrderRecycleService::forceDeleteOrder($recId, $recOrderNo);
    assertTrue($rForceGuo['code'] !== 0 && ($rForceGuo['http_status'] ?? 0) === 403, 'Guo Haibo CANNOT forceDelete (403)');

    // admin(1) 输入错误订单号 -> 拒绝
    setActiveOperator(1, 'admin', 1);
    $rForceWrongNo = OrderRecycleService::forceDeleteOrder($recId, 'WRONG_NO');
    assertTrue($rForceWrongNo['code'] !== 0, 'forceDelete rejected when confirm_order_no mismatches');

    // 挂载一个已取消发货申请 -> 硬阻断
    $saId = (int)Db::name('crm_shipping_apply')->insertGetId([
        'apply_no'     => 'TEST_SA_F_' . uniqid(),
        'order_id'     => $recId,
        'order_no'     => $recOrderNo,
        'applicant_id' => 325,
        'status'       => 99,
        'is_deleted'   => 1,
    ]);
    $rForceBlocked = OrderRecycleService::forceDeleteOrder($recId, $recOrderNo);
    assertTrue($rForceBlocked['code'] !== 0 && strpos($rForceBlocked['msg'], '发货') !== false, 'forceDelete HARD BLOCKED when shipping apply exists');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $recId)->count(), 'Blocked recycled order stays in recycle bin');

    // 模拟移除发货关联后，再测试干净永久删除 + 验证不 unlink 磁盘文件
    Db::name('crm_shipping_apply')->where('id', $saId)->delete();
    $tmpFile = __DIR__ . '/../runtime/_test_order_recycle_keep_file.tmp';
    file_put_contents($tmpFile, 'keep-me');
    try {
        $rForceOk = OrderRecycleService::forceDeleteOrder($recId, $recOrderNo, '确认永久清理');
        assertSame(0, $rForceOk['code'], 'admin forceDelete succeeds on clean recycled order with exact order_no');
        assertSame(0, (int)Db::name('crm_client_order')->where('id', $recId)->count(), 'Force-deleted order removed from DB');
        assertSame(0, (int)Db::name('crm_order_item')->where('id', $recItemId)->count(), 'Force-deleted order items removed from DB');
        assertTrue(file_exists($tmpFile), 'Disk file untouched (Phase 1 never unlinks)');
        $forceLog = Db::name('crm_operation_log')->order('id', 'desc')->find();
        assertSame('订单永久删除', $forceLog['oper_type'], 'Force delete audit log recorded');
    } finally {
        @unlink($tmpFile);
    }
});

// =========================================================================
// Group 6: deleteDraft() 严格仅本人 + 定时清理游标安全防死循环 + 状态并发模拟
// =========================================================================
echo "\n--- Group 6: deleteDraft & Expired Draft Cron Cleanup ---\n";
runInRollbackTx(function () {
    $ownDraftId = insertSyntheticOrder([
        'check_status' => 0,
        'status'       => '草稿',
        'pr_user'      => '宋秀丽',
        'pr_user_id'   => 325,
        'at_user'      => '宋秀丽',
    ]);
    insertSyntheticItem($ownDraftId);

    // 即使 admin(1) 也不能通过 deleteDraft 删别人草稿
    setActiveOperator(1, 'admin', 1);
    $rAdminDraft = OrderRecycleService::deleteDraft($ownDraftId);
    assertTrue($rAdminDraft['code'] !== 0, 'deleteDraft rejects non-owner even for admin');

    // 本人宋秀丽(325) 删除自己真正草稿
    setActiveOperator(325, '宋秀丽', 10);
    $rSelfDraft = OrderRecycleService::deleteDraft($ownDraftId);
    assertSame(0, $rSelfDraft['code'], 'Owner deletes own true draft');
    assertSame(0, (int)Db::name('crm_client_order')->where('id', $ownDraftId)->count(), 'Own draft physically deleted');

    // 模拟并发：草稿已被转正为待审核(check_status=1)后再执行 deleteDraft -> 拒绝
    $promotedDraftId = insertSyntheticOrder([
        'check_status' => 1,
        'status'       => '待审核',
        'pr_user'      => '宋秀丽',
        'pr_user_id'   => 325,
        'at_user'      => '宋秀丽',
    ]);
    $rPromoted = OrderRecycleService::deleteDraft($promotedDraftId);
    assertTrue($rPromoted['code'] !== 0, 'Race simulation: deleteDraft rejects draft already promoted to pending');

    // 模拟定时清理：1条过期真草稿 + 1条刚保存草稿 + 1条过期冲突单 + 1条有发货关联的过期草稿
    $oldTime = date('Y-m-d H:i:s', strtotime('-3 days'));
    $freshTime = date('Y-m-d H:i:s');
    $cutoff = date('Y-m-d 00:00:00');

    $expCleanId = insertSyntheticOrder(['check_status' => 0, 'status' => '草稿', 'create_time' => $oldTime, 'ut_time' => $oldTime]);
    $expFreshId = insertSyntheticOrder(['check_status' => 0, 'status' => '草稿', 'create_time' => $oldTime, 'ut_time' => $freshTime]);
    $expConflictId = insertSyntheticOrder(['check_status' => 0, 'status' => '审核通过', 'create_time' => $oldTime, 'ut_time' => $oldTime]);
    $expBlockedId = insertSyntheticOrder(['check_status' => 0, 'status' => '草稿', 'create_time' => $oldTime, 'ut_time' => $oldTime]);
    Db::name('crm_shipping_apply')->insert([
        'apply_no'     => 'TEST_SA_D_' . uniqid(),
        'order_id'     => $expBlockedId,
        'order_no'     => 'TEST_DRAFT_BLK',
        'applicant_id' => 325,
        'status'       => 0,
        'is_deleted'   => 0,
    ]);

    $abnormalCnt = OrderRecycleService::countAbnormalExpiredDraftCandidates($cutoff);
    assertTrue($abnormalCnt >= 1, 'Abnormal expired check_status=0 conflict record detected');

    // 从 expCleanId - 1 开始执行分批清理，验证游标推进不死循环且仅删 expCleanId
    $cursor = min($expCleanId, $expFreshId, $expConflictId, $expBlockedId) - 1;
    $loops = 0;
    $totalDeleted = 0;
    $totalSkipped = 0;
    while ($loops < 10) {
        $loops++;
        $batch = OrderRecycleService::cleanExpiredDraftsBatch($cutoff, 50, $cursor);
        $totalDeleted += (int)$batch['deleted_orders'];
        $totalSkipped += (int)$batch['skipped'];
        if ((int)$batch['scanned'] === 0 || (int)$batch['next_last_id'] <= $cursor) {
            break;
        }
        $cursor = (int)$batch['next_last_id'];
        if ((int)$batch['scanned'] < 50) {
            break;
        }
    }
    assertTrue($loops < 10, 'Cron batch loop terminates cleanly without infinite loop on skipped records');
    assertSame(0, (int)Db::name('crm_client_order')->where('id', $expCleanId)->count(), 'Expired true draft deleted by cron');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $expFreshId)->count(), 'Recently saved draft spared by cron');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $expConflictId)->count(), 'Legacy approved conflict record NEVER deleted by cron');
    assertSame(1, (int)Db::name('crm_client_order')->where('id', $expBlockedId)->count(), 'Expired draft with shipping blocker spared by cron');
    assertTrue($totalSkipped >= 1, 'Blocked draft counted as skipped');
});

// =========================================================================
// Group 7: 正常查询/导出/统计/战报指纹过滤、历史发货追溯、附件隔离、郭海波脱敏与搜索限制
// =========================================================================
echo "\n--- Group 7: Filtering, Traceability, Attachments, Achievement Stamps & Guo Haibo Privacy ---\n";
runInRollbackTx(function () {
    $uniquePhone = '13699887766';
    $uniqueCname = '测试隐私客户13699887766公司';
    $orderNo = 'TEST_FLT_' . uniqid();
    $orderId = insertSyntheticOrder([
        'order_no'     => $orderNo,
        'cname'        => $uniqueCname,
        'contact'      => $uniquePhone,
        'cphone'       => $uniquePhone,
        'pr_user'      => '宋秀丽',
        'pr_user_id'   => 325,
        'at_user'      => '宋秀丽',
        'check_status' => 2,
        'status'       => '审核通过',
        'money'        => 88888.00,
        'profit'       => 22222.00,
        'order_time'   => date('Y-m-d H:i:s'),
    ]);
    $itemId = insertSyntheticItem($orderId, ['total_price' => 88888.00, 'sub_profit' => 22222.00]);

    // 关联一条历史发货记录，用于验证软删后历史发货可追溯 & 软删后禁止新发货提交
    $histShipId = (int)Db::name('crm_shipping_apply')->insertGetId([
        'apply_no'     => 'TEST_HIST_SA_' . uniqid(),
        'order_id'     => $orderId,
        'order_no'     => $orderNo,
        'applicant_id' => 325,
        'status'       => 2,
        'is_deleted'   => 0,
    ]);

    // 构造关联线索 + 联系方式，验证 checkClientHasApprovedOrderByAnyPhone 与 ClientOrder 模型过滤
    $leadId = (int)Db::name('crm_leads')->insertGetId([
        'kh_name'     => $uniqueCname,
        'pr_user'     => '宋秀丽',
        'at_user'     => '宋秀丽',
        'at_time'     => date('Y-m-d H:i:s'),
        'issuccess'   => 1,
    ]);
    Db::name('crm_contacts')->insert([
        'leads_id'      => $leadId,
        'contact_type'  => 1,
        'contact_value' => $uniquePhone,
        'is_delete'     => 0,
    ]);

    // 软删前：正常导出/查单/归属/发货选单/业绩均包含该订单
    setActiveOperator(1, 'admin', 1);
    $visBeforeRes = OrderExportService::filterVisibleOrderIdsForAdmin(1, [$orderId]);
    assertSame([$orderId], $visBeforeRes['visible_ids'] ?? [], 'Before soft delete: OrderExportService includes order');

    $checkSvc = new CheckOrderService();
    $adminCtx = ['admin_id' => 1, 'group_id' => 1, 'username' => 'admin'];
    $checkBefore = $checkSvc->canViewApprovedCheckOrder(
        $adminCtx,
        Db::name('crm_client_order')->where('id', $orderId)->find()
    );
    assertTrue($checkBefore, 'Before soft delete: CheckOrderService allows viewing order');

    $hasOrderBefore = OrderService::checkClientHasApprovedOrderByAnyPhone($leadId);
    assertTrue($hasOrderBefore, 'Before soft delete: checkClientHasApprovedOrderByAnyPhone returns true');

    // 业绩聚合与战报指纹实测
    $shipService = new ShippingApplyService();
    $shipListBefore = $shipService->searchOrdersForApply(['keyword' => $orderNo, 'page' => 1, 'limit' => 10]);
    assertSame(1, count($shipListBefore['data'] ?? []), 'Before soft delete: ShippingApplyService::searchOrdersForApply finds order');

    $todayStart = date('Y-m-d 00:00:00');
    $todayEnd = date('Y-m-d 23:59:59');
    $profitBefore = (float)Db::name('crm_client_order')
        ->where('is_deleted', 0)
        ->where('check_status', 2)
        ->where('order_time', '>=', $todayStart)
        ->where('order_time', '<=', $todayEnd)
        ->sum('profit');

    // 实测旺春(WangchunAchievementService)与金秋(AutumnBattleService)战报 stamp 在软删/恢复后实时变化
    $wcStampBefore = null;
    $wcConfig = null;
    $abStampBefore = null;
    $abConfig = null;
    try {
        $wcCfgSvc = new AchievementConfigService();
        $allWc = $wcCfgSvc->getAllConfigs();
        if (!empty($allWc) && is_array($allWc)) {
            $wcConfig = reset($allWc);
            if (!empty($wcConfig['startTime']) && !empty($wcConfig['endTime'])) {
                $wcSvc = new WangchunAchievementService();
                // 为该窗口插入一条专属测试单，实测其软删与恢复对 stamp 的影响
                $wcTestOrderId = insertSyntheticOrder([
                    'order_no'     => 'TEST_WC_STAMP_' . uniqid(),
                    'check_status' => 2,
                    'status'       => '审核通过',
                    'money'        => 55555.00,
                    'profit'       => 11111.00,
                    'order_time'   => $wcConfig['startTime'],
                ]);
                $wcSeries = (string)($wcConfig['series'] ?? '');
                $wcStampBefore = ($wcSeries === 'temporary')
                    ? $wcSvc->getTemporaryAchievementStampByConfig($wcConfig)
                    : $wcSvc->getPermanentAchievementStampByConfig($wcConfig);
                setActiveOperator(1, 'admin', 1);
                OrderRecycleService::deleteOrder($wcTestOrderId, '测试旺春stamp刷新');
                $wcStampAfter = ($wcSeries === 'temporary')
                    ? $wcSvc->getTemporaryAchievementStampByConfig($wcConfig)
                    : $wcSvc->getPermanentAchievementStampByConfig($wcConfig);
                assertTrue($wcStampBefore !== $wcStampAfter, 'WangchunAchievementService stamp refreshes immediately after soft delete');
                OrderRecycleService::restoreOrder($wcTestOrderId, '测试旺春stamp恢复');
                $wcStampRestored = ($wcSeries === 'temporary')
                    ? $wcSvc->getTemporaryAchievementStampByConfig($wcConfig)
                    : $wcSvc->getPermanentAchievementStampByConfig($wcConfig);
                assertSame($wcStampBefore, $wcStampRestored, 'WangchunAchievementService stamp returns to exact pre-delete value after restore');
            }
        }
    } catch (\Throwable $e) {
        assertTrue(false, 'WangchunAchievementService stamp test threw exception', $e->getMessage());
    }

    try {
        $abCfgSvc = new AutumnBattleConfigService();
        $abConfig = $abCfgSvc->getPersonConfig();
        if (!empty($abConfig['startTime']) && !empty($abConfig['endTimeExclusive'])) {
            $abSvc = new AutumnBattleService();
            $abTargetUser = '宋秀丽';
            if (!empty($abConfig['challengers']) && is_array($abConfig['challengers'])) {
                $firstChallenger = reset($abConfig['challengers']);
                if (is_array($firstChallenger) && !empty($firstChallenger['name'])) {
                    $abTargetUser = (string)$firstChallenger['name'];
                } elseif (is_string($firstChallenger) && $firstChallenger !== '') {
                    $abTargetUser = $firstChallenger;
                }
            }
            $abTestOrderId = insertSyntheticOrder([
                'order_no'     => 'TEST_AB_STAMP_' . uniqid(),
                'pr_user'      => $abTargetUser,
                'check_status' => 2,
                'status'       => '审核通过',
                'money'        => 66666.00,
                'profit'       => 16666.00,
                'order_time'   => $abConfig['startTime'],
            ]);
            $abStampBefore = $abSvc->getPersonStampByConfig($abConfig);
            setActiveOperator(1, 'admin', 1);
            OrderRecycleService::deleteOrder($abTestOrderId, '测试金秋stamp刷新');
            $abSvc2 = new AutumnBattleService();
            $abStampAfter = $abSvc2->getPersonStampByConfig($abConfig);
            assertTrue($abStampBefore !== $abStampAfter, 'AutumnBattleService stamp refreshes immediately after soft delete');
            OrderRecycleService::restoreOrder($abTestOrderId, '测试金秋stamp恢复');
            $abSvc3 = new AutumnBattleService();
            $abStampRestored = $abSvc3->getPersonStampByConfig($abConfig);
            assertSame($abStampBefore, $abStampRestored, 'AutumnBattleService stamp returns to exact pre-delete value after restore');
        }
    } catch (\Throwable $e) {
        assertTrue(false, 'AutumnBattleService stamp test threw exception', $e->getMessage());
    }

    // 尝试获取旺春 permanent 配置并实测 stamp 变化（清理旧变量）
    $wcStampBefore = null;
    $wcConfig = null;

    // 执行软删除（郭海波 393）
    setActiveOperator(393, '郭海波', 15);
    $rSoft = OrderRecycleService::deleteOrder($orderId, '业绩测试软删13500001111');
    assertSame(0, $rSoft['code'], 'Soft delete succeeds for filtering/privacy test');

    // 软删后：各项正常业务查询均排除该订单
    $visAfterRes = OrderExportService::filterVisibleOrderIdsForAdmin(1, [$orderId]);
    assertSame([], $visAfterRes['visible_ids'] ?? ['x'], 'After soft delete: OrderExportService excludes recycled order');

    $recRow = Db::name('crm_client_order')->where('id', $orderId)->find();
    $checkAfter = $checkSvc->canViewApprovedCheckOrder($adminCtx, $recRow);
    assertTrue(!$checkAfter, 'After soft delete: CheckOrderService excludes recycled order');

    $hasOrderAfter = OrderService::checkClientHasApprovedOrderByAnyPhone($leadId);
    assertTrue(!$hasOrderAfter, 'After soft delete: checkClientHasApprovedOrderByAnyPhone returns false');

    setActiveOperator(1, 'admin', 1);
    $shipListAfter = $shipService->searchOrdersForApply(['keyword' => $orderNo, 'page' => 1, 'limit' => 10]);
    assertSame(0, count($shipListAfter['data'] ?? []), 'After soft delete: ShippingApplyService::searchOrdersForApply excludes recycled order');

    // 软删后：尝试对已回收单校验发起发货 -> 被阻断
    $validateShipBlocked = false;
    try {
        $ref = new \ReflectionMethod(ShippingApplyService::class, 'validateOrderForApply');
        $ref->setAccessible(true);
        $ref->invoke($shipService, $recRow, 1);
    } catch (\Throwable $e) {
        $validateShipBlocked = (strpos($e->getMessage(), '回收') !== false || strpos($e->getMessage(), '不存在') !== false || strpos($e->getMessage(), '删除') !== false);
    }
    assertTrue($validateShipBlocked, 'After soft delete: ShippingApplyService::validateOrderForApply blocks recycled order');

    // 软删后：历史发货记录仍完整可追溯
    $histShipRow = Db::name('crm_shipping_apply')->where('id', $histShipId)->find();
    assertTrue(!empty($histShipRow) && (int)$histShipRow['order_id'] === $orderId, 'After soft delete: historical shipping apply remains traceable');

    // 软删后：订单回收只读详情 & 郭海波脱敏与搜索防绕过
    setActiveOperator(393, '郭海波', 15);
    $guoPhoneSearch = OrderRecycleService::searchRecycleList(['contact' => '1369988']);
    assertTrue($guoPhoneSearch['code'] !== 0 && ($guoPhoneSearch['http_status'] ?? 0) === 403, 'Guo Haibo blocked from contact search on recycle list (403)');

    $guoCphoneSearch = OrderRecycleService::searchRecycleList(['cphone' => '1369988']);
    assertTrue($guoCphoneSearch['code'] !== 0 && ($guoCphoneSearch['http_status'] ?? 0) === 403, 'Guo Haibo blocked from cphone search on recycle list (403)');

    $guoDigitProbe = OrderRecycleService::searchRecycleList(['cname' => '136998877']);
    assertSame(0, (int)($guoDigitProbe['count'] ?? -1), 'Guo Haibo cannot probe masked digits in cname on recycle list');

    $guoList = OrderRecycleService::searchRecycleList(['order_no' => $orderNo]);
    assertSame(1, (int)($guoList['count'] ?? 0), 'Guo Haibo finds recycled order by order_no');
    $guoItem = $guoList['data'][0] ?? [];
    assertTrue(strpos((string)($guoItem['contact'] ?? ''), '13699887766') === false, 'Guo Haibo recycle list masks contact phone');
    assertTrue(strpos((string)($guoItem['cname'] ?? ''), '13699887766') === false, 'Guo Haibo recycle list masks digits in cname');
    assertTrue(strpos((string)($guoItem['delete_reason'] ?? ''), '13500001111') === false, 'Guo Haibo recycle list masks phone in delete_reason');

    $guoDetail = OrderRecycleService::getRecycleOrderForReadonlyDetail($orderId);
    assertTrue(!empty($guoDetail['ok']), 'Guo Haibo can open readonly recycle detail');
    assertTrue(strpos((string)($guoDetail['meta']['delete_reason'] ?? ''), '13500001111') === false, 'Readonly recycle detail masks phone in delete_reason');

    // admin(1) 在回收列表可使用手机号筛选并查看完整手机号
    setActiveOperator(1, 'admin', 1);
    $adminPhoneSearch = OrderRecycleService::searchRecycleList(['contact' => $uniquePhone]);
    assertSame(1, (int)($adminPhoneSearch['count'] ?? 0), 'admin(1) can search recycle list by contact phone');
    assertSame($uniquePhone, (string)($adminPhoneSearch['data'][0]['contact'] ?? ''), 'admin(1) sees full contact phone');

    // 附件访问控制：已软删订单仅 admin 与 郭海波 可访问，产品总监与原负责人被拒
    $testAttHexId = 'a1b2c3d4e5f60708';
    $testAttDateDir = '20991231';
    $tmpAttDir = OrderContractAttachmentService::getStorageRoot() . DIRECTORY_SEPARATOR . $testAttDateDir;
    $tmpAttKey = $testAttDateDir . '/' . $testAttHexId . '.pdf';
    $tmpAttPath = $tmpAttDir . DIRECTORY_SEPARATOR . $testAttHexId . '.pdf';
    $createdDir = !is_dir($tmpAttDir);
    if ($createdDir) {
        @mkdir($tmpAttDir, 0775, true);
    }
    file_put_contents($tmpAttPath, '%PDF-1.4 test');
    try {
        $attJson = json_encode([[
            'id'          => $testAttHexId,
            'name'        => 'test_doc.pdf',
            'storage_key' => $tmpAttKey,
            'ext'         => 'pdf',
            'size'        => 13,
            'mime'        => 'application/pdf',
            'uploaded_at' => date('Y-m-d H:i:s'),
        ]], JSON_UNESCAPED_UNICODE);
        Db::name('crm_client_order')->where('id', $orderId)->update(['contract_attachments' => $attJson]);
        $recRowWithAtt = Db::name('crm_client_order')->where('id', $orderId)->find();

        setActiveOperator(393, '郭海波', 15);
        $attGuo = OrderContractAttachmentService::resolveAccessibleFile($testAttHexId, $orderId, $recRowWithAtt, 393);
        assertTrue(!empty($attGuo['ok']), 'Recycled order attachment accessible to Guo Haibo(393)');

        setActiveOperator(1, 'admin', 1);
        $attAdmin = OrderContractAttachmentService::resolveAccessibleFile($testAttHexId, $orderId, $recRowWithAtt, 1);
        assertTrue(!empty($attAdmin['ok']), 'Recycled order attachment accessible to admin(1)');

        setActiveOperator(392, '叶诗龙', 13);
        $attPd = OrderContractAttachmentService::resolveAccessibleFile($testAttHexId, $orderId, $recRowWithAtt, 392);
        assertTrue(empty($attPd['ok']), 'Recycled order attachment DENIED to Product Director(392)');

        setActiveOperator(325, '宋秀丽', 10);
        $attOwner = OrderContractAttachmentService::resolveAccessibleFile($testAttHexId, $orderId, $recRowWithAtt, 325);
        assertTrue(empty($attOwner['ok']), 'Recycled order attachment DENIED to original owner(325)');
    } finally {
        @unlink($tmpAttPath);
        if ($createdDir) {
            @rmdir($tmpAttDir);
        }
    }

    // 验证旺春战报 stamp 实测变化（若存在活动配置）
    if ($wcStampBefore !== null && $wcConfig !== null) {
        $wcSvc = new WangchunAchievementService();
        $wcStampAfter = $wcSvc->getPermanentStamp($wcConfig);
        assertTrue($wcStampBefore !== $wcStampAfter, 'Wangchun permanent stamp refreshed immediately after soft delete');
        setActiveOperator(1, 'admin', 1);
        OrderRecycleService::restoreOrder($orderId, '恢复检验stamp');
        $wcStampRestored = $wcSvc->getPermanentStamp($wcConfig);
        assertSame($wcStampBefore, $wcStampRestored, 'Wangchun permanent stamp restored to original value after restore');
    } else {
        // 用利润聚合与 OrderProfitAchievementService 直接验证软删前后统计刷新
        $profitAfter = (float)Db::name('crm_client_order')
            ->where('is_deleted', 0)
            ->where('check_status', 2)
            ->where('order_time', '>=', $todayStart)
            ->where('order_time', '<=', $todayEnd)
            ->sum('profit');
        assertTrue(abs(($profitBefore - 22222.00) - $profitAfter) < 0.01, 'Profit statistics decrease immediately after soft delete');
        setActiveOperator(1, 'admin', 1);
        OrderRecycleService::restoreOrder($orderId, '恢复检验统计');
        $profitRestored = (float)Db::name('crm_client_order')
            ->where('is_deleted', 0)
            ->where('check_status', 2)
            ->where('order_time', '>=', $todayStart)
            ->where('order_time', '<=', $todayEnd)
            ->sum('profit');
        assertTrue(abs($profitBefore - $profitRestored) < 0.01, 'Profit statistics restored immediately after restore');
    }
    // 校验已软删订单无法通过 OrderService::rejectPendingOrder 被审核拒绝
    $rejectRecycled = OrderService::rejectPendingOrder($orderId, '非法拒绝测试', 1);
    assertTrue(empty($rejectRecycled['success']), 'Soft-deleted order cannot be rejected via OrderService::rejectPendingOrder');
});

// =========================================================================
// Group 8: Controller HTTP Method Guard（GET 拒绝变更接口 / POST 拒绝只读详情）
// =========================================================================
echo "\n--- Group 8: Controller HTTP Method Guards ---\n";
runInRollbackTx(function () {
    setActiveOperator(1, 'admin', 1);
    $refCtrl = new \ReflectionClass(\app\admin\controller\Order::class);
    $ctrl = $refCtrl->newInstanceWithoutConstructor();

    $reqObj = request();
    $refMethodProp = new \ReflectionProperty(\think\Request::class, 'method');
    $refMethodProp->setAccessible(true);

    // 模拟 GET 请求调用变更接口 -> 均应返回 HTTP 405
    $_SERVER['REQUEST_METHOD'] = 'GET';
    $refMethodProp->setValue($reqObj, 'GET');
    foreach (['del', 'deleteDraft', 'restore', 'forceDelete'] as $action) {
        $resp = $ctrl->$action();
        $code = method_exists($resp, 'getCode') ? (int)$resp->getCode() : 0;
        assertSame(405, $code, "GET Order::{$action}() rejected with HTTP 405");
    }

    // 模拟 POST 请求调用只读详情 recycleDetails -> 应返回 HTTP 405
    $_SERVER['REQUEST_METHOD'] = 'POST';
    $refMethodProp->setValue($reqObj, 'POST');
    $respDetail = $ctrl->recycleDetails();
    $codeDetail = method_exists($respDetail, 'getCode') ? (int)$respDetail->getCode() : 0;
    assertSame(405, $codeDetail, 'POST Order::recycleDetails() rejected with HTTP 405');
});

// =========================================================================
// Group 9: Snapshot AFTER — 证明本地现有业务数据 0 变动
// =========================================================================
echo "\n=== Snapshot AFTER ===\n";
$afterSnap = snapshotTables();
echo json_encode($afterSnap, JSON_UNESCAPED_UNICODE) . "\n\n";
assertSame($beforeSnap, $afterSnap, 'Local DB completely unchanged after rollback test suite');

echo "\n========================================\n";
echo "SUMMARY: PASSED={$passed} FAILED={$failed}\n";
echo "========================================\n";
exit($failed > 0 ? 1 : 0);
