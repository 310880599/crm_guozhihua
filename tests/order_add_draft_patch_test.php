<?php
/**
 * 内贸 CRM 补修一：Order::add() 显式指定草稿转正失败不得退化为新建订单 — 隔离自动化测试
 *
 * 隔离保证：
 * - 不修改数据库结构，不执行任何 DDL；
 * - 所有数据库写入用例均包裹在外层 MySQL 事务（TP5.1 SAVEPOINT 嵌套事务）内并在 finally 中回滚；
 * - 所有 Redis 防重复提交锁（crm:order:submit_lock:*）在每个用例后及 finally 中单独清理；
 * - 前后校验相关业务表行数与汇总指纹，确保现有本地业务数据 0 变动。
 *
 * 运行方式：
 *   F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_add_draft_patch_test.php
 */

declare(strict_types=1);

define('APP_PATH', __DIR__ . '/../application/');
require __DIR__ . '/../thinkphp/base.php';
\think\Container::get('app')->path(APP_PATH)->initialize();
\think\facade\Session::init();

use think\Db;
use think\facade\Session;
use app\admin\controller\Order as OrderController;
use app\admin\service\OrderRecycleService;
use app\admin\service\OrderService;

$passed = 0;
$failed = 0;
$trackedRedisLockKeys = [];

function assertTrue($cond, string $name, string $detail = ''): void
{
    global $passed, $failed;
    if ($cond) {
        $passed++;
        echo "[PASS] {$name}\n";
    } else {
        $failed++;
        $msg = $detail !== '' ? "{$name} :: {$detail}" : $name;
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
        'crm_client_order' => 'id',
        'crm_order_item'   => 'id',
        'crm_leads'        => 'id',
        'crm_operation_log'=> 'id',
    ];
    $snap = [];
    foreach ($tables as $t => $pk) {
        $row = Db::query("SELECT COUNT(*) AS cnt, COALESCE(SUM(`{$pk}`), 0) AS sum_pk FROM `{$t}`");
        $snap[$t] = $row[0] ?? ['cnt' => 0, 'sum_pk' => 0];
    }
    return $snap;
}

function setActiveSessionUser(int $aid, string $username, int $gid, string $teamName = '勇敢者'): void
{
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    Session::set('aid', $aid);
    Session::set('username', $username);
    Session::set('gid', $gid);
    Session::set('team_name', $teamName);
}

function clearSessionUser(): void
{
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    Session::delete('aid');
    Session::delete('username');
    Session::delete('gid');
    Session::delete('team_name');
}

function computeSubmitLockKey(array $postParams): string
{
    $refMethod = new \ReflectionMethod(OrderService::class, 'buildSubmitFingerprintData');
    $refMethod->setAccessible(true);
    // 与 Order::add() 构造给 acquireSubmitLock 的结构保持一致
    $qty = (array)($postParams['qty'] ?? []);
    $unitPrice = (array)($postParams['unit_price'] ?? []);
    $purchasePrice = (array)($postParams['purchase_price'] ?? []);
    $money = 0.0;
    $purchaseTotal = 0.0;
    foreach ($qty as $i => $q) {
        $money += ((float)$q) * ((float)($unitPrice[$i] ?? 0));
        $purchaseTotal += (float)($purchasePrice[$i] ?? 0);
    }
    $shipping = (float)($postParams['shipping_cost'] ?? 0);
    $tax = (float)($postParams['tax_amount'] ?? 0);
    $debug = (float)($postParams['debugging_cost'] ?? 0);
    $comm = (float)($postParams['sales_commission'] ?? 0);
    $profit = round($money - $purchaseTotal - $shipping - $tax - $debug - $comm, 2);

    $lockInput = [
        'aid'             => Session::get('aid'),
        'username'        => Session::get('username'),
        'contact'         => OrderService::normalizeContact((string)($postParams['contact'] ?? '')),
        'money'           => round($money, 2),
        'profit'          => $profit,
        'source'          => $postParams['source'] ?? '',
        'source_port'     => $postParams['source_port'] ?? '',
        'order_time'      => $postParams['order_time'] ?? '',
        'product_name'    => (array)($postParams['product_name'] ?? []),
        'qty'             => $qty,
        'unit_price'      => $unitPrice,
        'purchase_price'  => $purchasePrice,
        'product_manager' => (array)($postParams['product_manager'] ?? []),
    ];
    $fpData = $refMethod->invoke(null, $lockInput);
    $fpJson = json_encode($fpData, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
    return 'crm:order:submit_lock:' . md5($fpJson === false ? serialize($fpData) : $fpJson);
}

function isRedisLockExists(string $lockKey): ?bool
{
    $refMethod = new \ReflectionMethod(OrderService::class, 'getRedisHandlerFromCache');
    $refMethod->setAccessible(true);
    $redis = $refMethod->invoke(null);
    if (!$redis) {
        return null; // Redis 未启用或不可用
    }
    try {
        if (method_exists($redis, 'exists')) {
            return (bool)$redis->exists($lockKey);
        }
        if (method_exists($redis, 'get')) {
            return $redis->get($lockKey) !== false && $redis->get($lockKey) !== null;
        }
    } catch (\Throwable $e) {
        return null;
    }
    return null;
}

function cleanupTrackedRedisLocks(): void
{
    global $trackedRedisLockKeys;
    foreach (array_unique($trackedRedisLockKeys) as $k) {
        OrderService::releaseSubmitLock($k);
    }
    $trackedRedisLockKeys = [];
}

function invokeOrderAddPost(array $postParams): array
{
    global $trackedRedisLockKeys;

    $lockKey = computeSubmitLockKey($postParams);
    $trackedRedisLockKeys[] = $lockKey;

    $_SERVER['REQUEST_METHOD'] = 'POST';
    $_POST = $postParams;
    $_GET = [];
    $newReq = (new \think\Request())->create('/admin/order/add', 'POST', $postParams, [], [], ['REQUEST_METHOD' => 'POST']);
    \think\Container::set('request', $newReq);

    $refCtrl = new \ReflectionClass(OrderController::class);
    $ctrl = $refCtrl->newInstanceWithoutConstructor();

    $resp = $ctrl->add();
    $data = method_exists($resp, 'getData') ? $resp->getData() : null;
    $httpCode = method_exists($resp, 'getCode') ? (int)$resp->getCode() : 200;

    return [
        'http_code' => $httpCode,
        'json'      => is_array($data) ? $data : [],
        'lock_key'  => $lockKey,
    ];
}

function buildValidSubmitPayload(string $contact, int $productId, array $overrides = []): array
{
    $payload = [
        'save_type'                => 'submit',
        'contact'                  => $contact,
        'cname'                    => '补修测试客户',
        'customer_type_flag'       => '1', // 个人，不强校验公司名
        'client_company'           => '',
        'province'                 => '河南省',
        'city'                     => '郑州市',
        'country'                  => '河南省郑州市测试地址',
        'customer_type'            => '个人用户（无公司）',
        'source'                   => '自然流量',
        'source_port'              => '',
        'oper_user'                => '',
        'bank_account'             => '',
        'order_time'               => date('Y-m-d H:i:s'),
        'shipping_cost'            => '0',
        'invoice_type'             => '不开票',
        'invoice_amount'           => '0',
        'tax_amount'               => '0',
        'debugging_cost'           => '0',
        'sales_commission'         => '0',
        'split_remarks'            => '',
        'amount_received'          => '1000',
        'wechat_receipt_image'     => '["/uploads/test/wechat_mock.jpg"]',
        'inquiry_assign_image'     => '["/uploads/test/inquiry_mock.jpg"]',
        'joint_person'             => '',
        'owner_profit_rate'        => '100',
        'collaborator_profit_rate' => '0',
        'product_name'             => [$productId],
        'product_manager'          => [325],
        'spec_model'               => ['TEST-SPEC-1'],
        'unit'                     => ['台'],
        'qty'                      => ['1'],
        'unit_price'               => ['1000'],
        'total_price'              => ['1000'],
        'purchase_price'           => ['600'], // 利润 400 < 3000，无需强制合同附件
        'sub_profit'               => ['400'],
        'item_remark'              => ['补修单测明细'],
    ];
    foreach ($overrides as $k => $v) {
        if ($v === '__UNSET__') {
            unset($payload[$k]);
        } else {
            $payload[$k] = $v;
        }
    }
    return $payload;
}

function insertSyntheticOrderRow(array $overrides = []): int
{
    $now = date('Y-m-d H:i:s');
    $base = [
        'order_no'      => 'TEST_PATCH_' . uniqid('', true),
        'cname'         => '补修测试客户',
        'contact'       => '19988776655',
        'cphone'        => '19988776655',
        'pr_user'       => '宋秀丽',
        'pr_user_id'    => 325,
        'at_user'       => '宋秀丽',
        'at_user_id'    => 325,
        'team_name'     => '勇敢者',
        'source'        => '自然流量',
        'source_port'   => '测试端口',
        'money'         => 1000.00,
        'profit'        => 400.00,
        'margin_rate'   => 40.00,
        'order_time'    => $now,
        'create_time'   => $now,
        'ut_time'       => $now,
        'check_status'  => 0,
        'status'        => '草稿',
        'is_deleted'    => 0,
        'deleted_by'    => null,
        'deleted_at'    => null,
        'delete_reason' => null,
    ];
    return (int)Db::name('crm_client_order')->insertGetId(array_merge($base, $overrides));
}

function runInRollbackTx(callable $fn): void
{
    Db::startTrans();
    try {
        $fn();
    } finally {
        cleanupTrackedRedisLocks();
        try {
            Db::rollback();
        } catch (\Throwable $e) {
            // ignore
        }
        clearSessionUser();
    }
}

$prodRow = Db::name('crm_products')->where('is_deleted', 0)->field('id')->find();
if (empty($prodRow['id'])) {
    fwrite(STDERR, "No active product found in crm_products\n");
    exit(2);
}
$validProductId = (int)$prodRow['id'];

echo "=== Snapshot BEFORE ===\n";
$beforeSnap = snapshotTables();
echo json_encode($beforeSnap, JSON_UNESCAPED_UNICODE) . "\n\n";

// 使用库里不存在的测试手机号，避免命中已有客户或返单规则
$uniquePhoneBase = '1997766';

// =========================================================================
// Case 1: 正常本人草稿转正成功，主单 ID 保持不变，明细正确
// =========================================================================
echo "--- Case 1: Valid own draft promotion ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');
    $phone = $uniquePhoneBase . '0001';
    $draftId = insertSyntheticOrderRow([
        'contact'      => $phone,
        'cphone'       => $phone,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 0,
    ]);
    $countBefore = (int)Db::name('crm_client_order')->count('id');

    $payload = buildValidSubmitPayload($phone, $validProductId, ['draft_id' => $draftId]);
    $res = invokeOrderAddPost($payload);

    $countAfter = (int)Db::name('crm_client_order')->count('id');
    $updated = Db::name('crm_client_order')->where('id', $draftId)->find();
    $items = Db::name('crm_order_item')->where('order_id', $draftId)->select();

    assertSame(0, (int)($res['json']['code'] ?? -999), 'Case 1: response code === 0');
    assertSame($draftId, (int)($res['json']['data']['id'] ?? 0), 'Case 1: returned id equals draftId');
    assertSame(1, (int)($res['json']['data']['from_draft'] ?? 0), 'Case 1: from_draft === 1');
    assertSame($countBefore, $countAfter, 'Case 1: total order count unchanged (UPDATE not INSERT)');
    assertSame(1, (int)($updated['check_status'] ?? -1), 'Case 1: check_status promoted to 1');
    assertSame('待审核', (string)($updated['status'] ?? ''), 'Case 1: status promoted to 待审核');
    assertSame(1, count((array)$items), 'Case 1: order items inserted correctly for promoted draft');
    assertSame($validProductId, (int)($items[0]['product_id'] ?? 0), 'Case 1: order item product_id matches');
});

// =========================================================================
// Case 2: 指定草稿已不存在，拒绝且订单数量不增加，且释放 Redis 锁
// =========================================================================
echo "\n--- Case 2: Explicit draft_id does not exist ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');
    $phone = $uniquePhoneBase . '0002';
    // 同时构造一条同 contact 的本人草稿，验证绝不能回退匹配其他草稿！
    $otherOwnDraftId = insertSyntheticOrderRow([
        'contact'      => $phone,
        'cphone'       => $phone,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 0,
    ]);
    $countBefore = (int)Db::name('crm_client_order')->count('id');

    $payload = buildValidSubmitPayload($phone, $validProductId, ['draft_id' => 99999999]);
    $res = invokeOrderAddPost($payload);

    $countAfter = (int)Db::name('crm_client_order')->count('id');
    $otherDraftAfter = Db::name('crm_client_order')->where('id', $otherOwnDraftId)->find();
    $lockExists = isRedisLockExists($res['lock_key']);

    assertTrue((int)($res['json']['code'] ?? 0) !== 0, 'Case 2: non-existent draft_id rejected', json_encode($res['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBefore, $countAfter, 'Case 2: order count NOT increased');
    assertSame(0, (int)($otherDraftAfter['check_status'] ?? -1), 'Case 2: other own draft with same contact NOT touched');
    if ($lockExists !== null) {
        assertSame(false, $lockExists, 'Case 2: Redis submit lock released on rejection');
    }
});

// =========================================================================
// Case 3: 指定草稿已转正为待审核，再次提交拒绝且不新增
// =========================================================================
echo "\n--- Case 3: Explicit draft_id already promoted to pending (check_status=1) ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');
    $phone = $uniquePhoneBase . '0003';
    $pendingId = insertSyntheticOrderRow([
        'contact'      => $phone,
        'cphone'       => $phone,
        'check_status' => 1,
        'status'       => '待审核',
        'is_deleted'   => 0,
    ]);
    $countBefore = (int)Db::name('crm_client_order')->count('id');

    $payload = buildValidSubmitPayload($phone, $validProductId, ['draft_id' => $pendingId]);
    $res = invokeOrderAddPost($payload);
    $countAfter = (int)Db::name('crm_client_order')->count('id');

    assertTrue((int)($res['json']['code'] ?? 0) !== 0, 'Case 3: already-pending draft_id rejected', json_encode($res['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBefore, $countAfter, 'Case 3: order count NOT increased');
});

// =========================================================================
// Case 4: 指定已审核或已软删除订单，拒绝且不新增
// =========================================================================
echo "\n--- Case 4: Explicit draft_id is approved or soft-deleted ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');

    // 4a: 已审核通过
    $phoneA = $uniquePhoneBase . '0004';
    $approvedId = insertSyntheticOrderRow([
        'contact'      => $phoneA,
        'cphone'       => $phoneA,
        'check_status' => 2,
        'status'       => '审核通过',
        'is_deleted'   => 0,
    ]);
    $countBeforeA = (int)Db::name('crm_client_order')->count('id');
    $resA = invokeOrderAddPost(buildValidSubmitPayload($phoneA, $validProductId, ['draft_id' => $approvedId]));
    $countAfterA = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($resA['json']['code'] ?? 0) !== 0, 'Case 4a: approved order as draft_id rejected', json_encode($resA['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBeforeA, $countAfterA, 'Case 4a: order count NOT increased');

    // 4b: 已软删除的审核通过订单
    $phoneB = $uniquePhoneBase . '0005';
    $softDelId = insertSyntheticOrderRow([
        'contact'      => $phoneB,
        'cphone'       => $phoneB,
        'check_status' => 2,
        'status'       => '审核通过',
        'is_deleted'   => 1,
        'deleted_by'   => 1,
        'deleted_at'   => date('Y-m-d H:i:s'),
    ]);
    $countBeforeB = (int)Db::name('crm_client_order')->count('id');
    $resB = invokeOrderAddPost(buildValidSubmitPayload($phoneB, $validProductId, ['draft_id' => $softDelId]));
    $countAfterB = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($resB['json']['code'] ?? 0) !== 0, 'Case 4b: soft-deleted approved order as draft_id rejected', json_encode($resB['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBeforeB, $countAfterB, 'Case 4b: order count NOT increased');

    // 4c: 已软删除的草稿
    $phoneC = $uniquePhoneBase . '0006';
    $softDelDraftId = insertSyntheticOrderRow([
        'contact'      => $phoneC,
        'cphone'       => $phoneC,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 1,
        'deleted_by'   => 1,
        'deleted_at'   => date('Y-m-d H:i:s'),
    ]);
    $countBeforeC = (int)Db::name('crm_client_order')->count('id');
    $resC = invokeOrderAddPost(buildValidSubmitPayload($phoneC, $validProductId, ['draft_id' => $softDelDraftId]));
    $countAfterC = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($resC['json']['code'] ?? 0) !== 0, 'Case 4c: soft-deleted draft as draft_id rejected', json_encode($resC['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBeforeC, $countAfterC, 'Case 4c: order count NOT increased');
});

// =========================================================================
// Case 5: 指定他人草稿或状态冲突记录，拒绝且不新增
// =========================================================================
echo "\n--- Case 5: Explicit draft_id belongs to another user or has conflicting status ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');

    // 5a: 他人草稿
    $phoneA = $uniquePhoneBase . '0007';
    $otherUserDraftId = insertSyntheticOrderRow([
        'contact'      => $phoneA,
        'cphone'       => $phoneA,
        'pr_user'      => '郭海波',
        'pr_user_id'   => 393,
        'at_user'      => '郭海波',
        'at_user_id'   => 393,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 0,
    ]);
    $countBeforeA = (int)Db::name('crm_client_order')->count('id');
    $resA = invokeOrderAddPost(buildValidSubmitPayload($phoneA, $validProductId, ['draft_id' => $otherUserDraftId]));
    $countAfterA = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($resA['json']['code'] ?? 0) !== 0, 'Case 5a: other user draft rejected', json_encode($resA['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBeforeA, $countAfterA, 'Case 5a: order count NOT increased');

    // 5b: 状态冲突记录（check_status=0 但 status='待审核'）
    $phoneB = $uniquePhoneBase . '0008';
    $conflictId = insertSyntheticOrderRow([
        'contact'      => $phoneB,
        'cphone'       => $phoneB,
        'check_status' => 0,
        'status'       => '待审核',
        'is_deleted'   => 0,
    ]);
    $countBeforeB = (int)Db::name('crm_client_order')->count('id');
    $resB = invokeOrderAddPost(buildValidSubmitPayload($phoneB, $validProductId, ['draft_id' => $conflictId]));
    $countAfterB = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($resB['json']['code'] ?? 0) !== 0, 'Case 5b: conflicting status draft rejected', json_encode($resB['json'], JSON_UNESCAPED_UNICODE));
    assertSame($countBeforeB, $countAfterB, 'Case 5b: order count NOT increased');
});

// =========================================================================
// Case 6: 未指定草稿的正常新建仍可用（未传 / 空字符串 / 0）+ 原按联系方式匹配本人草稿保留
// =========================================================================
echo "\n--- Case 6: Normal creation without explicit draft_id ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');

    // 6a: 未传 draft_id
    $phoneA = $uniquePhoneBase . '0009';
    $cntBefore = (int)Db::name('crm_client_order')->count('id');
    $resA = invokeOrderAddPost(buildValidSubmitPayload($phoneA, $validProductId, ['draft_id' => '__UNSET__']));
    $cntAfter = (int)Db::name('crm_client_order')->count('id');
    assertSame(0, (int)($resA['json']['code'] ?? -999), 'Case 6a: omitted draft_id creates new order');
    assertSame($cntBefore + 1, $cntAfter, 'Case 6a: order count increased by 1');

    // 6b: draft_id = ''
    $phoneB = $uniquePhoneBase . '0010';
    $cntBefore = (int)Db::name('crm_client_order')->count('id');
    $resB = invokeOrderAddPost(buildValidSubmitPayload($phoneB, $validProductId, ['draft_id' => '']));
    $cntAfter = (int)Db::name('crm_client_order')->count('id');
    assertSame(0, (int)($resB['json']['code'] ?? -999), 'Case 6b: empty string draft_id creates new order');
    assertSame($cntBefore + 1, $cntAfter, 'Case 6b: order count increased by 1');

    // 6c: draft_id = 0 / '0'
    $phoneC = $uniquePhoneBase . '0011';
    $cntBefore = (int)Db::name('crm_client_order')->count('id');
    $resC = invokeOrderAddPost(buildValidSubmitPayload($phoneC, $validProductId, ['draft_id' => '0']));
    $cntAfter = (int)Db::name('crm_client_order')->count('id');
    assertSame(0, (int)($resC['json']['code'] ?? -999), 'Case 6c: draft_id="0" creates new order');
    assertSame($cntBefore + 1, $cntAfter, 'Case 6c: order count increased by 1');

    // 6d: draft_id = 0 且存在本人同 contact 草稿 -> 原按联系方式匹配本人草稿转正保留
    $phoneD = $uniquePhoneBase . '0012';
    $ownDraftId = insertSyntheticOrderRow([
        'contact'      => $phoneD,
        'cphone'       => $phoneD,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 0,
    ]);
    $cntBefore = (int)Db::name('crm_client_order')->count('id');
    $resD = invokeOrderAddPost(buildValidSubmitPayload($phoneD, $validProductId, ['draft_id' => 0]));
    $cntAfter = (int)Db::name('crm_client_order')->count('id');
    assertSame(0, (int)($resD['json']['code'] ?? -999), 'Case 6d: draft_id=0 matches own draft by contact');
    assertSame($ownDraftId, (int)($resD['json']['data']['id'] ?? 0), 'Case 6d: promoted own draft id preserved');
    assertSame($cntBefore, $cntAfter, 'Case 6d: order count unchanged');
});

// =========================================================================
// Case 7: 非法非空 draft_id 被拒（字符串 / 混合字符串 / 负数 / 小数 / 数组 / 前导零）
// =========================================================================
echo "\n--- Case 7: Invalid non-empty draft_id rejected ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');
    $invalidValues = [
        'alpha'       => 'abc',
        'mixed'       => '12abc',
        'negative'    => '-5',
        'float'       => '1.5',
        'array'       => ['123'],
        'leading_zero'=> '012',
        'plus_sign'   => '+1',
    ];
    $idx = 20;
    foreach ($invalidValues as $label => $badVal) {
        $phone = $uniquePhoneBase . sprintf('%04d', $idx++);
        $cntBefore = (int)Db::name('crm_client_order')->count('id');
        $res = invokeOrderAddPost(buildValidSubmitPayload($phone, $validProductId, ['draft_id' => $badVal]));
        $cntAfter = (int)Db::name('crm_client_order')->count('id');
        assertTrue((int)($res['json']['code'] ?? 0) !== 0, "Case 7 ({$label}): invalid draft_id rejected", json_encode($res['json'], JSON_UNESCAPED_UNICODE));
        assertSame($cntBefore, $cntAfter, "Case 7 ({$label}): order count NOT increased");
    }
});

// =========================================================================
// Case 8: Redis 短期锁过期后重试旧 draft_id，仍不能新增第二张订单
// =========================================================================
echo "\n--- Case 8: Retry stale draft_id after Redis submit lock expires ---\n";
runInRollbackTx(function () use ($validProductId, $uniquePhoneBase) {
    setActiveSessionUser(325, '宋秀丽', 10, '勇敢者');
    $phone = $uniquePhoneBase . '0099';
    $draftId = insertSyntheticOrderRow([
        'contact'      => $phone,
        'cphone'       => $phone,
        'check_status' => 0,
        'status'       => '草稿',
        'is_deleted'   => 0,
    ]);
    $cntBefore = (int)Db::name('crm_client_order')->count('id');

    // 第 1 次正式提交：成功转正
    $payload = buildValidSubmitPayload($phone, $validProductId, ['draft_id' => $draftId]);
    $res1 = invokeOrderAddPost($payload);
    $cntAfter1 = (int)Db::name('crm_client_order')->count('id');
    assertSame(0, (int)($res1['json']['code'] ?? -999), 'Case 8: first submit promotes draft');
    assertSame($cntBefore, $cntAfter1, 'Case 8: count unchanged after first submit');

    // 显式释放 Redis 提交锁，模拟 8 秒短期锁已过期
    OrderService::releaseSubmitLock($res1['lock_key']);

    // 第 2 次携带同一个旧 draft_id 重试提交：必须拒绝且不能新增第二张订单
    $res2 = invokeOrderAddPost($payload);
    $cntAfter2 = (int)Db::name('crm_client_order')->count('id');
    assertTrue((int)($res2['json']['code'] ?? 0) !== 0, 'Case 8: second submit with stale draft_id rejected after lock expiry', json_encode($res2['json'], JSON_UNESCAPED_UNICODE));
    assertSame($cntBefore, $cntAfter2, 'Case 8: NO second order inserted on retry');
});

// =========================================================================
// Final Snapshot: 证明本地现有业务数据 0 变动
// =========================================================================
echo "\n=== Snapshot AFTER ===\n";
$afterSnap = snapshotTables();
echo json_encode($afterSnap, JSON_UNESCAPED_UNICODE) . "\n\n";
assertSame($beforeSnap, $afterSnap, 'Local DB completely unchanged after rollback test suite');

echo "\n========================================\n";
echo "TOTAL PASS: {$passed}, TOTAL FAIL: {$failed}\n";
echo "========================================\n";
exit($failed > 0 ? 1 : 0);
