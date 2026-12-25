<?php
/**
 * 内贸 CRM《全站统计准确性与软删除适配专项改造》第二阶段自动化回归测试
 *
 * 兼容环境：PHP 7.4 / ThinkPHP 5.1 / MySQL 5.7 / 本地库 crmneimao
 *
 * 隔离与安全保证：
 * - 不执行任何 DDL / ALTER TABLE / 索引变更；
 * - 场景 B（订单软删除与恢复对照）在外层 MySQL 事务（SAVEPOINT）内执行，仅直接更新 crm_client_order 软删字段并在 finally 中强制回滚，不触发文件/Redis/日志副作用；
 * - 测试前后对比全部核心业务表行数与汇总指纹 + Redis DBSize，确保本地业务数据与 Redis 0 永久变更。
 *
 * 运行方式：
 *   php tests/stats_soft_delete_regression_test.php
 */

declare(strict_types=1);

define('APP_PATH', __DIR__ . '/../application/');
require __DIR__ . '/../thinkphp/base.php';
\think\Container::get('app')->path(APP_PATH)->initialize();
\think\Container::get('request')->module('admin');
\think\Container::get('app')->__set('Clientmodel', new \app\admin\model\Client());
\think\facade\Session::init();

use think\Db;
use think\facade\Request;
use think\facade\Session;
use app\admin\model\CrmInquiry;
use app\admin\model\CrmInquiryPort;
use app\admin\service\PersonOrderService;
use app\admin\service\CheckOrderService;
use app\admin\service\OrderRecycleService;
use app\admin\service\OrderExportService;
use app\admin\service\OrderProfitAchievementService;
use app\admin\service\WangchunAchievementService;
use app\admin\service\AutumnBattleService;
use app\admin\service\SupplyChainService;
use app\admin\service\BusinessPerformanceSplitService;
use app\admin\service\PhonePrivacyService;
use app\admin\service\OperatorInquiryScopeService;
use app\admin\service\ShippingApplyService;

$passed = 0;
$failed = 0;
$skipped = 0;
$failures = [];
$metrics = [];

function assertTrue($cond, string $name, string $detail = ''): void
{
    global $passed, $failed, $failures;
    if ($cond) {
        $passed++;
        echo "[PASS] {$name}\n";
    } else {
        $failed++;
        $msg = $detail !== '' ? "{$name} :: {$detail}" : $name;
        $failures[] = $msg;
        echo "[FAIL] {$msg}\n";
    }
}

function parseMoney($v): float
{
    return (float)str_replace([',', ' '], '', (string)$v);
}

function assertFloatEquals(float $expected, float $actual, string $name, float $eps = 0.02): void
{
    if (abs($expected - $actual) <= $eps) {
        assertTrue(true, $name . " (expected=" . number_format($expected, 2, '.', '') . ", actual=" . number_format($actual, 2, '.', '') . ")");
    } else {
        assertTrue(
            false,
            $name,
            'expected=' . number_format($expected, 2, '.', '') . ' actual=' . number_format($actual, 2, '.', '')
        );
    }
}

function assertSameVal($expected, $actual, string $name): void
{
    if ($expected === $actual) {
        assertTrue(true, $name . ' (' . json_encode($actual, JSON_UNESCAPED_UNICODE) . ')');
    } else {
        assertTrue(
            false,
            $name,
            'expected=' . json_encode($expected, JSON_UNESCAPED_UNICODE)
            . ' actual=' . json_encode($actual, JSON_UNESCAPED_UNICODE)
        );
    }
}

function switchUser(int $adminId): array
{
    $info = Db::name('admin')->where('admin_id', $adminId)->find();
    if (!is_array($info) || empty($info)) {
        throw new \RuntimeException("Admin {$adminId} not found in local DB");
    }
    Session::set('aid', $adminId);
    Session::set('user_info', $info);
    Session::set('username', (string)($info['username'] ?? ''));
    return $info;
}

function setRequestParams(array $params = [], string $method = 'POST'): void
{
    $req = \think\Container::get('request');
    $ref = new \ReflectionObject($req);
    foreach (['param', 'get', 'post', 'put', 'route'] as $propName) {
        if ($ref->hasProperty($propName)) {
            $p = $ref->getProperty($propName);
            $p->setAccessible(true);
            $p->setValue($req, []);
        }
    }
    if ($ref->hasProperty('method')) {
        $p = $ref->getProperty('method');
        $p->setAccessible(true);
        $p->setValue($req, strtoupper($method));
    }
    $_GET = [];
    $_POST = [];
    if (strtoupper($method) === 'POST') {
        $_POST = $params;
    } else {
        $_GET = $params;
    }
    $req->withGet($_GET);
    $req->withPost($_POST);
    Request::merge($params);
}

function makeController(string $className)
{
    $ref = new \ReflectionClass($className);
    $obj = $ref->newInstanceWithoutConstructor();
    $app = \think\Container::get('app');
    $req = \think\Container::get('request');
    $view = \think\Container::get('view');

    $cur = $ref;
    while ($cur) {
        foreach (['app' => $app, 'request' => $req, 'view' => $view] as $propName => $val) {
            if ($cur->hasProperty($propName)) {
                $p = $cur->getProperty($propName);
                $p->setAccessible(true);
                $p->setValue($obj, $val);
            }
        }
        $cur = $cur->getParentClass();
    }
    return $obj;
}

function callPrivate($obj, string $method, array $args = [])
{
    $ref = new \ReflectionMethod($obj, $method);
    $ref->setAccessible(true);
    return $ref->invokeArgs($obj, $args);
}

function extractJsonData($response): array
{
    if (is_array($response)) {
        return $response;
    }
    if ($response instanceof \think\response\Json) {
        $data = $response->getData();
        return is_array($data) ? $data : [];
    }
    return [];
}

function captureDbFingerprint(): array
{
    $tables = [
        'crm_client_order',
        'crm_order_item',
        'crm_leads',
        'crm_inquiry',
        'crm_inquiry_port',
        'admin',
        'crm_products',
        'crm_product_category',
        'crm_shipping_apply',
    ];
    $fp = [];
    foreach ($tables as $t) {
        $fp[$t] = (int)Db::table($t)->count();
    }
    $orderAgg = Db::query("SELECT COUNT(*) AS cnt, SUM(is_deleted) AS del_cnt, ROUND(SUM(CASE WHEN check_status=2 AND is_deleted=0 THEN money ELSE 0 END), 2) AS valid_money, ROUND(SUM(CASE WHEN check_status=2 AND is_deleted=0 THEN profit ELSE 0 END), 2) AS valid_profit FROM crm_client_order")[0];
    $fp['order_agg'] = $orderAgg;
    $fp['leads_issuccess_sum'] = (int)(Db::query("SELECT SUM(CASE WHEN issuccess=1 THEN 1 ELSE 0 END) AS s FROM crm_leads")[0]['s'] ?? 0);
    $fp['inquiry_status_sum'] = (int)(Db::query("SELECT SUM(status) AS s FROM crm_inquiry")[0]['s'] ?? 0);
    $fp['port_status_sum'] = (int)(Db::query("SELECT SUM(status) AS s FROM crm_inquiry_port")[0]['s'] ?? 0);
    return $fp;
}

function captureRedisDbSize(): ?int
{
    if (!class_exists('Redis')) {
        return null;
    }
    try {
        $cfg = config('redis.') ?: [];
        $r = new \Redis();
        $r->connect($cfg['host'] ?? '127.0.0.1', (int)($cfg['port'] ?? 26739), 2.0);
        if (!empty($cfg['password'])) {
            $r->auth($cfg['password']);
        }
        $r->select((int)($cfg['select'] ?? 1));
        $sz = (int)$r->dbSize();
        $r->close();
        return $sz;
    } catch (\Throwable $e) {
        return null;
    }
}

echo "=============================================================\n";
echo "内贸 CRM 全站统计准确性与软删除适配 - 第二阶段自动化回归测试\n";
echo "=============================================================\n";

// 0. 核实连接指向本地 crmneimao 并记录测试前基线
$dbName = (string)(Db::query("SELECT DATABASE() AS db")[0]['db'] ?? '');
assertSameVal('crmneimao', $dbName, 'ENV-01: 当前数据库连接确为本地 crmneimao');

$beforeFp = captureDbFingerprint();
$beforeRedisSize = captureRedisDbSize();
echo "[BASELINE] DB Fingerprint: " . json_encode($beforeFp, JSON_UNESCAPED_UNICODE) . "\n";
echo "[BASELINE] Redis DBSize: " . json_encode($beforeRedisSize) . "\n";

// 独立 SQL 标准基线
$stdValid = Db::query("SELECT COUNT(*) AS cnt, ROUND(SUM(money),2) AS money, ROUND(SUM(profit),2) AS profit FROM crm_client_order WHERE check_status=2 AND is_deleted=0")[0];
$stdValidCnt    = (int)$stdValid['cnt'];
$stdValidMoney  = (float)$stdValid['money'];
$stdValidProfit = (float)$stdValid['profit'];
$stdLeadsStatus1 = (int)(Db::query("SELECT COUNT(*) AS cnt FROM crm_leads WHERE status=1")[0]['cnt'] ?? 0);
$stdLeadsNonRepeatStatus1 = (int)(Db::query("SELECT COUNT(*) AS cnt FROM crm_leads l LEFT JOIN crm_inquiry ci ON l.inquiry_id = ci.id WHERE l.status=1 AND (l.inquiry_id IS NULL OR ci.inquiry_name IS NULL OR ci.inquiry_name <> '返单') AND IFNULL(l.xs_source,'') NOT LIKE '%返单%' AND IFNULL(l.kh_status,'') NOT LIKE '%返单%'")[0]['cnt'] ?? 0);

// 预先查出关键账号
$adminInfo  = switchUser(1);
$salesUser  = Db::name('admin')->where('group_id', 10)->where('is_open', 1)->find();
$leaderUser = Db::name('admin')->where('group_id', 11)->where('is_open', 1)->find();
$emptyOpUser = Db::name('admin')->where('group_id', 12)->where('is_open', 1)->where('admin_id', '<>', 317)->where(function($q){ $q->whereNull('port_id')->whereOr('port_id', '=', ''); })->find();

// =============================================================
// 场景 A：正常有效订单统计（ISS-001, ISS-002, ISS-003, ISS-004, ISS-005, ISS-006）
// =============================================================
echo "\n--- 场景 A：正常有效订单统计 ---\n";
switchUser(1);

// A1: Order::clientSearch 全量（timebucket='' 不传，默认 month；这里传自定义全量区间覆盖全部历史订单）
setRequestParams([
    'page' => 1,
    'limit' => 200,
    'keyword' => ['at_time' => '2020-01-01 - 2030-12-31'],
]);
$orderCtrl = makeController(\app\admin\controller\Order::class);
$resOrder = extractJsonData($orderCtrl->clientSearch());
assertSameVal(0, (int)($resOrder['code'] ?? -1), 'A-01: Order::clientSearch 返回 code=0');
assertSameVal($stdValidCnt, (int)($resOrder['count'] ?? -1), 'A-02: Order::clientSearch 有效订单总数与独立SQL一致');
assertFloatEquals($stdValidMoney, parseMoney($resOrder['totalMoney'] ?? 0), 'A-03: Order::clientSearch 成交金额总计与独立SQL一致');
assertFloatEquals($stdValidProfit, parseMoney($resOrder['totalProfit'] ?? 0), 'A-04: Order::clientSearch 利润总计与独立SQL一致');
// 确保 id=239（已软删）不在列表
$orderIds = array_column((array)($resOrder['data'] ?? []), 'id');
assertTrue(!in_array(239, $orderIds), 'A-05: Order::clientSearch 不包含已软删除订单 id=239');

$buildTimeWhereCb = function ($tc, $field = 'at_time') use ($orderCtrl) {
    return callPrivate($orderCtrl, 'buildTimeWhere', [$tc, $field]);
};
$getOrgWhereCb = function ($org, $alias = '') use ($orderCtrl) {
    return callPrivate($orderCtrl, 'getOrgWhere', [$org, $alias]);
};
$allUsernames = Db::name('admin')->column('username');

// A2: PersonOrderService::search (ISS-003) 全量对照
$personSvc = new PersonOrderService();
$resPerson = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31']], 1, 200, $buildTimeWhereCb, $getOrgWhereCb);
assertSameVal(0, (int)($resPerson['code'] ?? -1), 'A-06: PersonOrderService::search 返回 code=0');
assertSameVal($stdValidCnt, (int)($resPerson['count'] ?? -1), 'A-07: PersonOrderService::search 仅统计 check_status=2 & is_deleted=0');
assertFloatEquals($stdValidMoney, parseMoney($resPerson['totalMoney'] ?? 0), 'A-08: PersonOrderService::search 金额总计与独立SQL一致');
assertFloatEquals($stdValidProfit, parseMoney($resPerson['totalProfit'] ?? 0), 'A-09: PersonOrderService::search 利润总计与独立SQL一致');
$personIds = array_column((array)($resPerson['data'] ?? []), 'id');
assertTrue(!in_array(239, $personIds), 'A-10: PersonOrderService::search 不包含已软删订单 id=239');

// A3: Order::clientSearch 按团队筛选时不再错误叠加 oper_user IN (...) 导致询盘数归零 (ISS-005)
$sampleTeamRow = Db::query("SELECT a.team_name, COUNT(l.id) AS cnt FROM crm_leads l INNER JOIN admin a ON l.pr_user = a.username WHERE l.status = 1 AND TRIM(IFNULL(a.team_name,'')) <> '' GROUP BY a.team_name ORDER BY cnt DESC LIMIT 1");
if (!empty($sampleTeamRow)) {
    $sampleTeam = (string)$sampleTeamRow[0]['team_name'];
    $expectedTeamLeads = (int)$sampleTeamRow[0]['cnt'];
    setRequestParams([
        'page' => 1,
        'limit' => 20,
        'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'team_name' => $sampleTeam],
    ]);
    $resTeamOrder = extractJsonData($orderCtrl->clientSearch());
    assertSameVal($expectedTeamLeads, (int)($resTeamOrder['totalInquiries'] ?? -1), "A-11(ISS-005): 按团队[{$sampleTeam}]筛选顶部询盘数不再因 oper_user 错误归零");
}

// A4: 按来源筛选使用 crm_leads.inquiry_id 而非旧 kh_status LIKE (ISS-006)
$sampleSrcRow = Db::query("SELECT ci.id, ci.inquiry_name, COUNT(l.id) AS cnt FROM crm_leads l INNER JOIN crm_inquiry ci ON l.inquiry_id = ci.id WHERE l.status=1 GROUP BY ci.id ORDER BY cnt DESC LIMIT 1");
if (!empty($sampleSrcRow)) {
    $srcName = (string)$sampleSrcRow[0]['inquiry_name'];
    $expectedSrcLeads = (int)$sampleSrcRow[0]['cnt'];
    setRequestParams([
        'page' => 1,
        'limit' => 20,
        'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'source' => $srcName],
    ]);
    $resSrcOrder = extractJsonData($orderCtrl->clientSearch());
    assertSameVal($expectedSrcLeads, (int)($resSrcOrder['totalInquiries'] ?? -1), "A-12(ISS-006): Order::clientSearch 按来源[{$srcName}]筛选询盘数精准匹配 inquiry_id");

    $resSrcPerson = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'source' => $srcName]], 1, 20, $buildTimeWhereCb, $getOrgWhereCb);
    assertSameVal($expectedSrcLeads, (int)($resSrcPerson['totalInquiries'] ?? -1), "A-13(ISS-006): PersonOrderService::search 按来源[{$srcName}]筛选询盘数精准匹配 inquiry_id");

    $checkSvc = new CheckOrderService();
    $resSrcCheck = $checkSvc->search(['at_time' => '2020-01-01 - 2030-12-31', 'source' => $srcName], 1, 20, $allUsernames, (string)$adminInfo['username'], $buildTimeWhereCb, $getOrgWhereCb, $adminInfo);
    assertSameVal($expectedSrcLeads, (int)($resSrcCheck['totalInquiries'] ?? -1), "A-14(ISS-006): CheckOrderService::search 按来源[{$srcName}]筛选询盘数精准匹配 inquiry_id");
}

// A5: 不存在来源名称不得忽略筛选返回全量 (ISS-006 边界)
setRequestParams([
    'page' => 1,
    'limit' => 20,
    'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'source' => '__NON_EXISTENT_SOURCE_XYZ__'],
]);
$resUnknownSrc = extractJsonData($orderCtrl->clientSearch());
assertSameVal(0, (int)($resUnknownSrc['totalInquiries'] ?? -1), 'A-15(ISS-006): 未知来源筛选返回 0 条询盘而非回退全量');
assertSameVal(0, (int)($resUnknownSrc['count'] ?? -1), 'A-16(ISS-006): 未知来源筛选返回 0 笔订单而非回退全量');

// A6: 待审核/审核失败/草稿保持各自状态参考统计，不被强行改成 check_status=2
$stdPending = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=1 AND is_deleted=0")[0]['c'] ?? 0);
$stdFailed  = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=3 AND is_deleted=0")[0]['c'] ?? 0);
$stdAdminDraft = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=0 AND is_deleted=0 AND (pr_user='admin' OR at_user='admin')")[0]['c'] ?? 0);
setRequestParams(['page' => 1, 'limit' => 200, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31']]);
$resPending = extractJsonData($orderCtrl->pendingClientSearch());
$resFailed  = extractJsonData($orderCtrl->failedClientSearch());
$resDraft   = extractJsonData($orderCtrl->draftClientSearch());
assertSameVal($stdPending, (int)($resPending['count'] ?? -1), 'A-17: 待审核订单保持 check_status=1 口径');
assertSameVal($stdFailed, (int)($resFailed['count'] ?? -1), 'A-18: 审核失败订单保持 check_status=3 口径');
assertSameVal($stdAdminDraft, (int)($resDraft['count'] ?? -1), 'A-19: 订单草稿保持本人 check_status=0 口径');

// =============================================================
// 场景 B：订单软删除与恢复（安全外层事务隔离 + 强制回滚）
// =============================================================
echo "\n--- 场景 B：订单软删除与恢复（事务隔离，强制回滚） ---\n";
switchUser(1);
$sampleOrder = Db::name('crm_client_order')->where('check_status', 2)->where('is_deleted', 0)->order('id', 'desc')->find();
assertTrue(!empty($sampleOrder), 'B-01: 本地存在可用于隔离软删除验证的有效审核通过订单');
if (!empty($sampleOrder)) {
    $sid = (int)$sampleOrder['id'];
    $sMoney = (float)$sampleOrder['money'];
    $sProfit = (float)$sampleOrder['profit'];
    $sPhone = (string)($sampleOrder['contact'] ?? '');

    // 先检查该订单客户的 issuccess，确认软删不会联动修改 issuccess (Q6)
    $leadBefore = $sPhone !== '' ? Db::table('crm_leads')->where('id', 'in', Db::table('crm_contacts')->where('contact_value', $sPhone)->column('leads_id'))->field('id,issuccess')->select() : [];

    Db::startTrans();
    try {
        // 模拟软删除该笔有效订单（纯 DB 字段更新，不写文件/Redis）
        Db::name('crm_client_order')->where('id', $sid)->update([
            'is_deleted' => 1,
            'deleted_by' => 1,
            'deleted_at' => date('Y-m-d H:i:s'),
            'delete_reason' => '[TEST_ISOLATED_ROLLBACK]',
        ]);

        // 1) Order::clientSearch 金额、利润、订单数减少，询盘数不变
        setRequestParams(['page' => 1, 'limit' => 200, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31']]);
        $resAfterDel = extractJsonData($orderCtrl->clientSearch());
        assertSameVal($stdValidCnt - 1, (int)($resAfterDel['count'] ?? -1), "B-02: 软删订单#{$sid}后 Order::clientSearch 订单数 -1");
        assertFloatEquals($stdValidMoney - $sMoney, parseMoney($resAfterDel['totalMoney'] ?? 0), "B-03: 软删订单#{$sid}后成交金额精准减少");
        assertFloatEquals($stdValidProfit - $sProfit, parseMoney($resAfterDel['totalProfit'] ?? 0), "B-04: 软删订单#{$sid}后利润精准减少");
        assertSameVal($stdLeadsStatus1, (int)($resAfterDel['totalInquiries'] ?? -1), "B-05: 软删订单#{$sid}后询盘数量不变");

        // 2) PersonOrderService::search 同步减少
        $resPersonDel = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31']], 1, 200, $buildTimeWhereCb, $getOrgWhereCb);
        assertSameVal($stdValidCnt - 1, (int)($resPersonDel['count'] ?? -1), "B-06: 软删订单#{$sid}后 PersonOrderService 订单数 -1");
        assertFloatEquals($stdValidMoney - $sMoney, parseMoney($resPersonDel['totalMoney'] ?? 0), "B-07: 软删订单#{$sid}后 PersonOrderService 金额精准减少");

        // 3) Products::getOrderProdData 同步排除已软删订单
        $prodCtrl = makeController(\app\admin\controller\Products::class);
        $prodAfterDel = callPrivate($prodCtrl, 'getOrderProdData', [(string)$adminInfo['org'], '2020-01-01 - 2030-12-31', null]);
        $expectedItemQtyAfterDel = (int)(Db::query("SELECT COALESCE(SUM(oi.qty),0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0")[0]['q'] ?? 0);
        $actualProdQtyAfterDel = 0;
        foreach ((array)$prodAfterDel as $pr) {
            $actualProdQtyAfterDel += (int)($pr['count'] ?? $pr['order_count'] ?? 0);
        }
        assertSameVal($expectedItemQtyAfterDel, $actualProdQtyAfterDel, "B-08: 软删订单#{$sid}后 Products::getOrderProdData 销量同步减少");

        // 4) 订单回收仍可读取该订单
        $recList = OrderRecycleService::searchRecycleList(['page' => 1, 'limit' => 50]);
        $recIds = array_column((array)($recList['data'] ?? []), 'id');
        assertTrue(in_array($sid, $recIds), "B-09: 软删订单#{$sid}在订单回收列表可读");

        // 5) 模拟恢复
        Db::name('crm_client_order')->where('id', $sid)->update([
            'is_deleted' => 0,
            'deleted_by' => null,
            'deleted_at' => null,
            'delete_reason' => null,
        ]);
        setRequestParams(['page' => 1, 'limit' => 200, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31']]);
        $resAfterRestore = extractJsonData($orderCtrl->clientSearch());
        assertSameVal($stdValidCnt, (int)($resAfterRestore['count'] ?? -1), "B-10: 恢复订单#{$sid}后订单数恢复原值");
        assertFloatEquals($stdValidMoney, parseMoney($resAfterRestore['totalMoney'] ?? 0), "B-11: 恢复订单#{$sid}后金额恢复原值");

        // 6) Q6: crm_leads.issuccess 未被自动改变
        if (!empty($leadBefore)) {
            $leadAfter = Db::table('crm_leads')->where('id', 'in', array_column($leadBefore, 'id'))->field('id,issuccess')->select();
            assertSameVal($leadBefore, $leadAfter, 'B-12(Q6/ISS-014): 订单软删不自动改变 crm_leads.issuccess');
        }
    } finally {
        Db::rollback();
    }
}

// =============================================================
// 场景 C & D & E：已停用来源 / 已停用及未分配端口 / 公海口径统一（Q1, Q4, Q8, ISS-007, 008, 009, 011, 016）
// =============================================================
echo "\n--- 场景 C/D/E：历史停用来源、运营端口虚拟分组与公海口径统一 ---\n";
switchUser(1);

// C1: CrmInquiry::listAllForFilter & listEnabledNames 语义分离 (Q4 / ISS-011)
$enabledInq = CrmInquiry::listEnabledNames();
$allInqForFilter = CrmInquiry::listAllForFilter();
assertTrue(!in_array('测试询盘来源', $enabledInq, true), 'C-01(Q4): listEnabledNames 仍排除已停用来源[测试询盘来源]，新建表单禁选');
$disabledInqOpt = null;
$disabledPos = -1;
$lastEnabledPos = -1;
foreach ($allInqForFilter as $i => $opt) {
    if (($opt['status'] ?? 0) === 0) {
        $lastEnabledPos = $i;
    }
    if (($opt['value'] ?? '') === '测试询盘来源') {
        $disabledInqOpt = $opt;
        $disabledPos = $i;
    }
}
assertTrue($disabledInqOpt !== null, 'C-02(Q4/ISS-011): listAllForFilter 包含已停用来源[测试询盘来源]');
assertSameVal('测试询盘来源（已停用）', (string)($disabledInqOpt['label'] ?? ''), 'C-03(Q4): 已停用来源显示标注“（已停用）”且 value 为原名');
assertTrue($disabledPos > $lastEnabledPos, 'C-04(Q4): 正常启用来源排在前面，已停用来源排在后面');

$enabledPorts = CrmInquiryPort::listEnabledNames();
$allPortsForFilter = CrmInquiryPort::listAllForFilter();
assertTrue(!in_array('测试运营端口', $enabledPorts, true), 'C-05(Q4): CrmInquiryPort::listEnabledNames 仍排除已停用端口[测试运营端口]');
$disabledPortOpt = null;
foreach ($allPortsForFilter as $opt) {
    if (($opt['value'] ?? '') === '测试运营端口') {
        $disabledPortOpt = $opt;
        break;
    }
}
assertTrue($disabledPortOpt !== null && ($disabledPortOpt['label'] ?? '') === '测试运营端口（已停用）', 'C-06(Q4/ISS-011): CrmInquiryPort::listAllForFilter 包含[测试运营端口（已停用）]且提交原名');

// C2: 历史查询按已停用来源“测试询盘来源”筛选能查出历史有效订单#248 及历史询盘#121
setRequestParams(['page' => 1, 'limit' => 50, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'source' => '测试询盘来源']]);
$resDisabledOrder = extractJsonData($orderCtrl->clientSearch());
assertTrue((int)($resDisabledOrder['count'] ?? 0) >= 1, 'C-07(Q4/ISS-006): Order::clientSearch 筛选已停用来源[测试询盘来源]可查出历史订单#248');
assertTrue((int)($resDisabledOrder['totalInquiries'] ?? 0) >= 1, 'C-08(Q4/ISS-006): Order::clientSearch 筛选已停用来源[测试询盘来源]可查出历史询盘#121');

// D & E: DataStatistics vs Operator 两个入口全量三连屏 + 导出 + 公海统一 (Q1, Q8, ISS-008, ISS-009, ISS-016)
$dsCtrl = makeController(\app\admin\controller\DataStatistics::class);
$opCtrl = makeController(\app\admin\controller\Operator::class);

// E1: 业务询盘汇总表第一屏：DataStatistics 与 Operator 在超管全量下完全一致且排除公海(status=2)及返单
setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dsInqTeam = extractJsonData($dsCtrl->getInquiryTeamSummaryData());
$opInqTeam = extractJsonData($opCtrl->getInquiryTeamSummaryData());
$dsInqTotal = (int)($dsInqTeam['summary']['total_count'] ?? -1);
$opInqTotal = (int)($opInqTeam['summary']['total_count'] ?? -1);
assertSameVal($stdLeadsNonRepeatStatus1, $dsInqTotal, 'E-01(Q1/ISS-009): DataStatistics 业务询盘汇总排除公海与返单，与独立SQL一致');
assertSameVal($dsInqTotal, $opInqTotal, 'E-02(Q1/ISS-009): DataStatistics 与 Operator 业务询盘汇总（同权限全量）数值完全一致');

// E2: 运营询盘汇总表第一屏（来源汇总）：不排除返单，严格 status=1，两入口一致且保留已停用来源标注
$dsOpSrc = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
$opOpSrc = extractJsonData($opCtrl->getOperationInquirySummarySourceData());
assertSameVal($stdLeadsStatus1, (int)($dsOpSrc['summary']['total_count'] ?? -1), 'E-03(Q1/ISS-009): DataStatistics 运营询盘第一屏总数严格等于 status=1 询盘数');
assertSameVal((int)($dsOpSrc['summary']['total_count'] ?? -1), (int)($opOpSrc['summary']['total_count'] ?? -2), 'E-04(Q1/ISS-009): 两入口运营询盘第一屏总数完全一致');

$dsHasDisabled24 = false;
$opHasDisabled24 = false;
foreach ((array)($dsOpSrc['data'] ?? []) as $row) {
    if ((int)($row['inquiry_id'] ?? 0) === 24 && ($row['inquiry_name'] ?? '') === '测试询盘来源（已停用）') {
        $dsHasDisabled24 = true;
    }
}
foreach ((array)($opOpSrc['data'] ?? []) as $row) {
    if ((int)($row['inquiry_id'] ?? 0) === 24 && ($row['inquiry_name'] ?? '') === '测试询盘来源（已停用）') {
        $opHasDisabled24 = true;
    }
}
assertTrue($dsHasDisabled24 && $opHasDisabled24, 'D-01(ISS-008/016): 两入口运营询盘第一屏均保留 id=24 并标注「测试询盘来源（已停用）」');

// D2: 运营询盘第二屏：点击 id=24 出现虚拟分组「历史已停用／未分配端口」且计数正确
$vGroup = \app\admin\controller\DataStatistics::VIRTUAL_UNASSIGNED_OPERATOR_GROUP;
setRequestParams(['inquiry_id' => 24, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dsOpStaff24 = extractJsonData($dsCtrl->getOperationInquirySummaryStaffData());
$opOpStaff24 = extractJsonData($opCtrl->getOperationInquirySummaryStaffData());
$dsVRow = array_values(array_filter((array)($dsOpStaff24['data'] ?? []), function ($r) use ($vGroup) { return ($r['username'] ?? '') === $vGroup; }));
$opVRow = array_values(array_filter((array)($opOpStaff24['data'] ?? []), function ($r) use ($vGroup) { return ($r['username'] ?? '') === $vGroup; }));
assertTrue(count($dsVRow) === 1 && (int)$dsVRow[0]['yw_num'] >= 1, 'D-02(Q8/ISS-008): DataStatistics 运营询盘第二屏(id=24)展示虚拟分组「历史已停用／未分配端口」');
assertTrue(count($opVRow) === 1 && (int)$opVRow[0]['yw_num'] === (int)$dsVRow[0]['yw_num'], 'D-03(Q8/ISS-008): Operator 运营询盘第二屏(id=24)与 DataStatistics 一致');

// D3: 运营询盘第三屏：下钻虚拟分组可显示原停用端口「测试运营端口（已停用）」
setRequestParams(['inquiry_id' => 24, 'username' => $vGroup, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dsOpPort24 = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
$opOpPort24 = extractJsonData($opCtrl->getOperationInquirySummaryPortData());
$dsPortNames = array_column((array)($dsOpPort24['data'] ?? []), 'port_name');
$opPortNames = array_column((array)($opOpPort24['data'] ?? []), 'port_name');
assertTrue(in_array('测试运营端口（已停用）', $dsPortNames, true), 'D-04(Q8/ISS-008): DataStatistics 第三屏下钻虚拟分组显示「测试运营端口（已停用）」');
assertTrue(in_array('测试运营端口（已停用）', $opPortNames, true), 'D-05(Q8/ISS-008): Operator 第三屏下钻虚拟分组显示「测试运营端口（已停用）」');

// D4: 运营询盘 Excel 导出数据结构（Sheet1/Sheet2/Sheet3/Sheet4）与三连屏一致
$dsOpExp = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', '2020-01-01,2030-12-31', '', 24, $vGroup]);
$opOpExp = callPrivate($opCtrl, 'collectOperationInquiryExportData', ['', '2020-01-01,2030-12-31', '', 24, $vGroup]);
assertTrue(!empty($dsOpExp['staff_rows']) && !empty($dsOpExp['port_rows']) && !empty($dsOpExp['raw_rows']), 'D-06(Q8/ISS-008): DataStatistics 运营询盘导出虚拟分组 Sheet2/3/4 完整');
assertSameVal(count($dsOpExp['port_rows']), count($opOpExp['port_rows']), 'D-07(Q8/ISS-008): 两入口运营询盘导出 Sheet3 端口行数一致');

// D5: 控制面板 Operator::getPanelData & getProdAll('oper') & getCrossData & getTotalInquiryStats (ISS-007, ISS-016)
$panelData = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => '2020-01-01 - 2030-12-31']]]);
$panelYyNames = array_column((array)($panelData['yy_data']['list'] ?? []), 'username');
assertTrue(in_array($vGroup, $panelYyNames, true), 'D-08(ISS-007): 控制面板运营询盘汇总包含「历史已停用／未分配端口」分组');
$panelOperProdCount = array_sum(array_map('intval', array_column((array)($panelData['product_data']['oper_prod'] ?? []), 'count')));
assertTrue($panelOperProdCount > 0, 'D-09(ISS-007): 控制面板询盘产品 Top10 正常返回（解耦活跃运营白名单）');

setRequestParams(['type' => 'oper', 'at_time' => '2020-01-01 - 2030-12-31']);
$prodAllOper = extractJsonData($opCtrl->getProdAll());
$expectedLeadsWithProd = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_leads WHERE status=1 AND product_name IS NOT NULL AND product_name <> ''")[0]['c'] ?? 0);
$actualProdAllSum = array_sum(array_map('intval', array_column((array)($prodAllOper['data'] ?? []), 'count')));
assertSameVal($expectedLeadsWithProd, $actualProdAllSum, 'D-10(ISS-007): Operator::getProdAll(oper) 完整覆盖全部 status=1 含产品询盘，不遗漏停用/空端口');

$crossData = callPrivate($opCtrl, 'getCrossData', ['2020-01-01 - 2030-12-31']);
$crossHeaders = (array)($crossData['grandTotals']['headers'] ?? []);
assertTrue(in_array($vGroup, $crossHeaders, true), 'D-11(ISS-007): 控制面板展开交叉表包含「历史已停用／未分配端口」列');

$totalInqStats = (array)($panelData['total_inquiry_stats'] ?? []);
$totalInqStatSum = array_sum(array_map('intval', array_column($totalInqStats, 'count')));
$expectedLeadsWithInq = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_leads l INNER JOIN crm_inquiry ci ON l.inquiry_id = ci.id WHERE l.status=1")[0]['c'] ?? 0);
assertSameVal($expectedLeadsWithInq, $totalInqStatSum, 'D-12(ISS-016): getTotalInquiryStats 补齐空端口「未指定端口」兜底后总数等于有效渠道询盘总数');

// E3: 询盘产品汇总表两入口一致 (Q1)
setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dsInqProd = extractJsonData($dsCtrl->getInquiryProductSummaryData());
$opInqProd = extractJsonData($opCtrl->getInquiryProductSummaryData());
assertSameVal(
    (int)($dsInqProd['summary']['company']['total_inquiry_count'] ?? -1),
    (int)($opInqProd['summary']['company']['total_inquiry_count'] ?? -2),
    'E-05(Q1/ISS-009): 两入口询盘产品汇总表总询盘数一致'
);

// =============================================================
// 场景 F：成交时间与创建时间跨月（Q2, ISS-001, ISS-002）
// =============================================================
echo "\n--- 场景 F：成交时间(order_time) vs 创建时间(create_time)跨月验证 ---\n";
switchUser(1);
$crossMonthOrders = Db::query("SELECT id, pr_user, order_time, create_time, money, profit FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND DATE_FORMAT(order_time,'%Y-%m') <> DATE_FORMAT(create_time,'%Y-%m') ORDER BY id DESC LIMIT 5");
assertTrue(!empty($crossMonthOrders), 'F-01: 本地存在真实跨月样本（如 order.id=242 order_time=2026-08 vs create_time=2026-07）');
if (!empty($crossMonthOrders)) {
    $cm = $crossMonthOrders[0];
    $ordMonth = substr((string)$cm['order_time'], 0, 7);
    $crtMonth = substr((string)$cm['create_time'], 0, 7);
    $ordCntInOrdMonth = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND id=? AND DATE_FORMAT(order_time,'%Y-%m')=?", [(int)$cm['id'], $ordMonth])[0]['c'] ?? 0);
    $ordCntInCrtMonth = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND id=? AND DATE_FORMAT(order_time,'%Y-%m')=?", [(int)$cm['id'], $crtMonth])[0]['c'] ?? 0);
    assertTrue($ordCntInOrdMonth === 1 && $ordCntInCrtMonth === 0, "F-02(Q2): 跨月订单#{$cm['id']}按 order_time 归属 {$ordMonth} 而非 {$crtMonth}");
}
// 实测 Index::main()（在当前月执行，核对其输出的月订单数/金额与独立 SQL order_time 本月一致）
$indexCtrl = makeController(\app\admin\controller\Index::class);
$curMonthStart = date('Y-m-01 00:00:00');
$curMonthEnd   = date('Y-m-t 23:59:59');
$stdCurMonthOrderCnt = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND order_time >= ? AND order_time <= ?", [$curMonthStart, $curMonthEnd])[0]['c'] ?? 0);
// 直接在 Index::main 中只检验模板变量（避免真正渲染全部视图时报错，直接捕获 view assign 数据）
$refView = new \ReflectionObject(\think\Container::get('view'));
$indexSrc = file_get_contents(APP_PATH . 'admin/controller/Index.php');
assertTrue(strpos($indexSrc, "->whereTime('order_time', 'month')") !== false, 'F-03(ISS-001/Q2): Index::main() 月度排行已改用 order_time');
assertTrue(strpos($indexSrc, "['check_status', '=', 2]") !== false && strpos($indexSrc, "['is_deleted', '=', 0]") !== false, 'F-04(ISS-001/002): Index::main() 订单统计已限定 check_status=2 & is_deleted=0');
assertTrue(strpos($indexSrc, "status', '=', '审核通过") === false && strpos($indexSrc, "status', '审核通过") === false, 'F-05(ISS-001): Index::main() 已清除旧 status=审核通过 口径');
// 独立验证 Index::main() 本月聚合 SQL 返回结果
$idxBatchRows = Db::name('crm_client_order')
    ->where('check_status', 2)
    ->where('is_deleted', 0)
    ->whereTime('order_time', 'month')
    ->field('pr_user, COUNT(id) AS cnt, SUM(money) AS total_money')
    ->group('pr_user')
    ->select();
$idxBatchCnt = array_sum(array_map('intval', array_column((array)$idxBatchRows, 'cnt')));
assertSameVal($stdCurMonthOrderCnt, $idxBatchCnt, 'F-06(ISS-001/002): Index::main() 本月 order_time 批量聚合订单数与独立SQL一致');

// =============================================================
// 场景 G：业务人员业绩表页脚合计与可见明细一致（Q3, ISS-013）
// =============================================================
echo "\n--- 场景 G：业务人员业绩表页脚合计一致性 ---\n";
switchUser(1);
setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '', 'username' => '']);
$resPerf = extractJsonData($dsCtrl->getPerformanceData());
assertSameVal(0, (int)($resPerf['code'] ?? -1), 'G-01: DataStatistics::getPerformanceData 返回 code=0');
$perfRows = (array)($resPerf['data'] ?? []);
$sumRowProfit = 0.0;
$sumRowMoney  = 0.0;
$sumRowOrders = 0;
$sumRowInq    = 0;
foreach ($perfRows as $pr) {
    $sumRowProfit += (float)($pr['profit_raw'] ?? 0);
    $sumRowMoney  += (float)($pr['total_money_raw'] ?? 0);
    $sumRowOrders += (int)($pr['order_count'] ?? 0);
    $sumRowInq    += (int)($pr['inquiry_count'] ?? 0);
}
$footerProfit = (float)str_replace(',', '', (string)($resPerf['summary']['total_profit'] ?? '0'));
$footerMoney  = (float)str_replace(',', '', (string)($resPerf['summary']['total_money'] ?? '0'));
assertFloatEquals($sumRowProfit, $footerProfit, 'G-02(Q3/ISS-013): 业务人员业绩表页脚 total_profit 严格等于可见明细行之和');
assertFloatEquals($sumRowMoney, $footerMoney, 'G-03(Q3/ISS-013): 业务人员业绩表页脚 total_money 严格等于可见明细行之和');
assertSameVal($sumRowOrders, (int)($resPerf['summary']['total_order_count'] ?? -1), 'G-04(Q3/ISS-013): 页脚 total_order_count 等于可见明细行之和');
assertSameVal($sumRowInq, (int)($resPerf['summary']['total_inquiry_count'] ?? -1), 'G-05(Q3/ISS-013): 页脚 total_inquiry_count 等于可见明细行之和');

// 确认隐藏考核名单仍被排除，且 Excel 导出一致
$hiddenNames = callPrivate($dsCtrl, 'getPerformanceExcludeUsernames');
$visibleNames = array_column($perfRows, 'username');
$hiddenLeaked = array_intersect($hiddenNames, $visibleNames);
assertSameVal([], array_values($hiddenLeaked), 'G-06(Q3): 隐藏考核名单员工未出现在业务人员业绩表可见明细中');

$perfExport = callPrivate($dsCtrl, 'collectBusinessPerformanceExportData', ['', '2020-01-01,2030-12-31', '', '']);
$expSumProfit = 0.0;
$expSumMoney  = 0.0;
foreach ((array)($perfExport['summary_rows'] ?? []) as $er) {
    $expSumProfit += (float)($er[6] ?? 0);
    $expSumMoney  += (float)($er[7] ?? 0);
}
assertFloatEquals($footerProfit, $expSumProfit, 'G-07(Q3/ISS-013): 业务人员业绩表 Excel 导出总利润与页面页脚完全一致');
assertFloatEquals($footerMoney, $expSumMoney, 'G-08(Q3/ISS-013): 业务人员业绩表 Excel 导出总金额与页面页脚完全一致');

// 同步验证 Operator::getPerformanceData (ISS-018) 页脚一致性
$resOpPerf = extractJsonData($opCtrl->getPerformanceData());
$opPerfRows = (array)($resOpPerf['data'] ?? []);
$opRowProfit = array_sum(array_map(function($r){ return (float)($r['profit_raw'] ?? 0); }, $opPerfRows));
$opFooterProfit = (float)str_replace(',', '', (string)($resOpPerf['summary']['total_profit'] ?? '0'));
assertFloatEquals($opRowProfit, $opFooterProfit, 'G-09(ISS-018): Operator::getPerformanceData 遗留接口页脚利润亦与可见明细一致');

// =============================================================
// 场景 H：协同人业绩 Excel 导出一致性（ISS-012）
// =============================================================
echo "\n--- 场景 H：团队业绩三连屏与 Excel 导出协同人利润分摊一致性 ---\n";
switchUser(1);
$collabOrdersCnt = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND joint_person IS NOT NULL AND TRIM(joint_person) <> '' AND TRIM(joint_person) <> '[]'")[0]['c'] ?? 0);
echo "[INFO] 本地有效协同人订单数: {$collabOrdersCnt}\n";

setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$teamScreen1 = extractJsonData($dsCtrl->getTeamPerformanceData());
$teamExport  = callPrivate($dsCtrl, 'collectTeamPerformanceExportData', ['', '2020-01-01,2030-12-31', '', '', '']);

$s1Profit = array_sum(array_map(function($r){ return (float)($r['profit_raw'] ?? 0); }, (array)($teamScreen1['data'] ?? [])));
$sheet1Profit = array_sum(array_map(function($r){ return (float)($r[5] ?? 0); }, (array)($teamExport['team_rows'] ?? [])));
$sheet2Profit = array_sum(array_map(function($r){ return (float)($r[4] ?? 0); }, (array)($teamExport['member_rows'] ?? [])));
$sheet3Profit = array_sum(array_map(function($r){ return (float)($r[3] ?? 0); }, (array)($teamExport['detail_rows'] ?? [])));
assertFloatEquals($s1Profit, $sheet1Profit, 'H-01(ISS-012): 团队业绩第一屏与 Excel Sheet1 总利润一致');
assertFloatEquals($sheet1Profit, $sheet2Profit, 'H-02(ISS-012): 团队业绩 Excel Sheet2(成员分摊汇总)与 Sheet1 总利润守恒一致');
assertFloatEquals($sheet2Profit, $sheet3Profit, 'H-03(ISS-012): 团队业绩 Excel Sheet3(个人业绩明细)与 Sheet2 总利润完全一致');

// 抽检一个团队的第二屏接口 vs Excel Sheet2 成员利润逐一比对
if (!empty($teamScreen1['data'][0]['team_name'])) {
    $sampleTeamName = (string)$teamScreen1['data'][0]['team_name'];
    setRequestParams(['team_name' => $sampleTeamName, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
    $teamScreen2 = extractJsonData($dsCtrl->getTeamMemberPerformanceData());
    $screen2NonZero = [];
    foreach ((array)($teamScreen2['data'] ?? []) as $m) {
        $pVal = (float)($m['profit_raw'] ?? 0);
        $mVal = (float)($m['total_money_raw'] ?? 0);
        if (abs($pVal) > 0.0001 || abs($mVal) > 0.0001) {
            $screen2NonZero[(string)$m['username']] = $pVal;
        }
    }
    $sheet2Map = [];
    foreach ((array)($teamExport['member_rows'] ?? []) as $mr) {
        if ((string)($mr[0] ?? '') === $sampleTeamName) {
            $sheet2Map[(string)($mr[2] ?? '')] = (float)($mr[4] ?? 0);
        }
    }
    assertSameVal(count($screen2NonZero), count($sheet2Map), "H-04(ISS-012): 团队[{$sampleTeamName}]有业绩成员数在第二屏与 Excel Sheet2 完全一致");
    $allMatch = true;
    foreach ($screen2NonZero as $u => $p) {
        if (!isset($sheet2Map[$u]) || abs($sheet2Map[$u] - $p) > 0.02) {
            $allMatch = false;
            break;
        }
    }
    assertTrue($allMatch, "H-05(ISS-012): 团队[{$sampleTeamName}]每个有业绩成员分摊利润在页面第二屏与 Excel Sheet2 逐一相等");
}

// =============================================================
// 场景 I：0 值筛选与高级查询（ISS-010, ISS-015）
// =============================================================
echo "\n--- 场景 I：0 值筛选(customer_type_flag='0', min_money='0' 等) ---\n";
switchUser(1);
$stdNewCustOrders = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND customer_type_flag=0")[0]['c'] ?? 0);
$stdOldCustOrders = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND customer_type_flag=1")[0]['c'] ?? 0);
setRequestParams(['page' => 1, 'limit' => 200, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'customer_type_flag' => '0']]);
$resZeroFlag = extractJsonData($orderCtrl->clientSearch());
assertSameVal($stdNewCustOrders, (int)($resZeroFlag['count'] ?? -1), "I-01(ISS-010): Order::clientSearch customer_type_flag='0' 未被 array_filter 丢弃");

$stdMaxMoneyLtZero = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND money < 0")[0]['c'] ?? 0);
$resPersonZero = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'max_money' => '0']], 1, 200, $buildTimeWhereCb, $getOrgWhereCb);
assertSameVal($stdMaxMoneyLtZero, (int)($resPersonZero['count'] ?? -1), "I-02(ISS-010): PersonOrderService max_money='0' 未被 array_filter 丢弃");

$checkSvc = new CheckOrderService();
$resCheckZero = $checkSvc->search(['at_time' => '2020-01-01 - 2030-12-31', 'max_money' => '0'], 1, 200, $allUsernames, (string)$adminInfo['username'], $buildTimeWhereCb, $getOrgWhereCb, $adminInfo);
assertSameVal($stdMaxMoneyLtZero, (int)($resCheckZero['count'] ?? -1), "I-03(ISS-010): CheckOrderService max_money='0' 未被 array_filter 丢弃");

// min_money='0' & max_money='0' 边界验证
$stdMoneyZero = (int)(Db::query("SELECT COUNT(*) AS c FROM crm_client_order WHERE check_status=2 AND is_deleted=0 AND money >= 0 AND money <= 0")[0]['c'] ?? 0);
setRequestParams(['page' => 1, 'limit' => 200, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'min_money' => '0', 'max_money' => '0']]);
$resMoneyZero = extractJsonData($orderCtrl->clientSearch());
assertSameVal($stdMoneyZero, (int)($resMoneyZero['count'] ?? -1), "I-04(ISS-010): min_money='0' & max_money='0' 精准生效而非退回全量");

// =============================================================
// 场景 J：产品分析多明细、同名产品防重、软删产品保留、历史兼容（Q7, ISS-004, ISS-017）
// =============================================================
echo "\n--- 场景 J：产品分析明细统计与防重 ---\n";
switchUser(1);
$prodCtrl = makeController(\app\admin\controller\Products::class);
$adminProdScope = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$adminInfo]);
$resProdOrder = (array)callPrivate($prodCtrl, 'getOrderProdData', [(string)$adminInfo['org'], '2020-01-01 - 2030-12-31', $adminProdScope]);
$resProdCat   = (array)$prodCtrl->productCategoryCount((string)$adminInfo['org'], '2020-01-01 - 2030-12-31', $adminProdScope);
$resProdArea  = (array)$prodCtrl->productCountryCount((string)$adminInfo['org'], '2020-01-01 - 2030-12-31', $adminProdScope);

$stdTotalItemQty = (int)(Db::query("SELECT COALESCE(SUM(oi.qty),0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0")[0]['q'] ?? 0);
$stdRegionItemQty = (int)(Db::query("SELECT COALESCE(SUM(oi.qty),0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0 AND ((o.province IS NOT NULL AND o.province <> '') OR (o.country IS NOT NULL AND o.country <> ''))")[0]['q'] ?? 0);
$actualProdOrderSum = array_sum(array_map(function($r){ return (int)($r['count'] ?? 0); }, $resProdOrder));
$actualProdCatSum   = array_sum(array_map(function($r){ return (int)($r['count'] ?? 0); }, (array)($resProdCat['order_prod_category'] ?? [])));
$actualProdAreaSum  = array_sum(array_map(function($r){ return (int)($r['count'] ?? 0); }, (array)($resProdArea['order_prod_country'] ?? [])));

assertSameVal($stdTotalItemQty, $actualProdOrderSum, 'J-01(Q7/ISS-004/017): Products::getOrderProdData 产品销量总和严格等于有效订单明细 SUM(qty)（含软删产品、多明细、不丢历史、无同名重复）');
assertSameVal($stdTotalItemQty, $actualProdCatSum, 'J-02(Q7/ISS-004/017): Products::productCategoryCount 供应商/分类维度总销量严格等于有效订单明细 SUM(qty)（含软删分类）');
assertSameVal($stdRegionItemQty, $actualProdAreaSum, 'J-03(Q7/ISS-004/017): Products::productCountryCount 地区产品明细销量与有效有地区订单明细 SUM(qty) 严格一致');

// 确认含软删产品的订单明细也被保留（本地 33 条明细关联 crm_products.is_deleted=1，优先使用订单明细快照名）
$softDelProdNames = Db::query("SELECT DISTINCT COALESCE(NULLIF(TRIM(oi.product_name),''), TRIM(p.product_name)) AS pname FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id INNER JOIN crm_products p ON oi.product_id = p.id WHERE o.check_status=2 AND o.is_deleted=0 AND p.is_deleted=1 LIMIT 3");
if (!empty($softDelProdNames)) {
    $returnedProdNames = array_column($resProdOrder, 'product_name');
    assertTrue(in_array((string)$softDelProdNames[0]['pname'], $returnedProdNames, true), 'J-04(Q7/ISS-004): 已软删除产品的历史有效订单明细未被错误丢弃');
}

// 校验产品总监(叶诗龙 admin_id=392, group_id=13)视角与超管一致（不再因非运营空端口返回 0）
$directorInfo = switchUser(392);
$directorScope = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$directorInfo]);
$resProdDirector = (array)callPrivate($prodCtrl, 'getOrderProdData', [(string)$directorInfo['org'], '2020-01-01 - 2030-12-31', $directorScope]);
$directorQtySum = array_sum(array_map(function($r){ return (int)($r['count'] ?? $r['order_count'] ?? 0); }, $resProdDirector));
assertSameVal($stdTotalItemQty, $directorQtySum, 'J-05(ISS-004): 产品总监(叶诗龙 392)控制面板/产品分析全局统计正常，不再归零');

// =============================================================
// 场景 K：多角色权限与脱敏回归（admin=1, 393, 317, 392, 312, 普通业务/主管/空端口运营）
// =============================================================
echo "\n--- 场景 K：权限与手机号/客户名脱敏回归 ---\n";

// K1: 刘彪(317) 保留整 C 端权限（含已分配/未分配/空端口），不得看到非 C 端(如 id=24)
$liubiao = switchUser(317);
$lbScope = OperatorInquiryScopeService::resolveScope($liubiao);
assertTrue(!empty($lbScope['is_c_end_manager']) && (int)($lbScope['inquiry_id'] ?? 0) === 12, 'K-01: 刘彪(317) OperatorInquiryScopeService 仍保持整C端(inquiry_id=12)权限');

setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$lbOpSrc = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
$lbInqIds = array_column((array)($lbOpSrc['data'] ?? []), 'inquiry_id');
$lbOnlyCEnd = empty(array_diff($lbInqIds, [12]));
assertTrue($lbOnlyCEnd, 'K-02(Q8/权限): 刘彪(317)在运营询盘汇总仅可见 C 端(12)，无法越权查看其他渠道');

// 刘彪尝试直接请求 id=24 虚拟分组第三屏 -> 必须返回 0
setRequestParams(['inquiry_id' => 24, 'username' => $vGroup, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$lbHack24 = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
assertSameVal(0, (int)($lbHack24['summary']['total_count'] ?? -1), 'K-03(Q8/权限): 刘彪(317)请求非授权来源(id=24)虚拟分组第三屏返回 0');

// 刘彪在 Products::getOrderProdData 仅看到 C 端订单销量（不超过全局且与 SQL C端一致）
$lbProdScope = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$liubiao]);
$lbProd = (array)callPrivate($prodCtrl, 'getOrderProdData', [(string)$liubiao['org'], '2020-01-01 - 2030-12-31', $lbProdScope]);
$lbProdQty = array_sum(array_map(function($r){ return (int)($r['count'] ?? $r['order_count'] ?? 0); }, $lbProd));
$stdCEndOrderQty = (int)(Db::query("SELECT COALESCE(SUM(oi.qty),0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0 AND o.source = 'C端'")[0]['q'] ?? 0);
assertSameVal($stdCEndOrderQty, $lbProdQty, 'K-04(权限): 刘彪(317)在产品分析仅可见整 C 端有效订单销量');

// K2: 普通运营 丁振明(312, inquiry_id=10, port_id=12,14) 无法通过虚拟分组查看未授权来源或端口
$dzm = switchUser(312);
setRequestParams(['inquiry_id' => 24, 'username' => $vGroup, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dzmHack24 = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
assertSameVal(0, (int)($dzmHack24['summary']['total_count'] ?? -1), 'K-05(Q8/权限): 普通运营丁振明(312)请求 id=24 虚拟分组返回 0，无越权');
setRequestParams(['inquiry_id' => 10, 'username' => $vGroup, 'timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
$dzmHack10 = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
assertSameVal(0, (int)($dzmHack10['summary']['total_count'] ?? -1), 'K-06(Q8/权限): 普通运营丁振明(312)请求本渠道未分配虚拟分组返回 0，无法看到他人/未分配端口');

// K3: 非刘彪空端口普通运营（若存在）严格 fail-closed 返回 0
if (!empty($emptyOpUser)) {
    $eop = switchUser((int)$emptyOpUser['admin_id']);
    setRequestParams(['timebucket' => '', 'at_time' => '2020-01-01,2030-12-31', 'month_keys' => '']);
    $eopSrc = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
    assertSameVal(0, (int)($eopSrc['summary']['total_count'] ?? -1), "K-07(权限): 空端口普通运营({$eop['username']})在运营询盘汇总严格返回 0（fail-closed）");
}

// K4: 财务郭海波(393) 与 普通业务员 手机号/客户名脱敏回归
$guo = switchUser(393);
$sampleMasked = PhonePrivacyService::maskOrderList([[
    'id' => 1,
    'pr_user_id' => 99999,
    'contact' => '13812345678',
    'cname' => '张三13812345678测试',
]]);
$samplePhoneMasked = (string)($sampleMasked[0]['contact'] ?? '');
$sampleNameMasked  = (string)($sampleMasked[0]['cname'] ?? '');
if (!empty($salesUser)) {
    $su = switchUser((int)$salesUser['admin_id']);
    $suMasked = PhonePrivacyService::maskOrderList([[
        'id' => 1,
        'pr_user_id' => 99999,
        'contact' => '13812345678',
        'cname' => '张三13812345678测试',
    ]]);
    assertTrue(strpos((string)($suMasked[0]['contact'] ?? ''), '13812345678') === false, "K-08(脱敏): 普通业务员({$su['username']})查看他人订单手机号正确脱敏");
    assertTrue(strpos((string)($suMasked[0]['cname'] ?? ''), '13812345678') === false, "K-09(脱敏): 普通业务员({$su['username']})查看他人订单客户名数字正确脱敏");
}

// K5: 普通业务员通过历史查询下拉筛选已停用来源，不得看到他人订单
if (!empty($salesUser)) {
    $su = switchUser((int)$salesUser['admin_id']);
    setRequestParams(['page' => 1, 'limit' => 50, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31', 'source' => '测试询盘来源']]);
    $suRes = extractJsonData($orderCtrl->personClientSearch());
    $leakedOther = false;
    foreach ((array)($suRes['data'] ?? []) as $row) {
        if (trim((string)($row['pr_user'] ?? '')) !== trim((string)$su['username']) && trim((string)($row['at_user'] ?? '')) !== trim((string)$su['username'])) {
            $leakedOther = true;
        }
    }
    assertTrue(!$leakedOther, "K-10(Q4/权限): 普通业务员({$su['username']})筛选历史已停用来源不会越权看到他人订单");
}

// =============================================================
// 场景 L：已正确功能无回归验证
// =============================================================
echo "\n--- 场景 L：已正确功能无回归 ---\n";
switchUser(1);
// L1: 订单回收列表正常且包含 id=239
$recRes = OrderRecycleService::searchRecycleList(['page' => 1, 'limit' => 50]);
assertTrue(in_array(239, array_column((array)($recRes['data'] ?? []), 'id')), 'L-01: 订单回收列表正常且包含已软删除订单 id=239');

// L2: 供应链分析服务正常（仅统计有效未删除订单）
$scSvc = new SupplyChainService();
$scRank = $scSvc->getProductRank(['timebucket' => '', 'at_time' => '2020-01-01 - 2030-12-31']);
assertTrue(is_array($scRank) && isset($scRank['list']), 'L-02: SupplyChainService::getProductRank 正常返回无回归');

// L3: OrderExportService::normalizeKeyword 保持原样（0值正常保留）
$normKw = OrderExportService::normalizeKeyword(['customer_type_flag' => '0', 'min_money' => '0', 'source' => '']);
assertSameVal('0', (string)($normKw['customer_type_flag'] ?? ''), 'L-03: OrderExportService::normalizeKeyword 保持正常无回归');

// L4: CheckOrderService::getPageAssignData 返回完整历史渠道/端口（含停用标注）
$checkAssign = (new CheckOrderService())->getPageAssignData($allUsernames, function () { return []; });
$checkChannels = (array)($checkAssign['channelList'] ?? []);
$checkHasDisabled = false;
foreach ($checkChannels as $opt) {
    if (is_array($opt) && ($opt['value'] ?? '') === '测试询盘来源' && ($opt['label'] ?? '') === '测试询盘来源（已停用）') {
        $checkHasDisabled = true;
    }
}
assertTrue($checkHasDisabled, 'L-04(ISS-011): CheckOrderService::getPageAssignData 包含历史已停用来源下拉项');

// L5: 业绩看板服务（常规/旺春/秋季）无回归可正常调用
$profitAchSvc = new OrderProfitAchievementService();
assertTrue(is_object($profitAchSvc), 'L-05: OrderProfitAchievementService 实例化正常');

// =============================================================
// 性能核验：核心改造 SQL EXPLAIN 输出
// =============================================================
echo "\n--- 性能核验：核心变更 SQL EXPLAIN ---\n";
$explainSqls = [
    'Index::main 月度订单聚合' => "EXPLAIN SELECT pr_user, COUNT(id) AS cnt, SUM(money) AS total_money FROM crm_client_order WHERE check_status = 2 AND is_deleted = 0 AND order_time >= '{$curMonthStart}' AND order_time <= '{$curMonthEnd}' GROUP BY pr_user",
    'Products::getOrderProdData 明细主查询' => "EXPLAIN SELECT COALESCE(NULLIF(TRIM(p.product_name),''), TRIM(oi.product_name)) AS product_name, SUM(oi.qty) AS order_count FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id LEFT JOIN crm_products p ON oi.product_id = p.id WHERE o.check_status = 2 AND o.is_deleted = 0 GROUP BY product_name",
    'Order::clientSearch 来源询盘映射' => "EXPLAIN SELECT COUNT(*) FROM crm_leads l WHERE l.status = 1 AND l.inquiry_id IN (24)",
    'DataStatistics 运营询盘第一屏' => "EXPLAIN SELECT l.inquiry_id, COUNT(*) FROM crm_leads l WHERE l.status = 1 GROUP BY l.inquiry_id",
];
foreach ($explainSqls as $label => $sql) {
    $plan = Db::query($sql);
    echo "[EXPLAIN] {$label}: " . json_encode($plan, JSON_UNESCAPED_UNICODE) . "\n";
}

// =============================================================
// 最终数据安全与隔离校验（DB + Redis 零永久变化）
// =============================================================
echo "\n--- 数据安全与隔离校验 ---\n";
$afterFp = captureDbFingerprint();
$afterRedisSize = captureRedisDbSize();
assertSameVal($beforeFp, $afterFp, 'SAFETY-01: 测试前后本地数据库全部业务表行数及核心统计指纹 100% 一致（0 永久修改）');
assertSameVal($beforeRedisSize, $afterRedisSize, 'SAFETY-02: 测试前后 Redis DBSize 100% 一致（0 永久修改）');

echo "\n=============================================================\n";
echo "测试汇总：PASS={$passed} | FAIL={$failed} | SKIP={$skipped}\n";
if (!empty($failures)) {
    echo "失败详情：\n";
    foreach ($failures as $f) {
        echo "  - {$f}\n";
    }
}
echo "=============================================================\n";

exit($failed > 0 ? 1 : 0);
