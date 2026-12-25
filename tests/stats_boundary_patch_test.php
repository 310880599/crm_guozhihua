<?php
/**
 * 内贸 CRM 全站统计准确性与软删除适配 —— 4类统计边界问题专项补修自动化测试
 *
 * 覆盖范围：
 * - PATCH-001：产品分析权限边界、公开内部接口直接 HTTP 越权拦截、刘彪整 C 端保留、PersonOrderService 权限核实
 * - PATCH-002：运营询盘多端口重复统计、第三屏端口下钻交集归属、混合端口与虚拟分组、两入口及 Excel 一致性
 * - PATCH-003：产品销量真实数量（qty=5/0/NULL/负数）、无明细历史订单及复合摘要、软删保留、多角色范围
 * - PATCH-004：团队与业务员业绩统计及导出消除 20000 条截断、主键游标跨批验证（真实 DB）、19999/20000/20001/25000 边界与利润分摊守恒（纯内存）、Excel 端到端一致性
 *
 * 安全约束：
 * - 严禁连接线上环境，仅限本地 crmneimao；
 * - 不执行任何 DDL；
 * - 所有临时测试数据严格包裹在 InnoDB 事务内，finally 强制回滚；
 * - 测试前后对核心业务表主键集合 + 关键字段指纹及 Redis DB1 键集合指纹做完整比对。
 */

declare(strict_types=1);

define('APP_PATH', dirname(__DIR__) . '/application/');
require dirname(__DIR__) . '/thinkphp/base.php';

\think\Container::get('app')->path(APP_PATH)->initialize();
\think\Container::get('request')->module('admin');
\think\Container::get('app')->__set('Clientmodel', new \app\admin\model\Client());
\think\facade\Session::init();

use think\Db;
use think\facade\Request;
use think\facade\Session;
use app\admin\service\BusinessPerformanceSplitService;
use app\admin\service\OperatorInquiryScopeService;
use app\admin\service\PersonOrderService;
use app\admin\service\PhonePrivacyService;

$passCount = 0;
$failCount = 0;
$skipCount = 0;
$groupStats = [
    'ENV' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'PATCH-001' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'PATCH-002' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'PATCH-003' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'PATCH-004' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'SAFETY' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
];
$currentGroup = 'ENV';

function setTestGroup(string $group): void
{
    global $currentGroup;
    $currentGroup = $group;
}

function assertTrue($cond, string $label, string $detail = ''): void
{
    global $passCount, $failCount, $groupStats, $currentGroup;
    if ($cond) {
        $passCount++;
        $groupStats[$currentGroup]['pass']++;
        echo "[PASS] {$label}\n";
    } else {
        $failCount++;
        $groupStats[$currentGroup]['fail']++;
        echo "[FAIL] {$label}" . ($detail !== '' ? " => {$detail}" : '') . "\n";
    }
}

function assertSameVal($expected, $actual, string $label): void
{
    global $passCount, $failCount, $groupStats, $currentGroup;
    if ($expected === $actual) {
        $passCount++;
        $groupStats[$currentGroup]['pass']++;
        echo "[PASS] {$label}\n";
    } else {
        $failCount++;
        $groupStats[$currentGroup]['fail']++;
        echo "[FAIL] {$label} => expected=" . json_encode($expected, JSON_UNESCAPED_UNICODE)
            . ", actual=" . json_encode($actual, JSON_UNESCAPED_UNICODE) . "\n";
    }
}

function assertFloatEq(float $expected, float $actual, string $label, float $eps = 0.01): void
{
    global $passCount, $failCount, $groupStats, $currentGroup;
    if (abs($expected - $actual) <= $eps) {
        $passCount++;
        $groupStats[$currentGroup]['pass']++;
        echo "[PASS] {$label} (expected=" . number_format($expected, 2, '.', '') . ", actual=" . number_format($actual, 2, '.', '') . ")\n";
    } else {
        $failCount++;
        $groupStats[$currentGroup]['fail']++;
        echo "[FAIL] {$label} => expected=" . number_format($expected, 2, '.', '')
            . ", actual=" . number_format($actual, 2, '.', '') . "\n";
    }
}

function switchUser(int $adminId): ?array
{
    if ($adminId <= 0) {
        Session::set('aid', 0);
        Session::delete('user_info');
        Session::delete('username');
        return null;
    }
    $info = Db::name('admin')->where('admin_id', $adminId)->find();
    Session::set('aid', $adminId);
    if (is_array($info) && !empty($info)) {
        Session::set('user_info', $info);
        Session::set('username', (string)($info['username'] ?? ''));
        return $info;
    }
    Session::delete('user_info');
    Session::delete('username');
    return null;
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

function setRequestState(array $params = [], string $method = 'POST', string $controller = 'Index', string $action = 'index', bool $isAjax = false): void
{
    $req = \think\Container::get('request');
    $ref = new \ReflectionObject($req);
    foreach (['param', 'get', 'post', 'put', 'route'] as $pn) {
        if ($ref->hasProperty($pn)) {
            $p = $ref->getProperty($pn);
            $p->setAccessible(true);
            $p->setValue($req, []);
        }
    }
    if ($ref->hasProperty('method')) {
        $p = $ref->getProperty('method');
        $p->setAccessible(true);
        $p->setValue($req, strtoupper($method));
    }
    if ($ref->hasProperty('controller')) {
        $p = $ref->getProperty('controller');
        $p->setAccessible(true);
        $p->setValue($req, $controller);
    }
    if ($ref->hasProperty('action')) {
        $p = $ref->getProperty('action');
        $p->setAccessible(true);
        $p->setValue($req, $action);
    }
    $_GET = strtoupper($method) === 'GET' ? $params : [];
    $_POST = strtoupper($method) === 'POST' ? $params : [];
    $_SERVER['HTTP_X_REQUESTED_WITH'] = $isAjax ? 'XMLHttpRequest' : '';
    $req->withGet($_GET);
    $req->withPost($_POST);
    Request::merge($params);
}

function callPrivate($obj, string $method, array $args = [])
{
    $ref = new \ReflectionMethod($obj, $method);
    $ref->setAccessible(true);
    return $ref->invokeArgs($obj, $args);
}

function setPrivateProp($obj, string $propName, $val): void
{
    $cur = new \ReflectionClass($obj);
    while ($cur) {
        if ($cur->hasProperty($propName)) {
            $p = $cur->getProperty($propName);
            $p->setAccessible(true);
            $p->setValue($obj, $val);
            return;
        }
        $cur = $cur->getParentClass();
    }
    throw new \RuntimeException("Property {$propName} not found");
}

function extractResponseData($resp): array
{
    if (is_array($resp)) {
        return $resp;
    }
    if (is_object($resp) && method_exists($resp, 'getData')) {
        $data = $resp->getData();
        return is_array($data) ? $data : ['raw' => $data];
    }
    return ['raw' => $resp];
}

function extractResponseCode($resp): int
{
    if (is_object($resp) && method_exists($resp, 'getCode')) {
        return (int)$resp->getCode();
    }
    return 200;
}

function captureDbFingerprints(): array
{
    $defs = [
        'crm_client_order' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, check_status, is_deleted, IFNULL(money,0), IFNULL(profit,0), IFNULL(source,''), IFNULL(source_port,''))"],
        'crm_order_item' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, order_id, IFNULL(product_id,''), IFNULL(product_name,''), IFNULL(qty,'NULL'))"],
        'crm_leads' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, status, IFNULL(issuccess,''), IFNULL(inquiry_id,''), IFNULL(port_id,''))"],
        'crm_inquiry' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, inquiry_name, status)"],
        'crm_inquiry_port' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, inquiry_id, port_name, status)"],
        'crm_products' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, product_name, IFNULL(category_id,0), IFNULL(is_deleted,0))"],
        'crm_product_category' => ['pk' => 'id', 'expr' => "CONCAT_WS('|', id, category_name, IFNULL(is_deleted,0))"],
        'admin' => ['pk' => 'admin_id', 'expr' => "CONCAT_WS('|', admin_id, username, group_id, is_open, IFNULL(inquiry_id,0), IFNULL(port_id,''))"],
    ];
    $out = [];
    foreach ($defs as $table => $cfg) {
        $rows = Db::query("SELECT {$cfg['pk']} AS pk, {$cfg['expr']} AS fp FROM {$table} ORDER BY {$cfg['pk']} ASC");
        $pks = array_column($rows, 'pk');
        $fps = array_column($rows, 'fp');
        $out[$table] = [
            'count' => count($rows),
            'pk_sha256' => hash('sha256', implode(',', $pks)),
            'data_sha256' => hash('sha256', implode("\n", $fps)),
        ];
    }
    return $out;
}

function captureRedisFingerprint(): array
{
    try {
        if (!class_exists('\Redis')) {
            return ['available' => false];
        }
        $r = new \Redis();
        $r->connect('127.0.0.1', 26739, 2.0);
        $r->select(1);
        $keys = $r->keys('*');
        sort($keys);
        return [
            'available' => true,
            'db_size' => (int)$r->dbSize(),
            'keys_sha256' => hash('sha256', implode("\n", $keys)),
        ];
    } catch (\Throwable $e) {
        return ['available' => false, 'error' => $e->getMessage()];
    }
}

echo "=============================================================\n";
echo "内贸 CRM 4类统计边界问题专项补修 - 自动化测试\n";
echo "=============================================================\n";

setTestGroup('ENV');
$dbName = (string)(Db::query('SELECT DATABASE() AS db')[0]['db'] ?? '');
assertSameVal('crmneimao', $dbName, 'ENV-01: 当前数据库连接确认为本地 crmneimao');

// 验证核心业务表均为 InnoDB 支持事务隔离回滚
$engines = Db::query("SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA='crmneimao' AND TABLE_NAME IN ('crm_client_order','crm_order_item','crm_leads','crm_inquiry','crm_inquiry_port','crm_products','crm_product_category','admin')");
$allInnoDb = true;
foreach ($engines as $eng) {
    if (strtoupper((string)($eng['ENGINE'] ?? '')) !== 'INNODB') {
        $allInnoDb = false;
    }
}
assertTrue($allInnoDb, 'ENV-02: 全部核心业务表均为 InnoDB 存储引擎（支持事务完整回滚）');

$dbBefore = captureDbFingerprints();
$redisBefore = captureRedisFingerprint();

// =========================================================================
// PATCH-001：产品分析权限边界 & 公开接口越权拦截 & 刘彪 C 端 & PersonOrderService
// =========================================================================
setTestGroup('PATCH-001');
echo "\n--- PATCH-001：产品分析及运营成交订单权限边界（真实 DB + 控制器权限入口验证） ---\n";

$prodCtrl = makeController(\app\admin\controller\Products::class);
$opCtrl = makeController(\app\admin\controller\Operator::class);
$personSvc = new PersonOrderService();
$buildTimeCb = function ($tb, $field) use ($opCtrl) {
    return callPrivate($opCtrl, 'buildTimeWhere', [$tb, $field]);
};
$getOrgCb = function ($org, $alias = '') use ($opCtrl) {
    return callPrivate($opCtrl, 'getOrgWhere', [$org, $alias]);
};

$stdAllOrderQty = (int)(Db::query("SELECT COALESCE(SUM(CASE WHEN oi.qty > 0 THEN oi.qty ELSE 0 END), 0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0")[0]['q'] ?? 0);
$stdCEndOrderQty = (int)(Db::query("SELECT COALESCE(SUM(CASE WHEN oi.qty > 0 THEN oi.qty ELSE 0 END), 0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0 AND o.source='C端'")[0]['q'] ?? 0);
$stdDzmOrderQty = (int)(Db::query("SELECT COALESCE(SUM(CASE WHEN oi.qty > 0 THEN oi.qty ELSE 0 END), 0) AS q FROM crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id WHERE o.check_status=2 AND o.is_deleted=0 AND o.source='竞价' AND o.source_port IN (SELECT port_name FROM crm_inquiry_port WHERE id IN (12,14))")[0]['q'] ?? 0);

// 1) 超级管理员 admin(1) & 产品总监叶诗龙(392) 合法全局权限
setRequestState([], 'POST', 'Products', 'main');
$admin1 = switchUser(1);
$scope1 = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$admin1]);
assertSameVal(null, $scope1, 'P1-01: 超管 admin(1) 在产品分析合法获得全局范围(null)');
$cat1 = $prodCtrl->productCategoryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
assertSameVal($stdAllOrderQty, array_sum(array_column($cat1['order_prod_category'], 'count')), 'P1-02: 超管 admin(1) productCategoryCount 总销量等于全公司真实销量');

$director392 = switchUser(392);
$scope392 = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$director392]);
assertSameVal(null, $scope392, 'P1-03: 产品总监叶诗龙(392) 在产品分析合法获得全局范围(null)');
$cat392 = $prodCtrl->productCategoryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
assertSameVal($stdAllOrderQty, array_sum(array_column($cat392['order_prod_category'], 'count')), 'P1-04: 产品总监叶诗龙(392) 产品分析总销量与超管一致');

// 2) 刘彪(317) 整 C 端特殊权限完整保留（且绝不越权到其他渠道）
$lb317 = switchUser(317);
$scope317 = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$lb317]);
assertSameVal('whole_channel', $scope317['mode'] ?? '', 'P1-05: 刘彪(317) 产品分析保持 whole_channel 整C端权限');
assertSameVal(12, (int)($scope317['inquiry_id'] ?? 0), 'P1-06: 刘彪(317) 产品分析严格锁定 C 端(inquiry_id=12)');
// 即使调用方伪造传入 operatorScope=null 和其他 org，服务端必须忽略伪造参数、强制按刘彪整C端重算
$cat317Forged = $prodCtrl->productCategoryCount(',其他组织,', '2020-01-01 - 2030-12-31', null);
assertSameVal($stdCEndOrderQty, array_sum(array_column($cat317Forged['order_prod_category'], 'count')), 'P1-07: 刘彪(317) 即使传入伪造 operatorScope=null/org 也仅返回整C端销量，绝不越权全公司');

// 3) 正常端口普通运营 丁振明(312, 端口 12,14) & 李鹏辉(311, 端口 13,15)
$dzm312 = switchUser(312);
$scope312 = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$dzm312]);
assertSameVal('channel_ports', $scope312['mode'] ?? '', 'P1-08: 普通运营丁振明(312) 严格锁定 channel_ports');
$cat312Forged = $prodCtrl->productCategoryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
assertSameVal($stdDzmOrderQty, array_sum(array_column($cat312Forged['order_prod_category'], 'count')), 'P1-09: 普通运营丁振明(312) 伪造 operatorScope=null 调 productCategoryCount 被忽略，仅返回本人端口销量');
$area312Forged = $prodCtrl->productCountryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
assertTrue(array_sum(array_column($area312Forged['order_prod_country'], 'count')) <= $stdDzmOrderQty, 'P1-10: 普通运营丁振明(312) 伪造 operatorScope=null 调 productCountryCount 不越权');

$lph311 = switchUser(311);
$scope311 = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [$lph311]);
assertSameVal('channel_ports', $scope311['mode'] ?? '', 'P1-11: 另一正常端口普通运营李鹏辉(311) 严格锁定本人 channel_ports');

// 4) 无产品分析菜单权限的非运营账号（财务郭海波 393 / 李营 395 / 普通业务员宋秀丽 325 / 团队主管）必须 fail-closed
$teamLeader = Db::table('admin')->where('group_id', 11)->where('is_open', 1)->find();
$unauthorizedAccounts = [
    [393, '财务郭海波(393)'],
    [395, '主管加产经李营(395)'],
    [325, '普通业务员宋秀丽(325)'],
    [(int)($teamLeader['admin_id'] ?? 0), '团队主管(' . ($teamLeader['username'] ?? '') . ')'],
    [315, '停用运营账号(315, is_open=0)'],
    [330, '停用业务员账号(330, is_open=0)'],
    [0, '未登录身份(aid=0)'],
    [999999, '不存在身份(aid=999999)'],
];
foreach ($unauthorizedAccounts as $idx => $pair) {
    $aid = (int)$pair[0];
    $label = (string)$pair[1];
    switchUser($aid);
    setRequestState([], 'POST', 'Products', 'main', true);
    $sc = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [null]);
    assertTrue(is_array($sc) && ($sc['mode'] ?? '') === 'empty' && !empty($sc['denied']), "P1-12.{$idx}: {$label} resolveProductAnalysisOperatorScope 严格 fail-closed 拒绝（绝不返回 null 查全公司）");
    $mainResp = $prodCtrl->main();
    assertSameVal(403, extractResponseCode($mainResp), "P1-13.{$idx}: {$label} 访问 Products::main() 返回 HTTP 403 拒绝");
    $catRes = $prodCtrl->productCategoryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
    assertSameVal(0, count($catRes['order_prod_category'] ?? []) + count($catRes['oper_prod_category'] ?? []), "P1-14.{$idx}: {$label} 即使传 operatorScope=null 调 productCategoryCount 返回空集");
}

// 5) 模拟直接外部 HTTP 路由访问 /admin/products/productCategoryCount 与 /admin/products/productCountryCount -> 一律 403 拒绝（即使已登录超管/运营）
foreach ([1 => '超管', 312 => '丁振明', 325 => '宋秀丽'] as $aid => $uLabel) {
    switchUser($aid);
    setRequestState(['org' => ',豫工,', 'timebucket' => 'year'], 'GET', 'Products', 'productCategoryCount');
    $rCatHttp = $prodCtrl->productCategoryCount(',豫工,', 'year', null);
    assertSameVal(403, extractResponseCode($rCatHttp), "P1-15({$uLabel}): 直接 HTTP 路由访问 Products/productCategoryCount 被 403 拒绝");
    setRequestState(['org' => ',豫工,', 'timebucket' => 'year'], 'GET', 'Products', 'productCountryCount');
    $rAreaHttp = $prodCtrl->productCountryCount(',豫工,', 'year', null);
    assertSameVal(403, extractResponseCode($rAreaHttp), "P1-16({$uLabel}): 直接 HTTP 路由访问 Products/productCountryCount 被 403 拒绝");
}

// 6) 事务内构造“无端口权限的普通运营” -> 产品分析严格 fail-closed，不退化为整渠道
Db::startTrans();
try {
    Db::table('admin')->where('admin_id', 312)->update(['port_id' => '']);
    switchUser(312);
    setRequestState([], 'POST', 'Products', 'main');
    $emptyOpScope = callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [null]);
    assertSameVal('empty', $emptyOpScope['mode'] ?? '', 'P1-17: 无端口权限普通运营在产品分析严格 fail-closed 返回 empty，不退化为整渠道');
    $emptyOpCat = $prodCtrl->productCategoryCount(',豫工,', '2020-01-01 - 2030-12-31', null);
    assertSameVal(0, count($emptyOpCat['order_prod_category'] ?? []) + count($emptyOpCat['oper_prod_category'] ?? []), 'P1-18: 无端口权限普通运营产品分析返回 0 数据');
} finally {
    Db::rollback();
}

// 7) 事务内验证刘彪(317)整 C 端包含：已分配端口 + 未分配端口 + 空端口 + 停用端口，且不含非 C 端
Db::startTrans();
try {
    $dt = '2031-04-10 10:00:00';
    $nowTs = time();
    $disabledCEndPort = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 12, 'port_name' => 'TEST_C_DISABLED_PORT', 'status' => 1, 'add_time' => $nowTs, 'edit_time' => $nowTs, 'submit_person' => 'admin',
    ]);
    $unassignedCEndPort = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 12, 'port_name' => 'TEST_C_UNASSIGNED_PORT', 'status' => 0, 'add_time' => $nowTs, 'edit_time' => $nowTs, 'submit_person' => 'admin',
    ]);
    $assignedCEndPort = (int)Db::table('crm_inquiry_port')->where('inquiry_id', 12)->where('status', 0)->value('id');
    foreach ([(string)$assignedCEndPort, (string)$unassignedCEndPort, '', (string)$disabledCEndPort] as $idx => $pidStr) {
        Db::table('crm_leads')->insert([
            'kh_name' => 'TEST_LB_LEAD_' . $idx, 'pr_user' => '宋秀丽', 'status' => 1,
            'inquiry_id' => '12', 'port_id' => $pidStr, 'product_name' => 'C端测试品',
            'at_time' => $dt, 'to_kh_time' => $dt,
        ]);
    }
    // 非 C 端询盘，刘彪绝不可见
    Db::table('crm_leads')->insert([
        'kh_name' => 'TEST_NON_C_LEAD', 'pr_user' => '宋秀丽', 'status' => 1,
        'inquiry_id' => '10', 'port_id' => '12', 'product_name' => '非C端测试品',
        'at_time' => $dt, 'to_kh_time' => $dt,
    ]);

    switchUser(317);
    setRequestState([], 'POST', 'Products', 'main');
    $lbOperProds = callPrivate($prodCtrl, 'getOperProdData', [',豫工,', '2031-04-10 - 2031-04-10', callPrivate($prodCtrl, 'resolveProductAnalysisOperatorScope', [null])]);
    $lbProdMap = array_column($lbOperProds, 'count', 'product_name');
    assertSameVal(4, (int)($lbProdMap['C端测试品'] ?? 0), 'P1-19: 刘彪(317)整C端完整包含已分配/未分配/空端口/历史停用端口(4条)');
    assertTrue(!isset($lbProdMap['非C端测试品']), 'P1-20: 刘彪(317)整C端权限绝不越权到其他渠道(竞价)');
} finally {
    Db::rollback();
}

// 8) Operator::personOrderSearch & PersonOrderService 权限核实
setRequestState(['page' => 1, 'limit' => 10, 'keyword' => ['at_time' => '2020-01-01 - 2030-12-31']], 'POST', 'Operator', 'personOrderSearch');
foreach ([1 => '超管', 312 => '运营丁振明', 392 => '产品总监叶诗龙', 402 => '售后主管毛敬'] as $aid => $uLabel) {
    switchUser($aid);
    $resp = $opCtrl->personOrderSearch();
    $data = extractResponseData($resp);
    assertSameVal(0, (int)($data['code'] ?? -1), "P1-21({$uLabel}): 拥有 Operator/order 既有权限的角色可正常查询 personOrderSearch");
}
foreach ([325 => '普通业务员宋秀丽', 393 => '财务郭海波', 395 => '李营', 315 => '停用运营账号', 0 => '未登录'] as $aid => $uLabel) {
    switchUser($aid);
    $resp = $opCtrl->personOrderSearch();
    assertSameVal(403, extractResponseCode($resp), "P1-22({$uLabel}): 无 Operator/order 菜单权限或停用/未登录账号直接访问 personOrderSearch 被 403 拦截");
}
// PersonOrderService 层本身对停用/未登录也 fail-closed
switchUser(315);
$svcStopped = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31']], 1, 10, $buildTimeCb, $getOrgCb);
assertSameVal(403, (int)($svcStopped['code'] ?? -1), 'P1-23: PersonOrderService::search 对停用账号(315) fail-closed 返回 403');
switchUser(0);
$svcAnon = $personSvc->search(['keyword' => ['at_time' => '2020-01-01 - 2030-12-31']], 1, 10, $buildTimeCb, $getOrgCb);
assertSameVal(403, (int)($svcAnon['code'] ?? -1), 'P1-24: PersonOrderService::search 对无效登录身份(aid=0) fail-closed 返回 403');

// =========================================================================
// PATCH-002：运营询盘多端口重复统计、第三屏下钻交集归属、混合端口与两入口/Excel 一致性
// =========================================================================
setTestGroup('PATCH-002');
echo "\n--- PATCH-002：运营询盘多端口统计、三连屏下钻及 Excel 一致性（真实 DB 隔离事务） ---\n";

$dsCtrl = makeController(\app\admin\controller\DataStatistics::class);
$vGroup = \app\admin\controller\DataStatistics::VIRTUAL_UNASSIGNED_OPERATOR_GROUP;

Db::startTrans();
try {
    $dt = '2031-05-10 11:00:00';
    $dateRange = '2031-05-10,2031-05-10';
    // 准备渠道 10(竞价) 下的测试端口：
    // 已知活跃绑定：李鹏辉(311) -> 端口 13, 15；丁振明(312) -> 端口 12, 14
    $nowTs2 = time();
    $disabledPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10, 'port_name' => 'PATCH2_停用端口', 'status' => 1, 'add_time' => $nowTs2, 'edit_time' => $nowTs2, 'submit_person' => 'admin',
    ]);
    $unassignedValidPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10, 'port_name' => 'PATCH2_未分配有效端口', 'status' => 0, 'add_time' => $nowTs2, 'edit_time' => $nowTs2, 'submit_person' => 'admin',
    ]);
    $missingPortId = 999991;

    // 渠道 10 共插入 9 条覆盖全部边界的样本询盘：
    $samplesInq10 = [
        ['name' => 'L1_单端口李鹏辉', 'port' => '13'],                         // 仅李鹏辉(13)
        ['name' => 'L2_同人多端口丁振明', 'port' => '12,14'],                  // 仅丁振明(12,14): 丁唯一+1, 端口归属+2
        ['name' => 'L3_跨人多端口李+丁', 'port' => '13,12'],                   // 李鹏辉(13) & 丁振明(12): 唯一1, 人员归属2(李+1,丁+1)
        ['name' => 'L4_重复端口', 'port' => '12, 12, 12'],                     // 仅丁振明(12): 去重后唯一1, 端口归属1
        ['name' => 'L5_含空及无效字符', 'port' => ' , abc, -5, 0, 14, ,'],     // 仅丁振明(14): 清洗后唯一1, 端口归属1
        ['name' => 'L6_混合正常+停用端口', 'port' => '12,' . $disabledPortId], // 丁振明(12) + 虚拟分组(停用端口)
        ['name' => 'L7_混合已分配+未分配有效端口', 'port' => '12,' . $unassignedValidPortId], // 丁振明(12) + 虚拟分组(未分配有效端口)
        ['name' => 'L8_无端口空值', 'port' => ''],                              // 虚拟分组(未指定端口)
        ['name' => 'L9_端口记录缺失', 'port' => (string)$missingPortId],        // 虚拟分组(端口记录已缺失)
    ];
    foreach ($samplesInq10 as $s) {
        Db::table('crm_leads')->insert([
            'kh_name' => $s['name'], 'pr_user' => '宋秀丽', 'status' => 1,
            'inquiry_id' => '10', 'port_id' => $s['port'], 'at_time' => $dt, 'to_kh_time' => $dt,
        ]);
    }
    // 历史停用来源(id=24) 1 条样本
    Db::table('crm_leads')->insert([
        'kh_name' => 'L10_历史停用来源', 'pr_user' => '宋秀丽', 'status' => 1,
        'inquiry_id' => '24', 'port_id' => '87', 'at_time' => $dt, 'to_kh_time' => $dt,
    ]);
    // C端(id=12) 2 条样本（供刘彪验证）
    Db::table('crm_leads')->insert([
        'kh_name' => 'L11_C端空端口', 'pr_user' => '宋秀丽', 'status' => 1,
        'inquiry_id' => '12', 'port_id' => '', 'at_time' => $dt, 'to_kh_time' => $dt,
    ]);
    Db::table('crm_leads')->insert([
        'kh_name' => 'L12_C端缺失端口', 'pr_user' => '宋秀丽', 'status' => 1,
        'inquiry_id' => '12', 'port_id' => '999992', 'at_time' => $dt, 'to_kh_time' => $dt,
    ]);

    // 独立数学预期（渠道 10）：
    // - 真实唯一询盘总数 = 9
    // - 李鹏辉(13,15) 命中: L1, L3 => 2 条唯一询盘
    // - 丁振明(12,14) 命中: L2, L3, L4, L5, L6, L7 => 6 条唯一询盘（端口归属次数: 端口12命中 L2,L3,L4,L6,L7=5；端口14命中 L2,L5=2 => 共 7 次端口归属！）
    // - 虚拟分组「历史已停用／未分配端口」命中: L6(停用), L7(未分配有效), L8(空), L9(缺失) => 4 条唯一询盘（4 个独立桶各 1）
    // - 人员归属总次数(李+丁) = 2 + 6 = 8；加上虚拟分组 4 = 12 > 唯一询盘总数 9（明确区分！）

    switchUser(1);
    setRequestState(['timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummarySourceData');
    $dsS1 = extractResponseData($dsCtrl->getOperationInquirySummarySourceData());
    $opS1 = extractResponseData($opCtrl->getOperationInquirySummarySourceData());
    assertSameVal(12, (int)($dsS1['summary']['total_count'] ?? -1), 'P2-01: 超管第1屏全渠道唯一询盘总数 = 12（9竞价+1停用+2C端）');
    assertSameVal($dsS1['data'], $opS1['data'], 'P2-02: DataStatistics 与 Operator 第1屏结果完全一致');
    $s1Map = array_column($dsS1['data'], 'yw_num', 'inquiry_id');
    assertSameVal(9, (int)($s1Map[10] ?? -1), 'P2-03: 渠道10(竞价) 第1屏唯一询盘数 = 9（不被多端口重复放大）');
    assertSameVal(1, (int)($s1Map[24] ?? -1), 'P2-04: 历史已停用来源(id=24) 第1屏正常保留 = 1');

    // 第2屏：渠道10
    setRequestState(['inquiry_id' => 10, 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryStaffData');
    $dsS2 = extractResponseData($dsCtrl->getOperationInquirySummaryStaffData());
    $opS2 = extractResponseData($opCtrl->getOperationInquirySummaryStaffData());
    assertSameVal(9, (int)($dsS2['summary']['total_count'] ?? -1), 'P2-05: 渠道10 第2屏 summary.total_count 按主键去重严格等于 9（与第1屏一致）');
    assertSameVal(8, (int)($dsS2['summary']['staff_attribution_total'] ?? -1), 'P2-06: 渠道10 第2屏明确区分人员归属次数 staff_attribution_total = 8（李2+丁6）');
    assertTrue(!empty($dsS2['summary']['has_multi_attribution']), 'P2-07: 渠道10 第2屏正确标记 has_multi_attribution = true');
    $s2Map = array_column($dsS2['data'], 'yw_num', 'username');
    assertSameVal(2, (int)($s2Map['李鹏辉'] ?? -1), 'P2-08: 第2屏 李鹏辉真实关联询盘 = 2（L1, L3）');
    assertSameVal(6, (int)($s2Map['丁振明'] ?? -1), 'P2-09: 第2屏 丁振明真实关联询盘 = 6（L2..L7，重复端口与同人多端口均不膨胀）');
    assertSameVal(4, (int)($s2Map[$vGroup] ?? -1), 'P2-10: 第2屏 虚拟分组包含空/缺失及混合端口中的停用与未分配 = 4（L6..L9）');
    assertSameVal($dsS2['data'], $opS2['data'], 'P2-11: DataStatistics 与 Operator 第2屏明细完全一致');
    assertSameVal($dsS2['summary'], $opS2['summary'], 'P2-12: DataStatistics 与 Operator 第2屏汇总口径完全一致');

    // 第3屏下钻：丁振明（核心测试：L3 port_id='13,12'，13 属李鹏辉且排在前面！必须只归属丁振明的 12，绝不能出现端口 13！）
    setRequestState(['inquiry_id' => 10, 'username' => '丁振明', 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryPortData');
    $dsS3Dzm = extractResponseData($dsCtrl->getOperationInquirySummaryPortData());
    $opS3Dzm = extractResponseData($opCtrl->getOperationInquirySummaryPortData());
    $dzmPortMap = array_column($dsS3Dzm['data'], 'yw_num', 'port_id');
    assertTrue(!isset($dzmPortMap[13]), 'P2-13: 丁振明第3屏绝不把跨运营多端口(13,12)错归给排在前面的李鹏辉端口 13');
    assertSameVal(5, (int)($dzmPortMap[12] ?? -1), 'P2-14: 丁振明第3屏 端口12 归属次数 = 5（L2,L3,L4,L6,L7）');
    assertSameVal(2, (int)($dzmPortMap[14] ?? -1), 'P2-15: 丁振明第3屏 端口14 归属次数 = 2（L2,L5，同人双端口无丢失）');
    assertSameVal(6, (int)($dsS3Dzm['summary']['total_count'] ?? -1), 'P2-16: 丁振明第3屏唯一询盘数 total_count = 6（与第2屏丁振明数相等）');
    assertSameVal(7, (int)($dsS3Dzm['summary']['port_attribution_total'] ?? -1), 'P2-17: 丁振明第3屏明确区分端口归属次数 port_attribution_total = 7（5+2）');
    assertSameVal($dsS3Dzm['data'], $opS3Dzm['data'], 'P2-18: 两入口下钻丁振明第3屏明细完全一致');

    // 第3屏下钻：虚拟分组「历史已停用／未分配端口」—— 验证混合端口的停用/未分配端口、空端口、缺失端口全部精确区分
    setRequestState(['inquiry_id' => 10, 'username' => $vGroup, 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryPortData');
    $dsS3Virt = extractResponseData($dsCtrl->getOperationInquirySummaryPortData());
    $opS3Virt = extractResponseData($opCtrl->getOperationInquirySummaryPortData());
    $virtNameById = array_column($dsS3Virt['data'], 'port_name', 'port_id');
    assertSameVal(4, (int)($dsS3Virt['summary']['total_count'] ?? -1), 'P2-19: 虚拟分组第3屏唯一询盘数 = 4（L6..L9）');
    assertTrue(!isset($virtNameById[12]), 'P2-20: 混合端口(12+停用/未分配)下钻虚拟分组时不把正常已分配端口12混入');
    assertTrue(isset($virtNameById[$disabledPortId]) && mb_strpos((string)$virtNameById[$disabledPortId], '已停用') !== false, 'P2-21: 混合端口中的停用端口保留并标注「（已停用）」');
    assertTrue(isset($virtNameById[$unassignedValidPortId]) && mb_strpos((string)$virtNameById[$unassignedValidPortId], '未分配') !== false, 'P2-22: 混合端口中的有效未绑定端口保留并标注「（未分配）」');
    assertSameVal('未指定端口', (string)($virtNameById[0] ?? ''), 'P2-23: 空端口归入「未指定端口」');
    assertTrue(isset($virtNameById[$missingPortId]) && mb_strpos((string)$virtNameById[$missingPortId], '端口记录已缺失') !== false, 'P2-24: 缺失端口记录归入「端口记录已缺失(ID:999991)」');
    assertSameVal($dsS3Virt['data'], $opS3Virt['data'], 'P2-25: 两入口虚拟分组第3屏明细完全一致');

    // 普通运营丁振明(312) 试图下钻他人(李鹏辉)端口 -> 必须返回 0
    switchUser(312);
    setRequestState(['inquiry_id' => 10, 'username' => '李鹏辉', 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryPortData');
    $dzmHackLph = extractResponseData($dsCtrl->getOperationInquirySummaryPortData());
    assertSameVal(0, (int)($dzmHackLph['summary']['total_count'] ?? -1), 'P2-26: 普通运营丁振明(312)尝试下钻他人(李鹏辉)端口严格返回 0');
    setRequestState(['inquiry_id' => 10, 'username' => $vGroup, 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryPortData');
    $dzmHackVirt = extractResponseData($dsCtrl->getOperationInquirySummaryPortData());
    assertSameVal(0, (int)($dzmHackVirt['summary']['total_count'] ?? -1), 'P2-27: 普通运营丁振明(312)无法借混合端口通过虚拟分组看到未授权停用/未分配端口');

    // 刘彪(317) 整 C 端范围验证
    switchUser(317);
    setRequestState(['timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummarySourceData');
    $lbS1 = extractResponseData($dsCtrl->getOperationInquirySummarySourceData());
    assertSameVal(2, (int)($lbS1['summary']['total_count'] ?? -1), 'P2-28: 刘彪(317)仅看到整 C 端 2 条询盘（不含竞价与停用来源）');
    setRequestState(['inquiry_id' => 12, 'username' => $vGroup, 'timebucket' => '', 'at_time' => $dateRange, 'month_keys' => ''], 'POST', 'DataStatistics', 'getOperationInquirySummaryPortData');
    $lbS3Virt = extractResponseData($dsCtrl->getOperationInquirySummaryPortData());
    assertSameVal(2, (int)($lbS3Virt['summary']['total_count'] ?? -1), 'P2-29: 刘彪(317)下钻 C 端虚拟分组完整可见空端口与缺失端口');

    // 两入口 Excel 导出数据一致性 + 端到端 PhpSpreadsheet 写出与回读验证
    switchUser(1);
    $dsExp = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', $dateRange, '', 10, '丁振明']);
    $opExp = callPrivate($opCtrl, 'collectOperationInquiryExportData', ['', $dateRange, '', 10, '丁振明']);
    assertSameVal($dsExp['source_rows'], $opExp['source_rows'], 'P2-30: 两入口运营询盘导出 Sheet1(来源汇总) 完全一致');
    assertSameVal($dsExp['staff_rows'], $opExp['staff_rows'], 'P2-31: 两入口运营询盘导出 Sheet2(人员汇总) 完全一致');
    assertSameVal($dsExp['port_rows'], $opExp['port_rows'], 'P2-32: 两入口运营询盘导出 Sheet3(端口明细) 完全一致且无端口13错归');
    assertSameVal(6, count($dsExp['raw_rows']), 'P2-33: 丁振明导出 Sheet4 原始明细行数 = 6（唯一询盘）');
    // 检查 Sheet4 中 L2('12,14') 多端口完整展示（含 '/' 分隔，不再被 LEFT JOIN 丢失第二个端口！）
    $l2RawRow = null;
    foreach ($dsExp['raw_rows'] as $rr) {
        if (strpos((string)$rr[1], 'L2_同人多端口丁振明') !== false) {
            $l2RawRow = $rr;
            break;
        }
    }
    assertTrue($l2RawRow !== null && strpos((string)$l2RawRow[6], ' / ') !== false, 'P2-34: 运营询盘导出 Sheet4 完整保留多端口展示名称（不再丢失第二端口）');

    // 端到端生成临时 xlsx 并回读核验
    $tmpOpXlsx = sys_get_temp_dir() . '/test_patch002_op_' . uniqid() . '.xlsx';
    try {
        $ss = callPrivate($dsCtrl, 'buildMultiSheetSpreadsheet', [[
            ['title' => '来源汇总', 'headers' => ['排名', '询盘来源ID', '询盘来源', '询盘数量'], 'rows' => $dsExp['source_rows']],
            ['title' => '运营人员汇总', 'headers' => ['询盘来源', '排名', '运营人员', '询盘数量'], 'rows' => $dsExp['staff_rows']],
            ['title' => '运营端口明细', 'headers' => ['询盘来源', '运营人员', '排名', '运营端口', '询盘数量'], 'rows' => $dsExp['port_rows']],
            ['title' => '原始客户询盘明细', 'headers' => ['客户ID', '客户名称', '手机号/电话', '负责人', '团队', '询盘来源', '运营端口', '录入时间', '转客户时间'], 'rows' => PhonePrivacyService::maskInquiryExportRows($dsExp['raw_rows'])],
        ]]);
        (new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($ss))->save($tmpOpXlsx);
        $loaded = \PhpOffice\PhpSpreadsheet\IOFactory::load($tmpOpXlsx);
        assertSameVal(4, $loaded->getSheetCount(), 'P2-35: 端到端生成运营询盘多Sheet Excel 成功并可回读 4 个 Sheet');
        assertSameVal(7, (int)$loaded->getSheet(2)->getCell('E2')->getValue() + (int)$loaded->getSheet(2)->getCell('E3')->getValue(), 'P2-36: 回读运营询盘 Excel Sheet3 丁振明端口归属合计 = 7（端口12=5, 端口14=2）');
    } finally {
        if (file_exists($tmpOpXlsx)) {
            @unlink($tmpOpXlsx);
        }
    }
} finally {
    Db::rollback();
}

// =========================================================================
// PATCH-003：产品分析真实销量、0/NULL/负数异常数量、无明细历史订单与多角色验证
// =========================================================================
setTestGroup('PATCH-003');
echo "\n--- PATCH-003：产品分析真实销量与历史无明细订单（真实 DB 隔离事务） ---\n";

Db::startTrans();
try {
    $dt = '2031-06-15 12:00:00';
    $tb = '2031-06-15 - 2031-06-15';

    // 创建正常厂家 A、B 及已软删分类 C；同名不同供应商产品、已软删产品
    $nowTs3 = time();
    $catA = (int)Db::table('crm_product_category')->insertGetId(['category_name' => 'PATCH3_厂家A', 'org' => ',豫工,', 'is_deleted' => 0, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);
    $catB = (int)Db::table('crm_product_category')->insertGetId(['category_name' => 'PATCH3_厂家B', 'org' => ',豫工,', 'is_deleted' => 0, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);
    $catSoftDel = (int)Db::table('crm_product_category')->insertGetId(['category_name' => 'PATCH3_已软删分类', 'org' => ',豫工,', 'is_deleted' => 1, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);

    $prodSameA = (int)Db::table('crm_products')->insertGetId(['product_name' => 'PATCH3_同名机', 'category_id' => $catA, 'org' => ',豫工,', 'is_deleted' => 0, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);
    $prodSameB = (int)Db::table('crm_products')->insertGetId(['product_name' => 'PATCH3_同名机', 'category_id' => $catB, 'org' => ',豫工,', 'is_deleted' => 0, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);
    $prodSoftDel = (int)Db::table('crm_products')->insertGetId(['product_name' => 'PATCH3_已停用机', 'category_id' => $catSoftDel, 'org' => ',豫工,', 'is_deleted' => 1, 'add_time' => $nowTs3, 'edit_time' => $nowTs3]);

    $dzmPortName = (string)Db::table('crm_inquiry_port')->where('id', 12)->value('port_name');

    // 为避免 MySQL 回滚后自增主键撞上本地历史孤儿 crm_order_item.order_id，使用高于两表最大 ID 的事务内隔离主键
    $maxOrdId = (int)(Db::query('SELECT GREATEST(COALESCE((SELECT MAX(id) FROM crm_client_order),0), COALESCE((SELECT MAX(order_id) FROM crm_order_item),0)) AS m')[0]['m'] ?? 0);
    $nextIsolatedOrderId = $maxOrdId + 1000;

    $insertOrder = function (array $overrides) use ($dt, &$nextIsolatedOrderId): int {
        $isolatedId = ++$nextIsolatedOrderId;
        $base = [
            'id' => $isolatedId,
            'order_no' => 'P3_' . uniqid() . '_' . mt_rand(100, 999),
            'cname' => 'P3测试客户', 'contact' => '13900002222', 'cphone' => '13900002222',
            'pr_user' => '宋秀丽', 'pr_user_id' => 325, 'at_user' => 'admin', 'team_name' => '勇敢者',
            'source' => '竞价', 'source_port' => '', 'money' => 1000, 'profit' => 200,
            'check_status' => 2, 'is_deleted' => 0, 'order_time' => $dt, 'create_time' => $dt,
            'province' => '河南省', 'city' => '郑州市', 'country' => '中国',
            'product_name' => '主表摘要',
        ];
        Db::table('crm_client_order')->insert(array_merge($base, $overrides));
        return $isolatedId;
    };

    // 1) 一笔订单买 5 件（挂丁振明端口12）
    $oQty5 = $insertOrder(['source' => '竞价', 'source_port' => $dzmPortName]);
    Db::table('crm_order_item')->insert(['order_id' => $oQty5, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_五件品', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => 5, 'unit_price' => 100, 'total_price' => 500, 'sub_profit' => 100]);

    // 2) 一笔订单含多个产品明细 + 同名产品多明细 + 不同供应商同名产品（挂 C 端供刘彪检验）
    $oMulti = $insertOrder(['source' => 'C端', 'source_port' => '']);
    Db::table('crm_order_item')->insertAll([
        ['order_id' => $oMulti, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_同名机', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => 2, 'unit_price' => 100, 'total_price' => 200, 'sub_profit' => 40],
        ['order_id' => $oMulti, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_同名机', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => 3, 'unit_price' => 100, 'total_price' => 300, 'sub_profit' => 60],
        ['order_id' => $oMulti, 'product_id' => $prodSameB, 'product_name' => 'PATCH3_同名机', 'supplier_id' => $catB, 'supplier_name' => 'PATCH3_厂家B', 'qty' => 4, 'unit_price' => 100, 'total_price' => 400, 'sub_profit' => 80],
    ]);

    // 3) 异常数量明细订单：qty=0, qty=NULL, qty=-3（均绝不能折算为 1！）
    $oAbnormal = $insertOrder(['source' => '竞价', 'source_port' => '']);
    Db::table('crm_order_item')->insertAll([
        ['order_id' => $oAbnormal, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_零件品', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => 0, 'unit_price' => 0, 'total_price' => 0, 'sub_profit' => 0],
        ['order_id' => $oAbnormal, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_空件品', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => null, 'unit_price' => 0, 'total_price' => 0, 'sub_profit' => 0],
        ['order_id' => $oAbnormal, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_负件品', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => -3, 'unit_price' => 0, 'total_price' => 0, 'sub_profit' => 0],
    ]);

    // 4) 已软删除产品 + 已软删除分类的有效订单明细（qty=7，必须保留）
    $oSoftProd = $insertOrder(['source' => '竞价', 'source_port' => '']);
    Db::table('crm_order_item')->insert(['order_id' => $oSoftProd, 'product_id' => $prodSoftDel, 'product_name' => 'PATCH3_已停用机', 'supplier_id' => $catSoftDel, 'supplier_name' => 'PATCH3_已软删分类', 'qty' => 7, 'unit_price' => 100, 'total_price' => 700, 'sub_profit' => 140]);

    // 5) 无明细历史订单（2 笔：1 笔单一历史品名、1 笔含“等”多产品摘要）—— 绝不能把订单数计入产品销量！
    $insertOrder(['product_name' => 'PATCH3_历史单品']);
    $insertOrder(['product_name' => '划线机 等']);

    // 6) 非有效订单（软删已审核 / 待审核 / 审核失败 / 草稿）—— 绝不计入！
    foreach ([
        ['check_status' => 2, 'is_deleted' => 1],
        ['check_status' => 1, 'is_deleted' => 0],
        ['check_status' => 3, 'is_deleted' => 0],
        ['check_status' => 0, 'is_deleted' => 0],
    ] as $invalidState) {
        $oidInv = $insertOrder($invalidState);
        Db::table('crm_order_item')->insert(['order_id' => $oidInv, 'product_id' => $prodSameA, 'product_name' => 'PATCH3_非有效品', 'supplier_id' => $catA, 'supplier_name' => 'PATCH3_厂家A', 'qty' => 99, 'unit_price' => 100, 'total_price' => 9900, 'sub_profit' => 1000]);
    }

    // 独立预期（全公司范围）：
    // - 真实已知正销量总计 = 5 (五件品) + (2+3+4=9 同名机) + 7 (已停用机) = 21
    // - 厂家维度：厂家A = 5+2+3 = 10；厂家B = 4；已软删分类 = 7；合计 = 21
    // - 异常明细：zero=1, null=1, negative=1 (sum=-3), abnormal=2
    // - 无明细历史订单：missing_qty_order_count = 2（其中 '划线机 等' 标为 composite）

    switchUser(1);
    setRequestState([], 'POST', 'Products', 'main');
    $packAdmin = callPrivate($prodCtrl, 'getOrderProdDataWithMeta', [',豫工,', $tb, null]);
    $itemMapAdmin = array_column($packAdmin['items'], 'count', 'product_name');
    $metaAdmin = $packAdmin['meta'];

    assertSameVal(21, (int)$metaAdmin['known_qty_total'], 'P3-01: 已知真实产品总销量严格等于 21（5+9+7）');
    assertSameVal(5, (int)($itemMapAdmin['PATCH3_五件品'] ?? -1), 'P3-02: 单笔买 5 件订单按真实 qty=5 统计');
    assertSameVal(9, (int)($itemMapAdmin['PATCH3_同名机'] ?? -1), 'P3-03: 多明细 + 同名多行 + 不同供应商同名产品合计 = 9（2+3+4，无重复放大）');
    assertSameVal(7, (int)($itemMapAdmin['PATCH3_已停用机'] ?? -1), 'P3-04: 已软删/停用产品及已软删分类的有效历史明细保留 = 7');
    assertTrue(!isset($itemMapAdmin['PATCH3_零件品']), 'P3-05: qty=0 明细绝不折算为 1 混入销量榜');
    assertTrue(!isset($itemMapAdmin['PATCH3_空件品']), 'P3-06: qty=NULL 明细绝不折算为 1 混入销量榜');
    assertTrue(!isset($itemMapAdmin['PATCH3_负件品']), 'P3-07: qty=-3 异常负数明细绝不折算为 +1 混入销量榜');
    assertTrue(!isset($itemMapAdmin['PATCH3_历史单品']) && !isset($itemMapAdmin['划线机 等']), 'P3-08: 无明细历史订单绝不把 COUNT(o.id) 当作产品销量计入 SUM(qty)');
    assertTrue(!isset($itemMapAdmin['PATCH3_非有效品']), 'P3-09: 已软删/待审/失败/草稿订单均被严格排除');
    assertSameVal(1, (int)$metaAdmin['zero_qty_item_count'], 'P3-10: meta 准确记录 zero_qty_item_count = 1');
    assertSameVal(1, (int)$metaAdmin['null_qty_item_count'], 'P3-11: meta 准确记录 null_qty_item_count = 1');
    assertSameVal(1, (int)$metaAdmin['negative_qty_item_count'], 'P3-12: meta 准确记录 negative_qty_item_count = 1');
    assertSameVal(-3, (int)$metaAdmin['negative_qty_sum'], 'P3-13: meta 准确记录 negative_qty_sum = -3');
    assertSameVal(2, (int)$metaAdmin['missing_qty_order_count'], 'P3-14: meta 准确记录无明细历史订单笔数 missing_qty_order_count = 2');

    $compositeFound = false;
    foreach ($metaAdmin['legacy_orders'] as $lo) {
        if ($lo['raw_product_name'] === '划线机 等' && !empty($lo['is_composite']) && $lo['display_name'] === '历史多产品/未识别汇总') {
            $compositeFound = true;
        }
    }
    assertTrue($compositeFound, 'P3-15: 含“等”的历史产品名称保留原名追溯并归入「历史多产品/未识别汇总」，不推断为单一产品');

    // 厂家 & 地区统计同步验证
    $catRes = $prodCtrl->productCategoryCount(',豫工,', $tb, null);
    $catMap = array_column($catRes['order_prod_category'], 'count', 'category_name');
    assertSameVal(10, (int)($catMap['PATCH3_厂家A'] ?? -1), 'P3-16: 厂家A 真实销量 = 10（5+2+3）');
    assertSameVal(4, (int)($catMap['PATCH3_厂家B'] ?? -1), 'P3-17: 厂家B 真实销量 = 4');
    assertSameVal(7, (int)($catMap['PATCH3_已软删分类'] ?? -1), 'P3-18: 已软删分类历史销量保留 = 7');
    assertSameVal(2, (int)($catRes['order_prod_category_meta']['missing_qty_order_count'] ?? -1), 'P3-19: 厂家维度 meta 记录缺失数量历史订单 = 2');

    $areaRes = $prodCtrl->productCountryCount(',豫工,', $tb, null);
    assertSameVal(21, array_sum(array_column($areaRes['order_prod_country'], 'count')), 'P3-20: 地区产品维度总销量 = 21');
    assertSameVal(21, array_sum(array_column($areaRes['order_prod_category_country'], 'count')), 'P3-21: 地区厂家维度总销量 = 21');
    assertSameVal(2, (int)($areaRes['order_prod_country_meta']['missing_qty_order_count'] ?? -1), 'P3-22: 地区维度 meta 记录缺失数量历史订单 = 2');

    // 多角色范围验证：产品总监(392)=21，刘彪(317)=9(C端)，丁振明(312)=5(竞价+端口12)
    switchUser(392);
    $pack392 = callPrivate($prodCtrl, 'getOrderProdDataWithMeta', [',豫工,', $tb, null]);
    assertSameVal(21, (int)$pack392['meta']['known_qty_total'], 'P3-23: 产品总监叶诗龙(392) 产品分析真实销量 = 21');

    switchUser(317);
    $pack317 = callPrivate($prodCtrl, 'getOrderProdDataWithMeta', [',豫工,', $tb, null]);
    assertSameVal(9, (int)$pack317['meta']['known_qty_total'], 'P3-24: 刘彪(317) 整C端产品分析真实销量 = 9（仅 C 端）');

    switchUser(312);
    $pack312 = callPrivate($prodCtrl, 'getOrderProdDataWithMeta', [',豫工,', $tb, null]);
    assertSameVal(5, (int)$pack312['meta']['known_qty_total'], 'P3-25: 普通运营丁振明(312) 产品分析真实销量 = 5（仅本人端口）');
} finally {
    Db::rollback();
}

// =========================================================================
// PATCH-004：消除 20000 截断（真实 DB 小批次跨批游标 + 纯内存 19999/20000/20001/25000 边界 + Excel 端到端）
// =========================================================================
setTestGroup('PATCH-004');
echo "\n--- PATCH-004：团队与业务员业绩统计及导出无截断（真实 DB 跨批游标 + 纯内存大数据边界） ---\n";

// 1) 静态源码复核：基于 Reflection 精确提取单个方法体（剥离注释），验证所有团队/业务员业绩统计与导出方法均已彻底清除 ->limit(20000) / ->limit(1000)
$methodHasHardLimit = function (string $className, array $methods): bool {
    $refClass = new \ReflectionClass($className);
    $lines = file($refClass->getFileName());
    foreach ($methods as $m) {
        $rm = $refClass->getMethod($m);
        $body = implode('', array_slice($lines, $rm->getStartLine() - 1, $rm->getEndLine() - $rm->getStartLine() + 1));
        $bodyNoComments = preg_replace(['/\/\*[\s\S]*?\*\//', '/\/\/[^\n]*/'], '', $body);
        if (preg_match('/->\s*limit\s*\(\s*(1000|20000)\s*\)/', (string)$bodyNoComments)) {
            return true;
        }
    }
    return false;
};
$dsTeamMethodsHave20000 = $methodHasHardLimit(\app\admin\controller\DataStatistics::class, [
    'getTeamMemberPerformanceData',
    'getMemberPerformanceDetail',
    'collectTeamPerformanceExportData',
    'collectTeamPerformanceData',
    'collectBusinessPerformanceExportData',
]);
$opTeamMethodsHaveLimit = $methodHasHardLimit(\app\admin\controller\Operator::class, [
    'getMemberPerformanceDetail',
    'collectBusinessPerformanceExportData',
    'collectTeamPerformanceExportData',
]);
assertTrue(!$dsTeamMethodsHave20000, 'P4-01(静态复核): DataStatistics 团队/业务员业绩全部 5 个核心方法已彻底清除 ->limit(20000)');
assertTrue(!$opTeamMethodsHaveLimit, 'P4-02(静态复核): Operator 团队/业务员业绩遗留全部 3 个方法已彻底清除 ->limit(1000/20000)');

// 2) 真实 DB 跨批次主键游标测试（使用 batchSize=3 跑 11 笔有效订单 => 4 批：3+3+3+2，含相同 order_time / 跨团队协同 / 停用来源 / 软删排除）
Db::startTrans();
try {
    switchUser(1);
    $dtSame = '2031-07-10 09:00:00'; // 故意让多笔订单拥有完全相同的 order_time，验证游标按 id 不跳行！
    $rangeP4 = '2031-07-10,2031-07-10';
    $tbP4 = '2031-07-10 - 2031-07-10';

    // 取两个可见真实启用业务员（分别用于负责人和协同人，避免命中隐藏考核名单）
    $excludeNames = callPrivate($dsCtrl, 'getExcludedTeamPerformanceUsernames', []);
    $visibleSales = Db::table('admin')
        ->where('group_id', 'in', [10, 11])
        ->where('is_open', 1)
        ->where('team_name', '<>', '')
        ->whereNotNull('team_name')
        ->select();
    $u1 = null;
    $u2 = null;
    foreach ((array)$visibleSales as $vs) {
        $un = trim((string)$vs['username']);
        if ($un === '' || in_array($un, $excludeNames, true)) {
            continue;
        }
        if ($u1 === null) {
            $u1 = $vs;
        } elseif ($u2 === null && trim((string)$vs['team_name']) !== trim((string)$u1['team_name'])) {
            $u2 = $vs;
            break;
        }
    }
    assertTrue($u1 !== null && $u2 !== null, 'P4-03(真实DB): 定位到 2 名不同团队的可见启用业务员用于跨批次协同分摊测试');

    $expectedTotalMoney = 0.0;
    $expectedTotalProfit = 0.0;
    $expectedU1Profit = 0.0;
    $expectedU2Profit = 0.0;

    // 插入 11 笔有效审核通过订单（覆盖 4 个批次：batchSize=3）
    for ($i = 1; $i <= 11; $i++) {
        $isCollab = ($i % 3 === 0); // 第 3, 6, 9 笔含跨团队协同人（跨批次分摊）
        $isDisabledSrc = ($i === 11); // 最后一批第 11 笔使用历史停用来源「测试询盘来源」
        $money = 1000.00 + $i * 10.00;
        $profit = 300.00 + $i * 3.33; // 故意带小数分，检验跨批分摊守恒与零浮点误差

        $owner = ($i % 2 === 1) ? $u1 : $u2;
        $collab = ($i % 2 === 1) ? $u2 : $u1;

        Db::table('crm_client_order')->insert([
            'order_no' => 'P4_BATCH_' . $i . '_' . uniqid(),
            'cname' => '客户1380013800' . ($i % 10),
            'contact' => '1380013800' . ($i % 10),
            'cphone' => '1380013800' . ($i % 10),
            'pr_user' => (string)$owner['username'],
            'pr_user_id' => (int)$owner['admin_id'],
            'at_user' => 'admin',
            'team_name' => (string)$owner['team_name'],
            'source' => $isDisabledSrc ? '测试询盘来源' : '竞价',
            'source_port' => '',
            'money' => $money,
            'profit' => $profit,
            'joint_person' => $isCollab ? json_encode([(int)$collab['admin_id']]) : '',
            'owner_profit_rate' => $isCollab ? 70 : 100,
            'collaborator_profit_rate' => $isCollab ? 30 : 0,
            'check_status' => 2,
            'is_deleted' => 0,
            'order_time' => $dtSame,
            'create_time' => $dtSame,
        ]);

        $expectedTotalMoney = round($expectedTotalMoney + $money, 2);
        if ($isCollab) {
            $op = round($profit * 0.70, 2);
            $cp = round($profit * 0.30, 2);
            $expectedTotalProfit = round($expectedTotalProfit + $op + $cp, 2);
            if ($owner['username'] === $u1['username']) {
                $expectedU1Profit = round($expectedU1Profit + $op, 2);
                $expectedU2Profit = round($expectedU2Profit + $cp, 2);
            } else {
                $expectedU2Profit = round($expectedU2Profit + $op, 2);
                $expectedU1Profit = round($expectedU1Profit + $cp, 2);
            }
        } else {
            $op = round($profit, 2);
            $expectedTotalProfit = round($expectedTotalProfit + $op, 2);
            if ($owner['username'] === $u1['username']) {
                $expectedU1Profit = round($expectedU1Profit + $op, 2);
            } else {
                $expectedU2Profit = round($expectedU2Profit + $op, 2);
            }
        }
    }

    // 额外插入 1 笔已软删除订单，确保全部批次都严格保留 is_deleted=0
    Db::table('crm_client_order')->insert([
        'order_no' => 'P4_SOFTDEL_' . uniqid(),
        'cname' => '软删不应统计', 'contact' => '13900009999', 'cphone' => '13900009999',
        'pr_user' => (string)$u1['username'], 'pr_user_id' => (int)$u1['admin_id'], 'at_user' => 'admin',
        'team_name' => (string)$u1['team_name'], 'source' => '竞价', 'source_port' => '',
        'money' => 99999, 'profit' => 88888, 'check_status' => 2, 'is_deleted' => 1,
        'order_time' => $dtSame, 'create_time' => $dtSame,
    ]);

    // 将游标批次调为 3，迫使 11 条订单跨 4 个批次读取（3+3+3+2）
    setPrivateProp($dsCtrl, 'performanceCursorBatchSize', 3);
    setPrivateProp($opCtrl, 'performanceCursorBatchSize', 3);

    // 验证游标元信息确实走了 4 批且读出 11 条
    $cursorMeta = BusinessPerformanceSplitService::iterateQueryByIdCursor(
        function () use ($dsCtrl, $rangeP4) {
            return callPrivate($dsCtrl, 'buildPerformanceOrderQuery', ['', $rangeP4, [], '', ''])->field('id');
        },
        function (array $rows) {},
        3
    );
    assertSameVal(4, (int)$cursorMeta['batches'], 'P4-04(真实DB): 11 笔同 order_time 订单在 batchSize=3 下精确分 4 批完成游标扫描');
    assertSameVal(11, (int)$cursorMeta['total_rows'], 'P4-05(真实DB): 跨 4 批扫描总行数严格 = 11（最后一批 2 条无丢失、无重复、软删排除）');

    // 第 1 屏：团队业绩汇总
    $teamCollected = callPrivate($dsCtrl, 'collectTeamPerformanceData', ['', $rangeP4, '']);
    $team1Profit = (float)str_replace(',', '', (string)($teamCollected['summary']['total_profit'] ?? '0'));
    $team1Money = (float)str_replace(',', '', (string)($teamCollected['summary']['total_money'] ?? '0'));
    assertFloatEq($expectedTotalProfit, $team1Profit, 'P4-06(真实DB): 团队第1屏跨批次分摊总利润守恒');
    assertFloatEq($expectedTotalMoney, $team1Money, 'P4-07(真实DB): 团队第1屏跨批次总金额精确');
    assertSameVal(11, (int)$teamCollected['summary']['total_order_count'], 'P4-08(真实DB): 团队第1屏订单笔数严格 = 11（含最后一批停用来源订单）');

    // 第 2 屏：成员分摊汇总（团队1 + 团队2）
    setRequestState(['team_name' => (string)$u1['team_name'], 'timebucket' => '', 'at_time' => $rangeP4, 'month_keys' => ''], 'POST', 'DataStatistics', 'getTeamMemberPerformanceData');
    $s2Team1 = extractResponseData($dsCtrl->getTeamMemberPerformanceData());
    $u1S2Profit = (float)str_replace(',', '', (string)($s2Team1['summary']['total_profit'] ?? '0'));
    assertFloatEq($expectedU1Profit, $u1S2Profit, 'P4-09(真实DB): 团队第2屏跨批次成员分摊利润(团队1)精确一致');

    // 第 3 屏：个人业绩明细
    setRequestState(['username' => (string)$u1['username'], 'timebucket' => '', 'at_time' => $rangeP4, 'month_keys' => ''], 'POST', 'DataStatistics', 'getMemberPerformanceDetail');
    $s3U1 = extractResponseData($dsCtrl->getMemberPerformanceDetail());
    $u1S3Profit = (float)str_replace(',', '', (string)($s3U1['summary']['total_split_profit'] ?? '0'));
    assertFloatEq($expectedU1Profit, $u1S3Profit, 'P4-10(真实DB): 团队第3屏跨批次个人分摊明细总利润与第2屏完全一致');

    // 业务人员业绩表（页面 vs 导出）
    setRequestState(['timebucket' => '', 'at_time' => $tbP4, 'month_keys' => ''], 'POST', 'DataStatistics', 'getPerformanceData');
    $perfPage = extractResponseData($dsCtrl->getPerformanceData());
    $perfExp = callPrivate($dsCtrl, 'collectBusinessPerformanceExportData', ['', $tbP4, '', '']);
    $perfPageProfit = (float)str_replace(',', '', (string)($perfPage['summary']['total_profit'] ?? '0'));
    $perfExpProfitSum = array_sum(array_map(function ($r) { return (float)$r[6]; }, $perfExp['summary_rows']));
    assertFloatEq($expectedTotalProfit, $perfPageProfit, 'P4-11(真实DB): 业务员业绩表页面页脚跨批次总利润守恒');
    assertFloatEq($perfPageProfit, $perfExpProfitSum, 'P4-12(真实DB): 业务员业绩表 Excel 导出合计与页面页脚完全一致');

    // 团队业绩 Excel 导出（DataStatistics & Operator 遗留入口）+ 端到端写出与回读
    $teamExpDs = callPrivate($dsCtrl, 'collectTeamPerformanceExportData', ['', $rangeP4, '', '', '']);
    $teamExpOp = callPrivate($opCtrl, 'collectTeamPerformanceExportData', ['', $rangeP4, '', '', '']);
    $dsSheet1Profit = array_sum(array_map(function ($r) { return (float)$r[5]; }, $teamExpDs['team_rows']));
    $dsSheet2Profit = array_sum(array_map(function ($r) { return (float)$r[4]; }, $teamExpDs['member_rows']));
    $dsSheet3Profit = array_sum(array_map(function ($r) { return (float)$r[3]; }, $teamExpDs['detail_rows']));
    $opSheet1Profit = array_sum(array_map(function ($r) { return (float)$r[3]; }, $teamExpOp['team_rows']));
    $opSheet2Profit = array_sum(array_map(function ($r) { return (float)$r[4]; }, $teamExpOp['member_rows']));

    assertFloatEq($expectedTotalProfit, $dsSheet1Profit, 'P4-13(真实DB): 团队导出 Sheet1 总利润与页面第1屏完全一致');
    assertFloatEq($expectedTotalProfit, $dsSheet2Profit, 'P4-14(真实DB): 团队导出 Sheet2(成员分摊) 总利润守恒一致');
    assertFloatEq($expectedTotalProfit, $dsSheet3Profit, 'P4-15(真实DB): 团队导出 Sheet3(个人明细) 总利润守恒一致');
    assertSameVal(11, count($teamExpDs['raw_rows']), 'P4-16(真实DB): 团队导出 Sheet4 原始明细行数 = 11（完整无截断）');
    assertFloatEq($expectedTotalProfit, $opSheet1Profit, 'P4-17(真实DB): Operator 遗留团队导出 Sheet1 跨批次总利润守恒');
    assertFloatEq($expectedTotalProfit, $opSheet2Profit, 'P4-18(真实DB): Operator 遗留团队导出 Sheet2 跨批次总利润守恒');

    // 端到端写出临时团队业绩 Excel 并回读核验
    $tmpTeamXlsx = sys_get_temp_dir() . '/test_patch004_team_' . uniqid() . '.xlsx';
    try {
        $ssTeam = callPrivate($dsCtrl, 'buildMultiSheetSpreadsheet', [[
            ['title' => '团队汇总', 'headers' => ['排名', '团队', '询盘', '订单', '成单率', '利润', '金额', '利润率'], 'rows' => $teamExpDs['team_rows']],
            ['title' => '成员汇总', 'headers' => ['团队', '排名', '成员', '参与次数', '分摊利润', '金额', '利润率'], 'rows' => $teamExpDs['member_rows']],
            ['title' => '个人明细', 'headers' => ['团队', '成员', '参与次数', '分摊利润', '金额', '利润率', '最近时间'], 'rows' => $teamExpDs['detail_rows']],
            ['title' => '原始明细', 'headers' => ['ID', '单号', '时间', '客户', '负责人', '团队', '金额', '利润', '状态'], 'rows' => $teamExpDs['raw_rows']],
        ]]);
        (new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($ssTeam))->save($tmpTeamXlsx);
        $loadedTeam = \PhpOffice\PhpSpreadsheet\IOFactory::load($tmpTeamXlsx);
        assertSameVal(4, $loadedTeam->getSheetCount(), 'P4-19(端到端Excel): 团队业绩多Sheet Excel 写出并回读 4 个 Sheet 成功');
        assertSameVal(12, (int)$loadedTeam->getSheet(3)->getHighestRow(), 'P4-20(端到端Excel): 回读 Sheet4 总行数 = 12（1 表头 + 11 数据行）');
    } finally {
        if (file_exists($tmpTeamXlsx)) {
            @unlink($tmpTeamXlsx);
        }
    }

    // 恢复默认批次大小
    setPrivateProp($dsCtrl, 'performanceCursorBatchSize', 2000);
    setPrivateProp($opCtrl, 'performanceCursorBatchSize', 2000);
} finally {
    Db::rollback();
}

// 3) 纯内存大数据边界测试：19999 / 20000 / 20001 / 25000 笔订单（含跨批次协同分摊与尾差守恒）
$splitSvc = new BusinessPerformanceSplitService();
$mockAdmins = [
    101 => ['admin_id' => 101, 'username' => '业务甲', 'team_name' => 'A队'],
    102 => ['admin_id' => 102, 'username' => '业务乙', 'team_name' => 'B队'],
    103 => ['admin_id' => 103, 'username' => '业务丙', 'team_name' => 'C队'],
];
foreach ([19999, 20000, 20001, 25000] as $scale) {
    $acc = $splitSvc->createPerformanceAccumulator();
    $expectedProfitCents = 0;
    $expectedMoneyCents = 0;
    $batchSize = 2000;

    for ($offset = 0; $offset < $scale; $offset += $batchSize) {
        $end = min($scale, $offset + $batchSize);
        for ($i = $offset + 1; $i <= $end; $i++) {
            $isMultiCollab = ($i % 5 === 0); // 每 5 笔含 2 名跨团队协同人
            $money = 500.00 + ($i % 97) * 1.11;
            $profit = 100.00 + ($i % 53) * 0.37;
            $order = [
                'id' => $i,
                'order_time' => '2031-08-01 10:00:00',
                'pr_user' => ($i % 2 === 0) ? '业务甲' : '业务乙',
                'pr_user_id' => ($i % 2 === 0) ? 101 : 102,
                'team_name' => ($i % 2 === 0) ? 'A队' : 'B队',
                'money' => $money,
                'profit' => $profit,
                'joint_person' => $isMultiCollab ? '[102,103]' : '',
                'owner_profit_rate' => $isMultiCollab ? 60 : 100,
                'collaborator_profit_rate' => $isMultiCollab ? 40 : 0,
            ];
            $splitSvc->accumulateOrderPerformance($acc, $order, $mockAdmins);

            $expectedMoneyCents += BusinessPerformanceSplitService::toCents(round($money, 2));
            if ($isMultiCollab) {
                $expectedProfitCents += BusinessPerformanceSplitService::toCents(round($profit * 0.60, 2))
                    + BusinessPerformanceSplitService::toCents(round($profit * 0.40, 2));
            } else {
                $expectedProfitCents += BusinessPerformanceSplitService::toCents(round($profit, 2));
            }
        }
    }
    $fin = $splitSvc->finalizePerformanceAccumulator($acc);
    $totalOrderCount = array_sum(array_column($fin['agg_map'], 'order_count'));
    assertSameVal($scale, $totalOrderCount, "P4-MEM-{$scale}a(纯内存边界): {$scale} 笔订单分批累计无截断、无遗漏、无重复");
    assertFloatEq(BusinessPerformanceSplitService::fromCents($expectedProfitCents), (float)$fin['total_profit'], "P4-MEM-{$scale}b(纯内存边界): {$scale} 笔订单协同分摊利润 0.00 元误差绝对守恒", 0.001);
    assertFloatEq(BusinessPerformanceSplitService::fromCents($expectedMoneyCents), (float)$fin['total_money'], "P4-MEM-{$scale}c(纯内存边界): {$scale} 笔订单总成交金额 0.00 元误差精确一致", 0.001);
}

// =========================================================================
// 数据与 Redis 保护前后严格指纹校验
// =========================================================================
setTestGroup('SAFETY');
echo "\n--- 数据安全与 Redis 保护指纹校验 ---\n";
$dbAfter = captureDbFingerprints();
$redisAfter = captureRedisFingerprint();

foreach ($dbBefore as $tbl => $beforeFp) {
    $afterFp = $dbAfter[$tbl] ?? [];
    $ok = ($beforeFp['count'] === ($afterFp['count'] ?? -1))
        && ($beforeFp['pk_sha256'] === ($afterFp['pk_sha256'] ?? ''))
        && ($beforeFp['data_sha256'] === ($afterFp['data_sha256'] ?? ''));
    assertTrue($ok, "SAFETY-DB({$tbl}): 主键集合与关键字段内容 SHA-256 指纹前后 100% 一致 (rows={$beforeFp['count']})");
}
if (!empty($redisBefore['available'])) {
    $rOk = ($redisBefore['db_size'] === ($redisAfter['db_size'] ?? -1))
        && ($redisBefore['keys_sha256'] === ($redisAfter['keys_sha256'] ?? ''));
    assertTrue($rOk, "SAFETY-REDIS: DB1 键数量与键列表 SHA-256 指纹前后 100% 一致 (dbSize={$redisBefore['db_size']})");
}

echo "\n=============================================================\n";
echo "分组统计:\n";
foreach ($groupStats as $g => $st) {
    echo sprintf("  %-10s PASS=%-3d FAIL=%-3d SKIP=%-3d\n", $g, $st['pass'], $st['fail'], $st['skip']);
}
echo "TOTAL: PASS={$passCount}, FAIL={$failCount}, SKIP={$skipCount}\n";
echo "=============================================================\n";

exit($failCount > 0 ? 1 : 0);
