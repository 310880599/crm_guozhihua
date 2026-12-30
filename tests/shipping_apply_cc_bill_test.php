<?php
/**
 * 豫工内贸CRM 发货管理V2 M4-3 抄送落库与厂家清单生成 专项测试
 *
 * 默认：纯逻辑、Mock 权限、真实 ThinkPHP 模板编译。不连接业务库。
 * 隔离库：设置 CRM_SHIP_ISO_PORT 后，仅连接 127.0.0.1 上名为 crm_ship_recycle_iso
 *         且带 zz_isolated_test_marker 标记的独立 MySQL 实例。
 *
 * 运行：
 *   php tests/shipping_apply_cc_bill_test.php
 *   set CRM_SHIP_ISO_PORT=33918 && php tests/shipping_apply_cc_bill_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$workerFile = isset($argv[1]) && $argv[1] === '--worker' ? (string)($argv[2] ?? '') : '';
if ($workerFile !== '' && strpos(basename(dirname($workerFile)), 'crm_apply_cc_bill_') !== 0) {
    fwrite(STDERR, "拒绝：非法 worker 文件\n");
    exit(2);
}
$tmpDir = $workerFile !== '' ? dirname($workerFile) : sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_apply_cc_bill_' . bin2hex(random_bytes(4));

function abortIso(string $msg): void
{
    global $tmpDir, $workerFile;
    fwrite(STDERR, $msg . "\n");
    if ($workerFile === '') {
        cleanupTmp($tmpDir);
    }
    exit(2);
}
foreach (['', 'session', 'cache', 'log', 'tpl'] as $sub) {
    $d = $tmpDir . DIRECTORY_SEPARATOR . $sub;
    if (!is_dir($d)) {
        mkdir($d, 0777, true);
    }
}

$_SERVER['SCRIPT_FILENAME'] = $root . '/public/index.php';
$_SERVER['SCRIPT_NAME'] = '/index.php';
$_SERVER['REQUEST_METHOD'] = 'GET';
$_SERVER['REQUEST_URI'] = '/admin/ship/applyDetail';
$_COOKIE['skin'] = '1';

define('APP_PATH', $root . '/application/');
require $root . '/thinkphp/base.php';

use think\Container;
use think\Db;
use think\facade\Session;
use app\admin\service\ShippingApplyService;
use app\admin\service\ShippingCcService;
use app\admin\service\ShippingFactoryBillService;
use app\admin\service\ShippingApplyRoundSnapshotService;
use app\admin\service\OrderRecycleService;
use app\admin\service\PhonePrivacyService;
use app\admin\controller\Ship;

$app = Container::get('app');
$app->path(APP_PATH)->initialize();
$origDb = Db::getConfig();

$isoPort = (int)getenv('CRM_SHIP_ISO_PORT');
$isoMode = $isoPort > 0;
if ($isoMode && ((string)$isoPort === (string)$origDb['hostport'] || $isoPort === 3306)) {
    abortIso('拒绝：隔离端口与业务库端口相同');
}
if ($workerFile !== '' && !$isoMode) {
    exit(2);
}
$dbCfg = array_merge($origDb, [
    'hostname' => '127.0.0.1',
    'hostport' => (string)($isoMode ? $isoPort : 1),
    'database' => 'crm_ship_recycle_iso',
    'username' => 'iso',
    'password' => 'iso_test_only',
    'dsn' => '',
    'charset' => 'utf8mb4',
    'debug' => true,
]);
config('database', $dbCfg);
Db::init($dbCfg);

config('queue', ['connector' => 'Sync', 'default' => 'iso']);
Container::get('cache')->init(['type' => 'File', 'path' => $tmpDir . '/cache/', 'prefix' => 'iso_'], true);
Container::get('log')->init(['type' => 'File', 'path' => $tmpDir . '/log/', 'level' => ['error', 'warning']]);
session_save_path($tmpDir . '/session');
Session::init(['type' => '', 'prefix' => 'think', 'auto_start' => true, 'id' => 'iso' . bin2hex(random_bytes(8))]);

$request = Container::get('request');
$request->setModule('admin');
$request->setController('Ship');
$request->setAction('applyDetail');
$app->setModulePath($root . '/application/admin/');

if ($isoMode) {
    try {
        $chk = Db::query('SELECT DATABASE() AS d, @@port AS p, @@datadir AS dir, (SELECT marker FROM zz_isolated_test_marker LIMIT 1) AS m');
        $dbs = array_map(function ($r) { return reset($r); }, Db::query('SHOW DATABASES'));
    } catch (Throwable $e) {
        $chk = [];
        $dbs = [];
    }
    if (($chk[0]['d'] ?? '') !== 'crm_ship_recycle_iso'
        || (int)($chk[0]['p'] ?? 0) !== $isoPort
        || ($chk[0]['m'] ?? '') !== 'crm_ship_recycle_iso'
        || in_array($origDb['database'], $dbs, true)
        || stripos(str_replace('\\', '/', (string)($chk[0]['dir'] ?? '')), 'phpstudy_pro') !== false
    ) {
        abortIso('拒绝：未确认隔离测试库');
    }
}

class CcBillTestService extends ShippingApplyService
{
    public $hooks = [];
    public $fail = [];
    protected function lockShippingApplyForApproval($applyId)
    {
        if (!empty($this->hooks['before_apply_lock']) && is_callable($this->hooks['before_apply_lock'])) {
            call_user_func($this->hooks['before_apply_lock']);
        }
        return parent::lockShippingApplyForApproval($applyId);
    }
    protected function commitApprovalTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitApprovalTransaction();
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
    }
    protected function commitCancelApplyTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitCancelApplyTransaction();
    }
    protected function commitFreezeApplyTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitFreezeApplyTransaction();
    }
    protected function commitBackfillCcBillTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitBackfillCcBillTransaction();
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
    }
}

class CcBillTestShip extends Ship
{
    public $svc;
    public $vars = [];
    public function __construct($svc)
    {
        $this->svc = $svc;
        $this->request = Container::get('request');
    }
    protected function getShippingApplyService() { return $this->svc; }
    protected function assign($name, $value = null) { $this->vars[$name] = $value; return $this; }
    protected function fetch($template = '', $vars = [], $config = []) { return $template; }
    protected function error($msg = '', $url = null, $data = '', $wait = 3, array $header = []) { return ['error' => $msg]; }
}

$stats = ['PASS' => 0, 'FAIL' => 0, 'SKIP' => 0];
$failures = [];
$kind = 'S';
$byKind = [];
function ok($cond, string $name, $detail = ''): void
{
    global $stats, $failures, $kind, $byKind;
    $byKind[$kind]['PASS'] = $byKind[$kind]['PASS'] ?? 0;
    $byKind[$kind]['FAIL'] = $byKind[$kind]['FAIL'] ?? 0;
    if ($cond) {
        $stats['PASS']++;
        $byKind[$kind]['PASS']++;
        echo "[PASS][{$kind}] {$name}\n";
        return;
    }
    $stats['FAIL']++;
    $byKind[$kind]['FAIL']++;
    $d = is_string($detail) ? $detail : json_encode($detail, JSON_UNESCAPED_UNICODE);
    $failures[] = "{$name} :: {$d}";
    echo "[FAIL][{$kind}] {$name} :: {$d}\n";
}
function same($expect, $got, string $name): void
{
    ok($expect === $got, $name, ['expect' => $expect, 'got' => $got]);
}
function skip(string $name, string $why): void
{
    global $stats;
    $stats['SKIP']++;
    echo "[SKIP] {$name} :: {$why}\n";
}
function code0($r): bool { return is_array($r) && (int)($r['code'] ?? -1) === 0; }
function denied($r, $needle = ''): bool
{
    if (!is_array($r) || (int)($r['code'] ?? 0) === 0) {
        return false;
    }
    return $needle === '' || strpos((string)($r['msg'] ?? ''), $needle) !== false;
}
function lint(string $file): array
{
    $out = [];
    exec(escapeshellarg(PHP_BINARY) . ' -l ' . escapeshellarg($file) . ' 2>&1', $out, $code);
    return [$code, implode("\n", $out)];
}
function cleanupTmp(string $dir): void
{
    if (session_status() === PHP_SESSION_ACTIVE) {
        session_destroy();
    }
    try { think\Container::get('log')->clear(); } catch (Throwable $e) {}
    if (strpos(basename($dir), 'crm_apply_cc_bill_') !== 0 || !is_dir($dir)) {
        return;
    }
    $it = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($dir, FilesystemIterator::SKIP_DOTS), RecursiveIteratorIterator::CHILD_FIRST);
    foreach ($it as $f) {
        $f->isDir() ? @rmdir($f->getPathname()) : @unlink($f->getPathname());
    }
    @rmdir($dir);
}
function finish(): void
{
    global $stats, $failures, $tmpDir, $byKind;
    echo "\n==== SUMMARY PASS={$stats['PASS']} FAIL={$stats['FAIL']} SKIP={$stats['SKIP']} ====\n";
    echo 'BY_KIND ' . json_encode($byKind) . "\n";
    foreach ($failures as $f) {
        echo "  - {$f}\n";
    }
    cleanupTmp($tmpDir);
    exit($stats['FAIL'] > 0 ? 1 : 0);
}

if ($workerFile !== '') {
    $job = json_decode(file_get_contents($workerFile), true);
    $aid = (int)$job['aid'];
    $adminRow = Db::name('admin')->where('admin_id', $aid)->find();
    Session::set('aid', $aid);
    Session::set('username', (string)($adminRow['username'] ?? ''));
    Session::set('gid', (int)($adminRow['group_id'] ?? 0));
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    $svc = new CcBillTestService();
    if (!empty($job['fail_factory'])) {
        $svc->m43FailOnFactoryId = (int)$job['fail_factory'];
    }
    if (!empty($job['fail_after_items'])) {
        $svc->m43FailAfterItemInserts = (int)$job['fail_after_items'];
    }
    if (!empty($job['hold']) || !empty($job['hold_until'])) {
        $svc->hooks['commit'] = function () use ($workerFile, $job) {
            holdUntilReleased($workerFile, $job);
        };
    }
    if (!empty($job['sync_before_apply_lock'])) {
        $svc->hooks['before_apply_lock'] = function () use ($workerFile) {
            file_put_contents($workerFile . '.waiting', '1');
        };
    }
    if (!empty($job['wait'])) {
        $deadline = microtime(true) + 20;
        while (!is_file($job['wait']) && microtime(true) < $deadline) {
            usleep(20000);
            clearstatcache();
        }
    }
    file_put_contents($workerFile . '.started', '1');
    $p = $job['params'] ?? [];
    switch ($job['op']) {
        case 'decide':
            $res = $svc->decideApply($p, $job['decision'] ?? 'approve');
            break;
        case 'cancel':
            $res = $svc->cancelApply($p['apply_id'], $p['reason'], $p['seq'], $p['confirm'] ?? 1);
            break;
        case 'freeze':
            $res = $svc->freezeApply($p['apply_id'], $p['reason'], $p['seq']);
            break;
        case 'backfill':
            $res = $svc->backfillCcBill($p['apply_id'], $p['reason'], 1);
            break;
        case 'confirm_switch':
            $ccWorker = new ShippingCcService();
            if (!empty($job['hold']) || !empty($job['hold_until'])) {
                $ccWorker->hooks['commit'] = function () use ($workerFile, $job) {
                    holdUntilReleased($workerFile, $job);
                };
            }
            if (!empty($job['sync_before_lock'])) {
                $ccWorker->hooks['before_apply_lock'] = function () use ($workerFile) {
                    file_put_contents($workerFile . '.waiting', '1');
                };
            }
            $res = $ccWorker->saveSwitchConfirm($p['apply_id'], $p['cc_super_admin'], $p['cc_team_leader'], $p['reason'], 1);
            break;
        case 'lock_apply':
            Db::startTrans();
            Db::name('crm_shipping_apply')->where('id', (int)$p['apply_id'])->lock(true)->find();
            holdUntilReleased($workerFile, $job);
            if (!empty($job['then_status'])) {
                Db::name('crm_shipping_apply')->where('id', (int)$p['apply_id'])->update(['status' => (int)$job['then_status']]);
            }
            if (!empty($job['then_round'])) {
                Db::name('crm_shipping_apply')->where('id', (int)$p['apply_id'])->update(['approval_round' => (int)$job['then_round']]);
            }
            Db::commit();
            $res = ['code' => 0, 'msg' => 'lock_apply done'];
            break;
        case 'recycle':
            $recycleTx = false;
            if (!empty($job['hold'])) {
                Db::startTrans();
                $recycleTx = true;
                Db::name('crm_client_order')->where('id', (int)$job['order_id'])->lock(true)->find();
                Db::name('crm_order_item')->where('order_id', (int)$job['order_id'])->order('id', 'asc')->lock(true)->select();
                file_put_contents($workerFile . '.held', '1');
                usleep((int)$job['hold'] * 1000);
            }
            $res = OrderRecycleService::deleteOrder((int)$job['order_id'], 'iso');
            if ($recycleTx) {
                Db::commit();
            }
            break;
        default:
            $res = ['code' => -1, 'msg' => 'bad op'];
    }
    file_put_contents($workerFile . '.out', json_encode(['res' => $res], JSON_UNESCAPED_UNICODE));
    exit(0);
}

$kind = 'S';
$svcSrc = file_get_contents($root . '/application/admin/service/ShippingApplyService.php');
$ccSrc = file_get_contents($root . '/application/admin/service/ShippingCcService.php');
$billSrc = file_get_contents($root . '/application/admin/service/ShippingFactoryBillService.php');
$snapSrc = file_get_contents($root . '/application/admin/service/ShippingApplyRoundSnapshotService.php');
$shipSrc = file_get_contents($root . '/application/admin/controller/Ship.php');
$backfillSrc = file_get_contents($root . '/application/admin/service/ShippingApplyRoundBackfillService.php');
ok(strpos($svcSrc, 'persistM43ArtifactsInCurrentTx') !== false && strpos($svcSrc, "after_status'] ?? 0) === 50") !== false, 'S 最终审批同事务生成');
ok(strpos($svcSrc, 'attachM43ReplayState') !== false, 'S 审批重放不借机生成');
ok(strpos($backfillSrc, 'WRITE_CAPABILITY_ENABLED = false') !== false, 'S 历史审批快照补存写能力保持关闭');
ok(strpos($svcSrc, 'CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED = false') !== false, 'S 未假装完成M5/M6履约检查');
ok(strpos($svcSrc, 'CANCEL_SCOPE_M43') !== false && strpos($svcSrc, 'voidCancelFactoryBills') !== false, 'S 取消接入清单作废');
ok(strpos($snapSrc, 'SNAPSHOT_SCHEMA_VERSION = 2') !== false && strpos($snapSrc, 'HEADER_KEYS_V1') !== false, 'S 快照v1/v2兼容');
ok(strpos($ccSrc, 'function markMyCcRead') !== false && strpos($shipSrc, 'function myCc') !== false, 'S 我的抄送与本人已读入口');
ok(strpos($shipSrc, 'ship_cc_read_csrf') !== false && strpos($shipSrc, 'ship_cc_admin_csrf') !== false, 'S 独立CSRF');
ok(strpos($billSrc, 'DECIMAL') === false && strpos($billSrc, "LINE_MONEY_MAX = '9999999999.99'") !== false, 'S 定点金额上限');
ok(strpos($ccSrc, '该轮抄送或厂家清单已生成，不能再改变补充确认依据') !== false, 'S 生成后禁止改变补充确认');
ok(strpos($ccSrc, 'requireDesignatedAdmin(true)') !== false && strpos($ccSrc, 'LOCK IN SHARE MODE') !== false, 'S 确认锁后当前读复核管理员');
ok(strpos($ccSrc, 'findValidSwitchConfirm($locked, $lockedSnap, true)') !== false, 'S 确认锁后当前读有效确认');
ok(strpos($billSrc, 'function fillMissingItemsOnExistingBill') !== false, 'S 已有清单只补缺失明细');
ok(strpos($billSrc, '收货地址') !== false && strpos($billSrc, '产品名称') !== false, 'S 完整性核验覆盖地址与品名');
ok(strpos($svcSrc, '补齐结果待确认，请刷新后核验，勿重复操作') !== false, 'S 补齐COMMIT不确定结构');
ok(strpos($ccSrc, '补充确认结果待确认，请刷新后核验，勿重复操作') !== false, 'S 确认COMMIT不确定结构');
ok(strpos(file_get_contents($root . '/application/admin/view/ship/apply_detail.html'), 'isCcAdminUncertain') !== false, 'S 详情页识别不确定结果');
ok(strpos(file_get_contents($root . '/application/admin/view/ship/cc_detail.html'), 'result_uncertain') !== false, 'S 已读页识别不确定结果');
ok(is_file($root . '/application/admin/controller/ShippingDelivery.php') === false, 'S 未创建未来接单模块');
foreach ([
    'application/admin/service/ShippingCcService.php',
    'application/admin/service/ShippingFactoryBillService.php',
    'application/admin/service/ShippingApplyService.php',
    'application/admin/service/ShippingApplyRoundSnapshotService.php',
    'application/admin/controller/Ship.php',
] as $phpFile) {
    [$c, $o] = lint($root . '/' . $phpFile);
    ok($c === 0, 'S 语法 ' . $phpFile, $o);
}

$kind = 'L';
$cc = new ShippingCcService();
same(null, $cc->parseNullableSwitch(null), 'L NULL开关不解释');
same(0, $cc->parseNullableSwitch(0), 'L 开关0');
same(1, $cc->parseNullableSwitch('1'), 'L 开关1');
$permLeader = $cc->resolveCcReadPermission(20, ['team_leader'], ['ok' => false, 'role' => '', 'can_view_all_purchase' => false]);
ok(empty($permLeader['can_view_purchase']) && empty($permLeader['can_view_sales']), 'L 主管抄送默认无采购价无销售价');
$permFin = $cc->resolveCcReadPermission(21, ['finance'], ['ok' => false, 'role' => '', 'can_view_all_purchase' => false]);
ok(!empty($permFin['can_view_purchase']) && empty($permFin['can_view_sales']), 'L 财务抄送可看采购价不看销售价');
$permApplicant = $cc->resolveCcReadPermission(22, ['team_leader'], ['ok' => true, 'role' => 'applicant', 'can_view_all_purchase' => true]);
ok(!empty($permApplicant['can_view_purchase']) && !empty($permApplicant['can_view_sales']), 'L 原详情权限不因抄送收紧');
$bill = new ShippingFactoryBillService();
$thrown = false;
try {
    $rm = new ReflectionMethod($bill, 'buildBillNo');
    $rm->setAccessible(true);
    $rm->invoke($bill, str_repeat('A', 40), 1, 1);
} catch (Throwable $e) {
    $thrown = strpos($e->getMessage(), '40') !== false;
}
ok($thrown, 'L 清单编号超过40字符拒绝');
$okNo = (new ReflectionMethod($bill, 'buildBillNo'));
$okNo->setAccessible(true);
same('QDFH001R1F9', $okNo->invoke($bill, 'FH001', 1, 9), 'L 清单编号方案');
$elig = $bill->classifyCancelBillEligibility([]);
ok(!empty($elig['ok']) && (int)$elig['active_count'] === 0, 'L 无清单仍可取消');
$elig = $bill->classifyCancelBillEligibility([['bill_status' => 10], ['bill_status' => 60]]);
ok(!empty($elig['ok']) && (int)$elig['active_count'] === 1 && (int)$elig['voided_count'] === 1, 'L 有效未下发与已作废可识别');
$elig = $bill->classifyCancelBillEligibility([['bill_status' => 20]]);
ok(empty($elig['ok']), 'L 未知清单状态拒绝取消');
$opinion = $cc->encodeOpinion(['a' => '抄送']);
ok(is_string($opinion) && mb_strlen($opinion, 'UTF-8') <= 1000, 'L 审计JSON可编码');
    $thrown = false;
try { $cc->encodeOpinion(['pad' => str_repeat('审', 1200)]); } catch (Throwable $e) { $thrown = true; }
ok($thrown, 'L 审计超长拒绝且不截断');
$zeroMoney = (new ReflectionMethod($bill, 'requireMoney'));
$zeroMoney->setAccessible(true);
same('0.00', $zeroMoney->invoke($bill, '0.00', '采购单价'), 'L 零价合法');

$kind = 'T';
$view = Container::get('view');
$view->init(array_merge((array)config('template.'), [
    'view_path' => $root . '/application/admin/view/',
    'cache_path' => $tmpDir . '/tpl/',
]));
function renderTpl(string $name, array $vars = []): string
{
    global $view, $root;
    return (string)$view->fetch($root . '/application/admin/view/ship/' . $name . '.html', $vars);
}
$tplVars = [
    'detailJson' => 'null', 'applyId' => 1,
    'decideCsrfTokenJson' => '""', 'decideUrlJson' => '""',
    'freezeCsrfTokenJson' => '""', 'freezeUrlJson' => '""', 'unfreezeUrlJson' => '""',
    'cancelCsrfTokenJson' => '""', 'cancelUrlJson' => '""',
    'ccAdminCsrfTokenJson' => '""', 'ccSwitchConfirmUrlJson' => '""', 'ccRecipientConfirmUrlJson' => '""',
    'ccBackfillUrlJson' => '""', 'ccSwitchPreviewUrlJson' => '""', 'ccRecipientPreviewUrlJson' => '""',
    'ccBackfillPreviewUrlJson' => '""', 'ccReadCsrfTokenJson' => '""', 'ccReadUrlJson' => '""',
];
foreach (['apply_detail', 'my_ship', 'all_ship', 'my_cc', 'cc_detail', 'factory_bill_list', 'factory_bill_detail'] as $name) {
    $before = glob($tmpDir . '/tpl/*.php') ?: [];
    try {
        $html = renderTpl($name, $tplVars);
        ok(strlen($html) > 400, "T {$name} 真实引擎渲染");
    } catch (Throwable $e) {
        ok(false, "T {$name} 真实引擎渲染", $e->getMessage());
        continue;
    }
    $new = array_values(array_diff(glob($tmpDir . '/tpl/*.php') ?: [], $before));
    ok(count($new) >= 1, "T {$name} 生成编译缓存");
    foreach ($new as $cache) {
        [$ccode, $oo] = lint($cache);
        ok($ccode === 0, "T {$name} 编译 PHP 语法", $oo);
    }
}
ok(strpos(file_get_contents($root . '/application/admin/view/ship/all_ship.html'), '全部正式申请') !== false
    || strpos(file_get_contents($root . '/application/admin/view/ship/all_ship.html'), '全部发货申请') !== false, 'T 全部申请页保留');
ok(strpos(file_get_contents($root . '/application/admin/view/ship/all_ship.html'), 'btn-reset') !== false, 'T 全部申请重置入口仍在');
ok(strpos(file_get_contents($root . '/application/admin/view/ship/my_cc.html'), '打开详情不会自动标记已读') !== false, 'T 抄送页声明不自动已读');
ok(strpos(file_get_contents($root . '/application/admin/view/ship/factory_bill_detail.html'), '已生成，未下发') !== false, 'T 清单页声明未下发');

if (!$isoMode) {
    skip('DB 隔离库集成与并发', '未设置 CRM_SHIP_ISO_PORT');
    finish();
}

$kind = 'D';
$tag = 'M' . substr(bin2hex(random_bytes(3)), 0, 5);
$createdAdmins = [];
$createdOrders = [];
function mkAdmin(string $suffix, int $gid, int $open = 1, int $parent = 0): int
{
    global $tag, $createdAdmins;
    $id = (int)Db::name('admin')->insertGetId(['username' => $tag . $suffix, 'pwd' => 'x', 'group_id' => $gid, 'is_open' => $open, 'parent_id' => $parent]);
    $createdAdmins[] = $id;
    return $id;
}
$leader = mkAdmin('lead', 10);
$sales = mkAdmin('sales', 10, 1, $leader);
$other = mkAdmin('other', 10);
$pm = mkAdmin('pm', 14);
$pm2 = mkAdmin('pm2', 14);
$dir = mkAdmin('dir', 13);
$fin = mkAdmin('fin', 15);
$factoryA = (int)Db::name('crm_product_category')->insertGetId(['category_name' => $tag . '厂A', 'add_time' => time(), 'edit_time' => time(), 'is_deleted' => 0]);
$factoryB = (int)Db::name('crm_product_category')->insertGetId(['category_name' => $tag . '厂B', 'add_time' => time(), 'edit_time' => time(), 'is_deleted' => 0]);
$origCfg = Db::name('crm_shipping_config')->column('config_value', 'config_key');
Db::name('crm_shipping_config')->where('config_key', 'product_director_id')->update(['config_value' => (string)$dir]);
Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$fin]);
Db::name('crm_shipping_config')->where('config_key', 'approval_threshold')->update(['config_value' => '10000']);
Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);
$origAdminOpen = (int)Db::name('admin')->where('admin_id', 1)->value('is_open');
Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
$svc = new CcBillTestService();
$ccSvc = new ShippingCcService();
$billSvc = new ShippingFactoryBillService();
$snapSvc = new ShippingApplyRoundSnapshotService();
$seq = 0;
function mkOrder(array $pms = [], string $money = '5000.00', array $over = []): array
{
    global $tag, $seq, $sales, $createdOrders, $pm;
    $seq++;
    $now = date('Y-m-d H:i:s');
    $oid = (int)Db::name('crm_client_order')->insertGetId(array_merge([
        'order_no' => "{$tag}O{$seq}", 'cname' => "{$tag}客13812345678", 'contact' => '13812345678', 'cphone' => '13812345678',
        'pr_user' => $tag . 'sales', 'pr_user_id' => $sales, 'at_user' => $tag . 'sales', 'at_user_id' => $sales,
        'team_name' => '测试组', 'source' => 's', 'source_port' => 'p', 'money' => $money, 'profit' => 100,
        'check_status' => 2, 'status' => '审核通过', 'order_time' => $now, 'create_time' => $now, 'ut_time' => $now, 'is_deleted' => 0,
    ], $over));
    $createdOrders[] = $oid;
    $items = [];
    foreach ($pms ?: [$pm] as $i => $p) {
        $items[] = (int)Db::name('crm_order_item')->insertGetId([
            'order_id' => $oid, 'line_no' => $i + 1, 'product_name' => "产品{$i}", 'spec_model' => "规格{$i}", 'manager_id' => (string)$p,
            'qty' => 10, 'unit_price' => '100.00', 'total_price' => '1000.00', 'purchase_price' => '500.00', 'unit' => '台',
        ]);
    }
    return ['id' => $oid, 'no' => "{$tag}O{$seq}", 'items' => $items];
}
function payload(array $o, array $over = []): array
{
    global $factoryA;
    $items = [];
    foreach ($o['items'] as $i => $iid) {
        $items[] = ['order_item_id' => $iid, 'apply_qty' => 2, 'apply_product_name' => "发货{$i}", 'apply_spec_model' => "型{$i}",
            'factory_id' => $factoryA, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '50.00', 'remark' => 'r'];
    }
    return array_merge([
        'order_id' => $o['id'], 'apply_id' => 0, 'shipping_date' => date('Y-m-d', time() + 86400),
        'shipping_date_history_confirmed' => 0, 'order_amount_confirmed' => 0, 'shipping_method' => '物流',
        'receiver_name' => '收货人', 'receiver_phone' => '13812345678', 'receiver_address' => '郑州测试路1号', 'shipping_remark' => '备注',
        'items' => $items, 'submit_token' => token(),
    ], $over);
}
function token(): string { return 'iso' . bin2hex(random_bytes(12)); }
function must(array $r, string $what): array
{
    if (!code0($r)) {
        throw new RuntimeException($what . ': ' . json_encode($r, JSON_UNESCAPED_UNICODE));
    }
    return $r;
}
function applyRow(int $id): array { return Db::name('crm_shipping_apply')->where('id', $id)->find(); }
function asUser(int $aid): void
{
    $row = Db::name('admin')->where('admin_id', $aid)->find();
    Session::set('aid', $aid);
    Session::set('username', (string)($row['username'] ?? ''));
    Session::set('gid', (int)($row['group_id'] ?? 0));
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    PhonePrivacyService::useIdentityForTest(null);
}
function mkApply(array $o, array $over = []): int
{
    global $svc, $sales;
    asUser($sales);
    return (int)must($svc->submitApply(payload($o, $over)), 'submitApply')['data']['apply_id'];
}
function taskOf(int $applyId, int $approver, int $type = 1): int
{
    $round = (int)applyRow($applyId)['approval_round'];
    return (int)Db::name('crm_shipping_approval_task')->where(['shipping_apply_id' => $applyId, 'approval_round' => $round, 'approver_id' => $approver, 'approval_type' => $type])->value('id');
}
function decide(int $applyId, int $who, string $d, int $type = 1): array
{
    global $svc;
    asUser($who);
    return $svc->decideApply(['apply_id' => $applyId, 'task_id' => taskOf($applyId, $who, $type), 'opinion' => $d === 'reject' ? '测试驳回' : ''], $d);
}
function toApprovedRoute1(array $o): int
{
    global $pm;
    $id = mkApply($o);
    must(decide($id, $pm, 'approve'), 'to50-r1');
    return $id;
}
function ccRows(int $id, int $round = 0): array
{
    $round = $round > 0 ? $round : (int)applyRow($id)['approval_round'];
    return Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $id, 'approval_round' => $round])->order('id')->select();
}
function billRows(int $id, int $round = 0): array
{
    $round = $round > 0 ? $round : (int)applyRow($id)['approval_round'];
    return Db::name('crm_shipping_factory_bill')->where(['shipping_apply_id' => $id, 'approval_round' => $round])->order('id')->select();
}
function occ(array $o): int { global $svc; return (int)array_sum($svc->calcAppliedQtyMap($o['items'])); }
function spawn(array $job): array
{
    global $tmpDir;
    $f = $tmpDir . DIRECTORY_SEPARATOR . 'w' . bin2hex(random_bytes(4)) . '.json';
    file_put_contents($f, json_encode($job));
    $p = proc_open([PHP_BINARY, __FILE__, '--worker', $f], [1 => ['file', $f . '.log', 'w'], 2 => ['file', $f . '.err', 'w']], $pipes);
    return [$p, $f];
}
function waitFile(string $f): void
{
    $end = microtime(true) + 25;
    while (!is_file($f) && microtime(true) < $end) {
        usleep(20000);
        clearstatcache();
    }
    if (!is_file($f)) {
        throw new RuntimeException('timeout ' . $f);
    }
}
function holdUntilReleased(string $workerFile, array $job): void
{
    file_put_contents($workerFile . '.held', '1');
    if (!empty($job['hold_until'])) {
        waitFile((string)$job['hold_until']);
        return;
    }
    usleep((int)($job['hold'] ?? 800) * 1000);
}
function confirmLogs(int $applyId): array
{
    return (array)Db::name('crm_shipping_approval_log')
        ->where(['shipping_apply_id' => $applyId, 'action' => 'cc_switch_confirm'])
        ->order('id', 'asc')
        ->select();
}
function confirmOpinion(array $row): array
{
    $decoded = json_decode((string)($row['opinion'] ?? ''), true);
    return is_array($decoded) ? $decoded : [];
}
function joinWorker(array $w): array
{
    [$p, $f] = $w;
    proc_close($p);
    if (!is_file($f . '.out')) {
        throw new RuntimeException('worker failed: ' . @file_get_contents($f . '.log') . @file_get_contents($f . '.err'));
    }
    return json_decode(file_get_contents($f . '.out'), true);
}
function snapshotRow(int $id, int $round = 0): array
{
    $round = $round > 0 ? $round : (int)applyRow($id)['approval_round'];
    return Db::name('crm_shipping_apply_round_snapshot')->where(['shipping_apply_id' => $id, 'approval_round' => $round, 'snapshot_stage' => 'submit'])->find();
}
function workHash(int $id): string
{
    global $svc, $sales;
    asUser($sales);
    return (string)must($svc->getRejectedApplyForEdit($id), 'edit')['data']['expected_work_hash'];
}
function resubmitRejected(int $id): array
{
    global $svc, $sales;
    $hash = workHash($id);
    asUser($sales);
    return $svc->resubmitRejectedApply([
        'apply_id' => $id,
        'expected_round' => (int)applyRow($id)['approval_round'],
        'resubmit_token' => token(),
        'expected_work_hash' => $hash,
    ]);
}
function rewriteSnapshotV1(int $id): array
{
    global $snapSvc;
    $round = (int)applyRow($id)['approval_round'];
    $row = snapshotRow($id, $round);
    $header = json_decode($row['header_json'], true);
    unset($header['cc_super_admin'], $header['cc_team_leader']);
    $ordered = [];
    foreach (ShippingApplyRoundSnapshotService::HEADER_KEYS_V1 as $k) {
        $ordered[$k] = $header[$k];
    }
    $items = json_decode($row['items_json'], true);
    $pack = $snapSvc->computeSubmitSnapshotHash($ordered, $items, $id, $round, 'submit', 1);
    Db::name('crm_shipping_apply_round_snapshot')->where('id', $row['id'])->update([
        'snapshot_schema_version' => 1,
        'header_json' => $snapSvc->encodeCanonicalJson($ordered),
        'items_json' => $snapSvc->encodeCanonicalJson($items),
        'payload_hash' => $pack['hash'],
    ]);
    Db::name('crm_shipping_apply')->where('id', $id)->update(['cc_super_admin' => null, 'cc_team_leader' => null]);
    return snapshotRow($id, $round);
}

try {
    same('REPEATABLE-READ', Db::query('SELECT @@tx_isolation AS i')[0]['i'], 'DB 隔离库为REPEATABLE-READ');
    $probe = $svc->probeCancelFulfillmentStructure();
    ok(!empty($probe['phase1_allowed']) && ($probe['scope'] ?? '') === ShippingApplyService::CANCEL_SCOPE_M43, 'D 取消探测识别M4-3结构', $probe);

    $o1 = mkOrder();
    asUser($sales);
    $a1 = mkApply($o1);
    $row1 = applyRow($a1);
    ok((int)$row1['cc_super_admin'] === 1 && (int)$row1['cc_team_leader'] === 1, 'D 新提交写入开关快照', $row1);
    $snap1 = snapshotRow($a1);
    $h1 = json_decode($snap1['header_json'], true);
    ok((int)$snap1['snapshot_schema_version'] === 2 && (int)$h1['cc_super_admin'] === 1 && (int)$h1['cc_team_leader'] === 1, 'D 新提交快照schema2含开关');
    $oldHash = (string)$snap1['payload_hash'];
    ok(count(ccRows($a1)) === 0 && count(billRows($a1)) === 0, 'D 待审阶段不落库抄送清单');
    must(decide($a1, $pm, 'approve'), 'r1 approve');
    same(50, (int)applyRow($a1)['status'], 'D 路线1最终到50');
    $ccs = ccRows($a1);
    $types = array_map(function ($r) { return $r['cc_type']; }, $ccs);
    ok(in_array('product_director', $types, true) && in_array('super_admin', $types, true) && in_array('team_leader', $types, true) && in_array('finance', $types, true), 'D 路线1抄送总监超管主管财务', $types);
    $bills = billRows($a1);
    ok(count($bills) === 1 && (int)$bills[0]['bill_status'] === 10 && strlen($bills[0]['bill_no']) <= 40, 'D 路线1生成一张未下发清单', $bills);
    $itemN = (int)Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $bills[0]['id'])->count();
    same(1, $itemN, 'D 清单明细按申请行保留');
    $replay = decide($a1, $pm, 'approve');
    ok(code0($replay) && count(ccRows($a1)) === count($ccs) && count(billRows($a1)) === 1, 'D 重复审批重放不重建', $replay);
    same($oldHash, (string)snapshotRow($a1)['payload_hash'], 'D 旧快照哈希不被改写');

    $o2 = mkOrder([$pm], '10000.00');
    $a2 = mkApply($o2);
    must(decide($a2, $pm, 'approve'), 'r2 pm');
    same(30, (int)applyRow($a2)['status'], 'D 路线2经理通过进入总监');
    ok(count(ccRows($a2)) === 0 && count(billRows($a2)) === 0, 'D 进入总监不生成');
    must(decide($a2, $dir, 'approve', 2), 'r2 dir');
    same(50, (int)applyRow($a2)['status'], 'D 路线2总监通过到50');
    $types2 = array_map(function ($r) { return $r['cc_type']; }, ccRows($a2));
    ok(!in_array('product_director', $types2, true) && in_array('finance', $types2, true), 'D 路线2不额外抄送总监', $types2);

    $o3 = mkOrder([$pm, $pm2]);
    $a3 = mkApply($o3);
    must(decide($a3, $pm, 'approve'), 'multi pm1');
    same(10, (int)applyRow($a3)['status'], 'D 多经理非最后一人保持10');
    ok(count(billRows($a3)) === 0, 'D 中间通过不生成');
    must(decide($a3, $pm2, 'approve'), 'multi pm2');
    same(50, (int)applyRow($a3)['status'], 'D 多经理最后通过到50');
    ok(count(billRows($a3)) === 1, 'D 多经理最后通过生成');

    Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '0']);
    Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '0']);
    $aOff = mkApply(mkOrder());
    ok((int)applyRow($aOff)['cc_super_admin'] === 0 && (int)applyRow($aOff)['cc_team_leader'] === 0, 'D 提交读取真实关闭开关而非写死1');
    must(decide($aOff, $pm, 'approve'), 'off approve');
    $typesOff = array_map(function ($r) { return $r['cc_type']; }, ccRows($aOff));
    ok(!in_array('super_admin', $typesOff, true) && !in_array('team_leader', $typesOff, true), 'D 关闭开关不落库对应角色', $typesOff);
    Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
    Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);

    $salesNoLead = mkAdmin('nolead', 10, 1, 0);
    $oLead = mkOrder();
    Db::name('crm_client_order')->where('id', $oLead['id'])->update(['pr_user_id' => $salesNoLead, 'at_user_id' => $salesNoLead, 'pr_user' => $tag . 'nolead', 'at_user' => $tag . 'nolead']);
    asUser($salesNoLead);
    $aLead = (int)must($svc->submitApply(payload($oLead)), 'submit no leader')['data']['apply_id'];
    must(decide($aLead, $pm, 'approve'), 'nolead approve');
    $typesLead = array_map(function ($r) { return $r['cc_type']; }, ccRows($aLead));
    ok(!in_array('team_leader', $typesLead, true), 'D 无有效主管跳过且不增审批节点', $typesLead);

    $oSplit = mkOrder([$pm]);
    asUser($sales);
    $splitPayload = payload($oSplit, [
        'items' => [
            ['order_item_id' => $oSplit['items'][0], 'apply_qty' => 1, 'apply_product_name' => '拆行甲', 'apply_spec_model' => 'A', 'factory_id' => $factoryA, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '0.00', 'remark' => 'z'],
            ['order_item_id' => $oSplit['items'][0], 'apply_qty' => 1, 'apply_product_name' => '拆行乙', 'apply_spec_model' => 'B', 'factory_id' => $factoryA, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '12.30', 'remark' => 'z'],
            ['order_item_id' => $oSplit['items'][0], 'apply_qty' => 1, 'apply_product_name' => '他厂', 'apply_spec_model' => 'C', 'factory_id' => $factoryB, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '1.00', 'remark' => 'z'],
        ],
    ]);
    $aSplit = (int)must($svc->submitApply($splitPayload), 'split submit')['data']['apply_id'];
    must(decide($aSplit, $pm, 'approve'), 'split approve');
    $splitBills = billRows($aSplit);
    same(2, count($splitBills), 'D 多厂家两张清单');
    $billA = null;
    foreach ($splitBills as $b) {
        if ((int)$b['factory_id'] === $factoryA) {
            $billA = $b;
        }
    }
    ok($billA && (int)$billA['item_count'] === 2 && (string)$billA['purchase_amount_total'] === '12.30', 'D 同厂多行含零价不合并丢行', $billA);
    $splitItems = Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $billA['id'])->select();
    same(2, count($splitItems), 'D 同产品拆行保留两行');
    $overThrow = false;
    try {
        $billSvc->buildExpectedBills(
            applyRow($aSplit),
            json_decode(snapshotRow($aSplit)['header_json'], true),
            [[
                'shipping_apply_item_id' => (int)$splitItems[0]['shipping_apply_item_id'],
                'factory_id' => $factoryA,
                'factory_name' => (string)$billA['factory_name'],
                'apply_product_name' => '超限',
                'apply_spec_model' => 'A',
                'unit' => '台',
                'apply_qty' => 1,
                'apply_purchase_unit_price' => '10000000000.00',
                'apply_purchase_amount' => '10000000000.00',
                'order_item_id' => (int)$splitItems[0]['order_item_id'],
                'apply_line_no' => (int)$splitItems[0]['apply_line_no'],
                'remark' => 'z',
            ]],
            [[
                'id' => (int)$splitItems[0]['shipping_apply_item_id'],
                'shipping_apply_id' => $aSplit,
                'apply_qty' => 1,
                'factory_id' => $factoryA,
                'apply_purchase_unit_price' => '10000000000.00',
                'apply_purchase_amount' => '10000000000.00',
                'order_item_id' => (int)$splitItems[0]['order_item_id'],
                'apply_line_no' => (int)$splitItems[0]['apply_line_no'],
                'apply_product_name' => '超限',
                'apply_spec_model' => 'A',
                'unit' => '台',
                'remark' => 'z',
            ]]
        );
    } catch (Throwable $e) {
        $overThrow = strpos($e->getMessage(), '上限') !== false;
    }
    ok($overThrow, 'D 行金额超出字段上限明确拒绝');

    $oPrice = mkOrder();
    $aPrice = toApprovedRoute1($oPrice);
    $beforeBill = billRows($aPrice)[0];
    Db::name('crm_product_category')->where('id', $factoryA)->update(['category_name' => $tag . '改名']);
    Db::name('crm_order_item')->where('id', $oPrice['items'][0])->update(['purchase_price' => '999.00']);
    $afterBill = billRows($aPrice)[0];
    same((string)$beforeBill['factory_name'], (string)$afterBill['factory_name'], 'D 资料变化不覆盖清单厂家名');
    same((string)$beforeBill['purchase_amount_total'], (string)$afterBill['purchase_amount_total'], 'D 现价变化不覆盖清单金额');
    Db::name('crm_product_category')->where('id', $factoryA)->update(['category_name' => $tag . '厂A']);

    $aHist = mkApply(mkOrder());
    $v1 = rewriteSnapshotV1($aHist);
    ok((int)$v1['snapshot_schema_version'] === 1, 'D 构造旧轮次v1快照');
    $failOld = decide($aHist, $pm, 'approve');
    ok(denied($failOld) && (int)applyRow($aHist)['status'] === 10 && count(ccRows($aHist)) === 0, 'D 旧10缺开关最终通过回滚', $failOld);
    asUser(1);
    $prev = $ccSvc->previewSwitchConfirm($aHist);
    ok(code0($prev) && array_key_exists('current_config_cc_super_admin', $prev['data']), 'D 开关预览展示当前配置对照', $prev);
    $save = $ccSvc->saveSwitchConfirm($aHist, 1, 1, '历史轮次开关补确认', 1);
    ok(code0($save), 'D 指定管理员保存开关补充确认', $save);
    $snapAfterConfirm = snapshotRow($aHist);
    same((string)$v1['payload_hash'], (string)$snapAfterConfirm['payload_hash'], 'D 补充确认不改写旧快照');
    must(decide($aHist, $pm, 'approve'), 'old10 after confirm');
    same(50, (int)applyRow($aHist)['status'], 'D 旧10确认后最终通过');
    ok(count(ccRows($aHist)) > 0 && count(billRows($aHist)) === 1, 'D 旧10确认后生成抄送清单');

    $aBadFin = mkApply(mkOrder());
    Db::name('admin')->where('admin_id', $fin)->update(['is_open' => 0]);
    $failFin = decide($aBadFin, $pm, 'approve');
    ok(denied($failFin) && (int)applyRow($aBadFin)['status'] === 10, 'D 财务账号停用阻断最终审批', $failFin);
    $fin2 = mkAdmin('fin2', 15);
    asUser(1);
    $badSave = $ccSvc->saveRecipientConfirm($aBadFin, ['finance' => $fin], '停用对象', 1);
    ok(denied($badSave), 'D 停用财务不能作为补充确认对象', $badSave);
    $okSave = $ccSvc->saveRecipientConfirm($aBadFin, ['finance' => $fin2], '财务对象补充确认', 1);
    ok(code0($okSave), 'D 合法财务补充确认', $okSave);
    must(decide($aBadFin, $pm, 'approve'), 'fin confirm approve');
    Db::name('admin')->where('admin_id', $fin)->update(['is_open' => 1]);
    $finHit = false;
    foreach (ccRows($aBadFin) as $r) {
        if ($r['cc_type'] === 'finance' && (int)$r['user_id'] === $fin2) {
            $finHit = true;
        }
    }
    ok($finHit, 'D 补充确认后财务落库');

    $aRead = toApprovedRoute1(mkOrder());
    asUser($fin);
    $list = $ccSvc->listMyCc($fin, []);
    ok(code0($list) && (int)$list['count'] >= 1, 'D 财务可见我的抄送', $list);
    $detail = $ccSvc->getCcDetailForViewer($fin, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(code0($detail) && !empty($detail['data']['can_view_purchase']) && empty($detail['data']['can_view_sales']), 'D 财务抄送详情可看采购价', $detail['data']['can_view_purchase'] ?? null);
    same(0, (int)Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aRead, 'user_id' => $fin])->value('is_read'), 'D GET详情不自动已读');
    $mark = $ccSvc->markMyCcRead($fin, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(code0($mark), 'D 本人标记已读', $mark);
    $firstRead = Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aRead, 'user_id' => $fin])->value('read_time');
    $mark2 = $ccSvc->markMyCcRead($fin, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(code0($mark2) && (string)Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aRead, 'user_id' => $fin])->value('read_time') === (string)$firstRead, 'D 重复已读不覆盖首次时间');
    asUser($other);
    $cross = $ccSvc->getCcDetailForViewer($other, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(denied($cross), 'D 非收件人不能打开抄送详情', $cross);
    $otherCcId = (int)Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aRead, 'user_id' => $fin])->value('id');
    $guess = $ccSvc->getCcDetailForViewer($other, 0, 0, $otherCcId);
    ok(denied($guess), 'D 猜测cc_id不能越权', $guess);
    asUser($leader);
    $leadDetail = $ccSvc->getCcDetailForViewer($leader, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(code0($leadDetail) && empty($leadDetail['data']['can_view_purchase']), 'D 主管抄送详情默认无采购价', $leadDetail['data'] ?? null);
    asUser(1);
    $adminMark = $ccSvc->markMyCcRead($other, $aRead, (int)applyRow($aRead)['approval_round']);
    ok(denied($adminMark), 'D 不能代他人标记已读', $adminMark);

    $billId = (int)billRows($aRead)[0]['id'];
    asUser($other);
    $billDeny = $billSvc->getBillDetailForViewer($other, $billId);
    ok(denied($billDeny), 'D 非授权人不能打开清单', $billDeny);
    asUser($leader);
    $billLead = $billSvc->getBillDetailForViewer($leader, $billId);
    ok(code0($billLead) && !isset($billLead['data']['purchase_amount_total']) && strpos((string)$billLead['data']['bill_status_text'], '未下发') !== false, 'D 主管看清单无采购合计且标明未下发', $billLead['data'] ?? null);
    asUser($fin);
    $billFin = $billSvc->getBillDetailForViewer($fin, $billId);
    ok(code0($billFin) && isset($billFin['data']['purchase_amount_total']), 'D 财务看清单含采购合计');

    $aBack = toApprovedRoute1(mkOrder());
    $readKeep = null;
    asUser($fin);
    $ccSvc->markMyCcRead($fin, $aBack, 1);
    $readKeep = Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aBack, 'user_id' => $fin])->find();
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aBack)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aBack)->delete();
    asUser(1);
    $previewB = $svc->previewBackfillCcBill($aBack);
    ok(code0($previewB), 'D 补齐预览', $previewB);
    $bf = $svc->backfillCcBill($aBack, '历史缺清单补齐', 1);
    ok(code0($bf) && count(billRows($aBack)) === 1, 'D 部分结果只补缺失清单', $bf);
    $bf2 = $svc->backfillCcBill($aBack, '再次补齐', 1);
    ok(code0($bf2) && !empty($bf2['data']['idempotent']), 'D 完整结果幂等补齐', $bf2);
    $readAfter = Db::name('crm_shipping_cc')->where(['id' => $readKeep['id']])->find();
    same((int)$readKeep['is_read'], (int)$readAfter['is_read'], 'D 幂等补齐不重置已读');
    same((string)$readKeep['read_time'], (string)$readAfter['read_time'], 'D 幂等补齐不改首次已读时间');

    $oFail = mkOrder();
    asUser($sales);
    $failPayload = payload($oFail, [
        'items' => [
            ['order_item_id' => $oFail['items'][0], 'apply_qty' => 1, 'apply_product_name' => '甲', 'apply_spec_model' => 'A', 'factory_id' => $factoryA, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '1.00', 'remark' => ''],
            ['order_item_id' => $oFail['items'][0], 'apply_qty' => 1, 'apply_product_name' => '乙', 'apply_spec_model' => 'B', 'factory_id' => $factoryB, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '1.00', 'remark' => ''],
        ],
    ]);
    $aFail = (int)must($svc->submitApply($failPayload), 'fail submit')['data']['apply_id'];
    $svc->m43FailOnFactoryId = $factoryB;
    $failGen = decide($aFail, $pm, 'approve');
    $svc->m43FailOnFactoryId = 0;
    ok(denied($failGen) && (int)applyRow($aFail)['status'] === 10 && count(ccRows($aFail)) === 0 && count(billRows($aFail)) === 0, 'D 第二厂家失败整单回滚', $failGen);

    $oCancel = mkOrder();
    $aCancel = toApprovedRoute1($oCancel);
    $occBefore = occ($oCancel);
    asUser(1);
    $cancel = $svc->cancelApply($aCancel, 'M4-3取消作废清单', (int)applyRow($aCancel)['freeze_seq'], 1);
    ok(code0($cancel) && (int)applyRow($aCancel)['status'] === 60, 'D 有清单仍可取消', $cancel);
    $voided = billRows($aCancel);
    ok(count($voided) === 1 && (int)$voided[0]['bill_status'] === 60, 'D 取消同事务作废清单', $voided);
    same($occBefore - 2, occ($oCancel), 'D 取消占量只释放一次');
    $replayCancel = decide($aCancel, $pm, 'approve');
    ok(code0($replayCancel) && (int)($replayCancel['data']['status'] ?? 0) === 60
        && count(billRows($aCancel)) === 1 && (int)billRows($aCancel)[0]['bill_status'] === 60, 'D 已取消重放不重建清单', $replayCancel);
    $bfCancel = $svc->backfillCcBill($aCancel, '取消后补齐', 1);
    ok(denied($bfCancel), 'D 已取消禁止补齐', $bfCancel);
    asUser($fin);
    $hist = $ccSvc->getCcDetailForViewer($fin, $aCancel, 1);
    ok(code0($hist), 'D 取消后抄送仍可只读追溯', $hist);

    $oRec = mkOrder();
    $aRec = toApprovedRoute1($oRec);
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aRec)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aRec)->delete();
    Db::name('crm_shipping_cc')->where('shipping_apply_id', $aRec)->delete();
    asUser(1);
    must(OrderRecycleService::deleteOrder($oRec['id'], 'iso recycle'), 'recycle order');
    $bfRec = $svc->backfillCcBill($aRec, '回收期间补齐', 1);
    ok(denied($bfRec) && count(billRows($aRec)) === 0, 'D 订单回收期间不补齐', $bfRec);
    $cancelRec = $svc->cancelApply($aRec, '回收后仍取消', (int)applyRow($aRec)['freeze_seq'], 1);
    ok(code0($cancelRec) && (int)applyRow($aRec)['status'] === 60, 'D 已回收订单仍可取消', $cancelRec);

    $aFr = toApprovedRoute1(mkOrder());
    asUser(1);
    must($svc->freezeApply($aFr, '冻结后不生成', (int)applyRow($aFr)['freeze_seq']), 'freeze50');
    Db::name('crm_shipping_cc')->where('shipping_apply_id', $aFr)->delete();
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aFr)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aFr)->delete();
    $bfFr = $svc->backfillCcBill($aFr, '冻结补齐', 1);
    ok(denied($bfFr), 'D 冻结期间不补齐', $bfFr);

    $oC = mkOrder();
    $aC = mkApply($oC);
    $w1 = spawn(['aid' => $pm, 'op' => 'decide', 'hold' => 800, 'decision' => 'approve', 'params' => ['apply_id' => $aC, 'task_id' => taskOf($aC, $pm, 1), 'opinion' => '']]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['aid' => 1, 'op' => 'freeze', 'wait' => $w1[1] . '.held', 'params' => ['apply_id' => $aC, 'reason' => '审批后冻结', 'seq' => 0]]);
    $j1 = joinWorker($w1);
    $j2 = joinWorker($w2);
    ok(code0($j1['res']) && (int)applyRow($aC)['status'] === 50 && count(billRows($aC)) === 1, 'D 审批生成先成功', ['j1' => $j1, 'j2' => $j2]);

    $aC2 = toApprovedRoute1(mkOrder());
    $w3 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aC2, 'reason' => '取消持锁', 'seq' => (int)applyRow($aC2)['freeze_seq'], 'confirm' => 1]]);
    waitFile($w3[1] . '.held');
    $w4 = spawn(['aid' => 1, 'op' => 'backfill', 'wait' => $w3[1] . '.held', 'params' => ['apply_id' => $aC2, 'reason' => '取消后补齐']]);
    $j3 = joinWorker($w3);
    $j4 = joinWorker($w4);
    ok(code0($j3['res']) && denied($j4['res']) && (int)applyRow($aC2)['status'] === 60 && (int)billRows($aC2)[0]['bill_status'] === 60, 'D 取消先成功则补齐失败且清单保持作废', ['j3' => $j3, 'j4' => $j4]);

    $oC3 = mkOrder();
    $aC3 = mkApply($oC3);
    $w5 = spawn(['aid' => 1, 'op' => 'recycle', 'hold' => 800, 'order_id' => $oC3['id']]);
    waitFile($w5[1] . '.held');
    $w6 = spawn(['aid' => $pm, 'op' => 'decide', 'wait' => $w5[1] . '.held', 'decision' => 'approve', 'params' => ['apply_id' => $aC3, 'task_id' => taskOf($aC3, $pm, 1), 'opinion' => '']]);
    $j5 = joinWorker($w5);
    $j6 = joinWorker($w6);
    ok(denied($j6['res']) && (int)applyRow($aC3)['status'] === 10 && count(billRows($aC3)) === 0, 'D 订单回收先成功则最终审批不生成', ['j5' => $j5, 'j6' => $j6]);

    $oC4 = mkOrder();
    $aC4 = mkApply($oC4);
    $w7 = spawn(['aid' => $pm, 'op' => 'decide', 'hold' => 800, 'decision' => 'approve', 'params' => ['apply_id' => $aC4, 'task_id' => taskOf($aC4, $pm, 1), 'opinion' => '']]);
    waitFile($w7[1] . '.held');
    $w8 = spawn(['aid' => 1, 'op' => 'recycle', 'wait' => $w7[1] . '.held', 'order_id' => $oC4['id']]);
    $j7 = joinWorker($w7);
    $j8 = joinWorker($w8);
    ok(code0($j7['res']) && (int)applyRow($aC4)['status'] === 50 && count(billRows($aC4)) === 1, 'D 审批生成先成功后订单回收不半更新', ['j7' => $j7, 'j8' => $j8]);

    $aFzFirst = mkApply(mkOrder());
    $w9 = spawn(['aid' => 1, 'op' => 'freeze', 'hold' => 800, 'params' => ['apply_id' => $aFzFirst, 'reason' => '冻结先成功', 'seq' => 0]]);
    waitFile($w9[1] . '.held');
    $w10 = spawn(['aid' => $pm, 'op' => 'decide', 'wait' => $w9[1] . '.held', 'decision' => 'approve', 'params' => ['apply_id' => $aFzFirst, 'task_id' => taskOf($aFzFirst, $pm, 1), 'opinion' => '']]);
    $j9 = joinWorker($w9);
    $j10 = joinWorker($w10);
    ok(code0($j9['res']) && denied($j10['res']) && (int)applyRow($aFzFirst)['status'] === 10 && count(billRows($aFzFirst)) === 0, 'D 冻结先成功则最终审批不生成', ['j9' => $j9, 'j10' => $j10]);

    $aCancelFirst = toApprovedRoute1(mkOrder());
    $w11 = spawn(['aid' => $pm, 'op' => 'decide', 'decision' => 'approve', 'params' => ['apply_id' => $aCancelFirst, 'task_id' => taskOf($aCancelFirst, $pm, 1), 'opinion' => '']]);
    $w12 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aCancelFirst, 'reason' => '取消持锁后再重放', 'seq' => (int)applyRow($aCancelFirst)['freeze_seq'], 'confirm' => 1]]);
    waitFile($w12[1] . '.held');
    $j11 = joinWorker($w11);
    $j12 = joinWorker($w12);
    ok(code0($j12['res']) && (int)applyRow($aCancelFirst)['status'] === 60 && count(billRows($aCancelFirst)) === 1 && (int)billRows($aCancelFirst)[0]['bill_status'] === 60, 'D 取消与旧审批重放并发不重建清单', ['j11' => $j11, 'j12' => $j12]);

    $aRe = mkApply(mkOrder());
    must(decide($aRe, $pm, 'reject'), 'reject for resubmit');
    same(20, (int)applyRow($aRe)['status'], 'D 经理驳回进入20');
    Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '0']);
    Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '0']);
    must(resubmitRejected($aRe), 'resubmit');
    $reRow = applyRow($aRe);
    $reSnap = snapshotRow($aRe, 2);
    $reHead = json_decode($reSnap['header_json'], true);
    ok((int)$reRow['approval_round'] === 2 && (int)$reRow['cc_super_admin'] === 0 && (int)$reRow['cc_team_leader'] === 0
        && (int)$reSnap['snapshot_schema_version'] === 2 && (int)$reHead['cc_super_admin'] === 0, 'D 再次提交写入当前开关快照', ['row' => $reRow, 'head' => $reHead]);
    Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
    Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);

    $o30 = mkOrder([$pm], '10000.00');
    $a30 = mkApply($o30);
    must(decide($a30, $pm, 'approve'), 'to30');
    same(30, (int)applyRow($a30)['status'], 'D 构造待总监申请');
    rewriteSnapshotV1($a30);
    $fail30 = decide($a30, $dir, 'approve', 2);
    ok(denied($fail30) && (int)applyRow($a30)['status'] === 30 && count(ccRows($a30)) === 0, 'D 旧30缺开关最终通过回滚', $fail30);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($a30, 1, 1, '待总监轮次开关补确认', 1), 'confirm30');
    must(decide($a30, $dir, 'approve', 2), 'dir after confirm');
    ok((int)applyRow($a30)['status'] === 50 && count(billRows($a30)) === 1, 'D 旧30确认后最终通过并生成');

    Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => '1']);
    $aMulti = toApprovedRoute1(mkOrder());
    $multiRows = ccRows($aMulti);
    $multiTypes = [];
    foreach ($multiRows as $r) {
        if ((int)$r['user_id'] === 1) {
            $multiTypes[] = $r['cc_type'];
        }
    }
    ok(in_array('super_admin', $multiTypes, true) && in_array('finance', $multiTypes, true), 'D 同人多角色保留多行', $multiTypes);
    $listAdmin = $ccSvc->listMyCc(1, []);
    $agg = 0;
    foreach (($listAdmin['data'] ?? []) as $row) {
        if ((int)$row['apply_id'] === $aMulti) {
            $agg++;
        }
    }
    same(1, $agg, 'D 同人多角色列表不重复计数');
    Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$fin]);

    Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$sales]);
    $aSelf = toApprovedRoute1(mkOrder());
    $selfHit = false;
    foreach (ccRows($aSelf) as $r) {
        if ((int)$r['user_id'] === $sales && $r['cc_type'] === 'finance') {
            $selfHit = true;
        }
    }
    $selfTasks = (int)Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $aSelf)->count();
    ok($selfHit && $selfTasks >= 1 && (int)applyRow($aSelf)['status'] === 50, 'D 申请人兼收件人仍落库且不增审批节点', ['tasks' => $selfTasks]);
    Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$fin]);

    $aUnc = mkApply(mkOrder());
    $svc->fail['commit'] = true;
    $unc = decide($aUnc, $pm, 'approve');
    $svc->fail['commit'] = false;
    ok((int)applyRow($aUnc)['status'] === 50 && count(billRows($aUnc)) === 1 && count(ccRows($aUnc)) > 0, 'D COMMIT不确定后库内审批与生成完整', $unc);
    $replayUnc = decide($aUnc, $pm, 'approve');
    ok(code0($replayUnc) && count(billRows($aUnc)) === 1, 'D COMMIT不确定后重放不重建', $replayUnc);

    $aGenFail = mkApply(mkOrder());
    $logBefore = (int)Db::name('crm_shipping_approval_log')->where('shipping_apply_id', $aGenFail)->count();
    $svc->m43FailOnFactoryId = $factoryA;
    $genFail = decide($aGenFail, $pm, 'approve');
    $svc->m43FailOnFactoryId = 0;
    ok(denied($genFail) && (int)applyRow($aGenFail)['status'] === 10
        && (int)Db::name('crm_shipping_approval_log')->where('shipping_apply_id', $aGenFail)->count() === $logBefore, 'D 生成失败审计随事务回滚', $genFail);

    asUser($fin);
    $rawDetail = $ccSvc->getCcDetailForViewer($fin, $aRead, (int)applyRow($aRead)['approval_round']);
    $shipMask = new CcBillTestShip($svc);
    $maskMethod = new ReflectionMethod($shipMask, 'maskShippingOutput');
    $maskMethod->setAccessible(true);
    $masked = $maskMethod->invoke($shipMask, $rawDetail['data']);
    $phone = (string)($masked['apply']['customer_phone'] ?? $masked['apply']['receiver_phone'] ?? '');
    ok($phone !== '' && strpos($phone, '13812345678') === false, 'D 抄送详情沿用原手机号脱敏', $masked['apply'] ?? $phone);

    $ship = new CcBillTestShip($svc);
    asUser($fin);
    $request->withGet(['apply_id' => $aRead, 'round' => 1]);
    $html = $ship->ccDetail();
    ok($html === 'ship/cc_detail' || (is_array($html) && isset($html['error'])), 'D 抄送详情入口可调度', $html);

    // ---- 本轮四类边界补修 ----
    $aFix = mkApply(mkOrder());
    rewriteSnapshotV1($aFix);
    $hashFix = (string)snapshotRow($aFix)['payload_hash'];
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aFix, 1, 1, '确认A', 1), 'fix confirm A');
    $corr = $ccSvc->saveSwitchConfirm($aFix, 0, 1, '生成前更正为部分关闭', 1);
    ok(code0($corr), 'D 未生成前允许更正确认', $corr);
    $corrLog = json_decode((string)Db::name('crm_shipping_approval_log')->where('id', (int)$corr['data']['log_id'])->value('opinion'), true);
    ok((int)($corrLog['previous_log_id'] ?? 0) > 0, 'D 更正确认保留新旧关系', $corrLog);
    must($ccSvc->saveSwitchConfirm($aFix, 0, 1, '生成前更正为部分关闭', 1), 'idem before gen');
    $idemBefore = $ccSvc->saveSwitchConfirm($aFix, 0, 1, '重复确认', 1);
    ok(code0($idemBefore) && !empty($idemBefore['data']['idempotent']), 'D 未生成前相同确认幂等', $idemBefore);
    must(decide($aFix, $pm, 'approve'), 'fix approve');
    $ccFix = ccRows($aFix);
    $billFix = billRows($aFix);
    $logFix = (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aFix, 'action' => 'cc_switch_confirm'])->count();
    asUser(1);
    $chgB = $ccSvc->saveSwitchConfirm($aFix, 1, 1, '完成生成后改B', 1);
    ok(denied($chgB) && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aFix, 'action' => 'cc_switch_confirm'])->count() === $logFix, 'D 确认A生成后改B拒绝且不写审计', $chgB);
    ok(count(ccRows($aFix)) === count($ccFix) && count(billRows($aFix)) === count($billFix), 'D 改B失败后原结果保持完整');
    $typesFix = array_map(function ($r) { return $r['cc_type']; }, ccRows($aFix));
    ok(!in_array('super_admin', $typesFix, true) && in_array('team_leader', $typesFix, true), 'D 生成依据仍为更正后的确认', $typesFix);
    $idemA = $ccSvc->saveSwitchConfirm($aFix, 0, 1, '完成后重复A', 1);
    ok(code0($idemA) && !empty($idemA['data']['idempotent'])
        && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aFix, 'action' => 'cc_switch_confirm'])->count() === $logFix, 'D 完成后重复确认A幂等且不新增审计', $idemA);
    same($hashFix, (string)snapshotRow($aFix)['payload_hash'], 'D 补修后v1快照哈希不被改写');

    $aPart = mkApply(mkOrder());
    rewriteSnapshotV1($aPart);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aPart, 1, 1, '部分结果确认A', 1), 'part A');
    must(decide($aPart, $pm, 'approve'), 'part approve');
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aPart)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aPart)->delete();
    $partChg = $ccSvc->saveSwitchConfirm($aPart, 0, 0, '部分抄送后改依据', 1);
    ok(denied($partChg) && count(ccRows($aPart)) > 0, 'D 部分结果存在时也不能改依据', $partChg);

    $aV2 = toApprovedRoute1(mkOrder());
    $hashV2 = (string)snapshotRow($aV2)['payload_hash'];
    same(2, (int)snapshotRow($aV2)['snapshot_schema_version'], 'D 新提交保持v2');
    same($hashV2, (string)snapshotRow($aV2)['payload_hash'], 'D 正常v2快照哈希稳定');

    $oMiss = mkOrder([$pm]);
    asUser($sales);
    $missPayload = payload($oMiss, [
        'items' => [
            ['order_item_id' => $oMiss['items'][0], 'apply_qty' => 1, 'apply_product_name' => '缺行甲', 'apply_spec_model' => 'A', 'factory_id' => $factoryA, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '10.00', 'remark' => 'm1'],
            ['order_item_id' => $oMiss['items'][0], 'apply_qty' => 1, 'apply_product_name' => '缺行乙', 'apply_spec_model' => 'B', 'factory_id' => $factoryA, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '20.00', 'remark' => 'm2'],
        ],
    ]);
    $aMiss = (int)must($svc->submitApply($missPayload), 'miss submit')['data']['apply_id'];
    must(decide($aMiss, $pm, 'approve'), 'miss approve');
    $missBill = billRows($aMiss)[0];
    $missItems = Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $missBill['id'])->order('id')->select();
    $keepMissId = (int)$missItems[0]['id'];
    $keepMissPk = (int)$missItems[0]['shipping_apply_item_id'];
    Db::name('crm_shipping_factory_bill_item')->where('id', (int)$missItems[1]['id'])->delete();
    asUser(1);
    $bfMiss = $svc->backfillCcBill($aMiss, '缺一条明细补齐', 1);
    $afterMiss = Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $missBill['id'])->select();
    ok(code0($bfMiss) && count($afterMiss) === 2, 'D 已有主表缺1条明细可补齐', $bfMiss);
    $kept = Db::name('crm_shipping_factory_bill_item')->where('id', $keepMissId)->find();
    ok(!empty($kept) && (int)$kept['shipping_apply_item_id'] === $keepMissPk, 'D 补齐保留原明细主键');
    same((string)$missBill['bill_no'], (string)billRows($aMiss)[0]['bill_no'], 'D 补齐不改清单编号');
    same((string)$missBill['generated_at'], (string)billRows($aMiss)[0]['generated_at'], 'D 补齐不改生成时间');

    $aEmpty = toApprovedRoute1(mkOrder());
    $emptyBill = billRows($aEmpty)[0];
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $emptyBill['id'])->delete();
    asUser(1);
    $bfEmpty = $svc->backfillCcBill($aEmpty, '主表无明细补齐', 1);
    ok(code0($bfEmpty) && (int)Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $emptyBill['id'])->count() === 1, 'D 已有主表尚无明细可补齐', $bfEmpty);

    $oMix = mkOrder([$pm]);
    asUser($sales);
    $mixPayload = payload($oMix, [
        'items' => [
            ['order_item_id' => $oMix['items'][0], 'apply_qty' => 1, 'apply_product_name' => '厂A1', 'apply_spec_model' => 'A', 'factory_id' => $factoryA, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '1.00', 'remark' => ''],
            ['order_item_id' => $oMix['items'][0], 'apply_qty' => 1, 'apply_product_name' => '厂A2', 'apply_spec_model' => 'B', 'factory_id' => $factoryA, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '2.00', 'remark' => ''],
            ['order_item_id' => $oMix['items'][0], 'apply_qty' => 1, 'apply_product_name' => '厂B1', 'apply_spec_model' => 'C', 'factory_id' => $factoryB, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '3.00', 'remark' => ''],
        ],
    ]);
    $aMix = (int)must($svc->submitApply($mixPayload), 'mix submit')['data']['apply_id'];
    must(decide($aMix, $pm, 'approve'), 'mix approve');
    $mixBills = billRows($aMix);
    $billMixA = null;
    $billMixB = null;
    foreach ($mixBills as $b) {
        if ((int)$b['factory_id'] === $factoryA) { $billMixA = $b; }
        if ((int)$b['factory_id'] === $factoryB) { $billMixB = $b; }
    }
    $mixAItems = Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $billMixA['id'])->order('id')->select();
    Db::name('crm_shipping_factory_bill_item')->where('id', (int)$mixAItems[1]['id'])->delete();
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $billMixB['id'])->delete();
    Db::name('crm_shipping_factory_bill')->where('id', $billMixB['id'])->delete();
    asUser(1);
    $bfMix = $svc->backfillCcBill($aMix, '多厂家部分缺失补齐', 1);
    ok(code0($bfMix) && count(billRows($aMix)) === 2
        && (int)Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aMix)->count() === 3, 'D 多厂家部分完整部分缺明细部分整张缺失可补齐', $bfMix);

    $aConflict = toApprovedRoute1(mkOrder());
    $cBill = billRows($aConflict)[0];
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $cBill['id'])->update(['apply_qty' => 9]);
    asUser(1);
    $bfConflict = $svc->backfillCcBill($aConflict, '冲突明细', 1);
    ok(denied($bfConflict) && strpos((string)$bfConflict['msg'], '数量') !== false, 'D 已有明细冲突拒绝', $bfConflict);
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $cBill['id'])->update(['apply_qty' => 2]);
    Db::name('crm_shipping_factory_bill_item')->insert([
        'factory_bill_id' => $cBill['id'], 'shipping_apply_id' => $aConflict, 'shipping_apply_item_id' => 99999901,
        'order_item_id' => 1, 'apply_line_no' => 99, 'product_name' => '多余', 'spec_model' => 'X', 'unit' => '台',
        'apply_qty' => 1, 'purchase_unit_price' => '1.00', 'purchase_amount' => '1.00', 'remark' => '', 'create_time' => date('Y-m-d H:i:s'),
    ]);
    asUser(1);
    $bfExtra = $svc->backfillCcBill($aConflict, '多余行', 1);
    ok(denied($bfExtra) && strpos((string)$bfExtra['msg'], '多余') !== false, 'D 多余明细行拒绝', $bfExtra);
    Db::name('crm_shipping_factory_bill_item')->where(['factory_bill_id' => $cBill['id'], 'shipping_apply_item_id' => 99999901])->delete();
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $cBill['id'])->update(['shipping_apply_id' => $aConflict + 999]);
    asUser(1);
    $bfRel = $svc->backfillCcBill($aConflict, '错误关联', 1);
    ok(denied($bfRel) && (strpos((string)$bfRel['msg'], '所属申请') !== false || strpos((string)$bfRel['msg'], '明细') !== false), 'D 错误关联拒绝', $bfRel);

    $oRoll = mkOrder([$pm]);
    asUser($sales);
    $rollPayload = payload($oRoll, [
        'items' => [
            ['order_item_id' => $oRoll['items'][0], 'apply_qty' => 1, 'apply_product_name' => '滚1', 'apply_spec_model' => 'A', 'factory_id' => $factoryA, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '1.00', 'remark' => ''],
            ['order_item_id' => $oRoll['items'][0], 'apply_qty' => 1, 'apply_product_name' => '滚2', 'apply_spec_model' => 'B', 'factory_id' => $factoryA, 'apply_unit_price' => '10.00', 'apply_purchase_unit_price' => '1.00', 'remark' => ''],
        ],
    ]);
    $aRoll = (int)must($svc->submitApply($rollPayload), 'roll submit')['data']['apply_id'];
    must(decide($aRoll, $pm, 'approve'), 'roll approve');
    $rollBill = billRows($aRoll)[0];
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $rollBill['id'])->delete();
    asUser(1);
    $svc->m43FailAfterItemInserts = 1;
    $bfRoll = $svc->backfillCcBill($aRoll, '第二条补插失败', 1);
    $svc->m43FailAfterItemInserts = 0;
    ok(denied($bfRoll) && (int)Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $rollBill['id'])->count() === 0, 'D 第二条补插失败后整体回滚', $bfRoll);

    $aConc = toApprovedRoute1(mkOrder());
    $concBill = billRows($aConc)[0];
    Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $concBill['id'])->delete();
    $wB1 = spawn(['aid' => 1, 'op' => 'backfill', 'params' => ['apply_id' => $aConc, 'reason' => '并发补齐1']]);
    $wB2 = spawn(['aid' => 1, 'op' => 'backfill', 'params' => ['apply_id' => $aConc, 'reason' => '并发补齐2']]);
    $jB1 = joinWorker($wB1);
    $jB2 = joinWorker($wB2);
    ok((code0($jB1['res']) || code0($jB2['res']))
        && (int)Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $concBill['id'])->count() === 1
        && count(billRows($aConc)) === 1, 'D 两个补齐请求并发不重复插入', ['j1' => $jB1, 'j2' => $jB2]);

    $aField = toApprovedRoute1(mkOrder());
    $fBill = billRows($aField)[0];
    $fItem = Db::name('crm_shipping_factory_bill_item')->where('factory_bill_id', $fBill['id'])->find();
    $applyField = applyRow($aField);
    ok(!empty($svc->verifyM43CompletenessReadonly($applyField, false)['ok']), 'D 正常完整清单核验通过');
    Db::name('crm_shipping_factory_bill')->where('id', $fBill['id'])->update(['receiver_address' => '另一地址']);
    $badAddr = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badAddr['ok']) && strpos((string)$badAddr['reason'], '地址') !== false, 'D 数量金额不变仅地址不同拒绝', $badAddr);
    Db::name('crm_shipping_factory_bill')->where('id', $fBill['id'])->update(['receiver_address' => $fBill['receiver_address']]);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['product_name' => '改名']);
    $badName = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badName['ok']) && strpos((string)$badName['reason'], '产品名称') !== false, 'D 产品名不同拒绝', $badName);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['product_name' => $fItem['product_name'], 'spec_model' => '改规格']);
    $badSpec = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badSpec['ok']) && strpos((string)$badSpec['reason'], '规格') !== false, 'D 规格不同拒绝', $badSpec);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['spec_model' => $fItem['spec_model'], 'unit' => '箱']);
    $badUnit = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badUnit['ok']) && strpos((string)$badUnit['reason'], '单位') !== false, 'D 单位不同拒绝', $badUnit);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['unit' => $fItem['unit'], 'remark' => '改备注']);
    $badRemark = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badRemark['ok']) && strpos((string)$badRemark['reason'], '备注') !== false, 'D 备注不同拒绝', $badRemark);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['remark' => $fItem['remark'], 'order_item_id' => ((int)$fItem['order_item_id']) + 7]);
    $badOi = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badOi['ok']) && strpos((string)$badOi['reason'], '订单产品行') !== false, 'D order_item_id错误拒绝', $badOi);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['order_item_id' => $fItem['order_item_id']]);
    Db::name('crm_shipping_factory_bill')->where('id', $fBill['id'])->update(['order_id' => ((int)$fBill['order_id']) + 8, 'factory_name' => '改厂家', 'shipping_method' => '自提']);
    $badHead = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(empty($badHead['ok']), 'D 订单厂家或发货要求不同拒绝', $badHead);
    Db::name('crm_shipping_factory_bill')->where('id', $fBill['id'])->update([
        'order_id' => $fBill['order_id'], 'factory_name' => $fBill['factory_name'], 'shipping_method' => $fBill['shipping_method'],
        'purchase_amount_total' => '100.0',
    ]);
    $moneyEq = $svc->verifyM43CompletenessReadonly($applyField, false);
    ok(!empty($moneyEq['ok']), 'D 金额等价格式可通过定点比较', $moneyEq);
    Db::name('crm_shipping_factory_bill')->where('id', $fBill['id'])->update(['purchase_amount_total' => $fBill['purchase_amount_total']]);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['spec_model' => null]);
    Db::name('crm_shipping_apply_item')->where('id', $fItem['shipping_apply_item_id'])->update(['apply_spec_model' => '']);
    $snapKeep = snapshotRow($aField);
    $nullSpec = $svc->verifyM43CompletenessReadonly(applyRow($aField), false);
    ok(empty($nullSpec['ok']), 'D 申请明细规格被改空后拒绝且不改快照', $nullSpec);
    same((string)$snapKeep['payload_hash'], (string)snapshotRow($aField)['payload_hash'], 'D 核验失败不改快照哈希');
    Db::name('crm_shipping_apply_item')->where('id', $fItem['shipping_apply_item_id'])->update(['apply_spec_model' => $fItem['spec_model']]);
    Db::name('crm_shipping_factory_bill_item')->where('id', $fItem['id'])->update(['spec_model' => $fItem['spec_model']]);

    $aRound = toApprovedRoute1(mkOrder());
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aRound)->update(['approval_round' => 9]);
    asUser(1);
    $badRound = $svc->backfillCcBill($aRound, '轮次错', 1);
    ok(denied($badRound), 'D 清单轮次错误拒绝补齐', $badRound);

    $aVoid = toApprovedRoute1(mkOrder());
    asUser(1);
    must($svc->cancelApply($aVoid, '作废后核验', (int)applyRow($aVoid)['freeze_seq'], 1), 'void cancel');
    $voidOk = $svc->verifyM43CompletenessReadonly(applyRow($aVoid), true);
    ok(!empty($voidOk['ok']), 'D 合法作废后历史核验仍通过', $voidOk);

    $aUncB = toApprovedRoute1(mkOrder());
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aUncB)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aUncB)->delete();
    asUser(1);
    $svc->m43FailBeforeBackfillCommit = true;
    $preFail = $svc->backfillCcBill($aUncB, '提交前失败', 1);
    $svc->m43FailBeforeBackfillCommit = false;
    ok(denied($preFail) && empty($preFail['data']['result_uncertain']) && count(billRows($aUncB)) === 0, 'D 补齐提交前异常按未提交失败', $preFail);
    $svc->fail['commit'] = true;
    $uncB = $svc->backfillCcBill($aUncB, '提交后模拟抛错', 1);
    $svc->fail['commit'] = false;
    ok(!empty($uncB['data']['result_uncertain']) && count(billRows($aUncB)) === 1, 'D 补齐COMMIT成功后模拟抛错返回不确定（Mock，非真实断线）', $uncB);

    $aAud = mkApply(mkOrder());
    rewriteSnapshotV1($aAud);
    asUser(1);
    $ccSvc->fail['audit'] = true;
    $audFail = $ccSvc->saveSwitchConfirm($aAud, 1, 1, '审计失败', 1);
    $ccSvc->fail['audit'] = false;
    ok(denied($audFail) && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aAud, 'action' => 'cc_switch_confirm'])->count() === 0, 'D 确认审计写入失败不落成功记录', $audFail);
    $ccSvc->fail['before_commit'] = true;
    $preC = $ccSvc->saveSwitchConfirm($aAud, 1, 1, '确认提交前失败', 1);
    $ccSvc->fail['before_commit'] = false;
    ok(denied($preC) && empty($preC['data']['result_uncertain'])
        && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aAud, 'action' => 'cc_switch_confirm'])->count() === 0, 'D 确认提交前异常回滚', $preC);
    $ccSvc->fail['commit'] = true;
    $uncC = $ccSvc->saveSwitchConfirm($aAud, 1, 1, '确认提交后模拟抛错', 1);
    $ccSvc->fail['commit'] = false;
    ok(!empty($uncC['data']['result_uncertain'])
        && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aAud, 'action' => 'cc_switch_confirm'])->count() === 1, 'D 确认COMMIT成功后模拟抛错返回不确定（Mock，非真实断线）', $uncC);

    asUser(1);
    Db::startTrans();
    $nestedB = $svc->backfillCcBill($aUncB, '外层事务补齐', 1);
    $nestedStill = true;
    try {
        $pdo = Db::connect()->getConnection()->getPdo();
        $nestedStill = $pdo && $pdo->inTransaction();
    } catch (Throwable $e) {
        $nestedStill = false;
    }
    Db::rollback();
    ok(denied($nestedB) && $nestedStill, 'D 补齐拒绝意外嵌套且不提交外层事务', $nestedB);
    Db::startTrans();
    $nestedC = $ccSvc->saveSwitchConfirm($aAud, 1, 1, '外层确认', 1);
    $nestedStill2 = false;
    try {
        $pdo = Db::connect()->getConnection()->getPdo();
        $nestedStill2 = $pdo && $pdo->inTransaction();
    } catch (Throwable $e) {
        $nestedStill2 = false;
    }
    Db::rollback();
    ok(denied($nestedC) && $nestedStill2, 'D 确认拒绝意外嵌套且不提交外层事务', $nestedC);

    $aWait = mkApply(mkOrder());
    rewriteSnapshotV1($aWait);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aWait, 1, 1, '等待前确认', 1), 'wait pre');
    $wHold = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold' => 1200, 'then_status' => 60, 'params' => ['apply_id' => $aWait]]);
    waitFile($wHold[1] . '.held');
    $wConf = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wHold[1] . '.held', 'params' => ['apply_id' => $aWait, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '等锁期间取消']]);
    $jHold = joinWorker($wHold);
    $jConf = joinWorker($wConf);
    ok(code0($jHold['res']) && denied($jConf['res'])
        && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aWait, 'action' => 'cc_switch_confirm'])->count() === 1, 'D 等锁期间取消后确认拒绝', ['h' => $jHold, 'c' => $jConf]);

    $aRoundWait = mkApply(mkOrder());
    rewriteSnapshotV1($aRoundWait);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aRoundWait, 1, 1, '轮次等待前确认', 1), 'round pre');
    $wHoldR = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold' => 1200, 'then_round' => 2, 'params' => ['apply_id' => $aRoundWait]]);
    waitFile($wHoldR[1] . '.held');
    $wConfR = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wHoldR[1] . '.held', 'params' => ['apply_id' => $aRoundWait, 'cc_super_admin' => 0, 'cc_team_leader' => 1, 'reason' => '等锁期间换轮次']]);
    joinWorker($wHoldR);
    $jConfR = joinWorker($wConfR);
    ok(denied($jConfR['res']), 'D 等锁期间切换轮次后确认拒绝', $jConfR);

    $aDis = mkApply(mkOrder());
    rewriteSnapshotV1($aDis);
    $wHoldD = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold' => 1500, 'params' => ['apply_id' => $aDis]]);
    waitFile($wHoldD[1] . '.held');
    $wConfD = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wHoldD[1] . '.held', 'params' => ['apply_id' => $aDis, 'cc_super_admin' => 1, 'cc_team_leader' => 1, 'reason' => '等锁停用']]);
    waitFile($wConfD[1] . '.started');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    joinWorker($wHoldD);
    $jConfD = joinWorker($wConfD);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    ok(denied($jConfD['res'])
        && (int)Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $aDis, 'action' => 'cc_switch_confirm'])->count() === 0, 'D 等锁期间停用账号确认拒绝', $jConfD);

    $aBfDis = toApprovedRoute1(mkOrder());
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aBfDis)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aBfDis)->delete();
    Db::name('crm_shipping_cc')->where('shipping_apply_id', $aBfDis)->delete();
    $wHoldBf = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold' => 1500, 'params' => ['apply_id' => $aBfDis]]);
    waitFile($wHoldBf[1] . '.held');
    $wBf = spawn(['aid' => 1, 'op' => 'backfill', 'wait' => $wHoldBf[1] . '.held', 'params' => ['apply_id' => $aBfDis, 'reason' => '等锁停用补齐']]);
    waitFile($wBf[1] . '.started');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    joinWorker($wHoldBf);
    $jBf = joinWorker($wBf);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    ok(denied($jBf['res']) && count(billRows($aBfDis)) === 0, 'D 补齐等锁期间管理员停用拒绝', $jBf);

    $oLink = mkOrder();
    $aLink = toApprovedRoute1($oLink);
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aLink)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aLink)->delete();
    Db::name('crm_shipping_cc')->where('shipping_apply_id', $aLink)->delete();
    $wHoldL = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold' => 1200, 'params' => ['apply_id' => $aLink]]);
    waitFile($wHoldL[1] . '.held');
    $wBfL = spawn(['aid' => 1, 'op' => 'backfill', 'wait' => $wHoldL[1] . '.held', 'params' => ['apply_id' => $aLink, 'reason' => '关联变化补齐']]);
    waitFile($wBfL[1] . '.started');
    Db::name('crm_shipping_apply')->where('id', $aLink)->update(['order_id' => ((int)$oLink['id']) + 999999]);
    joinWorker($wHoldL);
    $jBfL = joinWorker($wBfL);
    ok(denied($jBfL['res']) && count(billRows($aLink)) === 0, 'D 补齐期间订单申请关联变化拒绝', $jBfL);
    Db::name('crm_shipping_apply')->where('id', $aLink)->update(['order_id' => $oLink['id']]);

    $aRace = mkApply(mkOrder());
    rewriteSnapshotV1($aRace);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aRace, 1, 1, '并发确认A', 1), 'race A');
    $wDec = spawn(['aid' => $pm, 'op' => 'decide', 'hold' => 900, 'decision' => 'approve', 'params' => ['apply_id' => $aRace, 'task_id' => taskOf($aRace, $pm, 1), 'opinion' => '']]);
    waitFile($wDec[1] . '.held');
    $wChg = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wDec[1] . '.held', 'params' => ['apply_id' => $aRace, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '审批持锁后改确认']]);
    $jDec = joinWorker($wDec);
    $jChg = joinWorker($wChg);
    $raceTypes = array_map(function ($r) { return $r['cc_type']; }, ccRows($aRace));
    ok(code0($jDec['res']) && denied($jChg['res']) && in_array('super_admin', $raceTypes, true), 'D 确认与最终审批并发结果依据一致', ['d' => $jDec, 'c' => $jChg, 't' => $raceTypes]);

    // ---- 锁后当前读与管理员复核并发 ----
    $relDis = $tmpDir . DIRECTORY_SEPARATOR . 'rel_dis_' . bin2hex(random_bytes(3));
    $aDis2 = mkApply(mkOrder());
    rewriteSnapshotV1($aDis2);
    $wHoldDis = spawn(['aid' => 1, 'op' => 'lock_apply', 'hold_until' => $relDis, 'params' => ['apply_id' => $aDis2]]);
    waitFile($wHoldDis[1] . '.held');
    $wConfDis = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wHoldDis[1] . '.held', 'sync_before_lock' => 1, 'params' => ['apply_id' => $aDis2, 'cc_super_admin' => 1, 'cc_team_leader' => 1, 'reason' => '前置通过后等锁停用']]);
    waitFile($wConfDis[1] . '.waiting');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    file_put_contents($relDis, '1');
    $jHoldDis = joinWorker($wHoldDis);
    $jConfDis = joinWorker($wConfDis);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    ok(code0($jHoldDis['res']) && denied($jConfDis['res'])
        && count(confirmLogs($aDis2)) === 0, 'D 前置通过后等锁停用管理员拒绝且不写确认', ['h' => $jHoldDis, 'c' => $jConfDis, 'logs' => confirmLogs($aDis2)]);

    $aSnap = mkApply(mkOrder());
    rewriteSnapshotV1($aSnap);
    asUser(1);
    $l0 = must($ccSvc->saveSwitchConfirm($aSnap, 1, 1, '原有效确认L0', 1), 'L0');
    $l0Id = (int)$l0['data']['log_id'];
    $relL1 = $tmpDir . DIRECTORY_SEPARATOR . 'rel_l1_' . bin2hex(random_bytes(3));
    $wL1 = spawn(['aid' => 1, 'op' => 'confirm_switch', 'hold_until' => $relL1, 'params' => ['apply_id' => $aSnap, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '等待期间写入L1']]);
    waitFile($wL1[1] . '.held');
    $wL0again = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wL1[1] . '.held', 'sync_before_lock' => 1, 'params' => ['apply_id' => $aSnap, 'cc_super_admin' => 1, 'cc_team_leader' => 1, 'reason' => '按L0内容再次提交']]);
    waitFile($wL0again[1] . '.waiting');
    file_put_contents($relL1, '1');
    $jL1 = joinWorker($wL1);
    $jL0again = joinWorker($wL0again);
    $logsAfterCorr = confirmLogs($aSnap);
    $l1Id = (int)($jL1['res']['data']['log_id'] ?? 0);
    $l2Id = (int)($jL0again['res']['data']['log_id'] ?? 0);
    $l2Op = [];
    foreach ($logsAfterCorr as $row) {
        if ((int)$row['id'] === $l2Id) {
            $l2Op = confirmOpinion($row);
        }
    }
    ok(code0($jL1['res']) && code0($jL0again['res']) && empty($jL0again['res']['data']['idempotent'])
        && strpos((string)($jL0again['res']['msg'] ?? ''), '此前已保存') === false
        && count($logsAfterCorr) === 3, 'D 等锁期间新确认提交后旧内容按更正处理', ['l1' => $jL1, 'cur' => $jL0again, 'n' => count($logsAfterCorr)]);
    ok($l1Id > $l0Id && $l2Id > $l1Id
        && (int)($l2Op['previous_log_id'] ?? 0) === $l1Id
        && (int)($l2Op['supersedes_log_id'] ?? 0) === $l1Id
        && (int)($l2Op['previous_log_id'] ?? 0) !== $l0Id, 'D 更正链 previous/supersedes 指向L1而非L0', ['l0' => $l0Id, 'l1' => $l1Id, 'l2' => $l2Id, 'op' => $l2Op]);

    $relIdem = $tmpDir . DIRECTORY_SEPARATOR . 'rel_idem_' . bin2hex(random_bytes(3));
    $aIdem = mkApply(mkOrder());
    rewriteSnapshotV1($aIdem);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aIdem, 1, 1, '幂等基线L0', 1), 'idem L0');
    $wIdemL1 = spawn(['aid' => 1, 'op' => 'confirm_switch', 'hold_until' => $relIdem, 'params' => ['apply_id' => $aIdem, 'cc_super_admin' => 0, 'cc_team_leader' => 1, 'reason' => '写入最新L1']]);
    waitFile($wIdemL1[1] . '.held');
    $wIdemSame = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wIdemL1[1] . '.held', 'sync_before_lock' => 1, 'params' => ['apply_id' => $aIdem, 'cc_super_admin' => 0, 'cc_team_leader' => 1, 'reason' => '提交与L1相同内容']]);
    waitFile($wIdemSame[1] . '.waiting');
    file_put_contents($relIdem, '1');
    $jIdemL1 = joinWorker($wIdemL1);
    $jIdemSame = joinWorker($wIdemSame);
    ok(code0($jIdemL1['res']) && code0($jIdemSame['res']) && !empty($jIdemSame['res']['data']['idempotent'])
        && (int)($jIdemSame['res']['data']['log_id'] ?? 0) === (int)($jIdemL1['res']['data']['log_id'] ?? 0)
        && count(confirmLogs($aIdem)) === 2, 'D 等锁后与最新确认相同则幂等不新增日志', ['l1' => $jIdemL1, 'same' => $jIdemSame, 'n' => count(confirmLogs($aIdem))]);

    $relGen = $tmpDir . DIRECTORY_SEPARATOR . 'rel_gen_' . bin2hex(random_bytes(3));
    $aGenWait = mkApply(mkOrder());
    rewriteSnapshotV1($aGenWait);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aGenWait, 1, 1, '生成前确认', 1), 'gen wait L0');
    $genLogN = count(confirmLogs($aGenWait));
    $wGen = spawn(['aid' => $pm, 'op' => 'decide', 'hold_until' => $relGen, 'decision' => 'approve', 'sync_before_apply_lock' => 1, 'params' => ['apply_id' => $aGenWait, 'task_id' => taskOf($aGenWait, $pm, 1), 'opinion' => '']]);
    waitFile($wGen[1] . '.held');
    $wGenChg = spawn(['aid' => 1, 'op' => 'confirm_switch', 'wait' => $wGen[1] . '.held', 'sync_before_lock' => 1, 'params' => ['apply_id' => $aGenWait, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '生成持锁期间改确认']]);
    waitFile($wGenChg[1] . '.waiting');
    file_put_contents($relGen, '1');
    $jGen = joinWorker($wGen);
    $jGenChg = joinWorker($wGenChg);
    $ccAfterGen = ccRows($aGenWait);
    $billAfterGen = billRows($aGenWait);
    ok(code0($jGen['res']) && denied($jGenChg['res'])
        && count($ccAfterGen) > 0 && count($billAfterGen) > 0
        && count(confirmLogs($aGenWait)) === $genLogN, 'D 等待期间生成后不同确认拒绝且结果不变', ['g' => $jGen, 'c' => $jGenChg, 'cc' => count($ccAfterGen), 'bill' => count($billAfterGen), 'logs' => count(confirmLogs($aGenWait))]);
    $ccKeep = $ccAfterGen;
    $billKeep = $billAfterGen;
    ok(count(ccRows($aGenWait)) === count($ccKeep) && count(billRows($aGenWait)) === count($billKeep), 'D 生成后拒绝确认不改抄送清单行数');

    $relRace = $tmpDir . DIRECTORY_SEPARATOR . 'rel_race_' . bin2hex(random_bytes(3));
    $aRace2 = mkApply(mkOrder());
    rewriteSnapshotV1($aRace2);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aRace2, 1, 1, '审批并发L0', 1), 'race2 L0');
    $wRaceL1 = spawn(['aid' => 1, 'op' => 'confirm_switch', 'hold_until' => $relRace, 'params' => ['apply_id' => $aRace2, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '审批前写入L1']]);
    waitFile($wRaceL1[1] . '.held');
    $wRaceDec = spawn(['aid' => $pm, 'op' => 'decide', 'wait' => $wRaceL1[1] . '.held', 'sync_before_apply_lock' => 1, 'decision' => 'approve', 'params' => ['apply_id' => $aRace2, 'task_id' => taskOf($aRace2, $pm, 1), 'opinion' => '']]);
    waitFile($wRaceDec[1] . '.waiting');
    file_put_contents($relRace, '1');
    $jRaceL1 = joinWorker($wRaceL1);
    $jRaceDec = joinWorker($wRaceDec);
    $race2Types = array_map(function ($r) { return $r['cc_type']; }, ccRows($aRace2));
    ok(code0($jRaceL1['res']) && code0($jRaceDec['res'])
        && !in_array('super_admin', $race2Types, true) && !in_array('team_leader', $race2Types, true)
        && count(billRows($aRace2)) === 1, 'D 确认与最终审批并发时生成依据为最新确认', ['l1' => $jRaceL1, 'd' => $jRaceDec, 't' => $race2Types]);

    $relBf = $tmpDir . DIRECTORY_SEPARATOR . 'rel_bf_' . bin2hex(random_bytes(3));
    $aBfRace = mkApply(mkOrder());
    rewriteSnapshotV1($aBfRace);
    asUser(1);
    must($ccSvc->saveSwitchConfirm($aBfRace, 1, 1, '补齐并发L0', 1), 'bf L0');
    must(decide($aBfRace, $pm, 'approve'), 'bf approve');
    Db::name('crm_shipping_factory_bill_item')->where('shipping_apply_id', $aBfRace)->delete();
    Db::name('crm_shipping_factory_bill')->where('shipping_apply_id', $aBfRace)->delete();
    Db::name('crm_shipping_cc')->where('shipping_apply_id', $aBfRace)->delete();
    $wBfL1 = spawn(['aid' => 1, 'op' => 'confirm_switch', 'hold_until' => $relBf, 'params' => ['apply_id' => $aBfRace, 'cc_super_admin' => 0, 'cc_team_leader' => 0, 'reason' => '补齐前写入L1']]);
    waitFile($wBfL1[1] . '.held');
    $wBfRace = spawn(['aid' => 1, 'op' => 'backfill', 'wait' => $wBfL1[1] . '.held', 'sync_before_apply_lock' => 1, 'params' => ['apply_id' => $aBfRace, 'reason' => '等待最新确认后补齐']]);
    waitFile($wBfRace[1] . '.waiting');
    file_put_contents($relBf, '1');
    $jBfL1 = joinWorker($wBfL1);
    $jBfRace = joinWorker($wBfRace);
    $bfTypes = array_map(function ($r) { return $r['cc_type']; }, ccRows($aBfRace));
    ok(code0($jBfL1['res']) && code0($jBfRace['res'])
        && !in_array('super_admin', $bfTypes, true) && !in_array('team_leader', $bfTypes, true)
        && count(billRows($aBfRace)) === 1, 'D 确认与历史补齐并发时生成依据为最新确认', ['l1' => $jBfL1, 'b' => $jBfRace, 't' => $bfTypes]);

    $aReadU = toApprovedRoute1(mkOrder());
    asUser($fin);
    $ccSvc->fail['commit'] = true;
    $readUnc = $ccSvc->markMyCcRead($fin, $aReadU, 1);
    $ccSvc->fail['commit'] = false;
    $readRow = Db::name('crm_shipping_cc')->where(['shipping_apply_id' => $aReadU, 'user_id' => $fin])->find();
    ok(!empty($readUnc['data']['result_uncertain']) && (int)$readRow['is_read'] === 1 && !empty($readRow['read_time']), 'D 已读COMMIT不确定不承诺未保存（Mock，非真实断线）', $readUnc);
    $firstUncTime = (string)$readRow['read_time'];
    $readAgain = $ccSvc->markMyCcRead($fin, $aReadU, 1);
    ok(code0($readAgain) && (string)Db::name('crm_shipping_cc')->where(['id' => $readRow['id']])->value('read_time') === $firstUncTime, 'D 不确定后再次已读保持首次时间');

} catch (Throwable $e) {
    ok(false, '隔离库用例异常中断', $e->getMessage() . ' @' . $e->getFile() . ':' . $e->getLine());
}

foreach ($origCfg as $k => $v) {
    Db::name('crm_shipping_config')->where('config_key', $k)->update(['config_value' => $v]);
}
Db::name('admin')->where('admin_id', 1)->update(['is_open' => $origAdminOpen]);
finish();
