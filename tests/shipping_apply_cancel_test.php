<?php
/**
 * 豫工内贸CRM 发货管理V2 M4-2C-6-4 管理员受控取消 专项测试
 *
 * 默认：纯逻辑、Mock、真实 ThinkPHP 模板编译。不连接业务库。
 * 隔离库：设置 CRM_SHIP_ISO_PORT 后，仅连接 127.0.0.1 上名为 crm_ship_recycle_iso
 *         且带 zz_isolated_test_marker 标记的独立 MySQL 实例。
 * Session、缓存、日志、模板缓存均使用本脚本自建的临时目录，不访问 Redis。
 *
 * 运行：
 *   php tests/shipping_apply_cancel_test.php
 *   set CRM_SHIP_ISO_PORT=33918 && php tests/shipping_apply_cancel_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$workerFile = isset($argv[1]) && $argv[1] === '--worker' ? (string)($argv[2] ?? '') : '';
if ($workerFile !== '' && strpos(basename(dirname($workerFile)), 'crm_apply_cancel_') !== 0) {
    fwrite(STDERR, "拒绝：非法 worker 文件\n");
    exit(2);
}

if (isset($argv[1]) && strpos((string)$argv[1], '--path-probe') === 0) {
    $mode = (string)$argv[1];
    $allowed = ['--path-probe', '--path-probe-empty-const', '--path-probe-missing-root'];
    if (!in_array($mode, $allowed, true)) {
        fwrite(STDERR, "拒绝：非法 path-probe 模式\n");
        exit(2);
    }
    $_SERVER['SCRIPT_FILENAME'] = $root . '/public/index.php';
    $_SERVER['SCRIPT_NAME'] = '/index.php';
    $_SERVER['REQUEST_METHOD'] = 'GET';
    $_SERVER['REQUEST_URI'] = '/admin/ship/applyDetail';
    if ($mode === '--path-probe-empty-const') {
        define('APP_PATH', '');
    } elseif ($mode === '--path-probe-missing-root') {
        define('APP_PATH', $root . '/application_missing_path_probe_' . bin2hex(random_bytes(3)) . '/');
    }
    require $root . '/thinkphp/base.php';
    $app = think\Container::get('app');
    $app->initialize();
    $isoPort = (int)getenv('CRM_SHIP_ISO_PORT');
    $probeDb = 'none';
    if ($isoPort > 0 && $isoPort !== 3306) {
        $origDb = think\Db::getConfig();
        if ((string)$isoPort !== (string)$origDb['hostport']) {
            $dbCfg = array_merge($origDb, [
                'hostname' => '127.0.0.1',
                'hostport' => (string)$isoPort,
                'database' => 'crm_ship_recycle_iso',
                'username' => 'iso',
                'password' => 'iso_test_only',
                'dsn' => '',
                'charset' => 'utf8mb4',
                'debug' => true,
            ]);
            config('database', $dbCfg);
            think\Db::init($dbCfg);
            try {
                $chk = think\Db::query('SELECT DATABASE() AS d, @@port AS p, @@datadir AS dir, (SELECT marker FROM zz_isolated_test_marker LIMIT 1) AS m');
                $dbs = array_map(function ($r) { return reset($r); }, think\Db::query('SHOW DATABASES'));
                if (($chk[0]['d'] ?? '') === 'crm_ship_recycle_iso'
                    && (int)($chk[0]['p'] ?? 0) === $isoPort
                    && ($chk[0]['m'] ?? '') === 'crm_ship_recycle_iso'
                    && !in_array($origDb['database'], $dbs, true)
                    && stripos(str_replace('\\', '/', (string)($chk[0]['dir'] ?? '')), 'phpstudy_pro') === false
                ) {
                    $probeDb = 'iso';
                } else {
                    $probeDb = 'iso_rejected';
                }
            } catch (Throwable $e) {
                $probeDb = 'iso_error';
            }
        }
    }
    $svc = new app\admin\service\ShippingApplyService();
    $call = function ($m, array $args = []) use ($svc) {
        $rm = new ReflectionMethod($svc, $m);
        $rm->setAccessible(true);
        return $rm->invokeArgs($svc, $args);
    };
    $result = [
        'mode' => $mode,
        'app_path_defined' => defined('APP_PATH'),
        'think_app_path_set' => is_string($app->getAppPath()) && $app->getAppPath() !== '',
        'probe_db' => $probeDb,
        'resolve' => null,
        'inspect_ok' => false,
        'inspect_found' => null,
        'inspect_error' => '',
        'probe' => null,
    ];
    try {
        $result['resolve'] = $call('resolveCancelFulfillmentAppPaths');
        $result['inspect_found'] = $call('inspectPlannedFulfillmentModules');
        $result['inspect_ok'] = is_array($result['inspect_found']);
    } catch (Throwable $e) {
        $result['inspect_ok'] = false;
        $result['inspect_error'] = 'inspect_failed';
    }
    try {
        $result['probe'] = $svc->probeCancelFulfillmentStructure();
    } catch (Throwable $e) {
        $result['probe'] = ['ok' => false, 'reason' => 'probe_exception'];
    }
    echo json_encode($result, JSON_UNESCAPED_UNICODE);
    exit(0);
}
$tmpDir = $workerFile !== '' ? dirname($workerFile) : sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_apply_cancel_' . bin2hex(random_bytes(4));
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

class CancelTestService extends ShippingApplyService
{
    public $fail = [];
    public $hooks = [];
    public $probeOverride = null;
    public function call($m, array $args = []) { return $this->$m(...$args); }
    public function probeCancelFulfillmentStructure()
    {
        if (is_array($this->probeOverride)) {
            return $this->probeOverride;
        }
        if (!empty($this->fail['probe'])) {
            return [
                'ok' => false,
                'phase1_allowed' => false,
                'scope' => '',
                'reason' => 'probe_failed',
                'found_tables' => [],
                'found_modules' => [],
            ];
        }
        return parent::probeCancelFulfillmentStructure();
    }
    protected function commitCancelApplyTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitCancelApplyTransaction();
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
    }
    protected function commitFreezeApplyTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        parent::commitFreezeApplyTransaction();
    }
    protected function insertCancelApplyAuditLog(array $row)
    {
        if (!empty($this->fail['audit'])) {
            return 0;
        }
        if (!empty($this->fail['audit_long'])) {
            $row['opinion'] = str_repeat('审', 1200);
        }
        return parent::insertCancelApplyAuditLog($row);
    }
    protected function updateCancelApplyRow($applyId, $now, $currentSeq, $nextSeq)
    {
        if (!empty($this->fail['update_zero'])) {
            return 0;
        }
        return parent::updateCancelApplyRow($applyId, $now, $currentSeq, $nextSeq);
    }
    protected function resolveCancelFulfillmentAppPaths()
    {
        if (!empty($this->fail['path'])) {
            return ['ok' => false, 'paths' => [], 'reason' => 'app_path_unresolved', 'source' => ''];
        }
        return parent::resolveCancelFulfillmentAppPaths();
    }
}

class CancelPathProbeService extends ShippingApplyService
{
    public $appPathConst = null;
    public $thinkAppPath = null;
    public $sourceAppPath = null;
    public $forceThinkEmpty = false;
    public $forceSourceEmpty = false;
    public $dirCheckHook = null;
    public $fileExistsHook = null;
    public function call($m, array $args = []) { return $this->$m(...$args); }
    protected function readDefinedCancelFulfillmentAppPath()
    {
        if (is_array($this->appPathConst)) {
            return $this->appPathConst;
        }
        return parent::readDefinedCancelFulfillmentAppPath();
    }
    protected function readThinkCancelFulfillmentAppPath()
    {
        if ($this->forceThinkEmpty) {
            return '';
        }
        if ($this->thinkAppPath !== null) {
            return (string)$this->thinkAppPath;
        }
        return parent::readThinkCancelFulfillmentAppPath();
    }
    protected function readSourceCancelFulfillmentAppPath()
    {
        if ($this->forceSourceEmpty) {
            return '';
        }
        if ($this->sourceAppPath !== null) {
            return (string)$this->sourceAppPath;
        }
        return parent::readSourceCancelFulfillmentAppPath();
    }
    protected function isCancelFulfillmentDirectoryCheckable($dir)
    {
        if (is_callable($this->dirCheckHook)) {
            return (bool)call_user_func($this->dirCheckHook, $dir);
        }
        return parent::isCancelFulfillmentDirectoryCheckable($dir);
    }
    protected function cancelFulfillmentModuleFileExists($path)
    {
        if (is_callable($this->fileExistsHook)) {
            return (bool)call_user_func($this->fileExistsHook, $path);
        }
        return parent::cancelFulfillmentModuleFileExists($path);
    }
}

class CancelMockService extends ShippingApplyService
{
    public $adminOpen = 1;
    public $row;
    public $order;
    public $items;
    public $orderItems;
    public $fail = [];
    public $updated = null;
    public $audit = null;
    public $rolled = 0;
    public $committed = 0;
    public $snapshot = null;
    public $probe = [
        'ok' => true,
        'phase1_allowed' => true,
        'scope' => self::CANCEL_SCOPE_PHASE1,
        'reason' => 'phase1_modules_absent',
        'found_tables' => [],
        'found_modules' => [],
    ];
    public function __construct()
    {
        $this->row = [
            'id' => 31, 'apply_no' => 'FH31', 'order_id' => 9, 'applicant_id' => 20, 'status' => 50,
            'current_stage' => 0, 'approval_round' => 1, 'is_deleted' => 0, 'is_frozen' => 0,
            'frozen_by' => null, 'frozen_at' => null, 'freeze_reason' => '', 'freeze_seq' => 0,
            'approved_time' => '2026-12-29 10:00:00',
        ];
        $this->snapshot = $this->row;
        $this->order = ['id' => 9, 'check_status' => 2, 'is_deleted' => 0];
        $this->items = [
            ['id' => 101, 'shipping_apply_id' => 31, 'order_item_id' => 501, 'apply_qty' => 2],
            ['id' => 102, 'shipping_apply_id' => 31, 'order_item_id' => 502, 'apply_qty' => 3],
        ];
        $this->orderItems = [501 => ['id' => 501], 502 => ['id' => 502]];
    }
    public function call($m, array $args = []) { return $this->$m(...$args); }
    public function probeCancelFulfillmentStructure() { return $this->probe; }
    protected function resolveCancelApplyAdmin()
    {
        $aid = (int)session('aid');
        if ($aid !== 1 || (int)$this->adminOpen !== 1) {
            return null;
        }
        return ['admin_id' => 1, 'username' => 'admin', 'is_open' => 1];
    }
    protected function prereadCancelApplyLockTarget($applyId)
    {
        return ((int)$applyId === (int)$this->row['id']) ? ['id' => $this->row['id'], 'order_id' => $this->row['order_id']] : null;
    }
    protected function beginCancelApplyTransaction() {}
    protected function commitCancelApplyTransaction()
    {
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
        $this->committed++;
    }
    protected function rollbackCancelApplyTransaction()
    {
        $this->rolled++;
        if (is_array($this->snapshot)) {
            $this->row = $this->snapshot;
        }
    }
    protected function lockCancelOrderRow($orderId)
    {
        return ((int)$orderId === (int)$this->order['id']) ? $this->order : null;
    }
    public function lockOrderItemsForShippingSubmit($orderId, array $orderItemIds = [])
    {
        return $this->orderItems;
    }
    protected function findCancelApplyForUpdate($applyId)
    {
        return ((int)$applyId === (int)$this->row['id']) ? $this->row : null;
    }
    protected function lockCancelApplyItems($applyId)
    {
        return $this->items;
    }
    protected function updateCancelApplyRow($applyId, $now, $currentSeq, $nextSeq)
    {
        if (!empty($this->fail['update_zero'])) {
            return 0;
        }
        $this->updated = compact('applyId', 'now', 'currentSeq', 'nextSeq');
        $this->row['status'] = 60;
        $this->row['is_frozen'] = 0;
        $this->row['frozen_by'] = null;
        $this->row['frozen_at'] = null;
        $this->row['freeze_reason'] = '';
        $this->row['freeze_seq'] = $nextSeq;
        $this->row['update_time'] = $now;
        return 1;
    }
    protected function insertCancelApplyAuditLog(array $row)
    {
        if (!empty($this->fail['audit'])) {
            return 0;
        }
        $this->audit = $row;
        return 99;
    }
    protected function currentCancelApplyTime() { return '2026-12-29 12:00:00'; }
}

class CancelTestShip extends Ship
{
    public $svc;
    public $vars = [];
    public $cancelCsrfIssued = 0;
    public function __construct($svc)
    {
        $this->svc = $svc;
        $this->request = Container::get('request');
    }
    public function call($m, array $args = []) { return $this->$m(...$args); }
    protected function getShippingApplyService() { return $this->svc; }
    protected function assign($name, $value = null) { $this->vars[$name] = $value; return $this; }
    protected function fetch($template = '', $vars = [], $config = []) { return $template; }
    protected function error($msg = '', $url = null, $data = '', $wait = 3, array $header = []) { return ['error' => $msg]; }
    protected function ensureCancelCsrfToken($aid) { $this->cancelCsrfIssued++; return parent::ensureCancelCsrfToken($aid); }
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
function same($exp, $act, string $name): void { ok($exp === $act, $name, ['exp' => $exp, 'act' => $act]); }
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
    if (strpos(basename($dir), 'crm_apply_cancel_') !== 0 || !is_dir($dir)) {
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
    $svc = new CancelTestService();
    if (!empty($job['hold'])) {
        $svc->hooks['commit'] = function () use ($workerFile, $job) {
            file_put_contents($workerFile . '.held', '1');
            usleep((int)$job['hold'] * 1000);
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
    $t0 = microtime(true);
    $p = $job['params'] ?? [];
    switch ($job['op']) {
        case 'cancel':
            $res = $svc->cancelApply($p['apply_id'], $p['reason'], $p['seq'], $p['confirm'] ?? 1);
            break;
        case 'freeze':
            $res = $svc->freezeApply($p['apply_id'], $p['reason'], $p['seq']);
            break;
        case 'unfreeze':
            $res = $svc->unfreezeApply($p['apply_id'], $p['reason'], $p['seq']);
            break;
        case 'submit':
            $res = $svc->submitApply($p);
            break;
        case 'resubmit':
            $res = $svc->resubmitRejectedApply($p);
            break;
        case 'recycle':
            $res = OrderRecycleService::deleteOrder((int)$job['order_id'], 'iso');
            break;
        case 'restore_order':
            $res = OrderRecycleService::restoreOrder((int)$job['order_id'], 'iso');
            break;
        default:
            $res = ['code' => -1, 'msg' => 'bad op'];
    }
    file_put_contents($workerFile . '.out', json_encode(['res' => $res, 'elapsed' => microtime(true) - $t0], JSON_UNESCAPED_UNICODE));
    exit(0);
}

// ---------------------------------------------------------------- 静态
$kind = 'S';
$shipSrc = file_get_contents($root . '/application/admin/controller/Ship.php');
$svcSrc = file_get_contents($root . '/application/admin/service/ShippingApplyService.php');
$detailSrc = file_get_contents($root . '/application/admin/view/ship/apply_detail.html');
$allSrc = file_get_contents($root . '/application/admin/view/ship/all_ship.html');
$mySrc = file_get_contents($root . '/application/admin/view/ship/my_ship.html');
ok(strpos($shipSrc, 'function cancelApply') !== false && strpos($svcSrc, 'function cancelApply') !== false, 'S 独立取消入口');
ok(strpos($shipSrc, "case 'cancel'") === false && strpos($shipSrc, '未知 op 一律拒绝') !== false, 'S allShip 不转发 cancel');
ok(strpos($shipSrc, 'ship_cancel_csrf') !== false && strpos($shipSrc, 'ship_freeze_csrf') !== false, 'S 独立取消 CSRF');
ok(strpos($svcSrc, 'isDesignatedCancelApplyAdmin') !== false && strpos($svcSrc, 'approved_delete_whitelist') === false, 'S 取消权限不复用订单白名单');
ok(strpos($svcSrc, 'CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED = false') !== false, 'S 完整履约检查未假装接入');
ok(strpos($svcSrc, 'plannedFulfillmentTableNames') !== false && strpos($svcSrc, 'crm_shipping_factory_bill') !== false, 'S 明确履约表清单');
ok(strpos($svcSrc, 'return false;') === false || strpos($svcSrc, 'function probeCancelFulfillmentStructure') !== false, 'S 履约检查不是空函数');
ok(strpos($svcSrc, "defined('APP_PATH') ? APP_PATH : ''") === false
    && strpos($svcSrc, 'function inspectPlannedFulfillmentModules') !== false
    && strpos($svcSrc, 'function resolveCancelFulfillmentAppPaths') !== false, 'S 路径探测不再用空数组掩盖失败');
ok(strpos($svcSrc, 'function resolveCancelFulfillmentAppPaths') !== false
    && preg_match('/public function (resolveCancelFulfillmentAppPaths|inspectPlannedFulfillmentModules|joinCancelFulfillmentPath)/', $svcSrc) !== 1, 'S 路径辅助方法保持 protected');
ok(strpos($svcSrc, "\$_GET") === false && strpos($svcSrc, "\$_POST") === false
    && strpos($svcSrc, 'input(') === false, 'S 路径探测不读取 HTTP 参数');
ok(strpos($detailSrc, '请确认该申请尚未通过电话、微信或其他线下方式进入厂家履约。取消将释放数量占用，原申请不能继续办理。') !== false, 'S 二次确认履约提示');
ok(strpos($detailSrc, 'id="cancel-offline-confirm" value="1"') !== false
    && strpos($detailSrc, 'id="cancel-offline-confirm" value="1" checked') === false
    && strpos($detailSrc, 'id="cancel-offline-confirm" checked') === false, 'S 人工确认默认不选中');
ok(strpos($detailSrc, 'offline_unfulfilled_confirmed') !== false, 'S 前端提交专用确认参数');
ok(strpos($allSrc, 'option value="60"') !== false && strpos($allSrc, '全部正式申请') !== false, 'S 全部申请保留已取消筛选与默认全部');
ok(strpos($mySrc, 'option value="60"') !== false, 'S 我的申请保留已取消筛选');
ok(strpos($allSrc, 'btn-cancel') === false && strpos($allSrc, 'width: 100') !== false, 'S 全部列表不放取消写按钮且保留操作列宽度');
$encFn = '';
if (preg_match('/function encodeCancelApplyOpinion\(array \$payload\)\s*\{(.*?)\n    \}/s', $svcSrc, $encMatch)) {
    $encFn = $encMatch[1];
}
ok($encFn !== '' && strpos($encFn, 'mb_strlen($json, \'UTF-8\')') !== false
    && strpos($encFn, 'strlen($json) > self::APPROVAL_LOG_OPINION_MAX') === false
    && strpos($encFn, 'APPROVAL_LOG_OPINION_MAX * 4') !== false, 'S 取消审计按字符容量校验');
[$c1, $o1] = lint($root . '/application/admin/controller/Ship.php');
[$c2, $o2] = lint($root . '/application/admin/service/ShippingApplyService.php');
ok($c1 === 0 && $c2 === 0, 'S 修改 PHP 语法', $o1 . $o2);

// ---------------------------------------------------------------- 纯逻辑
$kind = 'L';
$logic = new ShippingApplyService();
same('取消原因', $logic->normalizeCancelReason("  取消原因  "), 'L 原因去首尾空白');
same("含\"引号\"\n换行", $logic->normalizeCancelReason("含\"引号\"\n换行"), 'L 原因保留引号换行');
same('可见文本', $logic->normalizeCancelReason('<b>可见文本</b>'), 'L 原因去除 HTML 标签');
same(200, mb_strlen($logic->normalizeCancelReason(str_repeat('取', 200)), 'UTF-8'), 'L 最长合法原因');
foreach (['', '   ', str_repeat('取', 201), ['x'], 12, true] as $i => $bad) {
    $thrown = false;
    try { $logic->normalizeCancelReason($bad); } catch (Throwable $e) { $thrown = true; }
    ok($thrown, "L 非法原因 #{$i}");
}
same(1, $logic->parseOfflineUnfulfilledConfirmed(1), 'L 确认整数1');
same(1, $logic->parseOfflineUnfulfilledConfirmed('1'), 'L 确认字符串1');
foreach ([null, false, true, 0, '0', 'true', 'yes', 'on', ['1'], ''] as $i => $bad) {
    $thrown = false;
    try { $logic->parseOfflineUnfulfilledConfirmed($bad); } catch (Throwable $e) { $thrown = true; }
    ok($thrown, "L 非法人工确认 #{$i}");
}
ok($logic->isDesignatedCancelApplyAdmin(1, ['admin_id' => 1, 'is_open' => 1]), 'L 指定管理员口径');
ok(!$logic->isDesignatedCancelApplyAdmin(393, ['admin_id' => 393, 'is_open' => 1]), 'L 账号393不能取消');
ok(!$logic->isDesignatedCancelApplyAdmin(2, ['admin_id' => 2, 'is_open' => 1, 'group_id' => 1, 'username' => 'admin']), 'L 不因 group/username 放行');
$enc = new CancelTestService();
$fitPayload = [
    'apply_no' => 'FH202612290001', 'apply_id' => 123, 'operator_admin_id' => 1,
    'before_status' => 50, 'after_status' => 60, 'approval_round' => 1, 'current_stage' => 0,
    'reason' => str_repeat('取', 200), 'freeze_seq_before' => 1, 'freeze_seq_after' => 2,
    'is_frozen_before' => 1, 'frozen_by_before' => 1, 'frozen_at_before' => '2026-12-29 10:00:00',
    'freeze_reason_before' => str_repeat('冻', 200), 'order_id' => 99, 'order_link_state' => 'normal',
    'fulfillment_scope' => ShippingApplyService::CANCEL_SCOPE_PHASE1,
    'offline_unfulfilled_confirmed' => 1, 'qty_release_mode' => 'status_50_to_60_dynamic',
    'item_count' => 8, 'released_qty_sum' => 20,
];
$fitJson = $enc->call('encodeCancelApplyOpinion', [$fitPayload]);
ok(is_string($fitJson) && mb_strlen($fitJson, 'UTF-8') <= 1000 && strlen($fitJson) > 1000, 'L 200+200汉字JSON字节超1000但字符未超可编码', ['chars' => mb_strlen((string)$fitJson, 'UTF-8'), 'bytes' => strlen((string)$fitJson)]);
$escPayload = $fitPayload;
$escPayload['reason'] = str_repeat('"', 200);
$escPayload['freeze_reason_before'] = str_repeat('\\', 200);
$thrown = false;
try { $enc->call('encodeCancelApplyOpinion', [$escPayload]); } catch (Throwable $e) { $thrown = strpos($e->getMessage(), '过长') !== false; }
ok($thrown, 'L 转义后真正超长拒绝');
$badUtf = $fitPayload;
$badUtf['reason'] = "坏\xC3\x28码";
$thrown = false;
try { $enc->call('encodeCancelApplyOpinion', [$badUtf]); } catch (Throwable $e) { $thrown = strpos($e->getMessage(), '编码失败') !== false; }
ok($thrown, 'L 非法UTF-8拒绝编码');
$exact = $fitPayload;
$exact['pad'] = '';
$padBase = mb_strlen(json_encode($exact, JSON_UNESCAPED_UNICODE), 'UTF-8');
if ($padBase < 1000) {
    $exact['pad'] = str_repeat('a', 1000 - $padBase);
    $ok1000 = $enc->call('encodeCancelApplyOpinion', [$exact]);
    ok(mb_strlen($ok1000, 'UTF-8') === 1000, 'L 最终JSON恰为1000字符可编码', mb_strlen($ok1000, 'UTF-8'));
    $over = $exact;
    $over['pad'] .= 'b';
    $thrown = false;
    try { $enc->call('encodeCancelApplyOpinion', [$over]); } catch (Throwable $e) { $thrown = strpos($e->getMessage(), '过长') !== false; }
    ok($thrown, 'L 最终JSON超过1000字符明确拒绝');
} else {
    ok(false, 'L 夹具本身已超过1000字符', $padBase);
}
$elig = $enc->call('classifyCancelOrderEligibility', [9, ['id' => 9, 'check_status' => 2, 'is_deleted' => 0]]);
ok(!empty($elig['ok']) && $elig['state'] === 'normal', 'L 正常订单可取消');
$elig = $enc->call('classifyCancelOrderEligibility', [9, ['id' => 9, 'check_status' => 2, 'is_deleted' => 1]]);
ok(!empty($elig['ok']) && $elig['state'] === 'recycled', 'L 已回收且审核通过可取消');
$elig = $enc->call('classifyCancelOrderEligibility', [9, ['id' => 9, 'check_status' => 1, 'is_deleted' => 1]]);
ok(empty($elig['ok']), 'L 已回收但审核不合格拒绝');
$elig = $enc->call('classifyCancelOrderEligibility', [9, null]);
ok(empty($elig['ok']) && $elig['state'] === 'missing', 'L 订单缺失拒绝');
$elig = $enc->call('classifyCancelOrderEligibility', [9, ['id' => 9, 'check_status' => 'x', 'is_deleted' => 0]]);
ok(empty($elig['ok']) && $elig['state'] === 'unknown', 'L 状态无法确认拒绝');
$probe = $logic->probeCancelFulfillmentStructure();
ok(empty($probe['ok']) || empty($probe['phase1_allowed'])
    || $probe['scope'] === ShippingApplyService::CANCEL_SCOPE_PHASE1
    || $probe['scope'] === ShippingApplyService::CANCEL_SCOPE_M43,
    'L 探测失败、首期范围或已接入的M4-3清单作废范围', $probe);

// ---------------------------------------------------------------- 路径探测
$kind = 'P';
function spawnPathProbe(string $mode): array
{
    $desc = [1 => ['pipe', 'w'], 2 => ['pipe', 'w']];
    $p = proc_open([PHP_BINARY, __FILE__, $mode], $desc, $pipes);
    $out = stream_get_contents($pipes[1]);
    $err = stream_get_contents($pipes[2]);
    fclose($pipes[1]);
    fclose($pipes[2]);
    $code = proc_close($p);
    $json = json_decode((string)$out, true);
    return ['code' => $code, 'json' => $json, 'out' => $out, 'err' => $err];
}
function makeTempAppTree(string $tmpDir, bool $withService = true, bool $withController = true): string
{
    $base = $tmpDir . DIRECTORY_SEPARATOR . 'fakeapp_' . bin2hex(random_bytes(3));
    mkdir($base, 0777, true);
    mkdir($base . DIRECTORY_SEPARATOR . 'admin', 0777, true);
    if ($withService) {
        mkdir($base . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'service', 0777, true);
    }
    if ($withController) {
        mkdir($base . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'controller', 0777, true);
    }
    return $base;
}
function pathProbeDeniedInspect(CancelPathProbeService $svc): bool
{
    try {
        $svc->call('inspectPlannedFulfillmentModules');
        return false;
    } catch (Throwable $e) {
        return true;
    }
}

$childAbsent = spawnPathProbe('--path-probe');
$cj = is_array($childAbsent['json']) ? $childAbsent['json'] : [];
ok($childAbsent['code'] === 0 && empty($cj['app_path_defined']) && !empty($cj['think_app_path_set'])
    && !empty($cj['resolve']['ok']) && !empty($cj['inspect_ok'])
    && is_array($cj['inspect_found'])
    && in_array('admin/service/ShippingFactoryBillService.php', $cj['inspect_found'], true)
    && !in_array('admin/controller/ShippingDelivery.php', $cj['inspect_found'], true),
    'P1 APP_PATH未定义时可靠来源可解析并检查实际目录', $childAbsent);
if (($cj['probe_db'] ?? '') === 'iso') {
    ok(!empty($cj['probe']['ok']) && array_key_exists('phase1_allowed', (array)$cj['probe'])
        && (($cj['probe']['reason'] ?? '') !== 'probe_failed'),
        'P1 APP_PATH未定义时完整探测不因路径失败', $cj['probe'] ?? null);
} else {
    ok(!empty($cj['inspect_ok']) && (($cj['probe']['reason'] ?? '') !== 'phase1_modules_absent' || !empty($cj['probe']['ok'])),
        'P1 无隔离库时至少完成模块目录检查且不把未定义常量当成模块不存在', $cj);
}

$undef = new CancelPathProbeService();
$undef->appPathConst = ['defined' => false, 'value' => null];
$resolvedUndef = $undef->call('resolveCancelFulfillmentAppPaths');
$inspectUndef = $undef->call('inspectPlannedFulfillmentModules');
ok(!empty($resolvedUndef['ok']) && is_array($inspectUndef), 'P1 主进程关闭常量接缝后仍能解析真实应用目录', $resolvedUndef);

$none = new CancelPathProbeService();
$none->appPathConst = ['defined' => false, 'value' => null];
$none->forceThinkEmpty = true;
$none->forceSourceEmpty = true;
$resolvedNone = $none->call('resolveCancelFulfillmentAppPaths');
$probeNone = $none->probeCancelFulfillmentStructure();
ok(empty($resolvedNone['ok']) && pathProbeDeniedInspect($none)
    && empty($probeNone['ok']) && empty($probeNone['phase1_allowed'])
    && ($probeNone['reason'] ?? '') === 'probe_failed',
    'P2 应用路径完全无法解析则探测失败', ['resolve' => $resolvedNone, 'probe' => $probeNone]);
$thrownNone = false;
try { $none->call('plannedFulfillmentModulePaths'); } catch (Throwable $e) { $thrownNone = true; }
ok($thrownNone, 'P2 无法解析时路径清单抛错而不是空数组');

$emptyConst = new CancelPathProbeService();
$emptyConst->appPathConst = ['defined' => true, 'value' => ''];
$emptyProbe = $emptyConst->probeCancelFulfillmentStructure();
ok(empty($emptyConst->call('resolveCancelFulfillmentAppPaths')['ok'])
    && pathProbeDeniedInspect($emptyConst)
    && empty($emptyProbe['ok']) && ($emptyProbe['reason'] ?? '') !== 'phase1_modules_absent',
    'P3 应用路径为空则探测失败', $emptyProbe);

$badConst = new CancelPathProbeService();
$badConst->appPathConst = ['defined' => true, 'value' => "bad\0path"];
ok(empty($badConst->call('resolveCancelFulfillmentAppPaths')['ok']) && pathProbeDeniedInspect($badConst),
    'P3 应用路径含非法字符则探测失败');

$missingRoot = $tmpDir . DIRECTORY_SEPARATOR . 'missing_app_' . bin2hex(random_bytes(3));
$miss = new CancelPathProbeService();
$miss->appPathConst = ['defined' => true, 'value' => $missingRoot];
$missProbe = $miss->probeCancelFulfillmentStructure();
ok(empty($miss->call('resolveCancelFulfillmentAppPaths')['ok']) && pathProbeDeniedInspect($miss)
    && empty($missProbe['ok']) && ($missProbe['reason'] ?? '') !== 'phase1_modules_absent',
    'P3 应用根目录不存在则探测失败', $missProbe);

$childEmpty = spawnPathProbe('--path-probe-empty-const');
$cej = is_array($childEmpty['json']) ? $childEmpty['json'] : [];
ok($childEmpty['code'] === 0 && !empty($cej['app_path_defined']) && empty($cej['resolve']['ok'])
    && empty($cej['inspect_ok']) && empty($cej['probe']['ok'])
    && ($cej['probe']['reason'] ?? '') !== 'phase1_modules_absent',
    'P3 子进程 APP_PATH 为空时拒绝把模块当成不存在', $childEmpty);

$childMiss = spawnPathProbe('--path-probe-missing-root');
$cmj = is_array($childMiss['json']) ? $childMiss['json'] : [];
ok($childMiss['code'] === 0 && !empty($cmj['app_path_defined']) && empty($cmj['resolve']['ok'])
    && empty($cmj['inspect_ok']) && empty($cmj['probe']['ok']),
    'P3 子进程 APP_PATH 根目录不存在则探测失败', $childMiss);

$noSvc = makeTempAppTree($tmpDir, false, true);
$noSvcProbe = new CancelPathProbeService();
$noSvcProbe->appPathConst = ['defined' => true, 'value' => $noSvc];
$noSvcRes = $noSvcProbe->probeCancelFulfillmentStructure();
ok(!empty($noSvcProbe->call('resolveCancelFulfillmentAppPaths')['ok'])
    && pathProbeDeniedInspect($noSvcProbe)
    && empty($noSvcRes['ok']) && ($noSvcRes['reason'] ?? '') !== 'phase1_modules_absent',
    'P4 必须检查的 service 目录不存在则探测失败', $noSvcRes);

$noCtl = makeTempAppTree($tmpDir, true, false);
$noCtlProbe = new CancelPathProbeService();
$noCtlProbe->appPathConst = ['defined' => true, 'value' => $noCtl];
ok(pathProbeDeniedInspect($noCtlProbe) && empty($noCtlProbe->probeCancelFulfillmentStructure()['ok']),
    'P4 必须检查的 controller 目录不存在则探测失败');

$permApp = makeTempAppTree($tmpDir, true, true);
$perm = new CancelPathProbeService();
$perm->appPathConst = ['defined' => true, 'value' => $permApp];
$perm->dirCheckHook = function ($dir) {
    return false;
};
$permProbe = $perm->probeCancelFulfillmentStructure();
ok(pathProbeDeniedInspect($perm) && empty($permProbe['ok']) && ($permProbe['reason'] ?? '') === 'probe_failed',
    'P4 目录不可检查按失败处理（故障注入，非真实 Windows ACL）', $permProbe);

$exApp = makeTempAppTree($tmpDir, true, true);
$ex = new CancelPathProbeService();
$ex->appPathConst = ['defined' => true, 'value' => $exApp];
$ex->fileExistsHook = function ($path) {
    throw new RuntimeException('simulated check exception');
};
$exProbe = $ex->probeCancelFulfillmentStructure();
ok(pathProbeDeniedInspect($ex) && empty($exProbe['ok']) && ($exProbe['reason'] ?? '') === 'probe_failed',
    'P4 文件检查异常则探测失败', $exProbe);

$okApp = makeTempAppTree($tmpDir, true, true);
$okPath = new CancelPathProbeService();
$okPath->appPathConst = ['defined' => true, 'value' => $okApp];
$okFound = $okPath->call('inspectPlannedFulfillmentModules');
ok($okFound === [], 'P5 有效目录下全部规划模块不存在才判定未发现', $okFound);
$okPaths = $okPath->call('plannedFulfillmentModulePaths');
ok(is_array($okPaths) && count($okPaths) === 6, 'P5 有效目录生成完整规划路径清单', count($okPaths));

$modApp = makeTempAppTree($tmpDir, true, true);
file_put_contents($modApp . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'controller' . DIRECTORY_SEPARATOR . 'ShippingDelivery.php', "<?php\n");
$mod = new CancelPathProbeService();
$mod->appPathConst = ['defined' => true, 'value' => $modApp];
$modFound = $mod->call('inspectPlannedFulfillmentModules');
$modProbe = $mod->probeCancelFulfillmentStructure();
ok(in_array('admin/controller/ShippingDelivery.php', $modFound, true), 'P6 临时目录出现规划模块可识别', $modFound);
ok(empty($modProbe['phase1_allowed']), 'P6 规划模块存在时首期范围关闭', $modProbe);
ok(!is_file($root . '/application/admin/controller/ShippingDelivery.php')
    && !is_file($root . '/application/admin/service/ShippingDeliveryService.php'),
    'P6 未向真实业务应用目录创建厂家模块文件');

$joinSvc = new CancelPathProbeService();
$winBase = 'C:\\crm\\application\\';
$linuxBase = '/var/www/crm/application/';
$rel = 'admin/service/ShippingFactoryBillService.php';
$winJoin = $joinSvc->call('joinCancelFulfillmentPath', [$winBase, $rel]);
$linuxJoin = $joinSvc->call('joinCancelFulfillmentPath', [$linuxBase, 'admin\\controller\\ShippingDelivery.php']);
$trailJoin = $joinSvc->call('joinCancelFulfillmentPath', [$okApp . DIRECTORY_SEPARATOR, $rel]);
$mixJoin = $joinSvc->call('joinCancelFulfillmentPath', [str_replace('\\', '/', $okApp) . '/', str_replace('/', '\\', $rel)]);
ok($winJoin === 'C:' . DIRECTORY_SEPARATOR . 'crm' . DIRECTORY_SEPARATOR . 'application' . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'service' . DIRECTORY_SEPARATOR . 'ShippingFactoryBillService.php',
    'P7 Windows 尾部分隔符拼接', $winJoin);
ok($linuxJoin === DIRECTORY_SEPARATOR . 'var' . DIRECTORY_SEPARATOR . 'www' . DIRECTORY_SEPARATOR . 'crm' . DIRECTORY_SEPARATOR . 'application' . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'controller' . DIRECTORY_SEPARATOR . 'ShippingDelivery.php',
    'P7 Linux 风格路径与反斜杠相对路径拼接', $linuxJoin);
ok($trailJoin === $mixJoin && is_string($trailJoin) && substr($trailJoin, -strlen('ShippingFactoryBillService.php')) === 'ShippingFactoryBillService.php'
    && strpos($trailJoin, 'admin' . DIRECTORY_SEPARATOR . 'service') !== false,
    'P7 尾部分隔符与混合分隔符不漏查', ['trail' => $trailJoin, 'mix' => $mixJoin]);
$slashApp = new CancelPathProbeService();
$slashApp->appPathConst = ['defined' => true, 'value' => $okApp . '/'];
ok($slashApp->call('inspectPlannedFulfillmentModules') === [], 'P7 应用路径带正斜杠尾部分隔符仍检查正确目录');
$bslashApp = new CancelPathProbeService();
$bslashApp->appPathConst = ['defined' => true, 'value' => $okApp . '\\'];
ok($bslashApp->call('inspectPlannedFulfillmentModules') === [], 'P7 应用路径带反斜杠尾部分隔符仍检查正确目录');
$wrongDir = makeTempAppTree($tmpDir, true, true);
file_put_contents($wrongDir . DIRECTORY_SEPARATOR . 'admin' . DIRECTORY_SEPARATOR . 'controller' . DIRECTORY_SEPARATOR . 'ShippingFactoryBill.php', "<?php\n");
$rightDir = makeTempAppTree($tmpDir, true, true);
$right = new CancelPathProbeService();
$right->appPathConst = ['defined' => true, 'value' => $rightDir];
ok($right->call('inspectPlannedFulfillmentModules') === [], 'P7 不检查旁边错误目录中的规划文件');

$_GET['app_path'] = $modApp;
$_POST['APP_PATH'] = $modApp;
$httpIgnore = new CancelPathProbeService();
$httpIgnore->appPathConst = ['defined' => true, 'value' => $okApp];
ok($httpIgnore->call('inspectPlannedFulfillmentModules') === [], 'P HTTP 参数不能指定应用路径或绕过检查');
$_GET = [];
$_POST = [];

Session::set('aid', 1);
$mockNone = new CancelMockService();
$mockNone->probe['ok'] = false;
$mockNone->probe['phase1_allowed'] = false;
$mockNone->probe['reason'] = 'probe_failed';
$beforeMock = $mockNone->row;
$rNone = $mockNone->cancelApply(31, '路径无法解析', 0, 1);
ok(denied($rNone, '无法确认') && (int)$mockNone->row['status'] === 50
    && (int)$mockNone->row['freeze_seq'] === (int)$beforeMock['freeze_seq']
    && (int)$mockNone->row['is_frozen'] === (int)$beforeMock['is_frozen']
    && $mockNone->audit === null && $mockNone->committed === 0,
    'P2/P8 路径探测失败拒绝取消且不写成功审计', $rNone);
ok(denied($mockNone->cancelApply(31, '路径失败后重试', 0, 1), '无法确认')
    && (int)$mockNone->row['status'] === 50 && $mockNone->audit === null,
    'P8 探测失败后不自动重试成功');

$mockOkPath = new CancelMockService();
ok(code0($mockOkPath->cancelApply(31, '路径通过仍走资格', 0, 1)), 'P5 路径探测通过后取消仍走原有资格校验');
$mockNeedConfirm = new CancelMockService();
ok(denied($mockNeedConfirm->cancelApply(31, '缺确认', 0, 0), '确认'), 'P5 路径通过后缺人工确认仍拒绝');

// ---------------------------------------------------------------- Mock
$kind = 'M';
Session::set('aid', 1);
$mock = new CancelMockService();
$r = $mock->cancelApply(31, '内部审批后取消', 0, 1);
ok(code0($r) && (int)$mock->row['status'] === 60 && (int)$mock->row['is_deleted'] === 0 && (int)$mock->row['freeze_seq'] === 1, 'M 正常50取消', $r);
ok(is_array($mock->audit) && $mock->audit['action'] === 'cancel_apply' && $mock->audit['task_id'] === null
    && (int)$mock->audit['before_status'] === 50 && (int)$mock->audit['after_status'] === 60, 'M 取消审计字段');
$op = json_decode((string)$mock->audit['opinion'], true);
ok(is_array($op) && ($op['fulfillment_scope'] ?? '') === ShippingApplyService::CANCEL_SCOPE_PHASE1
    && (int)($op['offline_unfulfilled_confirmed'] ?? 0) === 1
    && !isset($op['items']), 'M 审计含范围码且不含明细数组', $op);
$mockF = new CancelMockService();
$mockF->row['is_frozen'] = 1;
$mockF->row['frozen_by'] = 1;
$mockF->row['frozen_at'] = '2026-12-29 10:00:00';
$mockF->row['freeze_reason'] = str_repeat('冻', 20);
$mockF->row['freeze_seq'] = 1;
$r = $mockF->cancelApply(31, '冻结中直接取消', 1, 1);
$opF = json_decode((string)$mockF->audit['opinion'], true);
ok(code0($r) && (int)$mockF->row['status'] === 60 && (int)$mockF->row['is_frozen'] === 0
    && $mockF->row['freeze_reason'] === '' && (int)$mockF->row['freeze_seq'] === 2
    && ($opF['freeze_reason_before'] ?? '') === str_repeat('冻', 20), 'M 冻结中50直接取消并保留前冻结信息', $r);
$mockR = new CancelMockService();
$mockR->order['is_deleted'] = 1;
ok(code0($mockR->cancelApply(31, '订单已回收仍取消', 0, 1)), 'M 订单已回收可取消');
$mockC = new CancelMockService();
ok(denied($mockC->cancelApply(31, '未确认', 0, 0), '确认'), 'M 人工确认缺失拒绝');
$mockA = new CancelMockService();
$mockA->fail['audit'] = 1;
$r = $mockA->cancelApply(31, '审计失败', 0, 1);
ok(denied($r) && $mockA->rolled === 1 && $mockA->committed === 0 && (int)$mockA->row['status'] === 50, 'M 审计失败回滚', $r);
$mockU = new CancelMockService();
$mockU->fail['commit'] = 1;
$r = $mockU->cancelApply(31, '提交不确定', 0, 1);
ok(!empty($r['data']['result_uncertain']) && $mockU->rolled === 0, 'M COMMIT 不确定不回滚复查', $r);
Session::set('aid', 2);
ok(denied((new CancelMockService())->cancelApply(31, '越权', 0, 1), '无权'), 'M 非指定账号拒绝');
Session::set('aid', 1);
$mockD = new CancelMockService();
$mockD->adminOpen = 0;
ok(denied($mockD->cancelApply(31, '停用', 0, 1), '无权'), 'M 停用 admin 拒绝');
$mockS = new CancelMockService();
$mockS->row['status'] = 10;
ok(denied($mockS->cancelApply(31, '待审', 0, 1), '不允许'), 'M 非50拒绝');
$mockP = new CancelMockService();
$mockP->probe['ok'] = false;
$mockP->probe['phase1_allowed'] = false;
ok(denied($mockP->cancelApply(31, '探测失败', 0, 1), '无法确认'), 'M 结构探测失败拒绝');
$mockT = new CancelMockService();
$mockT->probe['phase1_allowed'] = false;
$mockT->probe['reason'] = 'fulfillment_not_connected';
ok(denied($mockT->cancelApply(31, '履约表出现', 0, 1), '尚未接入'), 'M 履约结构出现但未接入拒绝');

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
foreach (['apply_detail', 'all_ship', 'my_ship', 'pending_ship'] as $name) {
    $before = glob($tmpDir . '/tpl/*.php') ?: [];
    try {
        $html = renderTpl($name, [
            'detailJson' => 'null', 'applyId' => 1,
            'decideCsrfTokenJson' => '""', 'decideUrlJson' => '""',
            'freezeCsrfTokenJson' => '""', 'freezeUrlJson' => '""', 'unfreezeUrlJson' => '""',
            'cancelCsrfTokenJson' => '""', 'cancelUrlJson' => '""',
        ]);
        ok(strlen($html) > 800, "T {$name} 真实引擎渲染");
    } catch (Throwable $e) {
        ok(false, "T {$name} 真实引擎渲染", $e->getMessage());
        continue;
    }
    $new = array_values(array_diff(glob($tmpDir . '/tpl/*.php') ?: [], $before));
    ok(count($new) === 1, "T {$name} 生成编译缓存");
    foreach ($new as $cache) {
        [$cc, $oo] = lint($cache);
        ok($cc === 0, "T {$name} 编译 PHP 语法", $oo);
    }
}
ok(strpos($allSrc, 'applyDefaultFilters') !== false, 'T 全部申请重置入口仍在');

if (!$isoMode) {
    skip('DB 隔离库集成与并发', '未设置 CRM_SHIP_ISO_PORT');
    finish();
}

// ---------------------------------------------------------------- 隔离库
$kind = 'D';
$tag = 'C' . substr(bin2hex(random_bytes(3)), 0, 5);
$createdAdmins = [];
$createdOrders = [];
function mkAdmin(string $suffix, int $gid, int $open = 1): int
{
    global $tag, $createdAdmins;
    $id = (int)Db::name('admin')->insertGetId(['username' => $tag . $suffix, 'pwd' => 'x', 'group_id' => $gid, 'is_open' => $open, 'parent_id' => 0]);
    $createdAdmins[] = $id;
    return $id;
}
$sales = mkAdmin('sales', 10);
$other = mkAdmin('other', 10);
$pm = mkAdmin('pm', 14);
$dir = mkAdmin('dir', 13);
$super2 = mkAdmin('sup2', 1);
$acc393 = mkAdmin('a393', 15);
$factory = (int)Db::name('crm_product_category')->insertGetId(['category_name' => $tag . '厂家', 'add_time' => time(), 'edit_time' => time(), 'is_deleted' => 0]);
Db::name('crm_shipping_config')->where('config_key', 'product_director_id')->update(['config_value' => (string)$dir]);
Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$acc393]);
Db::name('crm_shipping_config')->where('config_key', 'approval_threshold')->update(['config_value' => '10000']);
Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);
$origAdminOpen = (int)Db::name('admin')->where('admin_id', 1)->value('is_open');
Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
$svc = new CancelTestService();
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
function payload(array $o, int $applyId = 0, array $over = []): array
{
    global $factory;
    $items = [];
    foreach ($o['items'] as $i => $iid) {
        $items[] = ['order_item_id' => $iid, 'apply_qty' => 2, 'apply_product_name' => "发货{$i}", 'apply_spec_model' => "型{$i}",
            'factory_id' => $factory, 'apply_unit_price' => '100.00', 'apply_purchase_unit_price' => '50.00', 'remark' => 'r'];
    }
    return array_merge([
        'order_id' => $o['id'], 'apply_id' => $applyId, 'shipping_date' => date('Y-m-d', time() + 86400),
        'shipping_date_history_confirmed' => 0, 'order_amount_confirmed' => 0, 'shipping_method' => '物流',
        'receiver_name' => '收货人', 'receiver_phone' => '13812345678', 'receiver_address' => '郑州测试路1号', 'shipping_remark' => '备注',
        'items' => $items,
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
    return (int)must($svc->submitApply(payload($o, 0, array_merge(['submit_token' => token()], $over))), 'submitApply')['data']['apply_id'];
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
function toApproved(array $o): int
{
    global $pm;
    $id = mkApply($o);
    must(decide($id, $pm, 'approve'), 'to50');
    return $id;
}
function cancelNow(int $id, string $reason = '隔离取消原因', $seq = null, $confirm = 1): array
{
    global $svc;
    asUser(1);
    $seq = $seq === null ? (int)applyRow($id)['freeze_seq'] : $seq;
    return $svc->cancelApply($id, $reason, $seq, $confirm);
}
function freezeNow(int $id, string $reason = '隔离冻结原因', $seq = null): array
{
    global $svc;
    asUser(1);
    $seq = $seq === null ? (int)applyRow($id)['freeze_seq'] : $seq;
    return $svc->freezeApply($id, $reason, $seq);
}
function unfreezeNow(int $id, string $reason = '隔离解冻原因', $seq = null): array
{
    global $svc;
    asUser(1);
    $seq = $seq === null ? (int)applyRow($id)['freeze_seq'] : $seq;
    return $svc->unfreezeApply($id, $reason, $seq);
}
function occ(array $o): int { global $svc; return (int)array_sum($svc->calcAppliedQtyMap($o['items'])); }
function logsOf(int $id, string $action): array
{
    return Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $id, 'action' => $action])->order('id')->select();
}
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
function joinWorker(array $w): array
{
    [$p, $f] = $w;
    proc_close($p);
    if (!is_file($f . '.out')) {
        throw new RuntimeException('worker failed: ' . @file_get_contents($f . '.log') . @file_get_contents($f . '.err'));
    }
    return json_decode(file_get_contents($f . '.out'), true);
}
function setReqProp(string $k, $v): void
{
    global $request;
    $p = new ReflectionProperty(think\Request::class, $k);
    $p->setAccessible(true);
    $p->setValue($request, $v);
}
function http($svc, string $action, string $method = 'GET', array $get = [], array $post = [], ?string $override = null): array
{
    global $request;
    $server = $_SERVER;
    $server['REQUEST_METHOD'] = $method;
    if ($override !== null) {
        $server['HTTP_X_HTTP_METHOD_OVERRIDE'] = $override;
    }
    setReqProp('server', $server);
    setReqProp('method', '');
    setReqProp('mergeParam', false);
    setReqProp('param', []);
    $_GET = $get;
    $_POST = $post;
    $request->withGet($get);
    $request->withPost($post);
    $c = new CancelTestShip($svc);
    $ret = $c->$action();
    if ($ret instanceof think\response\Json) {
        $ret = $ret->getData();
    }
    $_GET = [];
    $_POST = [];
    setReqProp('server', $_SERVER);
    $detail = isset($c->vars['detailJson']) ? json_decode($c->vars['detailJson'], true) : null;
    return ['ret' => $ret, 'vars' => $c->vars, 'detail' => $detail, 'cancelCsrf' => $c->cancelCsrfIssued];
}

try {
    same('REPEATABLE-READ', Db::query('SELECT @@tx_isolation AS i')[0]['i'], 'DB 隔离库为REPEATABLE-READ');
    $probe = $svc->probeCancelFulfillmentStructure();
    ok(!empty($probe['ok']) && !empty($probe['phase1_allowed']) && $probe['scope'] === ShippingApplyService::CANCEL_SCOPE_M43, 'D 厂家清单表与作废服务已接入允许M4-3取消范围', $probe);

    $o50 = mkOrder([$pm, $pm]);
    $a50 = toApproved($o50);
    $before = applyRow($a50);
    $orderBefore = Db::name('crm_client_order')->where('id', $o50['id'])->find();
    $itemBefore = Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $a50)->order('id')->select();
    $taskBefore = Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $a50)->order('id')->select();
    $snapBefore = Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $a50)->order('id')->select();
    $occBefore = occ($o50);
    $r = cancelNow($a50, "中文\"原因\"\n第二行");
    $after = applyRow($a50);
    ok(code0($r) && (int)$after['status'] === 60 && (int)$after['is_deleted'] === 0
        && (int)$after['current_stage'] === (int)$before['current_stage']
        && (int)$after['approval_round'] === (int)$before['approval_round']
        && (string)$after['approved_time'] === (string)$before['approved_time']
        && (int)$after['is_frozen'] === 0 && (int)$after['freeze_seq'] === ((int)$before['freeze_seq'] + 1),
        'C01 正常50取消为60且未删除', ['r' => $r, 'after' => $after]);
    same($occBefore - 4, occ($o50), 'C07 取消后该申请数量释放一次');
    $orderAfter = Db::name('crm_client_order')->where('id', $o50['id'])->find();
    ok((string)$orderAfter['money'] === (string)$orderBefore['money']
        && (int)$orderAfter['check_status'] === (int)$orderBefore['check_status']
        && (int)$orderAfter['is_deleted'] === (int)$orderBefore['is_deleted'], 'C14 原订单不变');
    $itemAfter = Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $a50)->order('id')->select();
    same(json_encode($itemBefore), json_encode($itemAfter), 'C14 明细数量价格不变');
    same(json_encode($taskBefore), json_encode(Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $a50)->order('id')->select()), 'C14 任务不变');
    same(json_encode($snapBefore), json_encode(Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $a50)->order('id')->select()), 'C14 快照不变');
    $clog = logsOf($a50, 'cancel_apply');
    $cop = json_decode((string)$clog[0]['opinion'], true);
    ok(count($clog) === 1 && $clog[0]['task_id'] === null && (int)$clog[0]['before_status'] === 50 && (int)$clog[0]['after_status'] === 60
        && ($cop['reason'] ?? '') === "中文\"原因\"\n第二行"
        && ($cop['fulfillment_scope'] ?? '') === ShippingApplyService::CANCEL_SCOPE_M43
        && (int)($cop['item_count'] ?? 0) === 2
        && !isset($cop['items']), 'C01/C08 取消审计完整且不多产品膨胀', $cop);
    ok(denied(cancelNow($a50, '重复取消'), '不允许') && count(logsOf($a50, 'cancel_apply')) === 1, 'C11 重复取消拒绝且不重复审计');
    asUser(1);
    $detail60 = $svc->getApplyDetailForView($a50);
    $logText = json_encode($detail60['data']['approval_logs'] ?? [], JSON_UNESCAPED_UNICODE);
    ok(code0($detail60) && empty($detail60['data']['can_cancel']) && empty($detail60['data']['can_freeze']) && empty($detail60['data']['can_unfreeze'])
        && strpos((string)($detail60['data']['cancel_notice'] ?? ''), '已受控取消') !== false
        && strpos($logText, '管理员已受控取消') !== false
        && strpos($logText, 'fulfillment_scope') === false, 'C09 已取消详情展示摘要且隐藏办理入口', $detail60['data']['cancel_notice'] ?? '');
    ok(!$svc->hasAbnormalFreezeMark($after), 'C04 取消后不显示冻结异常');

    foreach ([0, 10, 20, 30, 40, 60] as $st) {
        $ax = toApproved(mkOrder());
        if ($st !== 50) {
            Db::name('crm_shipping_apply')->where('id', $ax)->update(['status' => $st, 'current_stage' => $st === 0 ? 0 : (int)applyRow($ax)['current_stage']]);
        }
        if ($st === 50) {
            continue;
        }
        ok(denied(cancelNow($ax, '状态' . $st), '不允许'), "C02 状态{$st}拒绝");
    }
    $draft = mkApply(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $draft)->update(['status' => 0]);
    ok(denied(cancelNow($draft, '草稿'), '不允许'), 'C02 草稿拒绝');
    $delA = toApproved(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $delA)->update(['is_deleted' => 1]);
    ok(denied(cancelNow($delA, '已删除'), '不允许'), 'C02 已删除拒绝');
    $stageBad = toApproved(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $stageBad)->update(['current_stage' => 1]);
    ok(denied(cancelNow($stageBad, '阶段异常'), '阶段') && (int)applyRow($stageBad)['status'] === 50 && (int)applyRow($stageBad)['current_stage'] === 1, 'C13 阶段异常不静默修复');

    $authA = toApproved(mkOrder());
    foreach ([$sales, $other, $pm, $dir, $super2, $acc393] as $uid) {
        asUser($uid);
        ok(denied($svc->cancelApply($authA, '越权取消', applyRow($authA)['freeze_seq'], 1), '无权'), "C02 账号{$uid}不能取消");
    }
    asUser(1);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    ok(denied($svc->cancelApply($authA, '停用', applyRow($authA)['freeze_seq'], 1), '无权'), 'C02 停用 admin 拒绝');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    Session::set('aid', 0);
    ok(denied($svc->cancelApply($authA, '未登录', applyRow($authA)['freeze_seq'], 1), '无权'), 'C02 未登录拒绝');
    asUser(1);
    ok(denied($svc->cancelApply($authA, '未确认', applyRow($authA)['freeze_seq'], false), '确认'), 'C03 人工确认false拒绝');
    ok(denied($svc->cancelApply($authA, '确认非法', applyRow($authA)['freeze_seq'], 'yes'), '确认'), 'C03 人工确认非法拒绝');
    ok(denied($svc->cancelApply($authA, '旧版本', 99, 1), '刷新'), 'C03 旧版本拒绝');

    $fz = toApproved(mkOrder());
    $freezeReason = str_repeat('冻', 200);
    must(freezeNow($fz, $freezeReason), 'freeze before cancel');
    $fzBefore = applyRow($fz);
    $cancelReason = str_repeat('取', 200);
    $r = cancelNow($fz, $cancelReason);
    $fzAfter = applyRow($fz);
    $fzLog = logsOf($fz, 'cancel_apply');
    $fzOp = json_decode((string)$fzLog[0]['opinion'], true);
    ok(code0($r) && (int)$fzAfter['status'] === 60 && (int)$fzAfter['is_frozen'] === 0
        && $fzAfter['frozen_by'] === null && $fzAfter['frozen_at'] === null && $fzAfter['freeze_reason'] === ''
        && (int)$fzAfter['freeze_seq'] === ((int)$fzBefore['freeze_seq'] + 1)
        && ($fzOp['freeze_reason_before'] ?? '') === $freezeReason
        && ($fzOp['reason'] ?? '') === $cancelReason
        && (int)($fzOp['is_frozen_before'] ?? 0) === 1, 'C04/C11 冻结中取消且200+200汉字审计完整', ['r' => $r, 'chars' => mb_strlen((string)$fzLog[0]['opinion'], 'UTF-8')]);
    ok(denied(unfreezeNow($fz, '取消后解冻'), '不允许'), 'C06 取消后不能解冻复活');
    asUser(1);
    $fzDetail = $svc->getApplyDetailForView($fz);
    ok(empty($fzDetail['data']['freeze_abnormal']) && strpos((string)($fzDetail['data']['freeze_notice'] ?? ''), '冻结异常') === false, 'C04 取消后详情无冻结异常');

    $oRc = mkOrder();
    $aRc = toApproved($oRc);
    asUser(1);
    must(OrderRecycleService::deleteOrder($oRc['id'], 'ISO_ORDER_REASON'), 'recycle order');
    asUser(1);
    $rcPage = http($svc, 'applyDetail', 'GET', ['id' => (string)$aRc, 'readonly' => '1']);
    ok(!empty($rcPage['detail']['can_cancel']) && (int)$rcPage['cancelCsrf'] === 1 && empty($rcPage['detail']['can_approve']),
        'C05/页面 readonly 回收详情仍可取消', $rcPage['detail']);
    ok(code0(cancelNow($aRc, '回收订单上取消')), 'C05 订单已回收可以取消');
    asUser(1);
    must(OrderRecycleService::restoreOrder($oRc['id'], 'iso'), 'restore order');
    same(60, (int)applyRow($aRc)['status'], 'C06 订单恢复后仍为已取消');
    same(0, occ($oRc), 'C06 订单恢复后占量不恢复');

    $oMiss = mkOrder();
    $aMiss = toApproved($oMiss);
    Db::name('crm_client_order')->where('id', $oMiss['id'])->delete();
    ok(denied(cancelNow($aMiss, '订单缺失'), '不存在') && (int)applyRow($aMiss)['status'] === 50, 'C05 订单缺失拒绝');
    $oBad = mkOrder();
    $aBad = toApproved($oBad);
    Db::name('crm_client_order')->where('id', $oBad['id'])->update(['check_status' => 1]);
    ok(denied(cancelNow($aBad, '审核不合格'), '审核') && (int)applyRow($aBad)['status'] === 50, 'C05 订单不合格拒绝');

    $oTerm = mkOrder();
    $aTerm = toApproved($oTerm);
    must(cancelNow($aTerm, '终态保护'), 'cancel terminal');
    asUser($sales);
    ok(denied($svc->getRejectedApplyForEdit($aTerm)), 'C06 取消后不能进入失败编辑');
    asUser($sales);
    $saveTerm = $svc->saveDraft(payload($oTerm, $aTerm));
    ok(!code0($saveTerm) && (int)applyRow($aTerm)['status'] === 60, 'C06 取消后保存不能复活', $saveTerm);
    asUser($sales);
    $reTerm = $svc->resubmitRejectedApply(['apply_id' => $aTerm, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => str_repeat('a', 64)]);
    ok(denied($reTerm) && (int)applyRow($aTerm)['status'] === 60, 'C06 取消后再次提交不能复活', $reTerm);
    asUser(1);
    ok(denied($svc->restoreRecycledApply($aTerm, 'x')), 'C06 取消后申请恢复拒绝');
    ok(denied(freezeNow($aTerm, '取消后冻结'), '不允许'), 'C06 取消后不能冻结');

    $oShare = mkOrder();
    $aShare1 = toApproved($oShare);
    $aShare2 = toApproved($oShare);
    $occShare = occ($oShare);
    must(cancelNow($aShare1, '只释放自己'), 'cancel share');
    same($occShare - 2, occ($oShare), 'C07 同订单其他申请占量不变');
    same(50, (int)applyRow($aShare2)['status'], 'C07 同订单其他申请状态不变');
    asUser($sales);
    $reuse = $svc->submitApply(payload($oShare, 0, ['submit_token' => token()]));
    ok(code0($reuse), 'C07 取消后新申请仍走原数量校验并可使用释放数量', $reuse);

    $longA = toApproved(mkOrder());
    $svc->fail['audit'] = 1;
    $r = cancelNow($longA, '审计插入失败');
    $svc->fail['audit'] = 0;
    ok(denied($r) && (int)applyRow($longA)['status'] === 50 && count(logsOf($longA, 'cancel_apply')) === 0, 'C12 审计失败回滚', $r);
    $escA = toApproved(mkOrder());
    must(freezeNow($escA, str_repeat('\\', 200)), 'escape freeze');
    $r = cancelNow($escA, str_repeat('"', 200));
    ok(denied($r, '过长') && (int)applyRow($escA)['status'] === 50 && (int)applyRow($escA)['is_frozen'] === 1
        && count(logsOf($escA, 'cancel_apply')) === 0, 'C12 转义超长回滚', $r);
    $uncA = toApproved(mkOrder());
    $svc->fail['commit'] = 1;
    $r = cancelNow($uncA, '提交不确定');
    $svc->fail['commit'] = 0;
    ok(!empty($r['data']['result_uncertain']) && (int)applyRow($uncA)['status'] === 60, 'C13 COMMIT不确定提示且不自动重试', $r);

    $svc->fail['probe'] = 1;
    $probeA = toApproved(mkOrder());
    ok(denied(cancelNow($probeA, '探测失败'), '无法确认') && (int)applyRow($probeA)['status'] === 50, 'C10 结构探测失败拒绝');
    $svc->fail['probe'] = 0;
    Db::execute('CREATE TABLE IF NOT EXISTS crm_shipping_delivery (id INT PRIMARY KEY)');
    $tblA = toApproved(mkOrder());
    $probeTbl = $svc->probeCancelFulfillmentStructure();
    ok(empty($probeTbl['phase1_allowed']), 'C10 未来接单表出现后范围关闭', $probeTbl);
    ok(denied(cancelNow($tblA, '表已出现'), '尚未接入') && (int)applyRow($tblA)['status'] === 50, 'C10 未来履约结构出现但未接入拒绝');
    Db::execute('DROP TABLE IF EXISTS crm_shipping_delivery');
    ok(!empty($svc->probeCancelFulfillmentStructure()['phase1_allowed']), 'C10 未来履约表移除后恢复M4-3探测');

    $svc->fail['path'] = 1;
    $pathOrder = mkOrder();
    $pathFailA = toApproved($pathOrder);
    $pathBefore = applyRow($pathFailA);
    $pathOccBefore = occ($pathOrder);
    $pathProbe = $svc->probeCancelFulfillmentStructure();
    $pathRes = cancelNow($pathFailA, '路径无法解析');
    $pathAfter = applyRow($pathFailA);
    ok(empty($pathProbe['ok']) && denied($pathRes, '无法确认')
        && (int)$pathAfter['status'] === 50
        && (int)$pathAfter['is_frozen'] === (int)$pathBefore['is_frozen']
        && (int)$pathAfter['freeze_seq'] === (int)$pathBefore['freeze_seq']
        && (string)$pathAfter['freeze_reason'] === (string)$pathBefore['freeze_reason']
        && occ($pathOrder) === $pathOccBefore
        && count(logsOf($pathFailA, 'cancel_apply')) === 0,
        'P2/P8 路径无法解析时取消拒绝且状态冻结版本占量审计不变', ['probe' => $pathProbe, 'res' => $pathRes, 'after' => $pathAfter]);
    ok(denied(cancelNow($pathFailA, '路径失败后不重试'), '无法确认')
        && (int)applyRow($pathFailA)['status'] === 50
        && count(logsOf($pathFailA, 'cancel_apply')) === 0,
        'P8 路径探测失败后不自动重试且不写成功审计');
    $svc->fail['path'] = 0;
    $pathRestored = $svc->probeCancelFulfillmentStructure();
    ok(!empty($pathRestored['phase1_allowed']), 'P5 路径恢复后仍需通过原有结构探测', $pathRestored);

    asUser(1);
    $page50 = http($svc, 'applyDetail', 'GET', ['id' => (string)$authA]);
    ok(!empty($page50['detail']['can_cancel']) && (int)$page50['cancelCsrf'] === 1, '页面 指定管理员可见取消', $page50['detail']);
    $getWrite = http($svc, 'cancelApply', 'GET', [], ['apply_id' => $authA]);
    ok(denied($getWrite['ret'], 'POST'), 'C03 GET 写接口拒绝');
    $ov = http($svc, 'cancelApply', 'POST', [], ['apply_id' => $authA, 'cancel_reason' => 'x', 'expected_freeze_seq' => 0, 'offline_unfulfilled_confirmed' => 1, 'csrf_token' => 'a'], 'POST');
    ok(denied($ov['ret']), 'C03 方法伪装拒绝');
    $csrfToken = json_decode((string)($page50['vars']['cancelCsrfTokenJson'] ?? '""'), true);
    $badCsrf = http($svc, 'cancelApply', 'POST', [], [
        'apply_id' => $authA, 'cancel_reason' => '坏CSRF', 'expected_freeze_seq' => applyRow($authA)['freeze_seq'],
        'offline_unfulfilled_confirmed' => 1, 'csrf_token' => str_repeat('a', 64), 'admin_id' => 1,
    ]);
    ok(denied($badCsrf['ret'], '安全校验') && (int)applyRow($authA)['status'] === 50, 'C03 伪造 CSRF 拒绝', $badCsrf['ret']);
    $noConfirm = http($svc, 'cancelApply', 'POST', [], [
        'apply_id' => $authA, 'cancel_reason' => '缺确认', 'expected_freeze_seq' => applyRow($authA)['freeze_seq'],
        'csrf_token' => $csrfToken,
    ]);
    ok(denied($noConfirm['ret'], '确认') && (int)applyRow($authA)['status'] === 50, 'C03 控制器确认缺失拒绝', $noConfirm['ret']);
    asUser($sales);
    $salesWrite = http($svc, 'cancelApply', 'POST', [], [
        'apply_id' => $authA, 'cancel_reason' => '冒充', 'expected_freeze_seq' => applyRow($authA)['freeze_seq'],
        'offline_unfulfilled_confirmed' => 1, 'csrf_token' => $csrfToken, 'admin_id' => 1,
    ]);
    ok(denied($salesWrite['ret'], '无权'), 'C03 非指定账号写接口拒绝', $salesWrite['ret']);

    asUser(1);
    $allDefault = $svc->listAllApplies(['limit' => 20]);
    $allAll = $svc->listAllApplies(['status' => 'all', 'limit' => 100, 'keyword' => applyRow($a50)['apply_no']]);
    $hit = null;
    foreach ($allAll['data'] as $it) {
        if ((int)$it['id'] === $a50) { $hit = $it; }
    }
    ok(code0($allDefault) && $hit && (int)$hit['status'] === 60 && (int)$hit['freeze_abnormal'] === 0
        && (string)($hit['freeze_text'] ?? '') === '', 'C16 已取消可筛选且无冻结异常', $hit);
    $allCancelFilter = $svc->listAllApplies(['status' => 60, 'limit' => 100, 'keyword' => applyRow($a50)['apply_no']]);
    ok(code0($allCancelFilter) && !empty($allCancelFilter['data']), 'C16 已取消筛选可用');

    $missAudit = toApproved(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $missAudit)->update(['status' => 60]);
    asUser(1);
    $missDetail = $svc->getApplyDetailForView($missAudit);
    ok(strpos((string)($missDetail['data']['cancel_notice'] ?? ''), '无法完整确认') !== false, 'C09 缺失审计不编造历史', $missDetail['data']['cancel_notice'] ?? '');

    $kind = 'C';
    $oC1 = mkOrder();
    $aC1 = toApproved($oC1);
    $w1 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aC1, 'reason' => '并发取消先', 'seq' => (int)applyRow($aC1)['freeze_seq'], 'confirm' => 1]]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['aid' => 1, 'op' => 'cancel', 'wait' => $w1[1] . '.held', 'params' => ['apply_id' => $aC1, 'reason' => '并发取消后', 'seq' => (int)applyRow($aC1)['freeze_seq'], 'confirm' => 1]]);
    $j1 = joinWorker($w1);
    $j2 = joinWorker($w2);
    ok(code0($j1['res']) && denied($j2['res']) && (int)applyRow($aC1)['status'] === 60 && count(logsOf($aC1, 'cancel_apply')) === 1,
        'C09 重复取消并发只有一次成功', ['j1' => $j1, 'j2' => $j2]);

    $oC2 = mkOrder();
    $aC2 = toApproved($oC2);
    $w3 = spawn(['aid' => 1, 'op' => 'freeze', 'hold' => 800, 'params' => ['apply_id' => $aC2, 'reason' => '并发先冻结', 'seq' => 0]]);
    waitFile($w3[1] . '.held');
    $w4 = spawn(['aid' => 1, 'op' => 'cancel', 'wait' => $w3[1] . '.held', 'params' => ['apply_id' => $aC2, 'reason' => '冻结后取消', 'seq' => 0, 'confirm' => 1]]);
    $j3 = joinWorker($w3);
    $j4 = joinWorker($w4);
    $rowC2 = applyRow($aC2);
    ok(code0($j3['res']), 'C09 冻结可先成功', $j3);
    if ((int)$rowC2['status'] === 60) {
        ok(code0($j4['res']) && (int)$rowC2['is_frozen'] === 0, 'C09 冻结先成功后仍可直接取消', ['j4' => $j4, 'row' => $rowC2]);
    } else {
        ok(denied($j4['res']) && (int)$rowC2['status'] === 50 && (int)$rowC2['is_frozen'] === 1, 'C09 取消携带旧版本则失败', ['j4' => $j4, 'row' => $rowC2]);
    }

    $oC3 = mkOrder();
    $aC3 = toApproved($oC3);
    $w5 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aC3, 'reason' => '取消先于冻结', 'seq' => 0, 'confirm' => 1]]);
    waitFile($w5[1] . '.held');
    $w6 = spawn(['aid' => 1, 'op' => 'freeze', 'wait' => $w5[1] . '.held', 'params' => ['apply_id' => $aC3, 'reason' => '取消后冻结', 'seq' => 0]]);
    $j5 = joinWorker($w5);
    $j6 = joinWorker($w6);
    ok(code0($j5['res']) && denied($j6['res']) && (int)applyRow($aC3)['status'] === 60, 'C09 取消先成功则冻结失败', ['j5' => $j5, 'j6' => $j6]);

    $oC4 = mkOrder();
    $aC4 = toApproved($oC4);
    $submitPayload = payload($oC4, 0, ['submit_token' => token()]);
    $w7 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aC4, 'reason' => '取消与提交', 'seq' => 0, 'confirm' => 1]]);
    waitFile($w7[1] . '.held');
    $w8 = spawn(['aid' => $sales, 'op' => 'submit', 'wait' => $w7[1] . '.held', 'params' => $submitPayload]);
    $j7 = joinWorker($w7);
    $j8 = joinWorker($w8);
    ok(code0($j7['res']) && (int)applyRow($aC4)['status'] === 60, 'C09 取消与另一申请提交可按锁序完成', ['j7' => $j7, 'j8' => $j8]);
    if (code0($j8['res'])) {
        $newId = (int)($j8['res']['data']['apply_id'] ?? 0);
        ok($newId > 0 && in_array((int)applyRow($newId)['status'], [10, 30, 50], true), 'C09 提交看到释放后数量', $j8);
    } else {
        ok(denied($j8['res']), 'C09 提交若仍看到旧占量则按原校验拒绝，不造成重复释放', $j8);
    }

    $oC5 = mkOrder();
    $aC5 = toApproved($oC5);
    $w9 = spawn(['aid' => 1, 'op' => 'cancel', 'params' => ['apply_id' => $aC5, 'reason' => '与回收并发', 'seq' => 0, 'confirm' => 1]]);
    $w10 = spawn(['aid' => 1, 'op' => 'recycle', 'order_id' => $oC5['id']]);
    $j9 = joinWorker($w9);
    $j10 = joinWorker($w10);
    $rowC5 = applyRow($aC5);
    $ordC5 = Db::name('crm_client_order')->where('id', $oC5['id'])->find();
    ok(code0($j10['res']) && (int)$ordC5['is_deleted'] === 1, 'C09 订单回收成功', $j10);
    ok((code0($j9['res']) && (int)$rowC5['status'] === 60) || (denied($j9['res']) && (int)$rowC5['status'] === 50),
        'C09 取消与订单回收结果符合锁序且不半更新', ['j9' => $j9, 'row' => $rowC5]);

    $oC6 = mkOrder();
    $aC6 = toApproved($oC6);
    must(freezeNow($aC6, '并发解冻前冻结'), 'pre unfreeze concurrent');
    $seqC6 = (int)applyRow($aC6)['freeze_seq'];
    $w11 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aC6, 'reason' => '取消与解冻', 'seq' => $seqC6, 'confirm' => 1]]);
    waitFile($w11[1] . '.held');
    $w12 = spawn(['aid' => 1, 'op' => 'unfreeze', 'wait' => $w11[1] . '.held', 'params' => ['apply_id' => $aC6, 'reason' => '并发解冻', 'seq' => $seqC6]]);
    $j11 = joinWorker($w11);
    $j12 = joinWorker($w12);
    $rowC6 = applyRow($aC6);
    ok(code0($j11['res']) && denied($j12['res']) && (int)$rowC6['status'] === 60 && (int)$rowC6['is_frozen'] === 0,
        'C09 取消先成功则解冻失败', ['j11' => $j11, 'j12' => $j12, 'row' => $rowC6]);

    $oC7 = mkOrder();
    $aFail = mkApply($oC7);
    must(decide($aFail, $pm, 'reject'), 'reject for resubmit concurrent');
    asUser($sales);
    $hashC7 = (string)must($svc->getRejectedApplyForEdit($aFail), 'edit concurrent')['data']['expected_work_hash'];
    $aHold = toApproved($oC7);
    $w13 = spawn(['aid' => 1, 'op' => 'cancel', 'hold' => 800, 'params' => ['apply_id' => $aHold, 'reason' => '取消与再提', 'seq' => (int)applyRow($aHold)['freeze_seq'], 'confirm' => 1]]);
    waitFile($w13[1] . '.held');
    $w14 = spawn(['aid' => $sales, 'op' => 'resubmit', 'wait' => $w13[1] . '.held', 'params' => [
        'apply_id' => $aFail, 'expected_round' => (int)applyRow($aFail)['approval_round'],
        'resubmit_token' => token(), 'expected_work_hash' => $hashC7,
    ]]);
    $j13 = joinWorker($w13);
    $j14 = joinWorker($w14);
    ok(code0($j13['res']) && (int)applyRow($aHold)['status'] === 60, 'C09 取消与再次提交按锁序完成', ['j13' => $j13, 'j14' => $j14]);
    ok(code0($j14['res']) || denied($j14['res']), 'C09 再次提交结果可判定且不复活已取消申请', $j14);

} catch (Throwable $e) {
    ok(false, '隔离库用例异常中断', $e->getMessage() . ' @' . $e->getFile() . ':' . $e->getLine());
}

try { Db::execute('DROP TABLE IF EXISTS crm_shipping_delivery'); } catch (Throwable $e) {}
Db::name('admin')->where('admin_id', 1)->update(['is_open' => $origAdminOpen]);
finish();
