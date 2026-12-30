<?php
/**
 * 豫工内贸CRM 发货申请回收 第二阶段专项测试
 *
 * 默认：纯逻辑、Mock、真实 ThinkPHP 模板编译、前端脚本执行。不连接业务库。
 * 隔离库：设置 CRM_SHIP_ISO_PORT 后，仅连接 127.0.0.1 上名为 crm_ship_recycle_iso
 *         且带 zz_isolated_test_marker 标记的独立 MySQL 实例。
 * Session、缓存、日志、模板缓存均使用本脚本自建的临时目录，不访问 Redis。
 *
 * 运行：
 *   php tests/shipping_apply_recycle_test.php
 *   set CRM_SHIP_ISO_PORT=33917 && php tests/shipping_apply_recycle_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$workerFile = isset($argv[1]) && $argv[1] === '--worker' ? (string)($argv[2] ?? '') : '';
if ($workerFile !== '' && strpos(basename(dirname($workerFile)), 'crm_apply_recycle_') !== 0) {
    fwrite(STDERR, "拒绝：非法 worker 文件\n");
    exit(2);
}
$tmpDir = $workerFile !== '' ? dirname($workerFile) : sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_apply_recycle_' . bin2hex(random_bytes(4));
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
$_SERVER['REQUEST_URI'] = '/admin/ship/recycleship.html';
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
$request->setAction('recycleShip');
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

class RecycleTestService extends ShippingApplyService
{
    public $trace = [];
    public $logs = [];
    public $fail = [];
    public $hooks = [];
    public $now = null;
    public $calls = [];
    public $forbidBusiness = false;

    public function call($m, array $args = [])
    {
        return $this->$m(...$args);
    }
    private function hit($k)
    {
        $this->trace[] = $k;
        $this->calls[$k] = ($this->calls[$k] ?? 0) + 1;
        if (isset($this->hooks[$k])) {
            call_user_func($this->hooks[$k]);
        }
        if (!empty($this->fail[$k])) {
            throw new RuntimeException('simulated ' . $k);
        }
    }
    protected function persistRecycleAppLog($message)
    {
        if (!empty($this->fail['applog'])) {
            throw new RuntimeException('applog');
        }
        $this->logs[] = $message;
    }
    protected function queryLinkedOrderStateRows(array $orderIds)
    {
        $this->hit('order_state');
        return parent::queryLinkedOrderStateRows($orderIds);
    }
    protected function loadLinkedOrderState($orderId)
    {
        if (!empty($this->fail['post_state'])) {
            throw new RuntimeException('post_state');
        }
        return parent::loadLinkedOrderState($orderId);
    }
    protected function queryRecycleDeleterRows(array $adminIds)
    {
        $this->hit('deleter');
        return parent::queryRecycleDeleterRows($adminIds);
    }
    protected function queryRecycleLifecycleLogs(array $applyIds)
    {
        $this->hit('lifecycle_batch');
        return parent::queryRecycleLifecycleLogs($applyIds);
    }
    protected function currentRestoreApplyTime()
    {
        return $this->now ?? parent::currentRestoreApplyTime();
    }
    protected function beginRestoreApplyTransaction()
    {
        $this->hit('begin');
        parent::beginRestoreApplyTransaction();
    }
    protected function findRestoreApplyForUpdate($applyId)
    {
        $this->hit('lock_apply');
        $row = parent::findRestoreApplyForUpdate($applyId);
        $this->hit('after_lock');
        return $row;
    }
    protected function findLatestRecycleLifecycleLog($applyId)
    {
        $this->hit('lifecycle');
        return parent::findLatestRecycleLifecycleLog($applyId);
    }
    protected function encodeRestoreApplyOpinion(array $payload)
    {
        if (!empty($this->fail['too_long'])) {
            $payload['pad'] = str_repeat('x', 1000);
        }
        if (!empty($this->fail['bad_utf8'])) {
            $payload['pad'] = "\xB1\x31";
        }
        return parent::encodeRestoreApplyOpinion($payload);
    }
    protected function updateRestoreApplyRow($applyId, $status, $round, $restoredAt)
    {
        $this->hit('update');
        if (!empty($this->fail['update_zero'])) {
            return 0;
        }
        return parent::updateRestoreApplyRow($applyId, $status, $round, $restoredAt);
    }
    protected function insertRestoreApplyAuditLog(array $row)
    {
        $this->hit('audit');
        if (!empty($this->fail['audit_zero'])) {
            return 0;
        }
        if (!empty($this->fail['audit_db'])) {
            $row['opinion'] = str_repeat('x', 1200);
        }
        return parent::insertRestoreApplyAuditLog($row);
    }
    protected function commitRestoreApplyTransaction()
    {
        $this->hit('commit');
        parent::commitRestoreApplyTransaction();
    }
    protected function rollbackRestoreApplyTransaction()
    {
        $this->trace[] = 'rollback';
        parent::rollbackRestoreApplyTransaction();
    }
    public function resolveViewerApprovalActionContext(array $apply, $viewerId, array $tasks)
    {
        $this->calls['approval_ctx'] = ($this->calls['approval_ctx'] ?? 0) + 1;
        return parent::resolveViewerApprovalActionContext($apply, $viewerId, $tasks);
    }
    public function getOrderDetailForApply($orderId)
    {
        if ($this->forbidBusiness) {
            throw new RuntimeException('forbidden getOrderDetailForApply');
        }
        return parent::getOrderDetailForApply($orderId);
    }
    public function submitApply(array $params = [])
    {
        if ($this->forbidBusiness) {
            throw new RuntimeException('forbidden submit');
        }
        return parent::submitApply($params);
    }
    public function resubmitRejectedApply(array $params = [])
    {
        if ($this->forbidBusiness) {
            throw new RuntimeException('forbidden resubmit');
        }
        return parent::resubmitRejectedApply($params);
    }
    public function decideApply(array $params = [], $decision = self::APPROVAL_ACTION_APPROVE)
    {
        if ($this->forbidBusiness) {
            throw new RuntimeException('forbidden decide');
        }
        return parent::decideApply($params, $decision);
    }
}

/** 完全不访问数据库的恢复事务替身 */
class RecycleMockService extends ShippingApplyService
{
    public $trace = [];
    public $open = 1;
    public $openInTx = null;
    public $row;
    public $log = ['id' => 7, 'shipping_apply_id' => 5, 'operator_id' => 1, 'operator_name' => 'admin', 'action' => 'delete_rejected'];
    public $fail = [];
    public $audit = null;
    public $listParams = null;
    public $restoreArgs = null;

    public function __construct()
    {
        $this->row = ['id' => 5, 'apply_no' => 'FH1', 'order_id' => 9, 'applicant_id' => 20, 'status' => 20, 'current_stage' => 0,
            'approval_round' => 1, 'is_deleted' => 1, 'deleted_by' => 1, 'deleted_at' => '2026-12-01 10:00:00', 'update_time' => '2026-12-01 10:00:00'];
    }
    public function call($m, array $args = []) { return $this->$m(...$args); }
    public function version() { return $this->computeRecycleVersion($this->row, $this->log ? $this->log['id'] : 0); }
    private function hit($k)
    {
        $this->trace[] = $k;
        if (!empty($this->fail[$k])) {
            throw new RuntimeException('SQLSTATE simulated ' . $k);
        }
    }
    public function isDesignatedFailedApplyAdmin($adminId = 0, $adminMeta = null)
    {
        if ($adminMeta === null) {
            $adminMeta = ['admin_id' => $adminId, 'is_open' => $this->open];
        }
        return parent::isDesignatedFailedApplyAdmin($adminId, $adminMeta);
    }
    protected function persistRecycleAppLog($message)
    {
        if (!empty($this->fail['applog'])) {
            throw new RuntimeException('applog');
        }
    }
    protected function queryRecycleAdminRow($adminId)
    {
        $inTx = in_array('lock', $this->trace, true);
        return ['admin_id' => $adminId, 'username' => 'admin', 'is_open' => ($inTx && $this->openInTx !== null) ? $this->openInTx : $this->open];
    }
    protected function beginRestoreApplyTransaction() { $this->hit('begin'); }
    protected function commitRestoreApplyTransaction() { $this->hit('commit'); }
    protected function rollbackRestoreApplyTransaction() { $this->hit('rollback'); }
    protected function findRestoreApplyForUpdate($applyId) { $this->hit('lock'); return $this->row; }
    protected function findLatestRecycleLifecycleLog($applyId) { $this->hit('lifecycle'); return $this->log; }
    protected function updateRestoreApplyRow($applyId, $status, $round, $restoredAt) { $this->hit('update'); return !empty($this->fail['zero']) ? 0 : 1; }
    protected function insertRestoreApplyAuditLog(array $row) { $this->hit('audit'); $this->audit = $row; return !empty($this->fail['noaudit']) ? 0 : 8; }
    protected function loadLinkedOrderState($orderId) { $this->hit('state'); return $this->buildLinkedOrderState('normal'); }
    public function listRecycledApplies($params = [])
    {
        if ($this->listParams !== null) {
            $this->listParams = $params;
            return ['code' => 0, 'msg' => 'ok', 'count' => 0, 'data' => []];
        }
        return parent::listRecycledApplies($params);
    }
    public function restoreRecycledApply($applyId, $recycleVersion)
    {
        $this->restoreArgs = [$applyId, $recycleVersion];
        if (!empty($this->fail['escape'])) {
            throw new RuntimeException('escape');
        }
        return parent::restoreRecycledApply($applyId, $recycleVersion);
    }
}

class RecycleTestShip extends Ship
{
    public $svc;
    public $vars = [];
    public $decideCsrfIssued = 0;
    public $masked = 0;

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
    protected function redirect($url, $params = [], $code = 302, $with = []) { return ['redirect' => $url, 'params' => $params]; }
    protected function ensureDecideCsrfToken($aid) { $this->decideCsrfIssued++; return parent::ensureDecideCsrfToken($aid); }
    protected function maskShippingOutput($payload) { $this->masked++; return parent::maskShippingOutput($payload); }
}

function asUser(int $aid): void
{
    $row = Db::name('admin')->where('admin_id', $aid)->find();
    Session::set('aid', $aid);
    Session::set('username', (string)$row['username']);
    Session::set('gid', (int)$row['group_id']);
    OrderRecycleService::useOperatorForTest(null);
    OrderRecycleService::clearOperatorCache();
    PhonePrivacyService::useIdentityForTest(null);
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
    setReqProp('input', '');
    $_GET = $get;
    $_POST = $post;
    $request->withGet($get);
    $request->withPost($post);
    $c = new RecycleTestShip($svc);
    $ret = $c->$action();
    if ($ret instanceof think\response\Json) {
        $ret = $ret->getData();
    }
    $_GET = [];
    $_POST = [];
    setReqProp('server', $_SERVER);
    setReqProp('method', '');
    $request->withGet([]);
    $request->withPost([]);
    $detail = isset($c->vars['detailJson']) ? json_decode($c->vars['detailJson'], true) : null;
    return ['ret' => $ret, 'vars' => $c->vars, 'detail' => $detail, 'csrf' => $c->decideCsrfIssued, 'masked' => $c->masked, 'c' => $c];
}

if ($workerFile !== '') {
    $job = json_decode(file_get_contents($workerFile), true);
    asUser((int)$job['aid']);
    $svc = new RecycleTestService();
    if (!empty($job['hold'])) {
        $svc->hooks['commit'] = function () use ($workerFile, $job) {
            file_put_contents($workerFile . '.held', '1');
            usleep((int)$job['hold'] * 1000);
        };
    }
    file_put_contents($workerFile . '.started', '1');
    $t0 = microtime(true);
    $p = $job['params'] ?? [];
    switch ($job['op']) {
        case 'restore': $res = $svc->restoreRecycledApply($p['apply_id'], $p['recycle_version']); break;
        case 'delete_draft': $res = $svc->deleteDraft($p['apply_id']); break;
        case 'delete_rejected': $res = $svc->softDeleteRejectedApply($p['apply_id'], 'iso'); break;
        case 'save_draft': $res = $svc->saveDraft($p); break;
        case 'save_rejected': $res = $svc->saveRejectedApply($p); break;
        case 'resubmit': $res = $svc->resubmitRejectedApply($p); break;
        default: $res = ['code' => -1, 'msg' => 'bad op'];
    }
    file_put_contents($workerFile . '.out', json_encode(['res' => $res, 'elapsed' => microtime(true) - $t0], JSON_UNESCAPED_UNICODE));
    exit(0);
}

$stats = ['PASS' => 0, 'FAIL' => 0, 'SKIP' => 0];
$byKind = [];
$kind = 'L';
$failures = [];
function ok($cond, string $name, $detail = ''): void
{
    global $stats, $failures, $byKind, $kind;
    $r = $cond ? 'PASS' : 'FAIL';
    $stats[$r]++;
    $byKind[$kind][$r] = ($byKind[$kind][$r] ?? 0) + 1;
    if ($cond) {
        echo "[PASS][{$kind}] {$name}\n";
        return;
    }
    $d = is_string($detail) ? $detail : json_encode($detail, JSON_UNESCAPED_UNICODE);
    $failures[] = "{$name} :: {$d}";
    echo "[FAIL][{$kind}] {$name} :: {$d}\n";
}
function same($exp, $act, string $name): void { ok($exp === $act, $name, ['expected' => $exp, 'actual' => $act]); }
function skip(string $name, string $why): void { global $stats; $stats['SKIP']++; echo "[SKIP] {$name} :: {$why}\n"; }
function code0($r): bool { return is_array($r) && (int)($r['code'] ?? -1) === 0; }
function denied($r, string $needle = ''): bool
{
    if (!is_array($r) || (int)($r['code'] ?? 0) === 0) {
        return false;
    }
    return $needle === '' || strpos((string)($r['msg'] ?? ''), $needle) !== false;
}
function reason($r): string { return (string)($r['data']['reason'] ?? ''); }
function lint(string $file): array
{
    exec('"' . PHP_BINARY . '" -l ' . escapeshellarg($file) . ' 2>&1', $out, $code);
    return [$code, implode("\n", $out)];
}
function methodBody(string $class, string $method): string
{
    $r = new ReflectionMethod($class, $method);
    $lines = file($r->getFileName());
    return implode('', array_slice($lines, $r->getStartLine() - 1, $r->getEndLine() - $r->getStartLine() + 1));
}

// ---------------------------------------------------------------- 语法与静态
$kind = 'S';
foreach (['application/admin/service/ShippingApplyService.php', 'application/admin/controller/Ship.php', 'tests/shipping_apply_recycle_test.php'] as $f) {
    [$c, $o] = lint($root . '/' . $f);
    ok($c === 0, "SYNTAX {$f}", $o);
}
$restoreBody = methodBody(ShippingApplyService::class, 'restoreRecycledApply');
ok(!preg_match('/submitApply|resubmitRejectedApply|decideApply|saveDraft|saveRejectedApply|crm_client_order|crm_shipping_cc/', $restoreBody), 'R25 恢复方法不调用业务流转');
$updBody = methodBody(ShippingApplyService::class, 'updateRestoreApplyRow');
preg_match('/->update\(\[(.*?)\]\)/s', $updBody, $mm);
preg_match_all("/'(\w+)'\s*=>/", $mm[1] ?? '', $keys);
same(['is_deleted', 'deleted_by', 'deleted_at', 'update_time'], $keys[1], 'R12 恢复更新仅四个字段');
$detailBody = methodBody(ShippingApplyService::class, 'getRecycledApplyDetailForView');
ok(!preg_match("/\['is_deleted'\]\s*=/", $detailBody) && strpos($detailBody, 'getApplyDetailForView') === false, 'R07 回收详情不伪装 is_deleted');
ok(strpos(methodBody(ShippingApplyService::class, 'getApplyDetailForView'), "(int)(\$apply['is_deleted'] ?? 0) !== 0") !== false, 'R07 普通详情保留已删除拒绝');
ok(strpos(methodBody(ShippingApplyService::class, 'buildDraftDetailForView'), 'canViewDraftDetail') !== false, 'R07 草稿详情保留独立鉴权');
foreach (['assembleFormalDetailForView', 'assembleDraftDetailForView'] as $mth) {
    ok((new ReflectionMethod(ShippingApplyService::class, $mth))->isProtected(), "R07 {$mth} 为受保护方法");
}
$shipSrc = file_get_contents($root . '/application/admin/controller/Ship.php');
ok(!preg_match('/\b387\b/', $shipSrc), 'ENTRY 未硬编码菜单ID');
ok(strpos(file_get_contents($root . '/application/admin/controller/Common.php'), 'restoreApply') === false, 'ENTRY Common 无例外配置');
ok(stripos((string)url('Ship/recycleShip'), '/admin/ship/recycleship.html') !== false, 'ENTRY 菜单地址', (string)url('Ship/recycleShip'));

// ---------------------------------------------------------------- 纯逻辑
$kind = 'L';
$m = new RecycleMockService();
same([0, 20, 40], ShippingApplyService::RECYCLE_APPLY_STATUSES, 'R01 回收状态白名单');
foreach ([0, 20, 40] as $s) {
    same('ok', $m->call('classifyRecycleApplyState', [['id' => 1, 'is_deleted' => 1, 'status' => $s]]), "R01 已删除 {$s} 可回收");
    same('not_in_recycle', $m->call('classifyRecycleApplyState', [['id' => 1, 'is_deleted' => 0, 'status' => $s]]), "R01 未删除 {$s} 不在回收");
}
foreach ([10, 30, 50, 60, 99, -1] as $s) {
    same('not_recyclable', $m->call('classifyRecycleApplyState', [['id' => 1, 'is_deleted' => 1, 'status' => $s]]), "R01 已删除 {$s} 排除");
}
same('not_recyclable', $m->call('classifyRecycleApplyState', [['id' => 1, 'is_deleted' => 2, 'status' => 0]]), 'R01 is_deleted 异常排除');

$flt = function (array $p) use ($m) {
    try {
        return $m->call('parseRecycleListFilters', [$p]);
    } catch (think\Exception $e) {
        return $e->getMessage();
    }
};
same([0, 20, 40], $flt([])['statuses'], 'R02 默认全部');
foreach (['all' => [0, 20, 40], 'draft' => [0], 'failed' => [20, 40], 'pm_rejected' => [20], 'director_rejected' => [40]] as $t => $s) {
    same($s, $flt(['recycle_type' => $t])['statuses'], "R02 类型 {$t}");
}
foreach (['0', '20', 0, 20, 'ALL', 'x', ['all'], true, 1.5, new stdClass()] as $i => $bad) {
    same('回收类型无效', $flt(['recycle_type' => $bad]), "R02 非法类型拒绝 #{$i}");
}
foreach (['keyword', 'applicant_name', 'start_time', 'end_time', 'page', 'limit'] as $k) {
    foreach ([['a'], new stdClass(), true, 1.5] as $i => $bad) {
        ok(is_string($flt([$k => $bad])), "R02 {$k} 非法类型拒绝 #{$i}");
    }
}
same('关键字过长', $flt(['keyword' => str_repeat('字', 101)]), 'R02 关键字过长');
same('开始日期格式无效', $flt(['start_time' => '2026-02-30']), 'R02 非法日期');
same('结束日期格式无效', $flt(['end_time' => "2026-01-01' OR 1=1"]), 'R02 注入日期拒绝');
same('开始日期不能晚于结束日期', $flt(['start_time' => '2026-02-02', 'end_time' => '2026-02-01']), 'R02 日期倒置');
$f = $flt(['start_time' => '2026-02-01', 'end_time' => '2026-02-01']);
same(['2026-02-01 00:00:00', '2026-02-01 23:59:59'], [$f['start_bound'], $f['end_bound']], 'R02 结束日期含当日');
$f = $flt(['page' => '999999', 'limit' => '500']);
same([100000, 100], [$f['page'], $f['limit']], 'R02 分页上限');
$f = $flt(['page' => '-3', 'limit' => '0']);
same([1, 10], [$f['page'], $f['limit']], 'R02 分页下限回落');
same('分页参数无效', $flt(['page' => '1e3']), 'R02 非整数分页拒绝');

$dm = [1 => ['username' => 'admin', 'is_open' => 1], 2 => ['username' => '张三', 'is_open' => 0]];
$dt = function ($id, $map, $log = null) use ($m) { return $m->call('formatRecycleDeleterText', [$id, $map, $log]); };
same('admin', $dt(1, $dm), 'R03 启用删除人');
same('张三（已停用）', $dt(2, $dm), 'R03 停用删除人');
same('李四（账号不存在）', $dt(3, $dm, ['operator_id' => 3, 'operator_name' => '李四']), 'R03 缺失账号用日志姓名');
same('账号#3（账号不存在）', $dt(3, $dm, ['operator_id' => 4, 'operator_name' => '别人']), 'R03 不匹配日志不采用');
same('未知', $dt(null, $dm), 'R03 空删除人');
same('账号#3', $dt(3, null), 'R03 查询失败降级');

$base = $m->row;
$v0 = $m->call('computeRecycleVersion', [$base, 7]);
ok($m->isValidRecycleVersionFormat($v0), 'R20 版本格式');
foreach (['id' => 6, 'status' => 40, 'approval_round' => 2, 'deleted_by' => 2, 'deleted_at' => '2026-12-01 10:00:01'] as $k => $val) {
    ok($m->call('computeRecycleVersion', [[$k => $val] + $base, 7]) !== $v0, "R20 版本覆盖 {$k}");
}
ok($m->call('computeRecycleVersion', [$base, 8]) !== $v0, 'R20 版本覆盖生命周期日志ID');
same($v0, $m->call('computeRecycleVersion', [array_map('strval', $base), 7]), 'R20 字符串与整数结果一致');
foreach ([null, '', 'abc', strtoupper($v0), $v0 . "\n", [$v0], 1] as $i => $bad) {
    ok(!$m->isValidRecycleVersionFormat($bad), "R20 非法版本格式 #{$i}");
}

$logsIn = [
    ['id' => 1, 'action' => 'submit', 'opinion' => '{}'],
    ['id' => 2, 'action' => 'delete_rejected', 'operator_name' => 'admin', 'before_status' => 20, 'after_status' => 20, 'opinion' => json_encode(['delete_reason' => '重复提交', 'secret' => 'LEAK'])],
    ['id' => 3, 'action' => 'restore_apply', 'operator_name' => 'admin', 'before_status' => 20, 'after_status' => 20, 'opinion' => json_encode(['prev_deleted_by_name' => '王五', 'prev_deleted_at' => '2026-12-01 10:00:00', 'secret' => 'LEAK'])],
    ['id' => 4, 'action' => 'delete_draft', 'opinion' => '{broken'],
    ['id' => 5, 'action' => 'pm_substitute_authorize', 'opinion' => 'LEAK'],
];
same(['submit'], array_column($m->formatApprovalLogsForView($logsIn), 'action'), 'R24 普通详情隐藏删除与恢复日志');
$lf = $m->call('formatRecycleLifecycleLogsForView', [$logsIn]);
same(['delete_rejected', 'restore_apply', 'delete_draft'], array_column($lf, 'action'), 'R24 回收历史仅生命周期动作');
ok(strpos($lf[0]['opinion_text'], '重复提交') !== false && strpos($lf[1]['opinion_text'], '王五') !== false, 'R24 回收历史可读');
ok(strpos(json_encode($lf), 'LEAK') === false && strpos($lf[2]['opinion_text'], '{') === false, 'R24 不输出原始JSON');

// ---------------------------------------------------------------- Mock 事务
$kind = 'M';
Session::set('aid', 1);
$mk = function (array $fail = []) { $s = new RecycleMockService(); $s->fail = $fail; return $s; };
$s = $mk();
$r = $s->restoreRecycledApply(5, $s->version());
ok(code0($r), 'R12 Mock 恢复成功', $r);
same(['begin', 'lock', 'lifecycle', 'update', 'audit', 'commit', 'state'], $s->trace, 'R21 事务步骤顺序');
$s = $mk();
$s->openInTx = 0;
$r = $s->restoreRecycledApply(5, $s->version());
ok(reason($r) === 'forbidden' && $s->trace === ['begin', 'lock', 'rollback'], 'R05 事务内停用拒绝', $s->trace);
foreach (['lock', 'lifecycle', 'update', 'zero', 'audit', 'noaudit'] as $fk) {
    $s = $mk([$fk => 1]);
    $r = $s->restoreRecycledApply(5, $s->version());
    ok(denied($r, '恢复失败') && end($s->trace) === 'rollback' && !in_array('commit', $s->trace, true), "R22 {$fk} 失败回滚", [$r, $s->trace]);
}
$s = $mk(['begin' => 1]);
ok(denied($s->restoreRecycledApply(5, $s->version())) && $s->trace === ['begin'], 'R22 开启事务失败不回滚他人事务');
$s = $mk(['update' => 1, 'rollback' => 1, 'applog' => 1]);
ok(reason($s->restoreRecycledApply(5, $s->version())) === 'failed', 'R22 回滚与日志同时失败仍返回失败');
foreach ([[], ['applog' => 1]] as $i => $extra) {
    $s = $mk(['commit' => 1] + $extra);
    $r = $s->restoreRecycledApply(5, $s->version());
    ok(denied($r, '待确认') && $r['data']['result_uncertain'] === true && reason($r) === 'result_uncertain', "R23 COMMIT 不确定 #{$i}", $r);
    same(['begin', 'lock', 'lifecycle', 'update', 'audit', 'commit'], $s->trace, "R23 不复查不重试不回滚 #{$i}");
}
$s = $mk(['state' => 1]);
$r = $s->restoreRecycledApply(5, $s->version());
ok(code0($r) && $r['data']['order_link_state'] === 'unknown' && !in_array('rollback', $s->trace, true), 'R23 提交后订单状态失败仍成功', $r);
$s = $mk();
$s->log = null;
$r = $s->restoreRecycledApply(5, $s->version());
$op = json_decode($s->audit['opinion'], true);
ok(code0($r) && $op['prev_delete_log_id'] === 0 && $op['lifecycle_log_id'] === 0 && $op['prev_deleted_at'] === '2026-12-01 10:00:00', 'R20 缺生命周期日志降级', $op);
$s = $mk();
$s->row = null;
ok(reason($s->restoreRecycledApply(5, str_repeat('a', 64))) === 'not_found', 'R18 记录缺失');

// ---------------------------------------------------------------- Controller Mock
Session::set('aid', 1);
$s = $mk();
$s->listParams = [];
$pg = http($s, 'recycleShip');
same('ship/recycle_ship', $pg['ret'], 'ENTRY GET 回收页');
$tok = json_decode($pg['vars']['restoreCsrfTokenJson'], true);
ok(is_string($tok) && strlen($tok) === 64, 'R17 签发恢复CSRF');
foreach (['PUT', 'DELETE', 'PATCH', 'HEAD'] as $meth) {
    ok(denied(http($s, 'recycleShip', $meth)['ret'], '请求方式'), "R17 recycleShip 拒绝 {$meth}");
    ok(denied(http($s, 'recycleDetail', $meth, ['id' => '5'])['ret']), "R17 recycleDetail 拒绝 {$meth}");
    ok(denied(http($s, 'restoreApply', $meth)['ret'], 'POST'), "R17 restoreApply 拒绝 {$meth}");
}
ok(denied(http($s, 'recycleDetail', 'POST', ['id' => '5'])['ret']), 'R17 recycleDetail 拒绝 POST');
ok(denied(http($s, 'restoreApply', 'GET', ['apply_id' => '5', 'recycle_version' => $s->version(), 'csrf_token' => $tok])['ret'], 'POST'), 'R17 GET 恢复拒绝');
ok(denied(http($s, 'restoreApply', 'GET', [], [], 'POST')['ret'], 'POST'), 'R17 方法覆盖头拒绝');
ok(denied(http($s, 'recycleShip', 'POST', [], ['op' => 'list', '_method' => 'get'])['ret']), 'R17 _method 覆盖拒绝');
foreach ([[], ['op' => ''], ['op' => 'restore'], ['op' => ['list']], ['op' => 'LIST']] as $i => $p) {
    ok(denied(http($s, 'recycleShip', 'POST', [], $p)['ret'], '无效的操作'), "R17 非法 op 拒绝 #{$i}");
}
ok(denied(http($s, 'recycleShip', 'POST', ['op' => 'list'], [])['ret'], '无效的操作'), 'R17 op 不从 GET 读取');
http($s, 'recycleShip', 'POST', [], ['op' => 'list', 'keyword' => 'k', 'admin_id' => 1, 'is_admin' => 1, 'status' => 50, 'is_deleted' => 0, 'order_id' => 3]);
same(['keyword' => 'k'], $s->listParams, 'R06 列表仅转发白名单参数');

$c = new RecycleTestShip($s);
$delTok = $c->call('ensureDeleteRejectedCsrfToken', [1]);
$decTok = $c->call('ensureDecideCsrfToken', [1]);
$good = ['apply_id' => '5', 'recycle_version' => $s->version(), 'csrf_token' => $tok];
$s->restoreArgs = null;
foreach (['missing' => null, 'wrong' => str_repeat('0', 64), 'delete' => $delTok, 'decide' => $decTok, 'array' => [$tok], 'int' => 1] as $n => $t) {
    $p = $good;
    if ($t === null) {
        unset($p['csrf_token']);
    } else {
        $p['csrf_token'] = $t;
    }
    same('csrf', reason(http($s, 'restoreApply', 'POST', [], $p)['ret']), "R17 CSRF {$n} 拒绝");
}
same('csrf', reason(http($s, 'restoreApply', 'POST', ['csrf_token' => $tok], ['apply_id' => '5', 'recycle_version' => $s->version()])['ret']), 'R17 CSRF 不从 GET 读取');
Session::set('ship_restore_csrf', ['aid' => 2, 'token' => $tok]);
ok(denied(http($s, 'restoreApply', 'POST', [], $good)['ret'], '身份已变化'), 'R17 他人 CSRF 拒绝');
Session::set('ship_restore_csrf', ['aid' => 1, 'token' => $tok]);
foreach (['0', '05', '5a', ['5'], '-1'] as $i => $bad) {
    same('invalid_param', reason(http($s, 'restoreApply', 'POST', [], ['apply_id' => $bad] + $good)['ret']), "R17 非法 apply_id #{$i}");
}
same('invalid_param', reason(http($s, 'restoreApply', 'POST', [], ['recycle_version' => ['x']] + $good)['ret']), 'R17 非法版本');
same(null, $s->restoreArgs, 'R17 被拒请求未进入 Service');
$r = http($s, 'restoreApply', 'POST', [], $good + ['admin_id' => 9, 'status' => 50, 'is_deleted' => 0])['ret'];
ok(code0($r) && $s->restoreArgs === [5, $good['recycle_version']], 'R06 恢复仅转发 apply_id 与版本', $r);
$s2 = $mk(['escape' => 1]);
$r = http($s2, 'restoreApply', 'POST', [], $good)['ret'];
ok($r['data']['result_uncertain'] === true, 'R23 控制器未预期异常按不确定处理');
Session::set('aid', 2);
$s3 = $mk();
ok(isset(http($s3, 'recycleShip')['ret']['error']), 'R04 Mock 非指定账号 GET 拒绝');
ok(denied(http($s3, 'recycleShip', 'POST', [], ['op' => 'list', 'admin_id' => 1, 'is_admin' => 1, 'role' => 'admin'])['ret']), 'R04 Mock 非指定账号列表拒绝');
ok(isset(http($s3, 'recycleDetail', 'GET', ['id' => '5', 'is_recycle' => 1])['ret']['error']), 'R04 Mock 非指定账号详情拒绝');
same('forbidden', reason(http($s3, 'restoreApply', 'POST', [], $good)['ret']), 'R04 Mock 非指定账号恢复拒绝');
ok(denied($s3->listRecycledApplies([])) && denied($s3->getRecycledApplyDetailForView(5)) && reason($s3->restoreRecycledApply(5, $good['recycle_version'])) === 'forbidden', 'R04 Service 独立鉴权');
Session::set('aid', '1abc');
ok(denied($s3->listRecycledApplies([])), 'R06 非法 Session aid 拒绝');
Session::set('aid', 1);
$s4 = $mk();
$s4->open = 0;
ok(isset(http($s4, 'recycleShip')['ret']['error']) && denied($s4->listRecycledApplies([])), 'R05 Mock 停用 admin 拒绝');
Session::delete('aid');
same('请先登录', http($s4, 'recycleShip')['ret']['error'] ?? '', 'R04 未登录拒绝');

// ---------------------------------------------------------------- 模板编译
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
$pages = [];
foreach (['recycle_ship', 'apply_detail', 'draft_ship'] as $name) {
    $before = glob($tmpDir . '/tpl/*.php') ?: [];
    try {
        $pages[$name] = renderTpl($name, [
            'detailJson' => 'null', 'applyId' => 1, 'decideCsrfTokenJson' => '""', 'decideUrlJson' => '""',
            'restoreUrlJson' => '"/restore"', 'restoreCsrfTokenJson' => '"tok"',
        ]);
        ok(strlen($pages[$name]) > 1000, "R29 {$name} 真实引擎渲染");
    } catch (Throwable $e) {
        ok(false, "R29 {$name} 真实引擎渲染", $e->getMessage());
        continue;
    }
    $new = array_values(array_diff(glob($tmpDir . '/tpl/*.php') ?: [], $before));
    ok(count($new) === 1, "R29 {$name} 生成编译缓存");
    foreach ($new as $cache) {
        [$cc, $o] = lint($cache);
        ok($cc === 0, "R29 {$name} 编译后PHP语法", $o);
    }
}
$pages['recycle_ship_notoken'] = renderTpl('recycle_ship', ['restoreUrlJson' => '"/restore"', 'restoreCsrfTokenJson' => '""']);

$jsHarness = <<<'JS'
const fs = require('fs');
const vm = require('vm');
const input = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
let laytpl;
const tplCtx = { layui: { define: f => f((n, o) => { laytpl = o; }) }, console };
tplCtx.window = tplCtx;
vm.runInNewContext(fs.readFileSync(input.laytpl, 'utf8'), tplCtx);

function run(html, opts = {}) {
  const tpls = {};
  html.replace(/<script type="text\/html" id="([^"]+)">([\s\S]*?)<\/script>/g, (_, id, b) => { tpls['#' + id] = b; });
  const scripts = [];
  const re = /<script(?![^>]*type=["']text\/html["'])(?![^>]*src=)[^>]*>([\s\S]*?)<\/script>/gi;
  let mm;
  while ((mm = re.exec(html))) if (mm[1].includes('layui.use')) scripts.push(mm[1]);
  const st = { html: {}, text: {}, shown: {}, hidden: {}, vals: {}, handlers: {}, opens: [], msgs: [], table: null, tool: null, ajax: [], reloads: [], sent: [], tpls };
  function $(sel) {
    const o = {
      on(ev, a, b) { st.handlers[String(sel) + '|' + ev] = b || a; return o; },
      html(v) { if (v === undefined) return st.html[sel]; st.html[sel] = v; return o; },
      text(v) { if (v === undefined) return st.text[sel]; st.text[sel] = v; return o; },
      show() { st.shown[sel] = true; return o; }, hide() { st.hidden[sel] = true; return o; },
      val(v) { if (v === undefined) return st.vals[sel] || ''; st.vals[sel] = v; return o; },
      addClass() { return o; }, removeClass() { return o; }, prop() { return o; }, css() { return o; },
    };
    return o;
  }
  $.trim = s => String(s == null ? '' : s).trim();
  $.extend = Object.assign;
  $.ajax = opt => {
    const p = { opt, done(f) { p._d = f; return p; }, fail(f) { p._f = f; return p; }, always(f) { p._a = f; return p; },
      resolve(r) { p._d(typeof r === 'string' ? r : JSON.stringify(r)); p._a && p._a(); },
      reject() { p._f({ status: 0 }, 'error'); p._a && p._a(); } };
    st.ajax.push(p); return p;
  };
  const layui = {
    $, use(mods, cb) { cb(); },
    table: { render(c) { st.table = c; return { reload(o) { if (st.reloadFail) throw new Error('x'); st.reloads.push(o); }, config: c }; }, on(e, cb) { st.tool = cb; }, cache: {}, reload() {} },
    form: { render() {} }, laydate: { render() {} },
    layer: { open(o) { st.opens.push(o); return st.opens.length; }, msg(t, o, cb) { st.msgs.push(t); if (cb) cb(); }, close() {}, load() { return 99; }, confirm() {} },
  };
  class BC { constructor(n) { st.channel = this; this.name = n; } postMessage(d) { st.sent.push(d); } }
  const ctx = { layui, console, document: {}, setTimeout: f => f(), clearTimeout() {}, BroadcastChannel: BC };
  ctx.window = ctx;
  ctx.parent = opts.parent || ctx;
  ctx.location = { href: '/admin/ship/recycledetail.html?id=3' };
  ctx.history = { back() {}, replaceState(s, t, u) { st.replaced = u; } };
  vm.createContext(ctx);
  vm.runInContext(scripts[scripts.length - 1], ctx);
  st.ctx = ctx;
  st.actions = row => laytpl(tpls[st.table.cols[0].find(c => c.toolbar).toolbar]).render(row);
  st.cell = (field, row) => st.table.cols[0].find(c => c.field === field).templet(row);
  return st;
}
const out = [];
const check = (c, n, d) => out.push({ ok: !!c, name: n, detail: c ? '' : String(d === undefined ? '' : JSON.stringify(d)) });
const V = 'a'.repeat(64);
const row = (o = {}) => Object.assign({ id: 5, apply_no: 'FH<1>', status: 20, status_text: '产品经理驳回', order_link_state: 'normal', order_link_state_text: '', recycle_version: V, deleted_by_text: 'admin', deleted_at: '2026-12-01 10:00:00' }, o);
function host() {
  const h = { draft: 0, failed: 0, badge: 0, recycle: 0 };
  const frames = [
    { contentWindow: { refreshDraftShipList() { h.draft++; } } },
    { contentWindow: { refreshFailedShipList() { h.failed++; } } },
    { contentWindow: {} },
    { get contentWindow() { throw new Error('cross'); } },
  ];
  const w = { document: { getElementsByTagName: () => frames }, crmRefreshFailedShipBadge() { h.badge++; }, refreshRecycleShipList() { h.recycle++; } };
  w.parent = w;
  return { h, w };
}
function restoreFlow(p, r) {
  p.tool({ event: 'restoreApply', data: r });
  const dlg = p.opens[p.opens.length - 1];
  dlg.yes(1);
  return p.ajax[p.ajax.length - 1];
}

{
  const { h, w } = host();
  const p = run(input.pages.recycle_ship, { parent: w });
  const cols = p.table.cols[0];
  const fields = cols.map(c => c.field).filter(Boolean);
  check(['apply_no', 'order_no', 'customer_name', 'applicant_name', 'status_text', 'deleted_by_text', 'deleted_at', 'order_link_state_text'].every(f => fields.includes(f)), 'UI 回收列表字段齐全', fields);
  const act = cols.find(c => c.toolbar);
  check(act.fixed === 'right' && act.width >= 200, 'UI 操作列右侧固定且宽度足够', act);
  const r = row();
  p.table.parseData({ code: 0, data: [r] });
  const a = p.actions(r);
  check(a.includes('查看详情') && a.includes('>恢复<') && !a.includes('is-disabled'), 'UI 查看详情与恢复直接显示', a);
  for (const c of cols) if (c.templet) c.templet(r);
  check(p.cell('apply_no', r).includes('FH&lt;1&gt;'), 'UI 列表转义');
  check(p.cell('deleted_at', row({ deleted_at: '' })) === '-', 'UI 空删除时间显示-');
  check(p.cell('order_link_state_text', r) === '正常', 'UI 订单正常');
  check(p.table.method === 'post' && p.table.where.op === 'list' && p.table.where.recycle_type === 'all' && p.table.text.none, 'UI 默认查询与空状态');
  p.vals['#keyword'] = ' k '; p.vals['#recycle_type'] = 'failed'; p.vals['#applicant_name'] = '张'; p.vals['#start_time'] = '2026-12-01'; p.vals['#end_time'] = '2026-12-02';
  p.handlers['#btn-search|click']();
  const s = p.reloads.pop();
  check(s.where.keyword === 'k' && s.where.recycle_type === 'failed' && s.where.applicant_name === '张' && s.where.end_time === '2026-12-02' && s.page.curr === 1, 'UI 搜索', s);
  p.table.done({ code: 0, data: [r, r] }, 3, 22);
  p.vals['#keyword'] = '未提交';
  p.ctx.refreshRecycleShipList();
  const keep = p.reloads.pop();
  check(keep.page.curr === 3 && keep.where.keyword === 'k', 'UI 刷新保留已应用筛选与页码', keep);
  p.handlers['#btn-reset|click']();
  const rs = p.reloads.pop();
  check(rs.where.keyword === '' && rs.where.recycle_type === 'all' && rs.where.start_time === '' && rs.page.curr === 1, 'UI 重置', rs);
  p.tool({ event: 'viewDetail', data: r });
  check(/recycledetail\.html\?id=5$/.test(p.opens[0].content), 'UI 打开回收详情', p.opens[0]);

  p.table.done({ code: 0, data: [r] }, 2, 11);
  p.tool({ event: 'restoreApply', data: r });
  const dlg = p.opens[p.opens.length - 1];
  check(dlg.content.includes('FH&lt;1&gt;') && dlg.content.includes('产品经理驳回') && dlg.content.includes('审核失败列表') && !dlg.content.includes('textarea'), 'UI 确认框内容', dlg.content);
  check(p.ajax.length === 0, 'UI 确认前不发请求');
  dlg.yes(1);
  const q = p.ajax[0];
  check(Object.keys(q.opt.data).sort().join() === 'apply_id,csrf_token,recycle_version' && q.opt.type === 'POST', 'UI 恢复请求仅三个参数', q.opt.data);
  p.tool({ event: 'restoreApply', data: r });
  check(p.ajax.length === 1 && p.opens[p.opens.length - 1] === dlg, 'UI 恢复中防重复');
  q.resolve({ code: 0, msg: '已恢复', data: { status: 20, order_link_state: 'normal' } });
  check(p.reloads.pop().page.curr === 1, 'UI 末页最后一条恢复后回退一页');
  check(h.failed === 1 && h.badge === 1 && h.draft === 0, 'UI 失败申请恢复刷新失败列表与角标', h);
  check(JSON.stringify(p.sent[0]) === '{"type":"failed_restored"}', 'UI 跨窗口仅事件类型', p.sent);

  p.table.done({ code: 0, data: [r, r] }, 2, 12);
  restoreFlow(p, row({ status: 0, status_text: '草稿' })).resolve({ code: 0, msg: 'ok', data: { status: 0, order_link_state: 'normal' } });
  check(p.reloads.pop().page.curr === 2 && h.draft === 1 && h.badge === 1, 'UI 草稿恢复刷新草稿箱且不刷角标', h);

  const bad = row({ order_link_state: 'recycled', order_link_state_text: '关联订单已移入订单回收', restore_limit_text: '关联订单已移入订单回收，恢复后仍可能只能只读查看' });
  p.tool({ event: 'restoreApply', data: bad });
  const d2 = p.opens[p.opens.length - 1];
  check(d2.content.includes('仍可能只能只读查看'), 'UI 订单异常确认提示');
  d2.end();

  for (const reason of ['not_in_recycle', 'stale_version']) {
    const n = p.ajax.length, m = p.reloads.length;
    restoreFlow(p, r).resolve({ code: -200, msg: '过期' + reason, data: { reason } });
    check(p.msgs[p.msgs.length - 1] === '过期' + reason && p.reloads.length === m + 1 && p.ajax.length === n + 1, 'UI ' + reason + ' 提示并刷新不重发');
  }
  let n = p.ajax.length, m = p.reloads.length;
  restoreFlow(p, r).resolve({ code: -200, msg: '恢复结果待确认', data: { result_uncertain: true, reason: 'result_uncertain' } });
  check(p.msgs[p.msgs.length - 1] === '恢复结果待确认' && p.reloads.length === m + 1 && p.ajax.length === n + 1, 'UI 不确定结果刷新核验');
  n = p.ajax.length; m = p.reloads.length;
  restoreFlow(p, r).reject();
  check(p.msgs[p.msgs.length - 1].includes('网络异常') && p.reloads.length === m + 1 && p.ajax.length === n + 1, 'UI 网络错误刷新核验');
  restoreFlow(p, r).resolve('<html>login</html>');
  check(p.msgs[p.msgs.length - 1].includes('未能识别'), 'UI 非JSON响应');

  p.reloadFail = true;
  w.crmRefreshFailedShipBadge = () => { throw new Error('b'); };
  restoreFlow(p, r).resolve({ code: 0, msg: '恢复成功X', data: { status: 40, order_link_state: 'normal' } });
  check(p.msgs[p.msgs.length - 1] === '恢复成功X', 'UI 联动刷新失败不改变成功结果');
  p.reloadFail = false;
  m = p.reloads.length;
  p.channel.onmessage({ data: { type: 'draft_restored' } });
  check(p.reloads.length === m + 1 && h.draft >= 2, 'UI 接收跨窗口刷新');
  p.table.done({ code: 0, data: [] }, 5, 15);
  check(p.reloads.pop().page.curr === 2, 'UI 越界页回到末页');
}
{
  const p = run(input.pages.recycle_ship_notoken);
  const r = row();
  p.table.parseData({ code: 0, data: [r] });
  check(p.actions(r).includes('is-disabled'), 'UI 无CSRF时恢复不可用');
  p.tool({ event: 'restoreApply', data: r });
  check(p.opens.length === 0 && p.msgs[0].includes('刷新页面'), 'UI 无CSRF提示刷新');
}
{
  const p = run(input.pages.draft_ship);
  const act = p.table.cols[0].find(c => c.toolbar);
  check(act.width === 360 && act.fixed === 'right', 'UI 草稿箱操作列360px');
  const r = { id: 1, order_link_state: 'normal', can_edit_draft: 1 };
  p.table.parseData({ code: 0, is_super_admin: 1, data: [r] });
  const a = p.actions(r);
  check(['continueEdit', 'submitApplyGuide', 'authorizePm', 'deleteDraft'].every(e => a.includes(e)), 'UI 草稿箱4按钮保留', a);
  p.ctx.refreshDraftShipList();
  check(p.reloads.length === 1 && !p.reloads[0].page, 'UI 草稿箱刷新钩子', p.reloads);
}
for (const d of input.details) {
  const { h, w } = host();
  const p = run(d.html, { parent: w });
  if (d.expect.stale) {
    check((p.html['#apply-detail-root'] || '').includes(d.expect.stale) && h.recycle === 1, 'UI 过期详情提示并刷新父列表 ' + d.name, p.html);
    continue;
  }
  const basic = p.html['#sec-basic'] || '';
  if (d.expect.draft) check(basic.includes('创建时间') && !/审批阈值|审批路线|审批轮次/.test(basic) && p.hidden['#card-progress'], 'UI 回收草稿字段 ' + d.name, basic);
  else check(basic.includes('审批轮次'), 'UI 回收失败申请字段 ' + d.name, basic);
  check(!p.shown['#sec-approve-actions'] && !p.replaced, 'UI 回收详情无审批且不改写地址 ' + d.name);
  check((p.text['#sec-order-notice'] || '').includes(d.expect.notice), 'UI 回收详情顶部提示 ' + d.name, p.text['#sec-order-notice']);
  if (d.expect.log) check((p.html['#sec-logs'] || '').includes(d.expect.log), 'UI 回收详情历史 ' + d.name, p.html['#sec-logs']);
  if (d.expect.items) check((p.html['#sec-items'] || '').includes(d.expect.items), 'UI 回收详情明细 ' + d.name, p.html['#sec-items']);
}
process.stdout.write(JSON.stringify(out));
JS;

function detailPage(array $payload, string $csrf = '', string $url = ''): string
{
    return renderTpl('apply_detail', [
        'detailJson' => json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_HEX_TAG | JSON_HEX_APOS | JSON_HEX_QUOT | JSON_HEX_AMP),
        'applyId' => (int)($payload['apply']['id'] ?? 1),
        'decideCsrfTokenJson' => json_encode($csrf),
        'decideUrlJson' => json_encode($url),
    ]);
}
function runUi(array $details): void
{
    global $tmpDir, $root, $pages, $jsHarness, $kind;
    $kind = 'J';
    exec('node -v 2>&1', $o, $c);
    if ($c !== 0) {
        skip('UI 前端脚本执行', '未找到 node');
        return;
    }
    file_put_contents($tmpDir . '/ui.js', $jsHarness);
    file_put_contents($tmpDir . '/ui.json', json_encode(['laytpl' => $root . '/public/fly/layui/lay/modules/laytpl.js', 'pages' => $pages, 'details' => $details]));
    $out = [];
    exec('node ' . escapeshellarg($tmpDir . '/ui.js') . ' ' . escapeshellarg($tmpDir . '/ui.json') . ' 2>&1', $out, $code);
    $res = json_decode(implode("\n", $out), true);
    if ($code !== 0 || !is_array($res)) {
        ok(false, 'UI 前端脚本执行', implode("\n", $out));
        return;
    }
    foreach ($res as $r) {
        ok($r['ok'], $r['name'], $r['detail']);
    }
}
$uiDetails = [
    ['name' => 'mock-draft', 'html' => detailPage(['apply' => ['id' => 1, 'status' => 0], 'items' => [], 'is_draft_view' => true, 'is_recycle_view' => true, 'can_approve' => true, 'approval_task_id' => 3, 'order_link_state' => 'normal', 'order_link_notice' => '该发货申请已删除'], 'tok', '/d'), 'expect' => ['draft' => true, 'notice' => '已删除', 'items' => '暂无产品明细']],
    ['name' => 'mock-failed', 'html' => detailPage(['apply' => ['id' => 2, 'status' => 20], 'items' => [], 'is_recycle_view' => true, 'can_approve' => true, 'approval_task_id' => 3, 'order_link_state' => 'normal', 'order_link_notice' => '该发货申请已删除'], 'tok', '/d'), 'expect' => ['draft' => false, 'notice' => '已删除']],
    ['name' => 'mock-recycled', 'html' => detailPage(['apply' => ['id' => 3, 'status' => 40], 'items' => [], 'is_recycle_view' => true, 'order_link_state' => 'recycled', 'order_link_notice' => '订单回收']), 'expect' => ['draft' => false, 'notice' => '订单回收']],
    ['name' => 'mock-stale', 'html' => detailPage(['recycle_stale' => true, 'recycle_stale_msg' => ShippingApplyService::RECYCLE_STALE_MSG, 'is_recycle_view' => true]), 'expect' => ['stale' => '已恢复或不在回收中']],
];

function cleanupTmp(string $dir): void
{
    if (session_status() === PHP_SESSION_ACTIVE) {
        session_destroy();
    }
    think\Container::get('log')->clear();
    if (strpos(basename($dir), 'crm_apply_recycle_') !== 0 || !is_dir($dir)) {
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

if (!$isoMode) {
    runUi($uiDetails);
    skip('DB 隔离库集成与并发', '未设置 CRM_SHIP_ISO_PORT');
    finish();
}
// ---------------------------------------------------------------- 隔离库
$kind = 'D';
$tag = 'R' . substr(bin2hex(random_bytes(3)), 0, 5);
$createdAdmins = [];
$createdOrders = [];
$opLogMax = (int)Db::name('crm_operation_log')->max('id');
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
$fin = mkAdmin('fin', 15);
$gone = mkAdmin('gone', 1);
$factory = (int)Db::name('crm_product_category')->insertGetId(['category_name' => $tag . '厂家', 'add_time' => time(), 'edit_time' => time(), 'is_deleted' => 0]);
$origCfg = Db::name('crm_shipping_config')->column('config_value', 'config_key');
Db::name('crm_shipping_config')->where('config_key', 'product_director_id')->update(['config_value' => (string)$dir]);
Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$fin]);
Db::name('crm_shipping_config')->where('config_key', 'approval_threshold')->update(['config_value' => '10000']);
Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);
$origAdminOpen = (int)Db::name('admin')->where('admin_id', 1)->value('is_open');
Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
$adminName = (string)Db::name('admin')->where('admin_id', 1)->value('username');

$svc = new RecycleTestService();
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
function mkDraft(array $o): int
{
    global $svc, $sales;
    asUser($sales);
    return (int)must($svc->saveDraft(payload($o)), 'saveDraft')['data']['apply_id'];
}
function mkApply(array $o): int
{
    global $svc, $sales;
    asUser($sales);
    return (int)must($svc->submitApply(payload($o, 0, ['submit_token' => token()])), 'submitApply')['data']['apply_id'];
}
function taskOf(int $applyId, int $approver, int $type = 1): int
{
    $round = (int)applyRow($applyId)['approval_round'];
    return (int)Db::name('crm_shipping_approval_task')->where(['shipping_apply_id' => $applyId, 'approval_round' => $round, 'approver_id' => $approver, 'approval_type' => $type])->value('id');
}
function decide(int $applyId, int $who, string $d, int $type = 1, ?int $task = null): array
{
    global $svc;
    asUser($who);
    return $svc->decideApply(['apply_id' => $applyId, 'task_id' => $task ?? taskOf($applyId, $who, $type), 'opinion' => $d === 'reject' ? '测试驳回' : ''], $d);
}
function mkFailed(array $o, int $status = 20): int
{
    global $pm, $dir;
    $id = mkApply($o);
    if ($status === 20) {
        must(decide($id, $pm, 'reject'), 'reject20');
    } else {
        must(decide($id, $pm, 'approve'), 'approve');
        must(decide($id, $dir, 'reject', 2), 'reject40');
    }
    return $id;
}
function workHash(int $id): string
{
    global $svc, $sales;
    asUser($sales);
    return (string)must($svc->getRejectedApplyForEdit($id), 'edit')['data']['expected_work_hash'];
}
function resubmitParams(int $id, string $hash): array
{
    return ['apply_id' => $id, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => $hash];
}
function del(int $id, int $by = 1): void
{
    global $svc;
    asUser($by);
    if ((int)applyRow($id)['status'] === 0) {
        must($svc->deleteDraft($id), 'deleteDraft');
    } else {
        must($svc->softDeleteRejectedApply($id, 'ISO删除原因'), 'softDelete');
    }
}
function listRow(array $res, int $id): ?array
{
    foreach ($res['data'] ?? [] as $r) {
        if ((int)$r['id'] === $id) {
            return $r;
        }
    }
    return null;
}
function rlist(array $p = []): array
{
    global $svc;
    asUser(1);
    return $svc->listRecycledApplies($p + ['limit' => 100]);
}
function ver(int $id): string
{
    $r = listRow(rlist(['keyword' => applyRow($id)['apply_no']]), $id);
    if (!$r) {
        throw new RuntimeException('not in list ' . $id);
    }
    return $r['recycle_version'];
}
function rst(int $id, ?string $v = null): array
{
    global $svc;
    $v = $v ?? ver($id);
    asUser(1);
    return $svc->restoreRecycledApply($id, $v);
}
function rdetail(int $id): array
{
    global $svc;
    asUser(1);
    return $svc->getRecycledApplyDetailForView($id);
}
function restoreLogs(int $id): array
{
    return Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $id, 'action' => 'restore_apply'])->order('id')->select();
}
function sums(array $tables): string
{
    $all = [];
    foreach ($tables as $t) {
        $all[$t] = Db::query("CHECKSUM TABLE `{$t}`")[0]['Checksum'] ?? null;
    }
    return json_encode($all);
}
function sideSums(): string
{
    return sums(['crm_shipping_apply_item', 'crm_shipping_approval_task', 'crm_shipping_apply_round_snapshot', 'crm_shipping_pm_substitute',
        'crm_shipping_cc', 'crm_order_notifications', 'message', 'crm_client_order', 'crm_order_item', 'crm_operation_log', 'auth_rule', 'auth_group']);
}
function allSums(): string { return sums(['crm_shipping_apply', 'crm_shipping_approval_log']) . sideSums(); }
function occ(array $o): int { global $svc; return (int)array_sum($svc->calcAppliedQtyMap($o['items'])); }
function badge(int $who): int { global $svc; asUser($who); return (int)must($svc->countFailedAppliesForBadge(), 'badge')['data']['total']; }
function cloneApply(int $src, array $over): int
{
    global $tag, $seq;
    $row = applyRow($src);
    unset($row['id']);
    $row['apply_no'] = $tag . 'C' . (++$seq);
    $row['submit_token'] = null;
    return (int)Db::name('crm_shipping_apply')->insertGetId(array_merge($row, $over));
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
function isoPdo(): PDO
{
    global $isoPort;
    $p = new PDO("mysql:host=127.0.0.1;port={$isoPort};dbname=crm_ship_recycle_iso;charset=utf8", 'iso', 'iso_test_only');
    $p->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
    return $p;
}
function recycleOrder(array $o): void { asUser(1); must(OrderRecycleService::deleteOrder($o['id'], 'ISO_ORDER_REASON'), 'recycleOrder'); }
function restoreOrder(array $o): void { asUser(1); must(OrderRecycleService::restoreOrder($o['id'], 'iso'), 'restoreOrder'); }
function ctl(string $action, string $method = 'GET', array $get = [], array $post = []): array
{
    global $svc;
    return http($svc, $action, $method, $get, $post);
}
function rpage(int $id): array
{
    asUser(1);
    return ctl('recycleDetail', 'GET', ['id' => (string)$id]);
}
function actions(array $detail): array { return array_column($detail['approval_logs'], 'action'); }
function ids(array $res): array { return array_map('intval', array_column($res['data'], 'id')); }
function setApply(int $id, array $v): void { Db::name('crm_shipping_apply')->where('id', $id)->update($v); }
function occSubmit(array $o): int
{
    global $svc;
    Db::startTrans();
    try {
        return (int)array_sum($svc->calcAppliedQtyMapForSubmit($o['items']));
    } finally {
        Db::rollback();
    }
}

try {
    same('REPEATABLE-READ', Db::query('SELECT @@tx_isolation AS i')[0]['i'], 'DB 隔离库为REPEATABLE-READ');
    $baseCount = (int)Db::name('crm_shipping_apply')->where('is_deleted', 1)->whereIn('status', [0, 20, 40])->count();

    // R01
    $o1 = mkOrder();
    $d1 = mkDraft($o1);
    $o2 = mkOrder();
    $f20 = mkFailed($o2, 20);
    $o3 = mkOrder([], '20000.00');
    $f40 = mkFailed($o3, 40);
    same([0, 20, 40], [(int)applyRow($d1)['status'], (int)applyRow($f20)['status'], (int)applyRow($f40)['status']], 'R01 夹具状态');
    $h20 = workHash($f20);
    $h40 = workHash($f40);
    asUser(1);
    $normal20 = ctl('applyDetail', 'GET', ['id' => (string)$f20])['detail'];
    $normal40 = ctl('applyDetail', 'GET', ['id' => (string)$f40])['detail'];
    $normalD = ctl('applyDetail', 'GET', ['id' => (string)$d1])['detail'];
    del($d1, $sales);
    del($f20);
    del($f40);
    $live = [];
    foreach ([0, 20, 40] as $st) {
        $live[] = cloneApply($d1, ['status' => $st, 'is_deleted' => 0, 'deleted_by' => null, 'deleted_at' => null]);
    }
    $abn = [];
    foreach ([10, 30, 50, 60, 70, 99, -1] as $st) {
        $abn[] = cloneApply($d1, ['status' => $st]);
    }
    $abn[] = cloneApply($d1, ['is_deleted' => 2]);
    $svc->logs = [];
    $svc->calls = [];
    $all = rlist(['keyword' => $tag]);
    ok(code0($all), 'R01 列表成功', $all);
    $got = ids($all);
    sort($got);
    same([$d1, $f20, $f40], $got, 'R01 仅已删除0/20/40进入回收');
    same(3, $all['count'], 'R01 总数仅含回收范围');
    same($baseCount + 3, rlist()['count'], 'R01 默认列表总数');
    same([2, 2, 2], [$svc->calls['lifecycle_batch'], $svc->calls['deleter'], $svc->calls['order_state']], 'N+1 生命周期、删除人、订单状态批量读取');
    $logText = implode("\n", $svc->logs);
    ok(strpos($logText, 'abnormal_state') !== false && strpos($logText, $tag) === false && strpos($logText, '13812345678') === false, 'R01 异常状态应用日志仅最小信息', $logText);
    $snap = allSums();
    foreach ($abn as $aid) {
        $x = rdetail($aid);
        ok(denied($x) && $x['data'] === ['reason' => 'not_recyclable'], "R01 异常状态详情拒绝 {$aid}", $x);
        same('not_recyclable', reason(rst($aid, str_repeat('a', 64))), "R01 异常状态恢复拒绝 {$aid}");
    }
    foreach ($live as $aid) {
        same(['reason' => 'not_in_recycle'], rdetail($aid)['data'], "R01 未删除详情拒绝 {$aid}");
        same('not_in_recycle', reason(rst($aid, str_repeat('a', 64))), "R01 未删除恢复拒绝 {$aid}");
    }
    same('not_found', reason(rst(99999999, str_repeat('a', 64))), 'R01 记录缺失拒绝');
    same([], rdetail(99999999)['data'], 'R01 记录缺失详情拒绝');
    same($snap, allSums(), 'R01 拒绝后不写库');
    $r = listRow($all, $f20);
    same(['id', 'apply_no', 'order_no', 'customer_name', 'applicant_name', 'status', 'status_text', 'deleted_by_text', 'deleted_at',
        'order_link_state', 'order_link_state_text', 'restore_limit_text', 'restore_target', 'restore_target_text', 'recycle_version'], array_keys($r), 'R01 列表字段白名单');
    $js = json_encode($all, JSON_UNESCAPED_UNICODE);
    ok(strpos($js, '郑州测试路') === false && strpos($js, 'price') === false && strpos($js, 'submit_token') === false, 'R01 列表不输出地址价格token');
    same(['draft', '草稿箱'], [listRow($all, $d1)['restore_target'], listRow($all, $d1)['restore_target_text']], 'R01 草稿去向');
    same('审核失败列表', $r['restore_target_text'], 'R01 失败去向');

    // R02
    foreach (['all' => [$d1, $f20, $f40], 'draft' => [$d1], 'failed' => [$f20, $f40], 'pm_rejected' => [$f20], 'director_rejected' => [$f40]] as $t => $exp) {
        $x = rlist(['keyword' => $tag, 'recycle_type' => $t]);
        $g = ids($x);
        sort($g);
        same([$exp, count($exp)], [$g, $x['count']], "R02 类型 {$t}");
    }
    same([$f20], ids(rlist(['keyword' => applyRow($f20)['apply_no']])), 'R02 申请编号搜索');
    same([$f40], ids(rlist(['keyword' => $o3['no']])), 'R02 订单编号搜索');
    setApply($d1, ['customer_name' => $tag . '唯一客户']);
    same([$d1], ids(rlist(['keyword' => $tag . '唯一客户'])), 'R02 客户名称搜索');
    setApply($f40, ['applicant_name' => $tag . '申请人甲']);
    same([$f40], ids(rlist(['applicant_name' => $tag . '申请人甲'])), 'R02 申请人快照筛选');
    setApply($f40, ['applicant_name' => $tag . 'sales']);
    setApply($d1, ['deleted_at' => '2001-01-01 00:00:00']);
    setApply($f20, ['deleted_at' => '2001-01-02 23:59:59']);
    setApply($f40, ['deleted_at' => '2001-01-03 00:00:00']);
    $x = rlist(['keyword' => $tag, 'start_time' => '2001-01-01', 'end_time' => '2001-01-02']);
    same([[$f20, $d1], 2], [ids($x), $x['count']], 'R02 删除日期含首尾当日');
    same([$f40], ids(rlist(['keyword' => $tag, 'start_time' => '2001-01-03'])), 'R02 仅开始日期');
    same([$d1], ids(rlist(['keyword' => $tag, 'end_time' => '2001-01-01'])), 'R02 仅结束日期');
    $x = rlist(['keyword' => $tag, 'recycle_type' => 'failed', 'start_time' => '2001-01-01', 'end_time' => '2001-01-02']);
    same([[$f20], 1], [ids($x), $x['count']], 'R02 组合筛选');
    $x = rlist(['keyword' => $tag . '不存在']);
    same([[], 0], [$x['data'], $x['count']], 'R02 空结果');
    $pageIds = [];
    for ($i = 0; $i < 23; $i++) {
        $pageIds[] = cloneApply($d1, ['order_no' => $tag . 'PG', 'deleted_at' => $i < 20 ? '2001-02-01 10:00:00' : '2001-02-02 10:00:00']);
    }
    $seen = [];
    for ($p = 1; $p <= 3; $p++) {
        $x = rlist(['keyword' => $tag . 'PG', 'page' => $p, 'limit' => 10]);
        same(23, $x['count'], "R02 第{$p}页总数一致");
        $seen = array_merge($seen, ids($x));
    }
    same(array_reverse($pageIds), $seen, 'R02 分页无重复遗漏且稳定排序');
    $x = rlist(['keyword' => $tag . 'PG', 'page' => 9, 'limit' => 10]);
    same([[], 23], [$x['data'], $x['count']], 'R02 越界页返回空且总数正确');
    same(23, count(rlist(['keyword' => $tag . 'PG', 'limit' => 100000])['data']), 'R02 超大limit被限制');
    foreach ([['recycle_type' => '10'], ['recycle_type' => ['all']], ['keyword' => ['x']], ['start_time' => ['2001-01-01']], ['end_time' => '2001-13-01'], ['page' => 'x']] as $bad) {
        ok(denied(rlist($bad)), 'R02 非法筛选拒绝 ' . json_encode($bad));
    }
    Db::name('crm_shipping_apply')->whereIn('id', $pageIds)->delete();

    // R03
    $dOff = cloneApply($d1, ['deleted_by' => $super2]);
    $dGone = cloneApply($d1, ['deleted_by' => $gone]);
    $dGoneLog = mkDraft($o1);
    del($dGoneLog, $gone);
    $dNull = cloneApply($d1, ['deleted_by' => null, 'deleted_at' => null]);
    Db::name('admin')->where('admin_id', $super2)->update(['is_open' => 0]);
    Db::name('admin')->where('admin_id', $gone)->delete();
    $x = rlist(['keyword' => $tag]);
    same($tag . 'sales', listRow($x, $d1)['deleted_by_text'], 'R03 启用删除人');
    same($tag . 'sup2（已停用）', listRow($x, $dOff)['deleted_by_text'], 'R03 停用删除人');
    same("账号#{$gone}（账号不存在）", listRow($x, $dGone)['deleted_by_text'], 'R03 缺失删除人');
    same($tag . 'gone（账号不存在）', listRow($x, $dGoneLog)['deleted_by_text'], 'R03 缺失删除人用日志快照');
    same(['未知', ''], [listRow($x, $dNull)['deleted_by_text'], listRow($x, $dNull)['deleted_at']], 'R03 空删除人与时间');
    $g = ids($x);
    same($dNull, end($g), 'R03 空删除时间排在末尾');
    $svc->fail['deleter'] = true;
    $x = rlist(['keyword' => $tag]);
    $svc->fail = [];
    same("账号#{$sales}", listRow($x, $d1)['deleted_by_text'], 'R03 删除人查询失败不丢记录');
    $svc->fail['lifecycle_batch'] = true;
    ok(denied(rlist(['keyword' => $tag]), '列表加载失败'), 'R03 生命周期查询失败不输出错误版本');
    $svc->fail = [];
    $svc->fail['order_state'] = true;
    $x = rlist(['keyword' => $tag]);
    $svc->fail = [];
    same('unknown', listRow($x, $d1)['order_link_state'], 'R03 订单状态查询失败显示unknown');
    Db::name('admin')->where('admin_id', $super2)->update(['is_open' => 1]);

    // R04
    $v1 = ver($d1);
    $snap = allSums();
    $users = [$sales, $pm, $dir, $super2, $fin];
    if (Db::name('admin')->where('admin_id', 393)->find()) {
        $users[] = 393;
    }
    foreach ($users as $u) {
        asUser($u);
        Session::set('gid', 1);
        Session::set('username', 'admin');
        ok(denied($svc->listRecycledApplies(['admin_id' => 1, 'is_admin' => 1, 'role' => 1])), "R04 Service列表拒绝 {$u}");
        same([], $svc->getRecycledApplyDetailForView($d1)['data'], "R04 Service详情拒绝 {$u}");
        same('forbidden', reason($svc->restoreRecycledApply($d1, $v1)), "R04 Service恢复拒绝 {$u}");
        ok(isset(ctl('recycleShip')['ret']['error']), "R04 页面拒绝 {$u}");
        ok(denied(ctl('recycleShip', 'POST', [], ['op' => 'list', 'admin_id' => '1', 'is_admin' => '1'])['ret']), "R04 列表接口拒绝 {$u}");
        ok(isset(ctl('recycleDetail', 'GET', ['id' => (string)$d1, 'admin_id' => '1', 'is_recycle' => '1'])['ret']['error']), "R04 详情接口拒绝 {$u}");
        same('forbidden', reason(ctl('restoreApply', 'POST', [], ['apply_id' => (string)$d1, 'recycle_version' => $v1, 'admin_id' => '1', 'is_admin' => '1'])['ret']), "R04 恢复接口拒绝 {$u}");
    }
    same($snap, allSums(), 'R04 拒绝后不写库');

    // R05
    asUser(1);
    $csrf = json_decode(ctl('recycleShip')['vars']['restoreCsrfTokenJson'], true);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    ok(denied($svc->listRecycledApplies([])), 'R05 停用admin列表拒绝');
    ok(denied($svc->getRecycledApplyDetailForView($d1)), 'R05 停用admin详情拒绝');
    same('forbidden', reason($svc->restoreRecycledApply($d1, $v1)), 'R05 停用admin恢复拒绝');
    ok(isset(ctl('recycleShip')['ret']['error']), 'R05 停用admin页面拒绝');
    ok(denied(ctl('recycleShip', 'POST', [], ['op' => 'list'])['ret']), 'R05 停用admin列表接口拒绝');
    ok(isset(ctl('recycleDetail', 'GET', ['id' => (string)$d1])['ret']['error']), 'R05 停用admin详情接口拒绝');
    same('forbidden', reason(ctl('restoreApply', 'POST', [], ['apply_id' => (string)$d1, 'recycle_version' => $v1, 'csrf_token' => $csrf])['ret']), 'R05 停用admin恢复接口拒绝');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    $pdo = isoPdo();
    $svc->hooks['after_lock'] = function () use ($pdo) { $pdo->exec('UPDATE admin SET is_open=0 WHERE admin_id=1'); };
    $svc->trace = [];
    $x = rst($d1, $v1);
    $svc->hooks = [];
    same('forbidden', reason($x), 'R05 取得申请锁后账号停用拒绝');
    ok(in_array('rollback', $svc->trace, true) && !in_array('update', $svc->trace, true), 'R05 事务内停用回滚');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    same($snap, allSums(), 'R05 拒绝后不写库');

    // R06
    asUser(1);
    $x = ctl('recycleShip', 'POST', [], ['op' => 'list', 'keyword' => $tag, 'limit' => '100', 'status' => '10', 'is_deleted' => '0', 'order_id' => '1', 'is_admin' => '1'])['ret'];
    same(ids(rlist(['keyword' => $tag])), ids($x), 'R06 伪造列表条件无效');
    $x = $svc->listRecycledApplies(['keyword' => $tag, 'limit' => 100, 'status' => 10, 'is_deleted' => 0, 'order_id' => 1]);
    same(ids(rlist(['keyword' => $tag])), ids($x), 'R06 Service忽略伪造条件');
    $x = ctl('recycleDetail', 'GET', ['id' => (string)$live[0], 'readonly' => '1', 'is_recycle' => '1', 'is_deleted' => '1', 'status' => '0']);
    ok($x['detail']['recycle_stale'] === true && !isset($x['detail']['apply']), 'R06 伪造详情参数不能读取未删除记录');

    // R07
    foreach ([$d1, $f20, $f40] as $aid) {
        foreach ([1, $sales, $super2, $pm] as $u) {
            asUser($u);
            ok(denied($svc->getApplyDetailForView($aid)) && denied($svc->getApplyDetailForView($aid, true)), "R07 普通详情拒绝已删除 {$aid}/{$u}");
            $pg = ctl('applyDetail', 'GET', ['id' => (string)$aid, 'readonly' => '1', 'is_recycle' => '1', 'is_recycle_view' => '1']);
            ok(isset($pg['ret']['error']) && $pg['detail'] === null, "R07 applyDetail拒绝已删除 {$aid}/{$u}", $pg['ret']);
        }
    }
    asUser(1);
    ok(denied($svc->call('buildDraftDetailForView', [applyRow($d1), ['admin_id' => 1, 'is_open' => 1]])), 'R07 草稿详情入口保留独立鉴权');

    // R08
    $snap = allSums();
    $svc->forbidBusiness = true;
    $svc->calls = [];
    $pg = rpage($d1);
    $dd = $pg['detail'];
    same('ship/apply_detail', $pg['ret'], 'R08 复用详情模板');
    ok($dd['is_draft_view'] === true && $dd['is_recycle_view'] === true && $dd['can_approve'] === false && $dd['approval_task_id'] === 0, 'R08 草稿只读标记');
    foreach (['submit_time', 'approval_threshold', 'approval_route', 'approval_route_text', 'approval_round'] as $k) {
        ok(!array_key_exists($k, $dd['apply']), "R08 草稿不输出 {$k}");
    }
    ok(!array_key_exists('approval_round', $dd) && $dd['approval_progress'] === [], 'R08 草稿无审批轮次与进度');
    same([0, '""', '""', 1, 0], [$pg['csrf'], $pg['vars']['decideCsrfTokenJson'], $pg['vars']['decideUrlJson'], $pg['masked'], $dd['can_edit_phone']], 'R08 无审批CSRF与地址且经过脱敏');
    same($normalD['items'], $dd['items'], 'R08 草稿明细与普通详情一致');
    ok(strpos($dd['order_link_notice'], '已删除') !== false && strpos($dd['order_link_notice'], $tag . 'sales') !== false
        && strpos($dd['order_link_notice'], '2001-01-01 00:00:00') !== false && strpos($dd['order_link_notice'], '草稿箱') !== false, 'R08 顶部提示', $dd['order_link_notice']);
    same(['delete_draft'], actions($dd), 'R08 草稿删除历史');
    $uiDetails[] = ['name' => 'db-draft', 'html' => detailPage($dd), 'expect' => ['draft' => true, 'notice' => '已删除', 'log' => '删除草稿', 'items' => '发货0']];

    // R09
    foreach ([[$f20, $normal20, 20], [$f40, $normal40, 40]] as [$aid, $n, $st]) {
        $pg = rpage($aid);
        $fd = $pg['detail'];
        same([$st, 1], [$fd['apply']['status'], $fd['apply']['approval_round']], "R09 保留原状态轮次 {$st}");
        same($n['approval_progress'], $fd['approval_progress'], "R09 保留任务进度 {$st}");
        same(array_merge(actions($n), ['delete_rejected']), actions($fd), "R09 保留日志并追加删除历史 {$st}");
        same($n['items'], $fd['items'], "R11 采购价范围与普通详情一致 {$st}");
        ok($fd['can_approve'] === false && $fd['approval_task_id'] === 0 && $fd['is_recycle_view'] === true && $pg['csrf'] === 0, "R09 失败详情无写入口 {$st}");
        $last = end($fd['approval_logs']);
        same('删除原因：ISO删除原因', $last['opinion_text'], "R09 删除原因格式化 {$st}");
        ok(strpos(json_encode($fd), 'delete_reason') === false && strpos(json_encode($fd), 'original_applicant_id') === false, "R09 不输出原始审计JSON {$st}");
        same(false, $fd['recycle_info']['snapshot_abnormal'], "R09 快照正常 {$st}");
        $uiDetails[] = ['name' => "db-failed{$st}", 'html' => detailPage($fd), 'expect' => ['draft' => false, 'notice' => '审核失败列表', 'log' => 'ISO删除原因']];
    }
    same(0, $svc->calls['approval_ctx'] ?? 0, 'R09 回收详情不计算审批上下文');
    $svc->forbidBusiness = false;
    same($snap, allSums(), 'R09 详情只读不写库');

    // R11
    asUser(1);
    Session::set('username', 'mismatch');
    PhonePrivacyService::useIdentityForTest(null);
    $x = listRow($svc->listRecycledApplies(['keyword' => $o2['no']]), $f20);
    ok($x['customer_name'] !== $tag . '客13812345678', 'R11 身份不完整时列表脱敏', $x['customer_name']);
    foreach ([$d1, $f20] as $aid) {
        $pg = ctl('recycleDetail', 'GET', ['id' => (string)$aid]);
        ok($pg['detail']['apply']['receiver_phone'] !== '13812345678', "R11 身份不完整时详情电话脱敏 {$aid}");
    }
    same('13812345678', rpage($f20)['detail']['apply']['receiver_phone'], 'R11 特权身份沿用原规则');
    setApply($f20, ['approval_round' => 0]);
    $x = must(rdetail($f20), 'round0')['data'];
    same(1, (int)$x['items'][0]['purchase_price_masked'], 'R11 异常轮次采购价脱敏');
    same(true, $x['recycle_info']['snapshot_abnormal'], 'R10 异常轮次提示快照异常');
    setApply($f20, ['approval_round' => 1]);

    // R10
    $o4 = mkOrder();
    $d4 = mkDraft($o4);
    del($d4);
    Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $d4)->update([
        'apply_unit_price' => null, 'apply_sales_amount' => null, 'apply_purchase_unit_price' => null, 'apply_purchase_amount' => null,
        'apply_product_name' => null, 'apply_spec_model' => null,
    ]);
    Db::name('crm_order_item')->where('order_id', $o4['id'])->delete();
    $it = must(rdetail($d4), 'd4')['data']['items'][0];
    ok($it['apply_unit_price'] === null && $it['apply_purchase_unit_price'] === null && $it['apply_sales_amount'] === null, 'R10 空价格保持null', $it);
    same(['产品0', '规格0'], [$it['apply_product_name'], $it['apply_spec_model']], 'R10 失效产品沿用已保存名称');
    Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $d4)->delete();
    Db::name('crm_client_order')->where('id', $o4['id'])->delete();
    $snap = allSums();
    $pg = rpage($d4);
    same([[], 'missing'], [$pg['detail']['items'], $pg['detail']['order_link_state']], 'R10 空明细与缺订单可查看');
    ok(strpos($pg['detail']['order_link_notice'], '仍可能只能只读查看') !== false, 'R10 缺订单限制提示');
    same($snap, allSums(), 'R10 缺数据详情不补数据');
    $uiDetails[] = ['name' => 'db-missing', 'html' => detailPage($pg['detail']), 'expect' => ['draft' => true, 'notice' => '已删除', 'items' => '暂无产品明细']];

    $o5 = mkOrder();
    $f5 = mkFailed($o5);
    $h5 = workHash($f5);
    del($f5);
    Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $f5)->delete();
    $x = must(rdetail($f5), 'f5')['data'];
    ok($x['recycle_info']['snapshot_abnormal'] && strpos($x['order_link_notice'], '快照缺失或异常') !== false, 'R10 缺快照可查看并提示');
    same(0, Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $f5)->count(), 'R10 不补存快照');
    $o6 = mkOrder();
    $f6 = mkFailed($o6);
    $h6 = workHash($f6);
    del($f6);
    Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $f6)->update(['header_json' => '{broken']);
    $x = must(rdetail($f6), 'f6')['data'];
    same(true, $x['recycle_info']['snapshot_abnormal'], 'R10 损坏快照可查看并提示');
    same('{broken', Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $f6)->value('header_json'), 'R10 损坏快照不被修复');

    $o7 = mkOrder(['']);
    $d7 = mkDraft($o7);
    asUser(1);
    $sub = must($svc->listDraftPmSubstituteTargets($d7), 'sub')['data'];
    must($svc->authorizePmSubstitute(['apply_id' => $d7, 'order_item_id' => $o7['items'][0], 'substitute_manager_id' => $pm, 'reason' => 'ISO_SUB_AUDIT', 'expected_version_token' => $sub['items'][0]['version_token']]), 'auth');
    del($d7);
    $js = json_encode(must(rdetail($d7), 'd7'), JSON_UNESCAPED_UNICODE);
    ok(strpos($js, 'ISO_SUB_AUDIT') === false && strpos($js, 'pm_substitute') === false, 'R09 替代授权审计继续隐藏');

    // R12 / R25 / R26
    foreach ([[$d1, $o1, 0], [$f20, $o2, 20], [$f40, $o3, 40], [$d7, $o7, 0]] as [$aid, $o, $st]) {
        $before = applyRow($aid);
        $oldLogs = Db::name('crm_shipping_approval_log')->where('shipping_apply_id', $aid)->order('id')->select();
        $side = sideSums();
        $b1 = badge(1);
        $bs = badge($sales);
        $bo = badge($other);
        $v = ver($aid);
        $svc->now = '2026-12-28 16:30:00';
        $svc->forbidBusiness = true;
        $svc->trace = [];
        $x = rst($aid, $v);
        $svc->forbidBusiness = false;
        $svc->now = null;
        ok(code0($x), "R12 恢复成功 {$aid}", $x);
        same(['begin', 'lock_apply', 'after_lock', 'lifecycle', 'update', 'audit', 'commit', 'order_state'], $svc->trace, "R12 事务顺序 {$aid}");
        $after = applyRow($aid);
        same([0, null, null, '2026-12-28 16:30:00'], [(int)$after['is_deleted'], $after['deleted_by'], $after['deleted_at'], $after['update_time']], "R12 删除字段清空并更新update_time {$aid}");
        $strip = function ($r) { unset($r['is_deleted'], $r['deleted_by'], $r['deleted_at'], $r['update_time']); return $r; };
        same($strip($before), $strip($after), "R12 其余主表字段不变 {$aid}");
        same($side, sideSums(), "R25 明细任务快照授权抄送通知订单菜单不变 {$aid}");
        same([0, 0], [occ($o), occSubmit($o)], "R25 恢复不占量 {$aid}");
        $newLogs = Db::name('crm_shipping_approval_log')->where('shipping_apply_id', $aid)->order('id')->select();
        same($oldLogs, array_slice($newLogs, 0, count($oldLogs)), "R24 旧审计不变 {$aid}");
        $rl = restoreLogs($aid);
        same(1, count($rl), "R24 一条恢复审计 {$aid}");
        $l = $rl[0];
        same([null, 1, $adminName, $st, $st, '2026-12-28 16:30:00'], [$l['task_id'], (int)$l['operator_id'], $l['operator_name'], (int)$l['before_status'], (int)$l['after_status'], $l['create_time']], "R24 审计列 {$aid}");
        $op = json_decode($l['opinion'], true);
        $dl = end($oldLogs);
        same([$before['apply_no'], (int)$before['deleted_by'], $before['deleted_at'], $before['update_time'], 1, 0, (int)$dl['id'], (int)$dl['id'], substr($v, 0, 16)],
            [$op['apply_no'], $op['prev_deleted_by'], $op['prev_deleted_at'], $op['prev_update_time'], $op['is_deleted_before'], $op['is_deleted_after'], $op['prev_delete_log_id'], $op['lifecycle_log_id'], $op['recycle_version_prefix']], "R24 审计内容 {$aid}");
        ok(strlen($l['opinion']) < 1000, "R24 审计长度 {$aid}");
        $inc = $st === 0 ? 0 : 1;
        same([$b1 + $inc, $bs + $inc, $bo], [badge(1), badge($sales), badge($other)], "R26 角标口径不变 {$aid}");
        asUser($sales);
        $lst = $st === 0 ? $svc->listDrafts(['limit' => 100]) : $svc->listFailedApplies(['limit' => 100]);
        ok(listRow($lst, $aid) !== null, "R12 回到对应列表 {$aid}");
        foreach ([1, $sales] as $u) {
            asUser($u);
            $nd = must($svc->getApplyDetailForView($aid), 'after')['data'];
            same([], array_values(array_intersect(actions($nd), ShippingApplyService::RECYCLE_LIFECYCLE_ACTIONS)), "R24 普通详情隐藏删除与恢复日志 {$aid}/{$u}");
        }
        same(null, listRow(rlist(['keyword' => $before['apply_no']]), $aid), "R12 离开回收列表 {$aid}");
        $pg = rpage($aid);
        ok($pg['detail']['recycle_stale'] === true && $pg['detail']['recycle_stale_msg'] === ShippingApplyService::RECYCLE_STALE_MSG && !isset($pg['detail']['apply']), "R27 过期详情提示 {$aid}");
        $snap = allSums();
        same('not_in_recycle', reason(rst($aid, $v)), "R18 重复恢复 {$aid}");
        same($snap, allSums(), "R18 无重复审计 {$aid}");
    }
    $uiDetails[] = ['name' => 'db-stale', 'html' => detailPage($pg['detail']), 'expect' => ['stale' => '已恢复或不在回收中']];

    // 事务内第一条语句为申请行锁
    del($d7);
    $v7 = ver($d7);
    $sqls = [];
    $listen = true;
    Db::listen(function ($sql) use (&$sqls, &$listen) {
        if ($listen && Db::connect()->getConnection()->getPdo()->inTransaction()) {
            $sqls[] = $sql;
        }
    });
    must(rst($d7, $v7), 'listen');
    $listen = false;
    $locks = array_values(array_filter($sqls, function ($s) { return stripos($s, 'FOR UPDATE') !== false; }));
    ok(count($locks) === 1 && strpos($locks[0], 'crm_shipping_apply`') !== false, 'R21 恢复仅锁申请主表', $locks);
    ok(stripos($sqls[0], 'FOR UPDATE') !== false, 'R20 事务首条语句为申请行锁', $sqls);
    ok(stripos(implode("\n", $sqls), 'crm_client_order') === false, 'R21 恢复事务内不访问订单表', $sqls);

    // R16
    asUser(1);
    ok(denied($svc->getRejectedApplyForEdit($f20)), 'R16 admin不能代编失败申请');
    ok(denied($svc->saveRejectedApply(payload($o2, $f20, ['expected_work_hash' => $h20, 'shipping_remark' => 'x']))), 'R16 admin不能代存失败申请');
    ok(denied($svc->resubmitRejectedApply(resubmitParams($f20, $h20))), 'R16 admin不能代再提');
    ok(denied(decide($f20, 1, 'approve', 1, taskOf($f20, $pm))), 'R16 admin不能代审批');
    asUser($sales);
    ok(is_array($svc->getDraftForEdit($d1)), 'R12 原申请人可继续编辑草稿');
    ok(code0($svc->getRejectedApplyForEdit($f20)), 'R12 原申请人可继续编辑失败申请');

    // R20 / R24
    del($f20);
    $fixed = '2026-12-28 17:00:00';
    setApply($f20, ['deleted_at' => $fixed, 'update_time' => $fixed]);
    $old = ver($f20);
    $svc->now = $fixed;
    must(rst($f20, $old), 'same-sec');
    $svc->now = null;
    del($f20);
    setApply($f20, ['deleted_at' => $fixed, 'update_time' => $fixed]);
    $new = ver($f20);
    ok($new !== $old, 'R20 同秒恢复后再删除版本变化');
    $snap = allSums();
    same('stale_version', reason(rst($f20, $old)), 'R20 旧版本拒绝');
    same($snap, allSums(), 'R20 旧版本不写库');
    $x = must(rdetail($f20), 'hist')['data'];
    $life = array_values(array_intersect(actions($x), ShippingApplyService::RECYCLE_LIFECYCLE_ACTIONS));
    same(['delete_rejected', 'restore_apply', 'delete_rejected', 'restore_apply', 'delete_rejected'], $life, 'R24 多轮删除恢复历史有序');
    $rl = array_values(array_filter($x['approval_logs'], function ($l) { return $l['action'] === 'restore_apply'; }));
    same('已恢复；原删除人：' . $adminName . '；原删除时间：2001-01-02 23:59:59', $rl[0]['opinion_text'], 'R24 恢复历史可读');
    ok(strpos(json_encode($x), 'prev_update_time') === false && strpos(json_encode($x), 'recycle_version_prefix') === false, 'R24 恢复审计不输出原始JSON');
    $uiDetails[] = ['name' => 'db-history', 'html' => detailPage(rpage($f20)['detail']), 'expect' => ['draft' => false, 'notice' => '已删除', 'log' => '恢复申请']];

    // 缺失生命周期日志降级
    $x = must(rdetail($dNull), 'nolog')['data'];
    ok(strpos($x['order_link_notice'], '未找到本次删除对应的审计日志') !== false, 'R20 缺失生命周期日志提示');
    same(0, Db::name('crm_shipping_approval_log')->where('shipping_apply_id', $dNull)->count(), 'R20 不伪造删除日志');
    $vn = ver($dNull);
    same($svc->call('computeRecycleVersion', [applyRow($dNull), 0]), $vn, 'R20 缺失日志以0计算版本');
    ok(code0(rst($dNull, $vn)), 'R20 缺失日志可恢复');
    $op = json_decode(restoreLogs($dNull)[0]['opinion'], true);
    same([null, null, 0, 0], [$op['prev_deleted_by'], $op['prev_deleted_at'], $op['prev_delete_log_id'], $op['lifecycle_log_id']], 'R20 缺失日志审计如实记录');
    del($dNull);
    same('stale_version', reason(rst($dNull, $vn)), 'R20 缺失日志恢复后再删旧版本失效');

    // R13
    $o8 = mkOrder();
    $d8 = mkDraft($o8);
    $f8 = mkFailed($o8);
    $h8 = workHash($f8);
    del($d8);
    del($f8);
    recycleOrder($o8);
    $r = listRow(rlist(['keyword' => $o8['no']]), $f8);
    ok($r['order_link_state'] === 'recycled' && strpos($r['restore_limit_text'], '仍可能只能只读查看') !== false, 'R13 列表提示订单限制');
    $pg = rpage($f8);
    ok(strpos($pg['detail']['order_link_notice'], '订单回收') !== false && strpos(json_encode($pg['detail']), 'ISO_ORDER_REASON') === false, 'R13 详情提示订单回收');
    $uiDetails[] = ['name' => 'db-recycled', 'html' => detailPage($pg['detail']), 'expect' => ['draft' => false, 'notice' => '订单回收']];
    foreach ([$d8, $f8] as $aid) {
        $x = rst($aid);
        ok(code0($x) && $x['data']['order_link_state'] === 'recycled' && strpos($x['msg'], '只读') !== false, "R13 订单回收时恢复成功 {$aid}", $x);
    }
    same(1, (int)Db::name('crm_client_order')->where('id', $o8['id'])->value('is_deleted'), 'R13 订单仍回收');
    $snap = allSums();
    asUser($sales);
    same(null, $svc->getDraftForEdit($d8), 'R13 恢复后草稿不可编辑');
    ok(denied($svc->saveDraft(payload($o8, $d8)), '回收'), 'R13 恢复后草稿保存拒绝');
    ok(denied($svc->submitApply(payload($o8, $d8, ['submit_token' => token()])), '回收'), 'R13 恢复后草稿提交拒绝');
    ok(denied($svc->getRejectedApplyForEdit($f8)), 'R13 恢复后失败申请不可编辑');
    ok(denied($svc->saveRejectedApply(payload($o8, $f8, ['expected_work_hash' => $h8])), '回收'), 'R13 恢复后失败保存拒绝');
    ok(denied($svc->resubmitRejectedApply(resubmitParams($f8, $h8)), '回收'), 'R13 恢复后再提拒绝');
    same($snap, allSums(), 'R13 受限操作不写库');
    restoreOrder($o8);

    // R14
    $x = rst($d4);
    ok(code0($x) && $x['data']['order_link_state'] === 'missing', 'R14 缺订单恢复成功', $x);
    asUser($sales);
    same(null, $svc->getDraftForEdit($d4), 'R14 缺订单恢复后不可编辑');
    ok(denied($svc->saveDraft(payload($o4, $d4))), 'R14 缺订单恢复后保存拒绝');
    $o9 = mkOrder();
    $f9 = mkFailed($o9);
    $h9 = workHash($f9);
    del($f9);
    Db::name('crm_client_order')->where('id', $o9['id'])->update(['check_status' => 1]);
    same('ineligible', must(rdetail($f9), 'f9')['data']['order_link_state'], 'R10 订单异常可查看');
    $x = rst($f9);
    ok(code0($x) && $x['data']['order_link_state'] === 'ineligible', 'R14 订单异常恢复成功', $x);
    asUser($sales);
    ok(denied($svc->getRejectedApplyForEdit($f9)), 'R14 订单异常恢复后不可编辑');
    ok(denied($svc->resubmitRejectedApply(resubmitParams($f9, $h9))), 'R14 订单异常恢复后再提拒绝');

    // R15
    foreach ([[$f5, $h5], [$f6, $h6]] as [$aid, $h]) {
        ok(code0(rst($aid)), "R15 快照异常申请恢复成功 {$aid}");
        asUser($sales);
        ok(denied($svc->getRejectedApplyForEdit($aid)), "R15 恢复后编辑门禁 {$aid}");
        ok(denied($svc->resubmitRejectedApply(resubmitParams($aid, $h))), "R15 恢复后再提门禁 {$aid}");
    }

    // R17 / R22
    $vf = ver($f20);
    asUser(1);
    $snap = allSums();
    same('invalid_method', reason(ctl('restoreApply', 'GET', ['apply_id' => (string)$f20, 'recycle_version' => $vf, 'csrf_token' => $csrf])['ret']), 'R17 GET恢复拒绝');
    same('csrf', reason(ctl('restoreApply', 'POST', [], ['apply_id' => (string)$f20, 'recycle_version' => $vf])['ret']), 'R17 缺CSRF拒绝');
    same('csrf', reason(ctl('restoreApply', 'POST', [], ['apply_id' => (string)$f20, 'recycle_version' => $vf, 'csrf_token' => str_repeat('0', 64)])['ret']), 'R17 错误CSRF拒绝');
    $c = new RecycleTestShip($svc);
    $dec = $c->call('ensureDecideCsrfToken', [1]);
    same('csrf', reason(ctl('restoreApply', 'POST', [], ['apply_id' => (string)$f20, 'recycle_version' => $vf, 'csrf_token' => $dec])['ret']), 'R17 审批CSRF不能用于恢复');
    foreach (['begin', 'lock_apply', 'lifecycle', 'too_long', 'bad_utf8', 'update', 'update_zero', 'audit', 'audit_zero', 'audit_db'] as $fk) {
        $svc->fail = [$fk => true, 'applog' => true];
        $x = rst($f20, $vf);
        $svc->fail = [];
        same('failed', reason($x), "R22 {$fk} 失败");
        ok(!Db::connect()->getConnection()->getPdo()->inTransaction(), "R22 {$fk} 事务已结束");
    }
    same($snap, allSums(), 'R22 全部回滚');
    Db::startTrans();
    Db::name('crm_shipping_approval_log')->count();
    same('failed', reason(rst($f20, $vf)), 'R22 拒绝在外层事务中恢复');
    Db::rollback();

    // R23
    $svc->fail = ['commit' => true, 'applog' => true];
    $svc->trace = [];
    $x = rst($f20, $vf);
    $svc->fail = [];
    ok(reason($x) === 'result_uncertain' && $x['data']['result_uncertain'] === true, 'R23 COMMIT异常返回不确定', $x);
    same('commit', end($svc->trace), 'R23 不确定后不回滚不复查不重试');
    Db::rollback();
    same($snap, allSums(), 'R23 测试注入已清理');

    // 审计容量：最长中文删除人快照
    $oL = mkOrder();
    $dL = mkDraft($oL);
    del($dL, $sales);
    Db::name('crm_shipping_approval_log')->where(['shipping_apply_id' => $dL, 'action' => 'delete_draft'])->update(['operator_name' => str_repeat('张', 20)]);
    setApply($dL, ['apply_no' => $tag . str_repeat('9', 44)]);
    $vL = ver($dL);
    $svc->fail['post_state'] = true;
    $x = rst($dL, $vL);
    $svc->fail = [];
    ok(code0($x) && $x['data']['order_link_state'] === 'unknown', 'R23 提交后订单状态读取失败仍返回成功', $x);
    same(0, (int)applyRow($dL)['is_deleted'], 'R23 提交后异常不影响已恢复');

    asUser(1);
    $x = ctl('restoreApply', 'POST', [], ['apply_id' => (string)$f20, 'recycle_version' => $vf, 'csrf_token' => $csrf, 'status' => '50', 'is_deleted' => '1', 'order_id' => '1'])['ret'];
    ok(code0($x) && (int)applyRow($f20)['status'] === 20, 'R06/R17 控制器恢复成功且忽略伪造字段', $x);
    asUser($sales);
    ok(code0($svc->resubmitRejectedApply(resubmitParams($f20, workHash($f20)))), 'R12 恢复后原申请人可再提');

    // R28 普通流程回归
    $or = mkOrder();
    $dr = mkDraft($or);
    asUser($sales);
    ok(code0($svc->saveDraft(payload($or, $dr, ['shipping_remark' => '回归']))), 'R28 普通草稿保存');
    ok(code0($svc->submitApply(payload($or, $dr, ['submit_token' => token()]))), 'R28 普通草稿提交');
    asUser($pm);
    $pg = ctl('applyDetail', 'GET', ['id' => (string)$dr]);
    ok($pg['detail']['can_approve'] === true && $pg['csrf'] === 1 && !isset($pg['detail']['is_recycle_view']), 'R28 普通待审详情保留审批', $pg['ret']);
    must(decide($dr, $pm, 'reject'), 'r28');
    asUser(1);
    ok(code0($svc->softDeleteRejectedApply($dr, '回归')), 'R28 失败软删除');
    ok(denied($svc->getApplyDetailForView($dr)), 'R28 软删除后普通详情拒绝');

    // ---------------- 并发
    $kind = 'C';
    $oc = mkOrder();
    $c1 = mkDraft($oc);
    del($c1);
    $vc = ver($c1);
    $w1 = spawn(['op' => 'restore', 'aid' => 1, 'hold' => 1500, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    waitFile($w1[1] . '.held');
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$oc['id']} FOR UPDATE")->fetchAll();
    $pdo->commit();
    ok(true, 'R21 恢复持锁期间不持有订单锁');
    $w2 = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    $w3 = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    $r3 = joinWorker($w3);
    ok(code0($r1['res']) && reason($r2['res']) === 'not_in_recycle' && reason($r3['res']) === 'not_in_recycle', 'R19 并发恢复仅一次成功', [$r1, $r2, $r3]);
    same(1, count(restoreLogs($c1)), 'R19 并发恢复仅一条审计');

    del($c1);
    $vc = ver($c1);
    $ws = [];
    for ($i = 0; $i < 4; $i++) {
        $ws[] = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    }
    $wins = 0;
    foreach ($ws as $w) {
        $wins += code0(joinWorker($w)['res']) ? 1 : 0;
    }
    same([1, 2], [$wins, count(restoreLogs($c1))], 'R19 同时发起仅一次成功');

    // REPEATABLE READ：等待锁期间生命周期日志变化
    del($c1);
    $vc = ver($c1);
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_shipping_apply WHERE id={$c1} FOR UPDATE")->fetchAll();
    $w = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    waitFile($w[1] . '.started');
    usleep(700000);
    ok(!is_file($w[1] . '.out'), 'R20 恢复等待申请锁');
    $pdo->exec("INSERT INTO crm_shipping_approval_log (shipping_apply_id,task_id,operator_id,operator_name,operator_role,action,before_status,after_status,opinion,create_time) VALUES ({$c1},NULL,1,'iso','system_admin','delete_draft',0,0,'{}',NOW())");
    $pdo->commit();
    $r = joinWorker($w);
    same('stale_version', reason($r['res']), 'R20 锁内读取最新生命周期日志');

    // 等待锁期间账号停用
    $vc = ver($c1);
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_shipping_apply WHERE id={$c1} FOR UPDATE")->fetchAll();
    $w = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]);
    waitFile($w[1] . '.started');
    usleep(700000);
    $pdo->exec('UPDATE admin SET is_open=0 WHERE admin_id=1');
    $pdo->commit();
    $r = joinWorker($w);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    same('forbidden', reason($r['res']), 'R05 等待锁期间账号停用拒绝');

    // 订单被他人锁定时恢复不阻塞
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$oc['id']} FOR UPDATE")->fetchAll();
    $r = joinWorker(spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c1, 'recycle_version' => $vc]]));
    $pdo->commit();
    ok(code0($r['res']), 'R21 订单锁不阻塞恢复', $r);

    // R21 恢复先持锁
    $race = function (int $aid, string $op, int $who, array $params) {
        $v = ver($aid);
        $w1 = spawn(['op' => 'restore', 'aid' => 1, 'hold' => 1200, 'params' => ['apply_id' => $aid, 'recycle_version' => $v]]);
        waitFile($w1[1] . '.held');
        $w2 = spawn(['op' => $op, 'aid' => $who, 'params' => $params]);
        return [joinWorker($w1), joinWorker($w2), $v];
    };
    del($c1);
    [$r1, $r2, $v] = $race($c1, 'delete_draft', $sales, ['apply_id' => $c1]);
    ok(code0($r1['res']) && code0($r2['res']) && (int)applyRow($c1)['is_deleted'] === 1, 'R21 恢复先于删除草稿串行完成', [$r1, $r2]);
    same('stale_version', reason(rst($c1, $v)), 'R21 串行后再用旧版本拒绝');
    [$r1, $r2] = $race($c1, 'save_draft', $sales, payload($oc, $c1, ['shipping_remark' => '并发保存']));
    ok(code0($r1['res']) && code0($r2['res']) && applyRow($c1)['shipping_remark'] === '并发保存', 'R21 恢复先于草稿保存串行完成', [$r1, $r2]);

    $of = mkOrder();
    $c2 = mkFailed($of);
    $hc = workHash($c2);
    del($c2);
    [$r1, $r2] = $race($c2, 'delete_rejected', 1, ['apply_id' => $c2]);
    ok(code0($r1['res']) && code0($r2['res']) && (int)applyRow($c2)['is_deleted'] === 1, 'R21 恢复先于删除失败申请串行完成', [$r1, $r2]);
    [$r1, $r2] = $race($c2, 'save_rejected', $sales, payload($of, $c2, ['expected_work_hash' => $hc, 'shipping_remark' => '并发编辑']));
    ok(code0($r1['res']) && code0($r2['res']) && applyRow($c2)['shipping_remark'] === '并发编辑', 'R21 恢复先于失败编辑串行完成', [$r1, $r2]);
    $hc = workHash($c2);
    del($c2);
    [$r1, $r2] = $race($c2, 'resubmit', $sales, resubmitParams($c2, $hc));
    ok(code0($r1['res']) && code0($r2['res']) && (int)applyRow($c2)['approval_round'] === 2, 'R21 恢复先于再提串行完成', [$r1, $r2]);

    // 其他操作先排队
    $og = mkOrder();
    $c3 = mkFailed($og);
    $hg = workHash($c3);
    del($c3);
    $vg = ver($c3);
    foreach ([['resubmit', $sales, resubmitParams($c3, $hg)], ['save_rejected', $sales, payload($og, $c3, ['expected_work_hash' => $hg])], ['delete_rejected', 1, ['apply_id' => $c3]]] as [$op, $who, $params]) {
        $r = joinWorker(spawn(['op' => $op, 'aid' => $who, 'params' => $params]));
        ok(denied($r['res']), "R21 恢复前{$op}拒绝", $r);
    }
    same($vg, ver($c3), 'R21 恢复前失败操作不改变版本');
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_shipping_apply WHERE id={$c3} FOR UPDATE")->fetchAll();
    $w1 = spawn(['op' => 'resubmit', 'aid' => $sales, 'params' => resubmitParams($c3, $hg)]);
    waitFile($w1[1] . '.started');
    usleep(500000);
    $w2 = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c3, 'recycle_version' => $vg]]);
    waitFile($w2[1] . '.started');
    usleep(500000);
    $pdo->commit();
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    $row = applyRow($c3);
    ok(code0($r2['res']) && (int)$row['is_deleted'] === 0 && (int)$row['approval_round'] === (code0($r1['res']) ? 2 : 1), 'R21 再提与恢复竞争结果一致', [$r1, $r2]);

    // 删除与恢复同时发起（未删除起点）
    $oh = mkOrder();
    $c4 = mkDraft($oh);
    del($c4);
    $vh = ver($c4);
    must(rst($c4, $vh), 'c4');
    $w1 = spawn(['op' => 'delete_draft', 'aid' => $sales, 'params' => ['apply_id' => $c4]]);
    $w2 = spawn(['op' => 'restore', 'aid' => 1, 'params' => ['apply_id' => $c4, 'recycle_version' => $vh]]);
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    ok(code0($r1['res']) && in_array(reason($r2['res']), ['not_in_recycle', 'stale_version'], true) && (int)applyRow($c4)['is_deleted'] === 1, 'R21 删除与旧版本恢复竞争', [$r1, $r2]);
    same(1, count(restoreLogs($c4)), 'R21 竞争无多余审计');
} catch (Throwable $e) {
    ok(false, 'DB 执行异常', $e->getMessage() . ' @ ' . $e->getFile() . ':' . $e->getLine());
} finally {
    $kind = 'D';
    if (isset($pdo) && $pdo->inTransaction()) {
        $pdo->rollBack();
    }
    if (Db::connect()->getConnection()->getPdo()->inTransaction()) {
        Db::rollback();
    }
    $applyIds = Db::name('crm_shipping_apply')->whereIn('applicant_id', $createdAdmins)->column('id');
    if ($applyIds) {
        foreach (['crm_shipping_apply_item', 'crm_shipping_approval_task', 'crm_shipping_approval_log', 'crm_shipping_apply_round_snapshot', 'crm_shipping_pm_substitute'] as $t) {
            Db::name($t)->whereIn('shipping_apply_id', $applyIds)->delete();
        }
        Db::name('crm_shipping_apply')->whereIn('id', $applyIds)->delete();
    }
    if ($createdOrders) {
        Db::name('crm_order_item')->whereIn('order_id', $createdOrders)->delete();
        Db::name('crm_client_order')->whereIn('id', $createdOrders)->delete();
    }
    Db::name('crm_operation_log')->where('id', '>', $opLogMax)->delete();
    Db::name('crm_product_category')->where('id', $factory)->delete();
    foreach ($origCfg as $k => $v) {
        Db::name('crm_shipping_config')->where('config_key', $k)->update(['config_value' => $v]);
    }
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => $origAdminOpen]);
    Db::name('admin')->whereIn('admin_id', $createdAdmins)->delete();
    same(0, Db::name('crm_shipping_apply')->whereIn('applicant_id', $createdAdmins)->count(), 'CLEAN 隔离库夹具已清理');
}

runUi($uiDetails);
finish();
