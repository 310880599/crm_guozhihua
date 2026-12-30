<?php
/**
 * 豫工内贸CRM 发货管理V2 M4-2C-6-3 管理员手动冻结与解冻 专项测试（含边界补修）
 *
 * 默认：纯逻辑、Mock、真实 ThinkPHP 模板编译。不连接业务库。
 * 隔离库：设置 CRM_SHIP_ISO_PORT 后，仅连接 127.0.0.1 上名为 crm_ship_recycle_iso
 *         且带 zz_isolated_test_marker 标记的独立 MySQL 实例。
 * Session、缓存、日志、模板缓存均使用本脚本自建的临时目录，不访问 Redis。
 *
 * 运行：
 *   php tests/shipping_apply_freeze_test.php
 *   set CRM_SHIP_ISO_PORT=33918 && php tests/shipping_apply_freeze_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$workerFile = isset($argv[1]) && $argv[1] === '--worker' ? (string)($argv[2] ?? '') : '';
if ($workerFile !== '' && strpos(basename(dirname($workerFile)), 'crm_apply_freeze_') !== 0) {
    fwrite(STDERR, "拒绝：非法 worker 文件\n");
    exit(2);
}
$tmpDir = $workerFile !== '' ? dirname($workerFile) : sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_apply_freeze_' . bin2hex(random_bytes(4));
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

class FreezeTestService extends ShippingApplyService
{
    public $fail = [];
    public $hooks = [];
    public function call($m, array $args = []) { return $this->$m(...$args); }
    protected function commitFreezeApplyTransaction()
    {
        if (isset($this->hooks['commit'])) {
            call_user_func($this->hooks['commit']);
        }
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
        parent::commitFreezeApplyTransaction();
    }
    protected function insertFreezeApplyAuditLog(array $row)
    {
        if (!empty($this->fail['audit'])) {
            return 0;
        }
        if (!empty($this->fail['audit_long'])) {
            $row['opinion'] = str_repeat('审', 1200);
        }
        return parent::insertFreezeApplyAuditLog($row);
    }
    protected function updateFreezeApplyRow($applyId, $adminId, $now, $reason, $currentSeq, $nextSeq)
    {
        if (!empty($this->fail['update_zero'])) {
            return 0;
        }
        return parent::updateFreezeApplyRow($applyId, $adminId, $now, $reason, $currentSeq, $nextSeq);
    }
}

class FreezeMockService extends ShippingApplyService
{
    public $adminOpen = 1;
    public $row;
    public $fail = [];
    public $updated = null;
    public $audit = null;
    public $rolled = 0;
    public $committed = 0;
    public function __construct()
    {
        $this->row = [
            'id' => 21, 'apply_no' => 'FH21', 'order_id' => 9, 'applicant_id' => 20, 'status' => 10,
            'current_stage' => 1, 'approval_round' => 1, 'is_deleted' => 0, 'is_frozen' => 0,
            'frozen_by' => null, 'frozen_at' => null, 'freeze_reason' => '', 'freeze_seq' => 0,
        ];
    }
    public function call($m, array $args = []) { return $this->$m(...$args); }
    protected function resolveFreezeApplyAdmin()
    {
        $aid = (int)session('aid');
        if ($aid !== 1 || (int)$this->adminOpen !== 1) {
            return null;
        }
        return ['admin_id' => 1, 'username' => 'admin', 'is_open' => 1];
    }
    protected function beginFreezeApplyTransaction() {}
    protected function commitFreezeApplyTransaction()
    {
        if (!empty($this->fail['commit'])) {
            throw new RuntimeException('simulated commit');
        }
        $this->committed++;
    }
    protected function rollbackFreezeApplyTransaction() { $this->rolled++; }
    protected function findFreezeApplyForUpdate($applyId)
    {
        return ((int)$applyId === (int)$this->row['id']) ? $this->row : null;
    }
    protected function updateFreezeApplyRow($applyId, $adminId, $now, $reason, $currentSeq, $nextSeq)
    {
        if (!empty($this->fail['update_zero'])) {
            return 0;
        }
        $this->updated = compact('applyId', 'adminId', 'now', 'reason', 'currentSeq', 'nextSeq');
        $this->row['is_frozen'] = 1;
        $this->row['frozen_by'] = $adminId;
        $this->row['frozen_at'] = $now;
        $this->row['freeze_reason'] = $reason;
        $this->row['freeze_seq'] = $nextSeq;
        return 1;
    }
    protected function updateUnfreezeApplyRow($applyId, $now, $currentSeq, $nextSeq)
    {
        $this->updated = compact('applyId', 'now', 'currentSeq', 'nextSeq');
        $this->row['is_frozen'] = 0;
        $this->row['frozen_by'] = null;
        $this->row['frozen_at'] = null;
        $this->row['freeze_reason'] = '';
        $this->row['freeze_seq'] = $nextSeq;
        return 1;
    }
    protected function insertFreezeApplyAuditLog(array $row)
    {
        if (!empty($this->fail['audit'])) {
            return 0;
        }
        $this->audit = $row;
        return 88;
    }
    protected function loadLinkedOrderState($orderId)
    {
        return ['state' => self::ORDER_LINK_NORMAL, 'text' => ''];
    }
    protected function currentFreezeApplyTime() { return '2026-12-29 11:00:00'; }
}

class FreezeTestShip extends Ship
{
    public $svc;
    public $vars = [];
    public $decideCsrfIssued = 0;
    public $freezeCsrfIssued = 0;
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
    protected function ensureDecideCsrfToken($aid) { $this->decideCsrfIssued++; return parent::ensureDecideCsrfToken($aid); }
    protected function ensureFreezeCsrfToken($aid) { $this->freezeCsrfIssued++; return parent::ensureFreezeCsrfToken($aid); }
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
    if (strpos(basename($dir), 'crm_apply_freeze_') !== 0 || !is_dir($dir)) {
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
    $svc = new FreezeTestService();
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
        case 'freeze':
            $res = $svc->freezeApply($p['apply_id'], $p['reason'], $p['seq']);
            break;
        case 'unfreeze':
            $res = $svc->unfreezeApply($p['apply_id'], $p['reason'], $p['seq']);
            break;
        case 'decide':
            $res = $svc->decideApply($p, $job['decision']);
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
ok(strpos($shipSrc, 'function freezeApply') !== false && strpos($shipSrc, 'function unfreezeApply') !== false, 'S 独立冻结解冻入口');
ok(strpos($shipSrc, "case 'freeze'") === false && strpos($shipSrc, '未知 op 一律拒绝') !== false, 'S allShip 不转发 freeze');
ok(strpos($shipSrc, 'ship_freeze_csrf') !== false && strpos($shipSrc, 'ship_restore_csrf') !== false, 'S 独立冻结 CSRF');
ok(strpos($svcSrc, 'isDesignatedFreezeApplyAdmin') !== false && strpos($svcSrc, 'approved_delete_whitelist') === false, 'S 冻结权限不复用订单白名单');
ok(strpos($svcSrc, 'assertApplyNotFrozenForApproval') !== false, 'S 审批锁内检查冻结');
ok(strpos($svcSrc, "parseFreezeSeqValue(\$apply['freeze_seq'] ?? 0) > 0") === false, 'S 异常残留不再把 freeze_seq 当当前冻结');
$encFn = '';
if (preg_match('/function encodeFreezeApplyOpinion\(array \$payload\)\s*\{(.*?)\n    \}/s', $svcSrc, $encMatch)) {
    $encFn = $encMatch[1];
}
ok($encFn !== '' && strpos($encFn, 'mb_strlen($json, \'UTF-8\')') !== false
    && strpos($encFn, 'strlen($json) > self::APPROVAL_LOG_OPINION_MAX') === false
    && strpos($encFn, 'APPROVAL_LOG_OPINION_MAX * 4') !== false, 'S 冻结审计按字符容量校验');
ok(strpos($svcSrc, "is_deleted") !== false && strpos($svcSrc, "->where('is_frozen', 1)\n            ->update([\n                    'is_deleted'") === false, 'S 不用 is_deleted 表示冻结');
ok(strpos($detailSrc, 'sec-freeze-notice') !== false && strpos($detailSrc, 'sec-order-notice') !== false, 'S 详情双提示节点');
ok(strpos($allSrc, 'width: 100') !== false && strpos($allSrc, 'all-ship-detail-btn') !== false, 'S 全部列表保留操作列宽度与防裁切');
ok(strpos($allSrc, 'btn-freeze') === false, 'S 全部列表不放冻结写按钮');
[$c1, $o1] = lint($root . '/application/admin/controller/Ship.php');
[$c2, $o2] = lint($root . '/application/admin/service/ShippingApplyService.php');
ok($c1 === 0 && $c2 === 0, 'S 修改 PHP 语法', $o1 . $o2);

// ---------------------------------------------------------------- 纯逻辑
$kind = 'L';
$logic = new ShippingApplyService();
same('冻结原因', $logic->normalizeFreezeReason("  冻结原因  "), 'L 原因去首尾空白');
same("含\"引号\"\n换行", $logic->normalizeFreezeReason("含\"引号\"\n换行"), 'L 原因保留引号换行');
same('可见文本', $logic->normalizeFreezeReason('<b>可见文本</b>'), 'L 原因去除 HTML 标签');
$long = str_repeat('冻', 200);
same(200, mb_strlen($logic->normalizeFreezeReason($long), 'UTF-8'), 'L 最长合法原因');
foreach (['', '   ', str_repeat('冻', 201), ['x'], 12] as $i => $bad) {
    $thrown = false;
    try { $logic->normalizeFreezeReason($bad); } catch (Throwable $e) { $thrown = true; }
    ok($thrown, "L 非法原因 #{$i}");
}
same(0, $logic->parseExpectedFreezeSeq(0), 'L 版本 0 合法');
same(0, $logic->parseExpectedFreezeSeq('0'), 'L 版本字符串 0 合法');
same(12, $logic->parseExpectedFreezeSeq('12'), 'L 版本正整数');
foreach ([-1, '-1', '01', '1.2', '', ['1'], '2147483648'] as $i => $bad) {
    $thrown = false;
    try { $logic->parseExpectedFreezeSeq($bad); } catch (Throwable $e) { $thrown = true; }
    ok($thrown, "L 非法版本 #{$i}");
}
ok($logic->hasAbnormalFreezeMark(['status' => 0, 'is_deleted' => 0, 'is_frozen' => 1, 'freeze_seq' => 1, 'freeze_reason' => 'x']), 'L 草稿冻结视为异常');
ok(!$logic->hasAbnormalFreezeMark(['status' => 10, 'is_deleted' => 0, 'is_frozen' => 1, 'freeze_seq' => 1, 'freeze_reason' => 'x']), 'L 待审冻结不是异常范围');
$normalHist = ['is_deleted' => 0, 'is_frozen' => 0, 'frozen_by' => null, 'frozen_at' => null, 'freeze_reason' => '', 'freeze_seq' => 2];
ok(!$logic->hasAbnormalFreezeMark($normalHist + ['status' => 20]), 'L 经理驳回后仅保留正版本号不是异常');
ok(!$logic->hasAbnormalFreezeMark($normalHist + ['status' => 40]), 'L 总监驳回后仅保留正版本号不是异常');
ok(!$logic->hasAbnormalFreezeMark($normalHist + ['status' => 0]), 'L 草稿仅保留正版本号不是异常');
ok($logic->hasAbnormalFreezeMark(['status' => 20, 'is_deleted' => 0, 'is_frozen' => 1, 'freeze_seq' => 2, 'freeze_reason' => '', 'frozen_by' => null, 'frozen_at' => null]), 'L 驳回后仍有冻结标记视为异常');
ok($logic->hasAbnormalFreezeMark(['status' => 20, 'is_deleted' => 0, 'is_frozen' => 0, 'freeze_seq' => 2, 'freeze_reason' => '残留', 'frozen_by' => null, 'frozen_at' => null]), 'L 驳回后残留原因视为异常');
ok($logic->hasAbnormalFreezeMark(['status' => 40, 'is_deleted' => 0, 'is_frozen' => 0, 'freeze_seq' => 2, 'freeze_reason' => '', 'frozen_by' => 1, 'frozen_at' => null]), 'L 驳回后残留冻结人视为异常');
ok($logic->hasAbnormalFreezeMark(['status' => 0, 'is_deleted' => 0, 'is_frozen' => 0, 'freeze_seq' => 2, 'freeze_reason' => '', 'frozen_by' => null, 'frozen_at' => '2026-12-29 10:00:00']), 'L 草稿残留冻结时间视为异常');
$enc = new FreezeTestService();
$fitPayload = [
    'apply_no' => 'FH202612290001', 'apply_id' => 123, 'operator_admin_id' => 1,
    'before_status' => 10, 'after_status' => 10, 'approval_round' => 1, 'current_stage' => 1,
    'reason' => str_repeat('解', 200), 'freeze_seq_before' => 1, 'freeze_seq_after' => 2,
    'is_frozen_before' => 1, 'is_frozen_after' => 0, 'prev_frozen_by' => 1,
    'prev_frozen_at' => '2026-12-29 10:00:00', 'prev_freeze_reason' => str_repeat('冻', 200),
];
$fitJson = $enc->call('encodeFreezeApplyOpinion', [$fitPayload]);
ok(is_string($fitJson) && mb_strlen($fitJson, 'UTF-8') <= 1000 && strlen($fitJson) > 1000, 'L 200+200汉字JSON字节超1000但字符未超可编码', ['chars' => mb_strlen((string)$fitJson, 'UTF-8'), 'bytes' => strlen((string)$fitJson)]);
$escPayload = $fitPayload;
$escPayload['reason'] = "含\"引号\"\\反斜杠\n换行";
$escPayload['prev_freeze_reason'] = "前\"因\"\\";
$escJson = $enc->call('encodeFreezeApplyOpinion', [$escPayload]);
ok(is_string($escJson) && mb_strlen($escJson, 'UTF-8') <= 1000 && strpos($escJson, '\\"') !== false && strpos($escJson, '\\\\') !== false, 'L 转义后按最终JSON字符数校验');
$emojiOk = false;
try {
    $emojiPayload = $fitPayload;
    $emojiPayload['reason'] = '解😀冻';
    $emojiPayload['prev_freeze_reason'] = '冻😀结';
    $emojiJson = $enc->call('encodeFreezeApplyOpinion', [$emojiPayload]);
    $emojiOk = is_string($emojiJson) && strpos($emojiJson, '😀') !== false && mb_strlen($emojiJson, 'UTF-8') <= 1000;
} catch (Throwable $e) {
    $emojiOk = false;
}
ok($emojiOk, 'L 补充平面字符可编码');
$badUtf = $fitPayload;
$badUtf['reason'] = "坏\xC3\x28码";
$thrown = false;
try { $enc->call('encodeFreezeApplyOpinion', [$badUtf]); } catch (Throwable $e) { $thrown = strpos($e->getMessage(), '编码失败') !== false; }
ok($thrown, 'L 非法UTF-8拒绝编码');
$exact = $fitPayload;
$exact['pad'] = '';
$padBase = mb_strlen(json_encode($exact, JSON_UNESCAPED_UNICODE), 'UTF-8');
$exact['pad'] = str_repeat('a', 1000 - $padBase);
$ok1000 = $enc->call('encodeFreezeApplyOpinion', [$exact]);
ok(mb_strlen($ok1000, 'UTF-8') === 1000, 'L 最终JSON恰为1000字符可编码', mb_strlen($ok1000, 'UTF-8'));
$over = $exact;
$over['pad'] .= 'b';
$thrown = false;
try { $enc->call('encodeFreezeApplyOpinion', [$over]); } catch (Throwable $e) { $thrown = strpos($e->getMessage(), '过长') !== false; }
ok($thrown, 'L 最终JSON超过1000字符明确拒绝');
ok($logic->isDesignatedFreezeApplyAdmin(1, ['admin_id' => 1, 'is_open' => 1]), 'L 指定管理员口径');
ok(!$logic->isDesignatedFreezeApplyAdmin(393, ['admin_id' => 393, 'is_open' => 1]), 'L 账号393不能冻结');
ok(!$logic->isDesignatedFreezeApplyAdmin(2, ['admin_id' => 2, 'is_open' => 1, 'group_id' => 1, 'username' => 'admin']), 'L 不因 group/username 放行');

// ---------------------------------------------------------------- Mock
$kind = 'M';
Session::set('aid', 1);
$mock = new FreezeMockService();
$r = $mock->freezeApply(21, '暂停审批', 0);
ok(code0($r) && (int)$mock->row['is_frozen'] === 1 && (int)$mock->row['freeze_seq'] === 1, 'M 冻结成功', $r);
ok(is_array($mock->audit) && $mock->audit['action'] === 'freeze_apply' && $mock->audit['task_id'] === null
    && (int)$mock->audit['before_status'] === 10 && (int)$mock->audit['after_status'] === 10, 'M 冻结审计字段');
$mock2 = new FreezeMockService();
$mock2->row['is_frozen'] = 1;
$mock2->row['freeze_seq'] = 1;
$mock2->row['freeze_reason'] = '原冻结';
$mock2->row['frozen_by'] = 1;
$mock2->row['frozen_at'] = '2026-12-29 10:00:00';
$r = $mock2->unfreezeApply(21, '恢复办理', 1);
ok(code0($r) && (int)$mock2->row['is_frozen'] === 0 && $mock2->row['freeze_reason'] === '', 'M 解冻成功', $r);
$op = json_decode((string)$mock2->audit['opinion'], true);
ok(is_array($op) && ($op['prev_freeze_reason'] ?? '') === '原冻结' && ($op['reason'] ?? '') === '恢复办理', 'M 解冻日志保留原冻结信息', $op);
$mock3 = new FreezeMockService();
$mock3->fail['audit'] = 1;
$r = $mock3->freezeApply(21, '审计失败', 0);
ok(denied($r) && $mock3->rolled === 1 && $mock3->committed === 0, 'F14 Mock 审计失败回滚', $r);
$mock4 = new FreezeMockService();
$mock4->fail['commit'] = 1;
$r = $mock4->freezeApply(21, '提交不确定', 0);
ok(!empty($r['data']['result_uncertain']) && $mock4->rolled === 0, 'F15 Mock COMMIT 不确定不回滚复查', $r);
Session::set('aid', 2);
$mock5 = new FreezeMockService();
ok(denied($mock5->freezeApply(21, '越权', 0), '无权'), 'F03 Mock 非指定账号拒绝');
Session::set('aid', 1);
$mock6 = new FreezeMockService();
$mock6->adminOpen = 0;
ok(denied($mock6->freezeApply(21, '停用', 0), '无权'), 'F03 Mock 停用 admin 拒绝');
$mock7 = new FreezeMockService();
$mock7->row['status'] = 0;
ok(denied($mock7->freezeApply(21, '草稿', 0), '不允许'), 'F05 Mock 草稿冻结拒绝');
$mock8 = new FreezeMockService();
ok(denied($mock8->freezeApply(21, '旧版本', 3), '刷新'), 'F09 Mock 旧版本拒绝');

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
        ]);
        ok(strlen($html) > 800, "F19 {$name} 真实引擎渲染");
    } catch (Throwable $e) {
        ok(false, "F19 {$name} 真实引擎渲染", $e->getMessage());
        continue;
    }
    $new = array_values(array_diff(glob($tmpDir . '/tpl/*.php') ?: [], $before));
    ok(count($new) === 1, "F19 {$name} 生成编译缓存");
    foreach ($new as $cache) {
        [$cc, $oo] = lint($cache);
        ok($cc === 0, "F19 {$name} 编译 PHP 语法", $oo);
    }
}

if (!$isoMode) {
    skip('DB 隔离库集成与并发', '未设置 CRM_SHIP_ISO_PORT');
    finish();
}

// ---------------------------------------------------------------- 隔离库
$kind = 'D';
$tag = 'F' . substr(bin2hex(random_bytes(3)), 0, 5);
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
$svc = new FreezeTestService();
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
function decide(int $applyId, int $who, string $d, int $type = 1): array
{
    global $svc;
    asUser($who);
    return $svc->decideApply(['apply_id' => $applyId, 'task_id' => taskOf($applyId, $who, $type), 'opinion' => $d === 'reject' ? '测试驳回' : ''], $d);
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
function recycleVersionOf(int $id): string
{
    global $svc;
    asUser(1);
    foreach ($svc->listRecycledApplies(['limit' => 100, 'keyword' => applyRow($id)['apply_no']])['data'] ?? [] as $row) {
        if ((int)$row['id'] === $id) {
            return (string)$row['recycle_version'];
        }
    }
    return '';
}
function failedListHit(int $id): ?array
{
    global $svc, $sales;
    asUser($sales);
    foreach ($svc->listFailedApplies(['limit' => 100, 'keyword' => applyRow($id)['apply_no']])['data'] ?? [] as $row) {
        if ((int)$row['id'] === $id) {
            return $row;
        }
    }
    return null;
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
    $c = new FreezeTestShip($svc);
    $ret = $c->$action();
    if ($ret instanceof think\response\Json) {
        $ret = $ret->getData();
    }
    $_GET = [];
    $_POST = [];
    setReqProp('server', $_SERVER);
    $detail = isset($c->vars['detailJson']) ? json_decode($c->vars['detailJson'], true) : null;
    return ['ret' => $ret, 'vars' => $c->vars, 'detail' => $detail, 'csrf' => $c->decideCsrfIssued, 'freezeCsrf' => $c->freezeCsrfIssued];
}

try {
    same('REPEATABLE-READ', Db::query('SELECT @@tx_isolation AS i')[0]['i'], 'DB 隔离库为REPEATABLE-READ');

    $o10 = mkOrder();
    $a10 = mkApply($o10);
    $before = applyRow($a10);
    $occBefore = occ($o10);
    $itemQty = (int)Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $a10)->sum('apply_qty');
    $taskN = (int)Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $a10)->count();
    $snapN = (int)Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $a10)->count();
    $r = freezeNow($a10, "中文\"原因\"\n第二行");
    $after = applyRow($a10);
    ok(code0($r) && (int)$after['is_frozen'] === 1 && (int)$after['status'] === 10 && (int)$after['approval_round'] === (int)$before['approval_round']
        && (int)$after['freeze_seq'] === 1 && (int)$after['frozen_by'] === 1, 'F01 冻结状态10', $r);
    same($occBefore, occ($o10), 'F21 冻结后占量不变');
    same($itemQty, (int)Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $a10)->sum('apply_qty'), 'F01 明细数量不变');
    same($taskN, (int)Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $a10)->count(), 'F01 任务数不变');
    same($snapN, (int)Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $a10)->count(), 'F01 快照数不变');
    $flog = logsOf($a10, 'freeze_apply');
    ok(count($flog) === 1 && $flog[0]['task_id'] === null && (int)$flog[0]['before_status'] === 10, 'F01 冻结审计');

    $o30 = mkOrder([], '20000.00');
    $a30 = mkApply($o30);
    must(decide($a30, $pm, 'approve'), 'to30');
    same(30, (int)applyRow($a30)['status'], 'F01 夹具状态30');
    ok(code0(freezeNow($a30, '冻结待总监')), 'F01 冻结状态30');

    $o50 = mkOrder();
    $a50 = mkApply($o50);
    must(decide($a50, $pm, 'approve'), 'to50');
    same(50, (int)applyRow($a50)['status'], 'F01 夹具状态50');
    ok(code0(freezeNow($a50, '冻结已通过')), 'F01 冻结状态50');

    $r = unfreezeNow($a10, '可以继续');
    $row = applyRow($a10);
    ok(code0($r) && (int)$row['is_frozen'] === 0 && $row['frozen_by'] === null && $row['freeze_reason'] === '' && (int)$row['freeze_seq'] === 2
        && (int)$row['status'] === 10, 'F02 解冻', $r);
    same($occBefore, occ($o10), 'F21 解冻后占量不变');
    $ulog = logsOf($a10, 'unfreeze_apply');
    $uop = json_decode((string)$ulog[0]['opinion'], true);
    ok(count($ulog) === 1 && ($uop['prev_freeze_reason'] ?? '') !== '' && ($uop['reason'] ?? '') === '可以继续', 'F02 解冻日志完整');
    ok(denied(unfreezeNow($a10, '重复解冻'), '未处于'), 'F09 重复解冻拒绝');
    same(1, count(logsOf($a10, 'unfreeze_apply')), 'F09 重复解冻不新增审计');

    foreach ([$sales, $other, $pm, $dir, $super2, $acc393] as $uid) {
        asUser($uid);
        ok(denied($svc->freezeApply($a30, '越权冻结', applyRow($a30)['freeze_seq']), '无权'), "F03 账号{$uid}不能冻结");
    }
    asUser(1);
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 0]);
    ok(denied($svc->freezeApply($a30, '停用', applyRow($a30)['freeze_seq']), '无权'), 'F03 停用 admin 拒绝');
    Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);
    Session::set('aid', 0);
    ok(denied($svc->freezeApply($a30, '未登录', applyRow($a30)['freeze_seq']), '无权'), 'F03 未登录拒绝');
    asUser(1);

    $draft = mkDraft(mkOrder());
    asUser(1);
    ok(denied($svc->freezeApply($draft, '草稿', 0), '不允许'), 'F05 草稿冻结拒绝');
    $fail = mkApply(mkOrder());
    must(decide($fail, $pm, 'reject'), 'fail20');
    ok(denied(freezeNow($fail, '失败单'), '不允许'), 'F05 状态20冻结拒绝');
    $rej40 = mkApply(mkOrder([], '20000.00'));
    must(decide($rej40, $pm, 'approve'), 'to30-40');
    must(decide($rej40, $dir, 'reject', 2), 'to40');
    same(40, (int)applyRow($rej40)['status'], 'F05 夹具状态40');
    ok(denied(freezeNow($rej40, '状态40'), '不允许'), 'F05 状态40冻结拒绝');
    $st60 = mkApply(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $st60)->update(['status' => 60]);
    ok(denied(freezeNow($st60, '状态60'), '不允许'), 'F05 状态60冻结拒绝');
    $delA = mkApply(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $delA)->update(['is_deleted' => 1]);
    ok(denied(freezeNow($delA, '已删除'), '不允许'), 'F05 已删除申请冻结拒绝');
    $seqMax = mkApply(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $seqMax)->update(['freeze_seq' => 2147483647]);
    ok(denied(freezeNow($seqMax, '版本上限', 2147483647), '上限'), 'F09 版本上限拒绝且不归零');
    same(2147483647, (int)applyRow($seqMax)['freeze_seq'], 'F09 版本上限保持原值');

    $r = decide($a30, $dir, 'approve', 2);
    ok(denied($r, '冻结'), 'F07 冻结后总监通过拒绝', $r);
    same(30, (int)applyRow($a30)['status'], 'F07 冻结后状态不变');
    $r = decide($a30, $dir, 'reject', 2);
    ok(denied($r, '冻结'), 'F07 冻结后总监驳回拒绝', $r);

    $a10bOrder = mkOrder();
    $a10b = mkApply($a10bOrder);
    must(freezeNow($a10b, '拦住经理'), 'freeze10b');
    ok(denied(decide($a10b, $pm, 'approve'), '冻结'), 'F06 冻结后经理通过拒绝');
    ok(denied(decide($a10b, $pm, 'reject'), '冻结'), 'F06 冻结后经理驳回拒绝');
    same(10, (int)applyRow($a10b)['status'], 'F08 直接审批不改状态');

    $seqNow = (int)applyRow($a10b)['freeze_seq'];
    ok(denied(freezeNow($a10b, '重复冻结'), '已处于'), 'F09 重复冻结拒绝');
    same(1, count(logsOf($a10b, 'freeze_apply')), 'F09 重复冻结不新增审计');
    ok(denied(freezeNow($a10b, '旧版本', $seqNow - 1), '刷新'), 'F09 旧版本拒绝');

    asUser($sales);
    $detail = $svc->getApplyDetailForView($a10b);
    ok(code0($detail) && (int)$detail['data']['is_frozen'] === 1 && strpos((string)$detail['data']['freeze_notice'], '隔离冻结原因') !== false
        || strpos((string)$detail['data']['freeze_notice'], '拦住经理') !== false, 'F10 申请人可见冻结原因', $detail['data']['freeze_notice'] ?? '');
    ok(empty($detail['data']['can_approve']), 'F10 冻结详情关闭审批');
    asUser($other);
    ok(denied($svc->getApplyDetailForView($a10b)), 'F10 无权限查看不扩大');

    $oRec = mkOrder();
    $aRec = mkApply($oRec);
    asUser(1);
    must(OrderRecycleService::deleteOrder($oRec['id'], 'ISO_ORDER_REASON'), 'recycle');
    ok(code0(freezeNow($aRec, '订单已回收仍冻结')), '订单已回收仍可冻结');
    ok(code0(unfreezeNow($aRec, '订单仍回收解冻')), 'F12 订单仍回收可解冻');
    $r = decide($aRec, $pm, 'approve');
    ok(denied($r), 'F12 解冻后订单回收仍禁止审批', $r);
    asUser(1);
    must(OrderRecycleService::restoreOrder($oRec['id'], 'iso'), 'restoreOrder');
    must(freezeNow($aRec, '恢复订单后仍冻结'), 'refreeze');
    asUser(1);
    same(1, (int)applyRow($aRec)['is_frozen'], 'F11 恢复订单不解除手动冻结');
    ok(denied(decide($aRec, $pm, 'approve'), '冻结'), 'F11 订单恢复后仍因冻结暂停审批');
    must(unfreezeNow($aRec, '两项都解除'), 'unfreeze both');
    same(0, (int)applyRow($aRec)['is_frozen'], 'F13 两项限制解除后标记清除');
    same(10, (int)applyRow($aRec)['status'], 'F13 不自动审批');
    ok(code0(decide($aRec, $pm, 'approve')), 'F13 人工继续审批');

    $failAudit = new FreezeTestService();
    $failAudit->fail['audit'] = 1;
    $oF = mkOrder();
    $aF = mkApply($oF);
    asUser(1);
    $beforeF = applyRow($aF);
    $r = $failAudit->freezeApply($aF, '审计失败', (int)$beforeF['freeze_seq']);
    $afterF = applyRow($aF);
    ok(denied($r) && (int)$afterF['is_frozen'] === 0 && (int)$afterF['freeze_seq'] === (int)$beforeF['freeze_seq'], 'F14 审计失败主表回滚', $r);
    same(0, count(logsOf($aF, 'freeze_apply')), 'F14 无成功审计');

    $longSvc = new FreezeTestService();
    $oL = mkOrder();
    $aL = mkApply($oL);
    asUser(1);
    $r = $longSvc->freezeApply($aL, str_repeat('最', 200), 0);
    ok(code0($r), '最长合法原因可写入', $r);
    $opJson = (string)logsOf($aL, 'freeze_apply')[0]['opinion'];
    ok(mb_strlen($opJson, 'UTF-8') <= 1000, '最终审计未超1000');

    $oBi = mkOrder();
    $aBi = mkApply($oBi);
    $fr200 = str_repeat('冻', 200);
    $ur200 = str_repeat('解', 200);
    must(freezeNow($aBi, $fr200), '200 freeze');
    $rBi = unfreezeNow($aBi, $ur200);
    $afterBi = applyRow($aBi);
    $uLogsBi = logsOf($aBi, 'unfreeze_apply');
    $uJsonBi = (string)($uLogsBi[0]['opinion'] ?? '');
    $uDecBi = json_decode($uJsonBi, true);
    ok(code0($rBi) && (int)$afterBi['is_frozen'] === 0 && $afterBi['frozen_by'] === null && $afterBi['frozen_at'] === null
        && (string)$afterBi['freeze_reason'] === '' && (int)$afterBi['freeze_seq'] === 2
        && strlen($uJsonBi) > 1000 && mb_strlen($uJsonBi, 'UTF-8') <= 1000
        && is_array($uDecBi) && ($uDecBi['prev_freeze_reason'] ?? '') === $fr200 && ($uDecBi['reason'] ?? '') === $ur200
        && (int)($uDecBi['prev_frozen_by'] ?? 0) === 1 && trim((string)($uDecBi['prev_frozen_at'] ?? '')) !== '',
        '冻结解冻各200汉字可保存且审计完整', ['r' => $rBi, 'chars' => mb_strlen($uJsonBi, 'UTF-8'), 'bytes' => strlen($uJsonBi)]);

    $escFr = '冻"因\\由' . "\n" . str_repeat('甲', 8);
    $escUr = '解"因\\由' . "\n" . str_repeat('乙', 8);
    $oEsc = mkOrder();
    $aEsc = mkApply($oEsc);
    must(freezeNow($aEsc, $escFr), 'escape freeze');
    $rEsc = unfreezeNow($aEsc, $escUr);
    $escJson = (string)(logsOf($aEsc, 'unfreeze_apply')[0]['opinion'] ?? '');
    $escDec = json_decode($escJson, true);
    ok(code0($rEsc) && is_array($escDec) && ($escDec['reason'] ?? '') === $escUr && ($escDec['prev_freeze_reason'] ?? '') === $escFr
        && mb_strlen($escJson, 'UTF-8') <= 1000, '转义原因按最终JSON字符容量保存', $rEsc);

    $emojiFr = '冻结😀原因';
    $emojiUr = '解冻😀原因';
    $charsetNow = (string)Db::query('SELECT @@character_set_connection AS c')[0]['c'];
    if ($charsetNow !== 'utf8mb4' || mb_strlen('😀', 'UTF-8') !== 1) {
        skip('补充平面字符审计可保存', '当前连接或运行环境不支持补充平面字符');
    } else {
        $oEm = mkOrder();
        $aEm = mkApply($oEm);
        $rEmF = freezeNow($aEm, $emojiFr);
        $rEmU = unfreezeNow($aEm, $emojiUr);
        $emJson = (string)(logsOf($aEm, 'unfreeze_apply')[0]['opinion'] ?? '');
        $emDec = json_decode($emJson, true);
        ok(code0($rEmF) && code0($rEmU) && is_array($emDec) && ($emDec['reason'] ?? '') === $emojiUr
            && ($emDec['prev_freeze_reason'] ?? '') === $emojiFr, '补充平面字符审计可保存', ['f' => $rEmF, 'u' => $rEmU, 'charset' => $charsetNow]);
    }

    $oOver = mkOrder();
    $aOver = mkApply($oOver);
    $qFr = str_repeat('"', 200);
    $sUr = str_repeat('\\', 200);
    must(freezeNow($aOver, $qFr), 'quote freeze');
    $rowOverPreview = applyRow($aOver);
    $previewJson = json_encode([
        'apply_no' => trim((string)$rowOverPreview['apply_no']),
        'apply_id' => (int)$rowOverPreview['id'],
        'operator_admin_id' => 1,
        'before_status' => (int)$rowOverPreview['status'],
        'after_status' => (int)$rowOverPreview['status'],
        'approval_round' => (int)$rowOverPreview['approval_round'],
        'current_stage' => (int)$rowOverPreview['current_stage'],
        'reason' => $sUr,
        'freeze_seq_before' => (int)$rowOverPreview['freeze_seq'],
        'freeze_seq_after' => (int)$rowOverPreview['freeze_seq'] + 1,
        'is_frozen_before' => 1,
        'is_frozen_after' => 0,
        'prev_frozen_by' => (int)$rowOverPreview['frozen_by'],
        'prev_frozen_at' => (string)$rowOverPreview['frozen_at'],
        'prev_freeze_reason' => $qFr,
    ], JSON_UNESCAPED_UNICODE);
    ok(mb_strlen($previewJson, 'UTF-8') > 1000, '转义后最终JSON真正超过1000字符', ['chars' => mb_strlen($previewJson, 'UTF-8'), 'bytes' => strlen($previewJson)]);
    $beforeOver = applyRow($aOver);
    $logBeforeOver = count(logsOf($aOver, 'unfreeze_apply'));
    $r = unfreezeNow($aOver, $sUr);
    $afterOver = applyRow($aOver);
    ok(denied($r, '过长') && (int)$afterOver['is_frozen'] === 1 && (int)$afterOver['freeze_seq'] === (int)$beforeOver['freeze_seq']
        && (string)$afterOver['freeze_reason'] === $qFr && (int)$afterOver['frozen_by'] === 1
        && count(logsOf($aOver, 'unfreeze_apply')) === $logBeforeOver, '真正超长整单回滚', $r);

    $oChar = mkOrder();
    $aChar = mkApply($oChar);
    must(freezeNow($aChar, str_repeat('前', 200)), 'pre char overflow freeze');
    Db::name('crm_shipping_apply')->where('id', $aChar)->update(['freeze_reason' => str_repeat('旧', 500)]);
    $rowChar = applyRow($aChar);
    $charPreview = json_encode([
        'apply_no' => trim((string)$rowChar['apply_no']),
        'apply_id' => (int)$rowChar['id'],
        'operator_admin_id' => 1,
        'before_status' => (int)$rowChar['status'],
        'after_status' => (int)$rowChar['status'],
        'approval_round' => (int)$rowChar['approval_round'],
        'current_stage' => (int)$rowChar['current_stage'],
        'reason' => str_repeat('解', 200),
        'freeze_seq_before' => (int)$rowChar['freeze_seq'],
        'freeze_seq_after' => (int)$rowChar['freeze_seq'] + 1,
        'is_frozen_before' => 1,
        'is_frozen_after' => 0,
        'prev_frozen_by' => (int)$rowChar['frozen_by'],
        'prev_frozen_at' => (string)$rowChar['frozen_at'],
        'prev_freeze_reason' => str_repeat('旧', 500),
    ], JSON_UNESCAPED_UNICODE);
    $beforeChar = applyRow($aChar);
    $rChar = unfreezeNow($aChar, str_repeat('解', 200));
    $afterChar = applyRow($aChar);
    if (mb_strlen($charPreview, 'UTF-8') > 1000) {
        ok(denied($rChar, '过长') && (int)$afterChar['is_frozen'] === 1 && (int)$afterChar['freeze_seq'] === (int)$beforeChar['freeze_seq']
            && count(logsOf($aChar, 'unfreeze_apply')) === 0, '500+200最终JSON超字符上限回滚', ['r' => $rChar, 'chars' => mb_strlen($charPreview, 'UTF-8')]);
    } else {
        ok(code0($rChar) && (int)$afterChar['is_frozen'] === 0, '500+200最终JSON未超字符上限可保存', ['r' => $rChar, 'chars' => mb_strlen($charPreview, 'UTF-8')]);
    }

    $bad = mkDraft(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $bad)->update(['is_frozen' => 1, 'freeze_seq' => 1, 'freeze_reason' => '异常草稿', 'frozen_by' => 1, 'frozen_at' => date('Y-m-d H:i:s')]);
    asUser($sales);
    same(null, $svc->getDraftForEdit($bad), '异常冻结草稿禁止编辑');
    $badOrder = ['id' => (int)applyRow($bad)['order_id'], 'items' => Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $bad)->column('order_item_id')];
    $saveBad = $svc->saveDraft(payload($badOrder, $bad));
    ok(denied($saveBad, '异常冻结'), '异常冻结草稿保存拒绝', $saveBad);
    same(1, (int)applyRow($bad)['is_frozen'], '异常冻结标记不被自动清除');

    $failAb = mkApply(mkOrder());
    must(decide($failAb, $pm, 'reject'), 'ab fail');
    Db::name('crm_shipping_apply')->where('id', $failAb)->update(['is_frozen' => 1, 'freeze_seq' => 1, 'freeze_reason' => '异常失败', 'frozen_by' => 1, 'frozen_at' => date('Y-m-d H:i:s')]);
    asUser($sales);
    ok(denied($svc->getRejectedApplyForEdit($failAb), '异常冻结'), '异常冻结失败申请禁止编辑');
    $subBad = $svc->submitApply(payload(['id' => (int)applyRow($bad)['order_id'], 'items' => Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $bad)->column('order_item_id')], $bad, ['submit_token' => token()]));
    ok(denied($subBad, '异常冻结') && (int)applyRow($bad)['status'] === 0 && (int)applyRow($bad)['is_frozen'] === 1, '异常冻结草稿提交拒绝', $subBad);
    asUser($sales);
    $delBad = $svc->deleteDraft($bad);
    ok(code0($delBad) && (int)applyRow($bad)['is_deleted'] === 1 && (int)applyRow($bad)['is_frozen'] === 1, '异常冻结草稿删除不清除冻结', $delBad);
    asUser(1);
    $recycleHit = null;
    foreach ($svc->listRecycledApplies(['limit' => 100, 'keyword' => applyRow($bad)['apply_no']])['data'] ?? [] as $row) {
        if ((int)$row['id'] === $bad) { $recycleHit = $row; }
    }
    $restoreBad = $recycleHit ? $svc->restoreRecycledApply($bad, $recycleHit['recycle_version']) : ['code' => -1, 'msg' => 'missing recycle row'];
    ok(denied($restoreBad, '异常冻结') && (int)applyRow($bad)['is_deleted'] === 1 && (int)applyRow($bad)['is_frozen'] === 1,
        '异常冻结草稿恢复拒绝且不清除冻结', $restoreBad);
    asUser(1);
    $delFailAb = $svc->softDeleteRejectedApply($failAb, '异常失败删除');
    ok(code0($delFailAb) && (int)applyRow($failAb)['is_deleted'] === 1 && (int)applyRow($failAb)['is_frozen'] === 1, '异常冻结失败申请删除不清除冻结', $delFailAb);
    $recycleFail = null;
    foreach ($svc->listRecycledApplies(['limit' => 100, 'keyword' => applyRow($failAb)['apply_no']])['data'] ?? [] as $row) {
        if ((int)$row['id'] === $failAb) { $recycleFail = $row; }
    }
    $restoreFail = $recycleFail ? $svc->restoreRecycledApply($failAb, $recycleFail['recycle_version']) : ['code' => -1, 'msg' => 'missing recycle row'];
    ok(denied($restoreFail, '异常冻结') && (int)applyRow($failAb)['is_deleted'] === 1 && (int)applyRow($failAb)['is_frozen'] === 1,
        '异常冻结失败申请恢复拒绝且不清除冻结', $restoreFail);

    $oPm = mkOrder();
    $aPm = mkApply($oPm);
    must(freezeNow($aPm, '经理阶段冻结'), 'pm freeze');
    must(unfreezeNow($aPm, '经理阶段解冻'), 'pm unfreeze');
    $rowPmU = applyRow($aPm);
    ok((int)$rowPmU['is_frozen'] === 0 && $rowPmU['frozen_by'] === null && $rowPmU['frozen_at'] === null
        && (string)$rowPmU['freeze_reason'] === '' && (int)$rowPmU['freeze_seq'] === 2, '经理阶段解冻后仅保留正版本号', $rowPmU);
    must(decide($aPm, $pm, 'reject'), 'pm reject after unfreeze');
    same(20, (int)applyRow($aPm)['status'], '经理驳回进入20');
    ok(!$svc->hasAbnormalFreezeMark(applyRow($aPm)), '经理驳回后历史版本号不判异常');
    $failHit = failedListHit($aPm);
    ok($failHit && (int)$failHit['can_edit_rejected'] === 1 && (int)$failHit['freeze_abnormal'] === 0, '失败列表允许编辑正常解冻驳回单', $failHit);
    asUser($sales);
    $editPm = $svc->getRejectedApplyForEdit($aPm);
    ok(code0($editPm), '经理驳回后申请人可编辑', $editPm);
    $savePm = $svc->saveRejectedApply(payload($oPm, $aPm, ['expected_work_hash' => workHash($aPm), 'shipping_remark' => '经理驳回后保存']));
    ok(code0($savePm) && (int)applyRow($aPm)['freeze_seq'] === 2 && (int)applyRow($aPm)['is_frozen'] === 0, '经理驳回后申请人可保存', $savePm);
    $rePm = resubmitRejected($aPm);
    ok(code0($rePm) && (int)applyRow($aPm)['status'] === 10 && (int)applyRow($aPm)['freeze_seq'] === 2, '经理驳回后申请人可再次提交', $rePm);

    $oDir = mkOrder([], '20000.00');
    $aDir = mkApply($oDir);
    must(decide($aDir, $pm, 'approve'), 'dir to 30');
    must(freezeNow($aDir, '总监阶段冻结'), 'dir freeze');
    must(unfreezeNow($aDir, '总监阶段解冻'), 'dir unfreeze');
    must(decide($aDir, $dir, 'reject', 2), 'dir reject after unfreeze');
    same(40, (int)applyRow($aDir)['status'], '总监驳回进入40');
    ok(!$svc->hasAbnormalFreezeMark(applyRow($aDir)) && (int)applyRow($aDir)['freeze_seq'] === 2, '总监驳回后历史版本号不判异常');
    asUser($sales);
    ok(code0($svc->getRejectedApplyForEdit($aDir)), '总监驳回后申请人可编辑');
    $saveDir = $svc->saveRejectedApply(payload($oDir, $aDir, ['expected_work_hash' => workHash($aDir), 'shipping_remark' => '总监驳回后保存']));
    ok(code0($saveDir), '总监驳回后申请人可保存', $saveDir);
    $reDir = resubmitRejected($aDir);
    ok(code0($reDir) && in_array((int)applyRow($aDir)['status'], [10, 30], true) && (int)applyRow($aDir)['freeze_seq'] === 2, '总监驳回后申请人可再次提交', $reDir);

    $oRc = mkOrder();
    $aRc = mkApply($oRc);
    must(freezeNow($aRc, '回收前冻结'), 'recycle freeze');
    must(unfreezeNow($aRc, '回收前解冻'), 'recycle unfreeze');
    must(decide($aRc, $pm, 'reject'), 'recycle reject');
    asUser(1);
    $delRc = $svc->softDeleteRejectedApply($aRc, '正常解冻后删除');
    ok(code0($delRc) && (int)applyRow($aRc)['is_deleted'] === 1 && (int)applyRow($aRc)['freeze_seq'] === 2, '正常驳回申请可软删除', $delRc);
    $verRc = recycleVersionOf($aRc);
    asUser(1);
    $rstRc = $svc->restoreRecycledApply($aRc, $verRc);
    $rowRc = applyRow($aRc);
    ok(code0($rstRc) && (int)$rowRc['is_deleted'] === 0 && (int)$rowRc['status'] === 20
        && (int)$rowRc['is_frozen'] === 0 && (int)$rowRc['freeze_seq'] === 2
        && $rowRc['frozen_by'] === null && (string)$rowRc['freeze_reason'] === '',
        '恢复保留历史 freeze_seq 且不判异常', ['r' => $rstRc, 'row' => $rowRc]);
    asUser($sales);
    ok(code0($svc->getRejectedApplyForEdit($aRc)), '恢复后原申请人可继续编辑');
    asUser(1);
    ok(denied($svc->getRejectedApplyForEdit($aRc)), '恢复后指定管理员仍不能代编');
    asUser(1);
    must(OrderRecycleService::deleteOrder($oRc['id'], 'ISO_ORDER_REASON'), 'recycle order after restore');
    asUser($sales);
    ok(denied($svc->getRejectedApplyForEdit($aRc)), '恢复后订单回收仍按原资格禁止编辑');
    asUser(1);
    must(OrderRecycleService::restoreOrder($oRc['id'], 'iso'), 'restore order after apply restore');
    asUser($sales);
    ok(code0($svc->getRejectedApplyForEdit($aRc)), '订单恢复后按原资格可继续编辑');

    $oAbSeq = mkOrder();
    $aAbSeq = mkApply($oAbSeq);
    must(decide($aAbSeq, $pm, 'reject'), 'ab seq reject');
    Db::name('crm_shipping_apply')->where('id', $aAbSeq)->update(['frozen_by' => 1, 'freeze_seq' => 2]);
    asUser($sales);
    ok(denied($svc->getRejectedApplyForEdit($aAbSeq), '异常冻结'), '残留冻结人仍禁止编辑');
    $saveAbSeq = $svc->saveRejectedApply(payload($oAbSeq, $aAbSeq, ['expected_work_hash' => str_repeat('a', 64), 'shipping_remark' => 'x']));
    ok(denied($saveAbSeq, '异常冻结') && (int)applyRow($aAbSeq)['frozen_by'] === 1, '残留冻结人仍禁止保存', $saveAbSeq);
    asUser($sales);
    ok(denied($svc->resubmitRejectedApply(['apply_id' => $aAbSeq, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => str_repeat('b', 64)]), '异常冻结'),
        '残留冻结人仍禁止再次提交');
    asUser(1);
    must($svc->softDeleteRejectedApply($aAbSeq, '残留冻结删除'), 'ab seq delete');
    $verAbSeq = recycleVersionOf($aAbSeq);
    $rstAbSeq = $svc->restoreRecycledApply($aAbSeq, $verAbSeq);
    ok(denied($rstAbSeq, '异常冻结') && (int)applyRow($aAbSeq)['is_deleted'] === 1 && (int)applyRow($aAbSeq)['frozen_by'] === 1,
        '残留冻结信息不能借恢复清除', $rstAbSeq);

    $draftSeq = mkDraft(mkOrder());
    Db::name('crm_shipping_apply')->where('id', $draftSeq)->update(['freeze_seq' => 2, 'is_frozen' => 0, 'frozen_by' => null, 'frozen_at' => null, 'freeze_reason' => '']);
    asUser($sales);
    ok(is_array($svc->getDraftForEdit($draftSeq)), '草稿仅保留正版本号仍可编辑');

    asUser(1);
    $page = http($svc, 'applyDetail', 'GET', ['id' => (string)$a30, 'readonly' => '1']);
    ok(!empty($page['detail']['can_unfreeze']) && empty($page['detail']['can_approve']) && (int)$page['csrf'] === 0 && (int)$page['freezeCsrf'] === 1,
        'readonly 详情仍签发冻结操作且关闭审批', $page['detail']);
    $getWrite = http($svc, 'freezeApply', 'GET', [], ['apply_id' => $a10b]);
    ok(denied($getWrite['ret'], 'POST'), 'F04 GET 写接口拒绝');
    $ov = http($svc, 'freezeApply', 'POST', [], ['apply_id' => $a10b, 'freeze_reason' => 'x', 'expected_freeze_seq' => 0, 'csrf_token' => 'a'], 'POST');
    ok(denied($ov['ret']), 'F04 方法伪装拒绝');
    $csrfApply = mkApply(mkOrder());
    asUser(1);
    $csrfPage = http($svc, 'applyDetail', 'GET', ['id' => (string)$csrfApply]);
    $csrfToken = json_decode((string)($csrfPage['vars']['freezeCsrfTokenJson'] ?? '""'), true);
    $badCsrf = http($svc, 'freezeApply', 'POST', [], [
        'apply_id' => $csrfApply, 'freeze_reason' => '坏CSRF', 'expected_freeze_seq' => 0, 'csrf_token' => str_repeat('a', 64), 'admin_id' => 1,
    ]);
    ok(denied($badCsrf['ret'], '安全校验') && (int)applyRow($csrfApply)['is_frozen'] === 0, 'F04 伪造 CSRF 拒绝', $badCsrf['ret']);
    $forgedId = http($svc, 'freezeApply', 'POST', [], [
        'apply_id' => 0, 'freeze_reason' => '坏ID', 'expected_freeze_seq' => 0, 'csrf_token' => $csrfToken, 'admin_id' => 1,
    ]);
    ok(denied($forgedId['ret'], '申请ID无效'), 'F04 伪造申请ID拒绝', $forgedId['ret']);
    $okCsrf = http($svc, 'freezeApply', 'POST', [], [
        'apply_id' => $csrfApply, 'freeze_reason' => '控制器冻结', 'expected_freeze_seq' => 0, 'csrf_token' => $csrfToken, 'admin_id' => $sales, 'aid' => $sales,
    ]);
    ok(code0($okCsrf['ret']) && (int)applyRow($csrfApply)['is_frozen'] === 1 && (int)applyRow($csrfApply)['frozen_by'] === 1, 'F04 控制器冻结忽略客户端身份字段', $okCsrf['ret']);
    asUser($sales);
    $salesWrite = http($svc, 'freezeApply', 'POST', [], [
        'apply_id' => $csrfApply, 'freeze_reason' => '冒充', 'expected_freeze_seq' => 1, 'csrf_token' => $csrfToken, 'admin_id' => 1,
    ]);
    ok(denied($salesWrite['ret'], '无权'), 'F04 非指定账号写接口拒绝', $salesWrite['ret']);

    asUser($sales);
    $badge = $svc->countFailedAppliesForBadge();
    ok(code0($badge), 'F22 失败角标可查询');

    $kind = 'C';
    $oC = mkOrder();
    $aC = mkApply($oC);
    $w1 = spawn(['aid' => 1, 'op' => 'freeze', 'hold' => 800, 'params' => ['apply_id' => $aC, 'reason' => '并发冻结', 'seq' => 0]]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['aid' => $pm, 'op' => 'decide', 'wait' => $w1[1] . '.held', 'decision' => 'approve',
        'params' => ['apply_id' => $aC, 'task_id' => taskOf($aC, $pm, 1), 'opinion' => '']]);
    $j1 = joinWorker($w1);
    $j2 = joinWorker($w2);
    $rowC = applyRow($aC);
    ok(code0($j1['res']) && denied($j2['res']) && (int)$rowC['is_frozen'] === 1 && (int)$rowC['status'] === 10, 'F16 冻结先成功则审批失败', ['j1' => $j1, 'j2' => $j2, 'row' => $rowC]);

    $oC2 = mkOrder();
    $aC2 = mkApply($oC2);
    $w3 = spawn(['aid' => $pm, 'op' => 'decide', 'decision' => 'approve',
        'params' => ['apply_id' => $aC2, 'task_id' => taskOf($aC2, $pm, 1), 'opinion' => '']]);
    usleep(50000);
    $w4 = spawn(['aid' => 1, 'op' => 'freeze', 'params' => ['apply_id' => $aC2, 'reason' => '审批后冻结', 'seq' => 0]]);
    $j3 = joinWorker($w3);
    $j4 = joinWorker($w4);
    $rowC2 = applyRow($aC2);
    ok(code0($j3['res']), 'F16 审批可先成功', $j3);
    if ((int)$rowC2['status'] === 50 || (int)$rowC2['status'] === 30) {
        ok(code0($j4['res']) && (int)$rowC2['is_frozen'] === 1 && (int)$rowC2['status'] === (int)$j3['res']['data']['status'],
            'F16 审批先成功后冻结按新状态判定', ['j4' => $j4, 'status' => $rowC2['status']]);
    } else {
        ok(false, 'F16 审批后状态异常', $rowC2);
    }

    $oC3 = mkOrder();
    $aC3 = mkApply($oC3);
    $w5 = spawn(['aid' => 1, 'op' => 'freeze', 'params' => ['apply_id' => $aC3, 'reason' => '与回收并发', 'seq' => 0]]);
    $w6 = spawn(['aid' => 1, 'op' => 'recycle', 'order_id' => $oC3['id']]);
    $j5 = joinWorker($w5);
    $j6 = joinWorker($w6);
    $rowC3 = applyRow($aC3);
    $ordC3 = Db::name('crm_client_order')->where('id', $oC3['id'])->find();
    ok(code0($j5['res']) && code0($j6['res']) && (int)$rowC3['is_frozen'] === 1 && (int)$ordC3['is_deleted'] === 1, 'F17 冻结与订单回收独立成功', ['j5' => $j5, 'j6' => $j6]);
    $oC4 = mkOrder();
    $aC4 = mkApply($oC4);
    must(freezeNow($aC4, '恢复并发前冻结'), 'pre restore concurrent');
    asUser(1);
    must(OrderRecycleService::deleteOrder($oC4['id'], 'ISO_ORDER_REASON'), 'recycle for restore concurrent');
    $w7 = spawn(['aid' => 1, 'op' => 'unfreeze', 'params' => ['apply_id' => $aC4, 'reason' => '并发解冻', 'seq' => (int)applyRow($aC4)['freeze_seq']]]);
    $w8 = spawn(['aid' => 1, 'op' => 'restore_order', 'order_id' => $oC4['id']]);
    $j7 = joinWorker($w7);
    $j8 = joinWorker($w8);
    $rowC4 = applyRow($aC4);
    $ordC4 = Db::name('crm_client_order')->where('id', $oC4['id'])->find();
    ok(code0($j7['res']) && code0($j8['res']) && (int)$rowC4['is_frozen'] === 0 && (int)$ordC4['is_deleted'] === 0,
        'F17 解冻与订单恢复独立成功', ['j7' => $j7, 'j8' => $j8]);

    $kind = 'D';
    asUser($sales);
    $my = $svc->listMyApplies(['limit' => 100, 'keyword' => applyRow($a10b)['apply_no']]);
    $hit = null;
    foreach ($my['data'] as $it) {
        if ((int)$it['id'] === $a10b) { $hit = $it; }
    }
    ok($hit && (int)$hit['is_frozen'] === 1, 'F18 我的申请冻结标识', $hit);
    $detailLogs = $svc->getApplyDetailForView($a10b);
    $logText = json_encode($detailLogs['data']['approval_logs'] ?? [], JSON_UNESCAPED_UNICODE);
    ok(strpos($logText, '管理员已手动冻结') !== false && strpos($logText, 'prev_freeze_reason') === false, 'F10 冻结日志展示可读摘要', $logText);
    $plainPhone = mkApply(mkOrder());
    asUser($sales);
    $plainPage = http($svc, 'applyDetail', 'GET', ['id' => (string)$plainPhone]);
    $frozenPage = http($svc, 'applyDetail', 'GET', ['id' => (string)$a10b]);
    $plainPhoneVal = (string)($plainPage['detail']['apply']['receiver_phone'] ?? $plainPage['detail']['receiver_phone'] ?? '');
    $frozenPhoneVal = (string)($frozenPage['detail']['apply']['receiver_phone'] ?? $frozenPage['detail']['receiver_phone'] ?? '');
    ok($plainPhoneVal !== '' && $plainPhoneVal === $frozenPhoneVal, 'F10 详情沿用原脱敏结果', [$plainPhoneVal, $frozenPhoneVal]);
    asUser($pm);
    $pd = $svc->listPendingApplies(['limit' => 100, 'keyword' => applyRow($a10b)['apply_no']]);
    $hit = null;
    foreach ($pd['data'] as $it) {
        if ((int)$it['id'] === $a10b) { $hit = $it; }
    }
    ok($hit && (int)$hit['is_frozen'] === 1 && (int)$hit['approval_paused'] === 0, 'F18 待我审核冻结与订单暂停分列', $hit);
    asUser(1);
    $al = $svc->listAllApplies(['status' => 'all', 'limit' => 100, 'keyword' => applyRow($a10b)['apply_no']]);
    $hit = null;
    foreach ($al['data'] as $it) {
        if ((int)$it['id'] === $a10b) { $hit = $it; }
    }
    ok($hit && (int)$hit['is_frozen'] === 1, 'F18 全部申请冻结标识', $hit);

} catch (Throwable $e) {
    ok(false, '隔离库用例异常中断', $e->getMessage() . ' @' . $e->getFile() . ':' . $e->getLine());
}

Db::name('admin')->where('admin_id', 1)->update(['is_open' => $origAdminOpen]);
finish();
