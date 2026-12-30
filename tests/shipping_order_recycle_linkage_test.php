<?php
/**
 * 豫工内贸CRM 订单回收与现有发货流程联动专项 第二阶段测试
 *
 * 默认：纯逻辑、Mock、真实 ThinkPHP 模板编译、前端脚本执行。不连接业务库。
 * 隔离库：设置 CRM_SHIP_ISO_PORT 后，仅连接 127.0.0.1 上名为 crm_ship_recycle_iso
 *         且带 zz_isolated_test_marker 标记的独立 MySQL 实例。
 * Session、缓存、日志、模板缓存均使用本脚本自建的临时目录，不访问 Redis。
 *
 * 运行：
 *   php tests/shipping_order_recycle_linkage_test.php
 *   set CRM_SHIP_ISO_PORT=33917 && php tests/shipping_order_recycle_linkage_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$workerFile = isset($argv[1]) && $argv[1] === '--worker' ? (string)($argv[2] ?? '') : '';
$tmpDir = $workerFile !== '' ? dirname($workerFile) : sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_ship_link_' . bin2hex(random_bytes(4));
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
$dbCfg = array_merge($origDb, [
    'hostname' => '127.0.0.1',
    'hostport' => (string)($isoMode ? $isoPort : 1),
    'database' => 'crm_ship_recycle_iso',
    'username' => 'iso',
    'password' => 'iso_test_only',
    'dsn' => '',
    'debug' => true,
]);
if ($isoMode && (string)$isoPort === (string)$origDb['hostport']) {
    fwrite(STDERR, "拒绝：隔离端口与业务库端口相同\n");
    exit(2);
}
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
    $chk = Db::query('SELECT DATABASE() AS d, @@port AS p, (SELECT marker FROM zz_isolated_test_marker LIMIT 1) AS m');
    if (($chk[0]['d'] ?? '') !== 'crm_ship_recycle_iso' || (int)($chk[0]['p'] ?? 0) !== $isoPort || ($chk[0]['m'] ?? '') !== 'crm_ship_recycle_iso') {
        fwrite(STDERR, "拒绝：未确认隔离测试库\n");
        exit(2);
    }
}

class LinkTestService extends ShippingApplyService
{
    public $trace = [];
    public $stateRows = null;
    public $stateFail = false;
    public $stateCalls = 0;
    public $forceLockOrderId = null;
    public $holdBeforeCommit = null;
    public $forbidOrderDetail = false;
    public $fakeAdmin = null;
    public $fakeSuper = [];

    public function call($m, array $args = [])
    {
        return $this->$m(...$args);
    }
    public function getCurrentAdminInfo()
    {
        return $this->fakeAdmin !== null ? $this->fakeAdmin : parent::getCurrentAdminInfo();
    }
    public function isShippingApplySuperAdmin($adminId = 0)
    {
        return $this->fakeAdmin !== null ? in_array((int)$adminId, $this->fakeSuper, true) : parent::isShippingApplySuperAdmin($adminId);
    }
    public function getOrderDetailForApply($orderId)
    {
        if ($this->forbidOrderDetail) {
            throw new RuntimeException('forbidden getOrderDetailForApply');
        }
        return parent::getOrderDetailForApply($orderId);
    }
    protected function queryLinkedOrderStateRows(array $orderIds)
    {
        $this->stateCalls++;
        if ($this->stateFail) {
            throw new RuntimeException('simulated query failure');
        }
        if ($this->stateRows !== null) {
            return $this->stateRows;
        }
        return parent::queryLinkedOrderStateRows($orderIds);
    }
    protected function prefetchApprovalLockOrderId($applyId)
    {
        $this->trace[] = 'prefetch';
        return $this->forceLockOrderId !== null ? $this->forceLockOrderId : parent::prefetchApprovalLockOrderId($applyId);
    }
    protected function beginApprovalTransaction()
    {
        $this->trace[] = 'begin';
        parent::beginApprovalTransaction();
    }
    protected function lockOrderForApproval($orderId)
    {
        $this->trace[] = 'lock_order';
        return parent::lockOrderForApproval($orderId);
    }
    protected function lockShippingApplyForApproval($applyId)
    {
        $this->trace[] = 'lock_apply';
        return parent::lockShippingApplyForApproval($applyId);
    }
    protected function lockApprovalTasksForRound($applyId, $round)
    {
        $this->trace[] = 'lock_tasks';
        return parent::lockApprovalTasksForRound($applyId, $round);
    }
    public function planApprovalDecisionMutations(array $ctx)
    {
        $this->trace[] = 'plan';
        return parent::planApprovalDecisionMutations($ctx);
    }
    protected function commitApprovalTransaction()
    {
        if ($this->holdBeforeCommit) {
            call_user_func($this->holdBeforeCommit);
        }
        $this->trace[] = 'commit';
        parent::commitApprovalTransaction();
    }
    protected function rollbackApprovalTransaction()
    {
        $this->trace[] = 'rollback';
        parent::rollbackApprovalTransaction();
    }
}

class LinkTestShip extends Ship
{
    public $svc;
    public $vars = [];
    public $decideCsrfIssued = 0;

    public function __construct($svc)
    {
        $this->svc = $svc;
        $this->request = Container::get('request');
    }
    protected function getShippingApplyService()
    {
        return $this->svc;
    }
    protected function assign($name, $value = null)
    {
        $this->vars[$name] = $value;
        return $this;
    }
    protected function fetch($template = '', $vars = [], $config = [])
    {
        return $template;
    }
    protected function error($msg = '', $url = null, $data = '', $wait = 3, array $header = [])
    {
        return ['error' => $msg];
    }
    protected function redirect($url, $params = [], $code = 302, $with = [])
    {
        return ['redirect' => $url, 'params' => $params];
    }
    protected function ensureDecideCsrfToken($aid)
    {
        $this->decideCsrfIssued++;
        return parent::ensureDecideCsrfToken($aid);
    }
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

if ($workerFile !== '') {
    $job = json_decode(file_get_contents($workerFile), true);
    asUser((int)$job['aid']);
    $svc = new LinkTestService();
    if (!empty($job['hold'])) {
        $svc->holdBeforeCommit = function () use ($workerFile, $job) {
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
    switch ($job['op']) {
        case 'decide':
            $res = $svc->decideApply($job['params'], $job['decision']);
            break;
        case 'recycle':
            $res = OrderRecycleService::deleteOrder((int)$job['order_id'], 'iso');
            break;
        case 'restore':
            $res = OrderRecycleService::restoreOrder((int)$job['order_id'], 'iso');
            break;
        case 'submit':
            $res = $svc->submitApply($job['params']);
            break;
        default:
            $res = ['code' => -1, 'msg' => 'bad op'];
    }
    file_put_contents($workerFile . '.out', json_encode(['res' => $res, 'elapsed' => microtime(true) - $t0, 'end' => microtime(true)], JSON_UNESCAPED_UNICODE));
    exit(0);
}

$stats = ['PASS' => 0, 'FAIL' => 0, 'SKIP' => 0];
$failures = [];
function ok($cond, string $name, $detail = ''): void
{
    global $stats, $failures;
    if ($cond) {
        $stats['PASS']++;
        echo "[PASS] {$name}\n";
        return;
    }
    $stats['FAIL']++;
    $d = is_string($detail) ? $detail : json_encode($detail, JSON_UNESCAPED_UNICODE);
    $failures[] = "{$name} :: {$d}";
    echo "[FAIL] {$name} :: {$d}\n";
}
function same($exp, $act, string $name): void
{
    ok($exp === $act, $name, ['expected' => $exp, 'actual' => $act]);
}
function skip(string $name, string $why): void
{
    global $stats;
    $stats['SKIP']++;
    echo "[SKIP] {$name} :: {$why}\n";
}
function code0($r): bool
{
    return is_array($r) && (int)($r['code'] ?? -1) === 0;
}
function denied($r, string $needle = ''): bool
{
    if (!is_array($r) || (int)($r['code'] ?? 0) === 0) {
        return false;
    }
    return $needle === '' || strpos((string)($r['msg'] ?? ''), $needle) !== false;
}
function lint(string $file): array
{
    exec('"' . PHP_BINARY . '" -l ' . escapeshellarg($file) . ' 2>&1', $out, $code);
    return [$code, implode("\n", $out)];
}

// ---------------------------------------------------------------- 语法与纯逻辑
foreach (['application/admin/service/ShippingApplyService.php', 'application/admin/controller/Ship.php'] as $f) {
    [$c, $o] = lint($root . '/' . $f);
    ok($c === 0, "SYNTAX {$f}", $o);
}

$m = new LinkTestService();
$cls = function ($id, $row) use ($m) { return $m->call('classifyLinkedOrderState', [$id, $row])['state']; };
same('normal', $cls(5, ['id' => 5, 'check_status' => 2, 'is_deleted' => 0]), 'STATE normal');
same('normal', $cls('5', ['id' => '5', 'check_status' => '2', 'is_deleted' => '0']), 'STATE normal 字符串数字');
same('recycled', $cls(5, ['id' => 5, 'check_status' => 2, 'is_deleted' => 1]), 'STATE recycled');
same('recycled', $cls(5, ['id' => 5, 'check_status' => 1, 'is_deleted' => 1]), 'STATE recycled 优先');
same('missing', $cls(5, null), 'STATE missing 无行');
same('missing', $cls(0, ['id' => 0, 'check_status' => 2, 'is_deleted' => 0]), 'STATE missing 无效ID');
same('missing', $cls('5x', ['id' => 5, 'check_status' => 2, 'is_deleted' => 0]), 'STATE missing 非法ID');
same('missing', $cls(5, ['id' => 6, 'check_status' => 2, 'is_deleted' => 0]), 'STATE missing 行不匹配');
same('ineligible', $cls(5, ['id' => 5, 'check_status' => 1, 'is_deleted' => 0]), 'STATE ineligible 审核状态');
same('ineligible', $cls(5, ['id' => 5, 'check_status' => 2, 'is_deleted' => 2]), 'STATE ineligible is_deleted异常');
same('ineligible', $cls(5, ['id' => 5, 'check_status' => 2]), 'STATE ineligible 缺is_deleted');
same('ineligible', $cls(5, ['id' => 5, 'check_status' => '2a', 'is_deleted' => 0]), 'STATE ineligible 非法check_status');
$leak = $m->call('classifyLinkedOrderState', [5, ['id' => 5, 'check_status' => 2, 'is_deleted' => 1, 'delete_reason' => 'SECRET', 'deleted_by' => 1, 'contact' => '13800000000']]);
same(['state', 'text'], array_keys($leak), 'STATE 仅输出固定状态与提示');

$m->stateRows = [['id' => 1, 'check_status' => 2, 'is_deleted' => 0], ['id' => 2, 'check_status' => 2, 'is_deleted' => 1]];
$m->stateCalls = 0;
$map = $m->call('loadLinkedOrderStateMap', [[1, 2, 2, 3, 0, null]]);
same(1, $m->stateCalls, 'STATE 批量读取仅一次查询');
same(['normal', 'recycled', 'missing'], [$map[1]['state'], $map[2]['state'], $map[3]['state']], 'STATE 批量结果');
same('missing', $m->call('pickLinkedOrderState', [$map, 0])['state'], 'STATE 无效ID取missing');
same('unknown', $m->call('pickLinkedOrderState', [$map, 9])['state'], 'STATE 未加载取unknown');
$m->stateFail = true;
$map = $m->call('loadLinkedOrderStateMap', [[1, 2]]);
same(['unknown', 'unknown'], [$map[1]['state'], $map[2]['state']], 'STATE 查询异常为unknown');
ok(strpos($map[1]['text'], '回收') === false, 'STATE unknown 不伪装为回收');

$notices = [];
foreach (['recycled', 'missing', 'ineligible', 'unknown'] as $s) {
    $st = $m->call('buildLinkedOrderState', [$s]);
    $notices[$s] = $m->call('buildApplyDetailOrderLinkNotice', [10, $st, false]);
    ok(strpos($notices[$s], $st['text']) === 0 && strpos($notices[$s], '审批已暂停') !== false, "NOTICE 待审 {$s}");
    foreach ([50, 60] as $fs) {
        same($st['text'] . '。', $m->call('buildApplyDetailOrderLinkNotice', [$fs, $st, false]), "NOTICE {$fs} {$s} 仅陈述事实");
    }
}
same(4, count(array_unique($notices)), 'NOTICE 四种异常分别提示');
$normal = $m->call('buildLinkedOrderState', ['normal']);
same('', $m->call('buildApplyDetailOrderLinkNotice', [10, $normal, false]), 'NOTICE 正常订单无提示');
ok(strpos($m->call('buildApplyDetailOrderLinkNotice', [0, $normal, true]), '草稿箱') !== false, 'NOTICE 草稿恢复后返回草稿箱');
ok(strpos($m->call('buildApplyDetailOrderLinkNotice', [20, $normal, true]), '审核失败列表') !== false, 'NOTICE 失败申请恢复后返回列表');
ok(strpos($m->call('buildApplyDetailOrderLinkNotice', [30, $normal, true]), '待我审核列表') !== false, 'NOTICE 待审恢复后返回列表');

$m->fakeAdmin = ['admin_id' => 10, 'username' => 'u', 'group_id' => 10, 'is_open' => 1];
$m->fakeSuper = [99];
$draftRow = ['status' => 0, 'is_deleted' => 0, 'applicant_id' => 10];
$cv = function ($a, $u) use ($m) { return $m->call('canViewDraftDetail', [$a, $u]); };
ok($cv($draftRow, ['admin_id' => 10, 'is_open' => 1]), 'DRAFTAUTH 申请人');
ok($cv($draftRow, ['admin_id' => 99, 'is_open' => 1]), 'DRAFTAUTH 超管');
ok(!$cv($draftRow, ['admin_id' => 11, 'is_open' => 1]), 'DRAFTAUTH 他人拒绝');
ok(!$cv($draftRow, ['admin_id' => 10, 'is_open' => 0]), 'DRAFTAUTH 停用申请人拒绝');
ok(!$cv($draftRow, ['admin_id' => 99, 'is_open' => 0]), 'DRAFTAUTH 停用超管拒绝');
ok(!$cv(['is_deleted' => 1] + $draftRow, ['admin_id' => 10, 'is_open' => 1]), 'DRAFTAUTH 已删草稿拒绝');
ok(!$cv(['status' => 10] + $draftRow, ['admin_id' => 10, 'is_open' => 1]), 'DRAFTAUTH 非草稿拒绝');

$assertOrder = function ($applyOid, $lockOid, $row) use ($m) {
    try {
        $m->call('assertLockedOrderApprovable', [['order_id' => $applyOid], $lockOid, $row]);
        return '';
    } catch (think\Exception $e) {
        return $e->getMessage();
    }
};
$good = ['id' => 7, 'check_status' => 2, 'is_deleted' => 0];
same('', $assertOrder(7, 7, $good), 'LOCKCHECK 正常通过');
ok($assertOrder(0, 0, null) !== '', 'LOCKCHECK 无效关联拒绝');
ok($assertOrder(7, 0, null) !== '', 'LOCKCHECK 未预读到目标拒绝');
ok($assertOrder(8, 7, $good) !== '', 'LOCKCHECK 关联变化拒绝');
ok($assertOrder(7, 7, null) !== '', 'LOCKCHECK 订单不存在拒绝');
ok(strpos($assertOrder(7, 7, ['is_deleted' => 1] + $good), '回收') !== false, 'LOCKCHECK 回收拒绝');
ok($assertOrder(7, 7, ['check_status' => 1] + $good) !== '', 'LOCKCHECK 资格异常拒绝');

// ---------------------------------------------------------------- 模板编译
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
foreach (['apply_detail', 'draft_ship', 'failed_ship', 'pending_ship'] as $name) {
    $before = glob($tmpDir . '/tpl/*.php') ?: [];
    try {
        $pages[$name] = renderTpl($name, [
            'detailJson' => 'null', 'applyId' => 1, 'decideCsrfTokenJson' => '""', 'decideUrlJson' => '"/d"',
            'deleteRejectedUrlJson' => '"/x"', 'deleteRejectedCsrfTokenJson' => '"t"', 'isDesignatedFailedAdmin' => 1,
        ]);
        ok(strlen($pages[$name]) > 1000, "TPL {$name} 真实引擎渲染");
    } catch (Throwable $e) {
        ok(false, "TPL {$name} 真实引擎渲染", $e->getMessage());
        continue;
    }
    $new = array_values(array_diff(glob($tmpDir . '/tpl/*.php') ?: [], $before));
    ok(count($new) === 1, "TPL {$name} 生成编译缓存");
    foreach ($new as $cache) {
        [$c, $o] = lint($cache);
        ok($c === 0, "TPL {$name} 编译后PHP语法", $o);
    }
}

$redirectUrl = (string)redirect('Ship/applyDetail', ['id' => 12, 'readonly' => 1])->getTargetUrl();
ok(stripos($redirectUrl, 'applyDetail') !== false && strpos($redirectUrl, 'readonly') !== false && strpos($redirectUrl, '12') !== false, 'REDIRECT 只读详情跳转地址可生成', $redirectUrl);

// ---------------------------------------------------------------- 前端脚本执行（Node + 真实 laytpl）
$jsHarness = <<<'JS'
const fs = require('fs');
const vm = require('vm');
const input = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
let laytpl;
const tplCtx = { layui: { define: f => f((n, o) => { laytpl = o; }) }, console };
tplCtx.window = tplCtx;
vm.runInNewContext(fs.readFileSync(input.laytpl, 'utf8'), tplCtx);

function run(html) {
  const tpls = {};
  html.replace(/<script type="text\/html" id="([^"]+)">([\s\S]*?)<\/script>/g, (_, id, b) => { tpls['#' + id] = b; });
  const scripts = [];
  const re = /<script(?![^>]*type=["']text\/html["'])(?![^>]*src=)[^>]*>([\s\S]*?)<\/script>/gi;
  let mm;
  while ((mm = re.exec(html))) if (mm[1].includes('layui.use')) scripts.push(mm[1]);
  const st = { html: {}, text: {}, shown: {}, hidden: {}, handlers: {}, opens: [], msgs: [], table: null, tool: null, ajax: [] };
  function $(sel) {
    const o = {
      on(ev, a, b) { st.handlers[String(sel) + '|' + ev + '|' + (b ? a : '')] = b || a; return o; },
      html(v) { if (v === undefined) return st.html[sel]; st.html[sel] = v; return o; },
      text(v) { if (v === undefined) return st.text[sel]; st.text[sel] = v; return o; },
      show() { st.shown[sel] = true; return o; }, hide() { st.hidden[sel] = true; return o; },
      val() { return ''; }, addClass() { return o; }, removeClass() { return o; }, prop() { return o; }, css() { return o; },
    };
    return o;
  }
  $.trim = s => String(s == null ? '' : s).trim();
  $.extend = Object.assign;
  $.ajax = opt => { st.ajax.push(opt); const p = { done() { return p; }, fail() { return p; }, always() { return p; } }; return p; };
  const layui = {
    $, use(mods, cb) { cb(); },
    table: { render(c) { st.table = c; return { reload() {}, config: c }; }, on(e, cb) { st.tool = cb; }, cache: {}, reload() {} },
    form: { render() {} }, laydate: { render() {} },
    layer: { open(o) { st.opens.push(o); return 1; }, msg(t, o, cb) { st.msgs.push(t); if (cb) cb(); }, close() {}, load() { return 1; }, confirm() {} },
  };
  const ctx = { layui, console, document: {}, setTimeout, clearTimeout };
  ctx.window = ctx; ctx.parent = ctx; ctx.location = { href: '/admin/ship/applyDetail?id=3' }; ctx.history = { back() {}, replaceState(s, t, u) { st.replaced = u; } };
  vm.createContext(ctx);
  vm.runInContext(scripts[scripts.length - 1], ctx);
  st.ctx = ctx;
  st.actions = row => laytpl(tpls[st.table.cols[0].find(c => c.toolbar).toolbar]).render(row);
  st.cell = (field, row) => st.table.cols[0].find(c => c.field === field).templet(row);
  return st;
}
const out = [];
const check = (c, n, d) => out.push({ ok: !!c, name: n, detail: c ? '' : String(d === undefined ? '' : JSON.stringify(d)) });

{
  const p = run(input.pages.draft_ship);
  const rows = [
    { id: 1, order_link_state: 'normal', order_link_state_text: '', can_edit_draft: 1, can_view_draft_detail: 0 },
    { id: 2, order_link_state: 'recycled', order_link_state_text: '关联订单已移入订单回收', can_edit_draft: 0, can_view_draft_detail: 1 },
    { id: 3, order_link_state: 'unknown', order_link_state_text: '暂时无法确认关联订单状态', can_edit_draft: 0, can_view_draft_detail: 1 },
    { id: 4, can_edit_draft: 1 },
  ];
  p.table.parseData({ code: 0, is_super_admin: 1, data: rows });
  const a0 = p.actions(rows[0]);
  check(['continueEdit', 'submitApplyGuide', 'authorizePm', 'deleteDraft'].every(e => a0.includes(e)) && !a0.includes('viewDraftDetail'), 'UI 草稿正常订单保留原操作', a0);
  for (const r of rows.slice(1, 3)) {
    const a = p.actions(r);
    check(a.includes('查看详情') && a.includes('deleteDraft') && !/continueEdit|submitApplyGuide|authorizePm/.test(a), 'UI 草稿' + r.order_link_state + '仅详情与删除', a);
    check(p.cell('order_link_state_text', r).includes(r.order_link_state_text), 'UI 草稿显示原因 ' + r.order_link_state);
  }
  check(!/continueEdit|submitApplyGuide|authorizePm/.test(p.actions(rows[3])), 'UI 草稿缺状态不开放编辑');
  p.tool({ event: 'viewDraftDetail', data: rows[1] });
  check(p.opens.length === 1 && /id=2&readonly=1$/.test(p.opens[0].content), 'UI 草稿详情打开只读链接', p.opens);
  p.tool({ event: 'continueEdit', data: rows[1] });
  check(p.ctx.location.href === '/admin/ship/applyDetail?id=3', 'UI 草稿回收时事件不跳编辑');
  p.tool({ event: 'authorizePm', data: rows[0] });
  p.opens[p.opens.length - 1].success();
  p.ajax.shift().success({ code: 0, data: { apply_no: 'X', order_link_state: 'recycled', order_link_state_text: '关联订单已移入订单回收', items: [{ order_item_id: 1, can_authorize: 0, display_status: 'authorized' }] } });
  p.ajax.shift().success({ code: 0, data: [] });
  const dlg = p.html['#pm-sub-list'];
  check(dlg.includes('关联订单已移入订单回收') && !/btn-pm-authorize|btn-pm-revoke/.test(dlg), 'UI 替代授权弹窗回收后关闭操作', dlg);
  p.tool({ event: 'authorizePm', data: rows[0] });
  p.opens[p.opens.length - 1].success();
  p.ajax.shift().success({ code: 0, data: { apply_no: 'X', order_link_state: 'normal', items: [{ order_item_id: 1, can_authorize: 1, display_status: 'authorized' }] } });
  check(/btn-pm-authorize/.test(p.html['#pm-sub-list']) && /btn-pm-revoke/.test(p.html['#pm-sub-list']), 'UI 替代授权弹窗正常订单保留操作');
}
{
  const p = run(input.pages.failed_ship);
  const rows = [
    { id: 1, order_link_state: 'normal', can_edit_rejected: 1, can_delete: 1 },
    { id: 2, order_link_state: 'normal', can_edit_rejected: 0, can_delete: 0 },
    { id: 3, order_link_state: 'recycled', order_link_state_text: '关联订单已移入订单回收', edit_block_reason: '关联订单已移入订单回收，暂时不能编辑', can_edit_rejected: 0, can_delete: 1 },
  ];
  p.table.parseData({ code: 0, data: rows });
  check(p.actions(rows[0]).includes('editRejected'), 'UI 失败列表正常可编辑');
  check(p.actions(rows[1]).includes('尚未完成历史审批数据保护'), 'UI 失败列表保留快照缺失提示');
  const a = p.actions(rows[2]);
  check(a.includes('viewDetail') && a.includes('deleteRejected') && !a.includes('editRejected') && a.includes('关联订单已移入订单回收') && !a.includes('历史审批数据保护'), 'UI 失败列表回收原因准确', a);
  p.tool({ event: 'viewDetail', data: rows[2] });
  check(/readonly=1$/.test(p.opens[0].content), 'UI 失败列表回收详情为只读链接');
  p.tool({ event: 'editRejected', data: rows[2] });
  check(p.msgs[0].includes('回收') && p.opens.length === 1, 'UI 失败列表回收编辑事件提示准确');
}
{
  const p = run(input.pages.pending_ship);
  const n = { id: 1, order_link_state: 'normal', approval_paused: 0 };
  const r = { id: 2, order_link_state: 'recycled', order_link_state_text: '关联订单已移入订单回收', approval_paused: 1 };
  check(p.cell('approval_paused', r).includes('审批暂停'), 'UI 待审暂停标记');
  check(p.cell('approval_paused', n) === '正常', 'UI 待审正常标记');
  p.tool({ event: 'viewDetail', data: n });
  p.tool({ event: 'viewDetail', data: r });
  check(!/readonly/.test(p.opens[0].content) && /readonly=1$/.test(p.opens[1].content), 'UI 待审详情链接区分');
}
for (const d of input.details) {
  const p = run(d.html);
  const basic = p.html['#sec-basic'] || '';
  if (d.expect.draft) {
    check(basic.includes('创建时间') && basic.includes('最近修改时间') && !/审批阈值|审批路线|正式提交时间|审批轮次/.test(basic), 'UI 详情草稿字段 ' + d.name, basic);
    check(p.hidden['#card-progress'], 'UI 详情草稿隐藏审批进度 ' + d.name);
  } else {
    check(basic.includes('审批阈值快照') && basic.includes('审批轮次'), 'UI 详情正式字段 ' + d.name, basic);
  }
  check(!!p.shown['#sec-approve-actions'] === !!d.expect.approve, 'UI 详情审批按钮 ' + d.name);
  if (d.expect.notice) check((p.text['#sec-order-notice'] || '').includes(d.expect.notice), 'UI 详情提示 ' + d.name, p.text['#sec-order-notice']);
  if (d.expect.mark !== undefined) check(!!p.replaced === d.expect.mark && (!p.replaced || /readonly=1$/.test(p.replaced)), 'UI 详情只读标记 ' + d.name, p.replaced);
  if (d.expect.items) check((p.html['#sec-items'] || '').includes(d.expect.items), 'UI 详情明细 ' + d.name, p.html['#sec-items']);
}
process.stdout.write(JSON.stringify(out));
JS;

function detailPage(array $payload, string $csrf = ''): string
{
    return renderTpl('apply_detail', [
        'detailJson' => json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_HEX_TAG | JSON_HEX_APOS | JSON_HEX_QUOT | JSON_HEX_AMP),
        'applyId' => (int)$payload['apply']['id'],
        'decideCsrfTokenJson' => json_encode($csrf),
        'decideUrlJson' => '"/decide"',
    ]);
}
function runUi(array $details): void
{
    global $tmpDir, $root, $pages, $jsHarness;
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
    ['name' => 'mock-draft', 'html' => detailPage(['apply' => ['id' => 1, 'status' => 0, 'create_time' => 'a', 'update_time' => 'b'], 'items' => [], 'is_draft_view' => true, 'can_approve' => true, 'approval_task_id' => 3, 'order_link_state' => 'normal', 'order_link_notice' => '请返回草稿箱'], 'tok'), 'expect' => ['draft' => true, 'approve' => false, 'notice' => '草稿箱', 'items' => '暂无产品明细']],
    ['name' => 'mock-normal', 'html' => detailPage(['apply' => ['id' => 2, 'status' => 10], 'items' => [], 'can_approve' => true, 'approval_task_id' => 3, 'order_link_state' => 'normal'], 'tok'), 'expect' => ['draft' => false, 'approve' => true, 'mark' => false]],
    ['name' => 'mock-recycled', 'html' => detailPage(['apply' => ['id' => 3, 'status' => 10], 'items' => [], 'can_approve' => true, 'approval_task_id' => 3, 'order_link_state' => 'recycled', 'order_link_state_text' => '关联订单已移入订单回收'], 'tok'), 'expect' => ['draft' => false, 'approve' => false, 'notice' => '回收', 'mark' => true]],
    ['name' => 'mock-nostate', 'html' => detailPage(['apply' => ['id' => 4, 'status' => 10], 'items' => [], 'can_approve' => true, 'approval_task_id' => 3], 'tok'), 'expect' => ['draft' => false, 'approve' => false, 'notice' => '暂时无法确认']],
];

// ---------------------------------------------------------------- 隔离库
function cleanupTmp(string $dir): void
{
    if (session_status() === PHP_SESSION_ACTIVE) {
        session_destroy();
    }
    $it = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($dir, FilesystemIterator::SKIP_DOTS), RecursiveIteratorIterator::CHILD_FIRST);
    foreach ($it as $f) {
        $f->isDir() ? @rmdir($f->getPathname()) : @unlink($f->getPathname());
    }
    @rmdir($dir);
}
function finish(): void
{
    global $stats, $failures, $tmpDir;
    echo "\n==== SUMMARY PASS={$stats['PASS']} FAIL={$stats['FAIL']} SKIP={$stats['SKIP']} ====\n";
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

$tag = 'L' . substr(bin2hex(random_bytes(3)), 0, 5);
$createdAdmins = [];
$createdOrders = [];
function mkAdmin(string $suffix, int $gid): int
{
    global $tag, $createdAdmins;
    $id = (int)Db::name('admin')->insertGetId(['username' => $tag . $suffix, 'pwd' => 'x', 'group_id' => $gid, 'is_open' => 1, 'parent_id' => 0]);
    $createdAdmins[] = $id;
    return $id;
}
$sales = mkAdmin('sales', 10);
$other = mkAdmin('other', 10);
$pm1 = mkAdmin('pm1', 14);
$pm2 = mkAdmin('pm2', 14);
$dir = mkAdmin('dir', 13);
$super2 = mkAdmin('sup2', 1);
$fin = mkAdmin('fin', 15);
$factory = (int)Db::name('crm_product_category')->insertGetId(['category_name' => $tag . '厂家', 'add_time' => time(), 'edit_time' => time(), 'is_deleted' => 0]);
$origCfg = Db::name('crm_shipping_config')->column('config_value', 'config_key');
Db::name('crm_shipping_config')->where('config_key', 'product_director_id')->update(['config_value' => (string)$dir]);
Db::name('crm_shipping_config')->where('config_key', 'finance_cc_user_id')->update(['config_value' => (string)$fin]);
Db::name('crm_shipping_config')->where('config_key', 'approval_threshold')->update(['config_value' => '10000']);
Db::name('crm_shipping_config')->where('config_key', 'cc_super_admin')->update(['config_value' => '1']);
Db::name('crm_shipping_config')->where('config_key', 'cc_team_leader')->update(['config_value' => '1']);
Db::name('admin')->where('admin_id', 1)->update(['is_open' => 1]);

$svc = new LinkTestService();
$seq = 0;
function mkOrder(array $pms, string $money = '20000.00', array $over = []): array
{
    global $tag, $seq, $sales, $createdOrders;
    $seq++;
    $now = date('Y-m-d H:i:s');
    $oid = (int)Db::name('crm_client_order')->insertGetId(array_merge([
        'order_no' => "{$tag}O{$seq}", 'cname' => '客户13812345678', 'contact' => '13812345678', 'cphone' => '13812345678',
        'pr_user' => $tag . 'sales', 'pr_user_id' => $sales, 'at_user' => $tag . 'sales', 'at_user_id' => $sales,
        'team_name' => '测试组', 'source' => 's', 'source_port' => 'p', 'money' => $money, 'profit' => 100,
        'check_status' => 2, 'status' => '审核通过', 'order_time' => $now, 'create_time' => $now, 'ut_time' => $now, 'is_deleted' => 0,
    ], $over));
    $createdOrders[] = $oid;
    $items = [];
    foreach ($pms as $i => $pm) {
        $items[] = (int)Db::name('crm_order_item')->insertGetId([
            'order_id' => $oid, 'line_no' => $i + 1, 'product_name' => "产品{$i}", 'spec_model' => "规格{$i}", 'manager_id' => (string)$pm,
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
function mkDraft(array $o, ?int $by = null): int
{
    global $svc, $sales;
    asUser($by ?? $sales);
    return (int)must($svc->saveDraft(payload($o)), 'saveDraft')['data']['apply_id'];
}
function mkApply(array $o): int
{
    global $svc, $sales;
    asUser($sales);
    return (int)must($svc->submitApply(payload($o, 0, ['submit_token' => token()])), 'submitApply')['data']['apply_id'];
}
function applyRow(int $id): array { return Db::name('crm_shipping_apply')->where('id', $id)->find(); }
function taskOf(int $applyId, int $approver, int $type = 1): int
{
    $round = (int)applyRow($applyId)['approval_round'];
    return (int)Db::name('crm_shipping_approval_task')->where(['shipping_apply_id' => $applyId, 'approval_round' => $round, 'approver_id' => $approver, 'approval_type' => $type])->value('id');
}
function decide(int $applyId, int $who, string $d = 'approve', ?int $task = null, int $type = 1, array $extra = []): array
{
    global $svc;
    asUser($who);
    $svc->trace = [];
    return $svc->decideApply(array_merge(['apply_id' => $applyId, 'task_id' => $task ?? taskOf($applyId, $who, $type), 'opinion' => $d === 'reject' ? '测试驳回' : ''], $extra), $d);
}
function recycle(array $o): void { asUser(1); must(OrderRecycleService::deleteOrder($o['id'], 'ISO_SECRET_REASON'), 'recycle'); }
function restore(array $o): void { asUser(1); must(OrderRecycleService::restoreOrder($o['id'], 'iso'), 'restore'); }
function shipSnap(): string
{
    $all = [];
    foreach (['crm_shipping_apply', 'crm_shipping_apply_item', 'crm_shipping_approval_task', 'crm_shipping_approval_log', 'crm_shipping_apply_round_snapshot', 'crm_shipping_pm_substitute', 'crm_shipping_cc', 'crm_order_notifications', 'message'] as $t) {
        $all[$t] = Db::query("CHECKSUM TABLE `{$t}`")[0]['Checksum'] ?? null;
        $all[$t . '_n'] = Db::name($t)->count();
    }
    return json_encode($all);
}
function occ(array $o): int
{
    global $svc;
    $m = $svc->calcAppliedQtyMap($o['items']);
    return (int)array_sum($m);
}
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
function listRow(array $res, int $id): ?array
{
    foreach ($res['data'] ?? [] as $r) {
        if ((int)$r['id'] === $id) {
            return $r;
        }
    }
    return null;
}
function page(string $action, array $get, int $who): array
{
    global $svc, $request;
    asUser($who);
    $request->withGet($get);
    foreach (['mergeParam' => false, 'param' => []] as $k => $v) {
        $p = new ReflectionProperty(think\Request::class, $k);
        $p->setAccessible(true);
        $p->setValue($request, $v);
    }
    $c = new LinkTestShip($svc);
    $ret = $c->$action();
    $detail = isset($c->vars['detailJson']) ? json_decode($c->vars['detailJson'], true) : null;
    return ['ret' => $ret, 'vars' => $c->vars, 'detail' => $detail, 'csrf' => $c->decideCsrfIssued];
}
function rejectApply(int $id, int $who, int $type = 1): void { must(decide($id, $who, 'reject', null, $type), 'reject'); }
function workHash(int $id): string
{
    global $svc, $sales;
    asUser($sales);
    return (string)must($svc->getRejectedApplyForEdit($id), 'edit')['data']['expected_work_hash'];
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

try {
    // R-17 正常流程 + R-01/R-02 草稿
    $o1 = mkOrder([$pm1, $pm2]);
    $d1 = mkDraft($o1);
    same(0, occ($o1), 'OCC 草稿不占量');
    asUser($sales);
    $svc->stateCalls = 0;
    $o1b = mkOrder([$pm1]);
    $d1b = mkDraft($o1b);
    $svc->stateCalls = 0;
    $list = $svc->listDrafts(['limit' => 50]);
    same(1, $svc->stateCalls, 'N+1 草稿列表批量读取订单状态');
    $r = listRow($list, $d1);
    same(['normal', 1, 0], [$r['order_link_state'], $r['can_edit_draft'], $r['can_view_draft_detail']], 'R-17 正常草稿可编辑');
    ok(!array_key_exists('_mask_order_id', $r), 'R-20 列表内部脱敏键已移除');
    $pg = page('createShip', ['id' => (string)$d1], $sales);
    same('ship/create_ship', $pg['ret'], 'R-17 正常草稿进入编辑页');
    ok($pg['vars']['draftDataJson'] !== '', 'R-17 正常草稿回填');
    $pg = page('applyDetail', ['id' => (string)$d1], $sales);
    ok($pg['detail'] !== null && $pg['detail']['is_draft_view'] === true && strpos($pg['detail']['order_link_notice'], '草稿箱') !== false, 'R-18 正常订单草稿可只读查看');

    recycle($o1);
    asUser($sales);
    $r = listRow($svc->listDrafts(['limit' => 50]), $d1);
    same(['recycled', 0, 1], [$r['order_link_state'], $r['can_edit_draft'], $r['can_view_draft_detail']], 'R-01 回收后草稿列表只读');
    same('关联订单已移入订单回收', $r['order_link_state_text'], 'R-01 回收原因');
    ok(strpos(json_encode($r, JSON_UNESCAPED_UNICODE), 'ISO_SECRET_REASON') === false, 'R-01 不泄露删除原因');

    $svc->forbidOrderDetail = true;
    $det = $svc->getApplyDetailForView($d1);
    $svc->forbidOrderDetail = false;
    ok(code0($det), 'R-02 草稿详情不调用订单详情接口', $det['msg']);
    $dd = $det['data'];
    $row = applyRow($d1);
    same([$row['create_time'], $row['update_time']], [$dd['apply']['create_time'], $dd['apply']['update_time']], 'R-02 展示真实创建与修改时间');
    foreach (['submit_time', 'approval_threshold', 'approval_route', 'approval_route_text', 'approval_round'] as $k) {
        ok(!array_key_exists($k, $dd['apply']), "R-02 草稿不输出 {$k}");
    }
    ok($dd['can_approve'] === false && $dd['approval_task_id'] === 0 && $dd['approval_progress'] === [], 'R-02 草稿无审批操作');
    same(2, count($dd['items']), 'R-02 展示已保存明细');
    same(50.0, (float)$dd['items'][0]['apply_purchase_unit_price'], 'R-02 申请人可见采购价');
    ok(strpos($dd['order_link_notice'], '不能编辑、保存或提交') !== false, 'R-02 只读原因');
    $pg = page('applyDetail', ['id' => (string)$d1, 'readonly' => '1'], $sales);
    same(0, $pg['csrf'], 'R-02 草稿详情不签发审批CSRF');
    ok(!array_key_exists('approval_round', $pg['detail']), 'R-02 控制器不补审批轮次');
    $uiDetails[] = ['name' => 'db-draft', 'html' => detailPage($pg['detail']), 'expect' => ['draft' => true, 'approve' => false, 'notice' => '回收', 'items' => '发货0']];

    // R-18
    asUser($super2);
    $det2 = $svc->getApplyDetailForView($d1);
    ok(code0($det2) && $det2['data']['viewer_role'] === 'super_admin', 'R-18 非1号超管可看草稿');
    asUser(1);
    ok(code0($svc->getApplyDetailForView($d1)), 'R-18 admin可看草稿');
    foreach ([$other, $pm1, $dir] as $u) {
        asUser($u);
        $x = $svc->getApplyDetailForView($d1);
        ok(denied($x) && $x['data'] === [] && strpos($x['msg'], '回收') === false, "R-18 非草稿主体拒绝 {$u}");
    }
    Db::name('admin')->where('admin_id', $sales)->update(['is_open' => 0]);
    asUser($sales);
    ok(denied($svc->getApplyDetailForView($d1)), 'R-18 停用申请人拒绝草稿详情');
    same(0, listRow($svc->listDrafts(['limit' => 50]), $d1)['can_view_draft_detail'], 'R-18 停用账号不显示详情入口');
    Db::name('admin')->where('admin_id', $sales)->update(['is_open' => 1]);

    // R-20 脱敏
    $pg = page('applyDetail', ['id' => (string)$d1], $super2);
    ok($pg['detail']['apply']['receiver_phone'] !== '13812345678' && $pg['detail']['apply']['customer_name'] !== '客户13812345678', 'R-20 非特权非负责人草稿脱敏', $pg['detail']['apply']);
    asUser($super2);
    ok(listRow($svc->listDrafts(['limit' => 100]), $d1)['customer_name'] !== '客户13812345678', 'R-20 草稿列表脱敏');
    foreach ([$sales, 1] as $u) {
        $pg = page('applyDetail', ['id' => (string)$d1], $u);
        same('13812345678', $pg['detail']['apply']['receiver_phone'], "R-20 负责人/特权完整号码 {$u}");
    }

    // R-15 旧链接
    $pg = page('createShip', ['id' => (string)$d1], $sales);
    same(['redirect' => 'Ship/applyDetail', 'params' => ['id' => $d1, 'readonly' => 1]], $pg['ret'], 'R-15 草稿旧编辑链接转只读');
    $pg = page('createShip', ['id' => (string)$d1], $other);
    ok($pg['ret'] === 'ship/create_ship' && $pg['vars']['draftDataJson'] === '', 'R-15 无权草稿旧链接保持原行为');
    $pg = page('createShip', ['id' => $d1 . 'abc'], $sales);
    ok($pg['ret'] === 'ship/create_ship', 'R-16 非法ID不跳转');

    // R-04 草稿写入
    $snap = shipSnap();
    asUser($sales);
    ok(denied($svc->saveDraft(payload($o1, $d1, ['shipping_remark' => 'x'])), '回收'), 'R-04 回收后保存草稿拒绝');
    ok(denied($svc->submitApply(payload($o1, $d1, ['submit_token' => token()])), '回收'), 'R-04 回收后提交草稿拒绝');
    ok(denied($svc->submitApply(payload($o1, 0, ['submit_token' => token()])), '回收'), 'R-04 回收后新建提交拒绝');
    ok(denied($svc->saveDraft(payload($o1b, $d1))), 'R-16 伪造order_id保存草稿拒绝');
    ok(denied($svc->submitApply(payload($o1b, $d1, ['submit_token' => token()]))), 'R-16 伪造order_id提交草稿拒绝');
    same($snap, shipSnap(), 'R-04 草稿写入拒绝后数据不变');

    // R-09 恢复后草稿
    $opBefore = Db::name('crm_operation_log')->count();
    restore($o1);
    same($snap, shipSnap(), 'R-12 恢复不写发货与通知表');
    ok(Db::name('crm_operation_log')->count() > $opBefore, 'R-12 订单恢复审计保留');
    $pg = page('applyDetail', ['id' => (string)$d1, 'readonly' => '1'], $sales);
    ok($pg['detail']['is_draft_view'] && strpos($pg['detail']['order_link_notice'], '返回草稿箱') !== false, 'R-09 恢复后旧只读链接仍只读');
    asUser($sales);
    ok(is_array($svc->getDraftForEdit($d1)), 'R-09 恢复后可编辑草稿');
    ok(code0($svc->saveDraft(payload($o1, $d1, ['shipping_remark' => '恢复后']))), 'R-09 恢复后可保存草稿');
    ok(code0($svc->submitApply(payload($o1, $d1, ['submit_token' => token()]))), 'R-09 恢复后可提交草稿');
    same(4, occ($o1), 'OCC 提交后占量');

    // R-05/R-07/R-08/R-10/R-26 多经理
    $a = $d1;
    $t1 = taskOf($a, $pm1);
    $t2 = taskOf($a, $pm2);
    $td = taskOf($a, $dir, 2);
    $pg = page('applyDetail', ['id' => (string)$a], $pm1);
    ok($pg['detail']['can_approve'] === true && $pg['csrf'] === 1, 'R-17 正常待审签发审批CSRF');
    $masked = array_column($pg['detail']['items'], 'purchase_price_masked');
    same([0, 1], $masked, 'R-19 经理仅见本人明细采购价');
    ok($pg['detail']['apply']['receiver_phone'] !== '13812345678', 'R-20 经理查看正式详情脱敏');
    $uiDetails[] = ['name' => 'db-normal', 'html' => detailPage($pg['detail'], 'tok'), 'expect' => ['draft' => false, 'approve' => true]];

    ok(code0(decide($a, $pm1)), 'R-17 经理1通过');
    same(['prefetch', 'begin', 'lock_order', 'lock_apply', 'lock_tasks', 'plan', 'commit'], $svc->trace, 'LOCK 锁顺序');
    $snap = shipSnap();
    $occBefore = occ($o1);
    recycle($o1);
    same($snap, shipSnap(), 'R-08 回收不改发货数据');
    same($occBefore, occ($o1), 'OCC 回收后占量保留');
    same($occBefore, occSubmit($o1), 'OCC 提交口径回收后占量保留');
    foreach (['approve', 'reject'] as $dcs) {
        $x = decide($a, $pm2, $dcs);
        ok(denied($x, '审批已暂停'), "R-05/R-07 经理2 {$dcs} 拒绝", $x);
        same(['prefetch', 'begin', 'lock_order', 'lock_apply', 'lock_tasks', 'rollback'], $svc->trace, "LOCK {$dcs} 写入规划前拒绝并回滚");
    }
    $x = decide($a, $pm1, 'approve', $t1);
    ok(code0($x) && $x['data']['idempotent_replay'] === true, 'R-26 回收期间幂等重放返回历史结果', $x);
    ok(!in_array('plan', $svc->trace, true), 'R-26 重放不规划写入');
    ok(denied(decide($a, $pm1, 'reject', $t1)), 'R-11 已处理任务反向操作拒绝');
    $x = decide($a, $other, 'approve', $t2, 1, ['approver_id' => $pm2, 'order_id' => $o1b['id'], 'can_approve' => 1]);
    ok(denied($x, '无权审批该任务'), 'R-16 无权审批沿用原提示', $x);
    $x = decide($a, $pm2, 'approve', 99999999);
    ok(denied($x) && strpos($x['msg'], '回收') === false, 'R-16 伪造task_id不泄露回收', $x);
    $x = decide(99999999, $pm2, 'approve', $t2);
    ok(denied($x, '发货申请不存在或无权审批'), 'R-16 伪造apply_id', $x);
    $x = decide($a, $pm2, 'approve', $t2, 1, ['order_id' => $o1b['id']]);
    ok(denied($x, '审批已暂停'), 'R-16 审批参数伪造order_id无效', $x);
    $x = decide($a, $sales, 'approve', $t2);
    ok(denied($x, '无权审批该任务'), 'R-11 申请人不能审批', $x);
    $x = decide($a, $dir, 'approve', $td);
    ok(denied($x) && strpos($x['msg'], '回收') === false, 'R-11 未激活总监任务按原规则拒绝', $x);
    same($snap, shipSnap(), 'R-08 暂停期间全部发货数据不变');
    same(2, (int)Db::name('crm_shipping_approval_task')->where('id', $t1)->value('status'), 'R-07 已通过任务保留');

    asUser($pm2);
    $svc->stateCalls = 0;
    $pl = $svc->listPendingApplies(['limit' => 50]);
    same(1, $svc->stateCalls, 'N+1 待审列表批量读取');
    $r = listRow($pl, $a);
    ok($r && $r['approval_paused'] === 1 && $r['order_link_state'] === 'recycled', 'R-27 待审条目保留并标记暂停');
    $pg = page('applyDetail', ['id' => (string)$a], $pm2);
    ok($pg['detail']['can_approve'] === false && $pg['detail']['approval_task_id'] === 0 && $pg['csrf'] === 0, 'R-05 回收待审详情关闭审批与CSRF');
    same([0, 1], array_reverse(array_column($pg['detail']['items'], 'purchase_price_masked')), 'R-19 回收期间采购价范围不变');
    $uiDetails[] = ['name' => 'db-paused', 'html' => detailPage($pg['detail']), 'expect' => ['draft' => false, 'approve' => false, 'notice' => '审批已暂停']];

    restore($o1);
    same($snap, shipSnap(), 'R-12 待审申请恢复不写数据');
    same($occBefore, occ($o1), 'OCC 恢复不重复占量');
    $pg = page('applyDetail', ['id' => (string)$a, 'readonly' => '1'], $pm2);
    ok($pg['detail']['can_approve'] === false && $pg['csrf'] === 0 && strpos($pg['detail']['order_link_notice'], '待我审核列表') !== false, 'R-10 恢复后旧只读链接仍只读');
    $pg = page('applyDetail', ['id' => (string)$a], $pm2);
    ok($pg['detail']['can_approve'] === true && $pg['csrf'] === 1, 'R-10 恢复后从列表重新进入可审批');
    Db::name('admin')->where('admin_id', $pm2)->update(['is_open' => 0]);
    ok(denied(decide($a, $pm2), '停用'), 'R-11 停用审批人拒绝');
    Db::name('admin')->where('admin_id', $pm2)->update(['is_open' => 1]);
    ok(code0(decide($a, $pm2)), 'R-10 恢复后非负责人经理通过');
    same(30, (int)applyRow($a)['status'], 'R-17 进入待总监');

    // R-06 总监
    recycle($o1);
    $snap = shipSnap();
    foreach (['approve', 'reject'] as $dcs) {
        ok(denied(decide($a, $dir, $dcs, $td), '审批已暂停'), "R-06 总监 {$dcs} 拒绝");
    }
    same($snap, shipSnap(), 'R-08 总监阶段数据不变');
    restore($o1);
    $pg = page('applyDetail', ['id' => (string)$a], $dir);
    same([0, 0], array_column($pg['detail']['items'], 'purchase_price_masked'), 'R-19 总监可见全部采购价');
    ok(code0(decide($a, $dir, 'reject', $td)), 'R-10 恢复后非负责人总监驳回');
    same(40, (int)applyRow($a)['status'], 'R-17 总监驳回状态');
    same(0, occ($o1), 'OCC 驳回释放占量');

    // R-03 失败申请 40 与 20
    $o2 = mkOrder([$pm1], '5000.00');
    $b = mkApply($o2);
    $tb = taskOf($b, $pm1);
    rejectApply($b, $pm1);
    same(20, (int)applyRow($b)['status'], 'R-17 经理驳回状态');
    foreach ([[$a, $o1, 40], [$b, $o2, 20]] as [$fid, $fo, $fs]) {
        $hash = workHash($fid);
        $svc->stateCalls = 0;
        $fl = $svc->listFailedApplies(['limit' => 50]);
        same(1, $svc->stateCalls, "N+1 失败列表批量读取 {$fs}");
        same(1, listRow($fl, $fid)['can_edit_rejected'], "R-17 正常失败申请可编辑 {$fs}");
        recycle($fo);
        asUser($sales);
        $r = listRow($svc->listFailedApplies(['limit' => 50]), $fid);
        ok($r['can_edit_rejected'] === 0 && strpos($r['edit_block_reason'], '回收') !== false && $r['can_delete'] === 0, "R-03 回收失败申请不可编辑 {$fs}", $r);
        asUser(1);
        $r = listRow($svc->listFailedApplies(['limit' => 50]), $fid);
        ok($r['can_edit_rejected'] === 0 && $r['can_delete'] === 1, "C-02 指定admin保留删除 {$fs}");
        $pg = page('applyDetail', ['id' => (string)$fid], $sales);
        ok($pg['detail'] && strpos($pg['detail']['order_link_notice'], '再次提交') !== false, "R-03 失败申请只读详情 {$fs}");
        $pg = page('applyDetail', ['id' => (string)$fid], $super2);
        ok(isset($pg['ret']['error']), "R-19 非1号超管不能看正式详情 {$fs}");
        $pg = page('applyDetail', ['id' => (string)$fid], 1);
        ok($pg['detail'] !== null, "R-19 指定admin可看正式详情 {$fs}");
        $pg = page('editRejectedShip', ['id' => (string)$fid], $sales);
        same(['redirect' => 'Ship/applyDetail', 'params' => ['id' => $fid, 'readonly' => 1]], $pg['ret'], "R-15 失败编辑旧链接转只读 {$fs}");
        foreach ([$other, 1] as $u) {
            $pg = page('editRejectedShip', ['id' => (string)$fid], $u);
            ok(isset($pg['ret']['error']), "R-15 非原申请人失败编辑链接拒绝 {$fs}/{$u}");
        }
        $snap = shipSnap();
        asUser($sales);
        ok(denied($svc->saveRejectedApply(payload($fo, $fid, ['expected_work_hash' => $hash, 'shipping_remark' => '改'])), '回收'), "R-04 回收后失败保存拒绝 {$fs}");
        ok(denied($svc->resubmitRejectedApply(['apply_id' => $fid, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => $hash]), '回收'), "R-04 回收后再提拒绝 {$fs}");
        same($snap, shipSnap(), "R-04 失败申请数据不变 {$fs}");
        restore($fo);
        same($snap, shipSnap(), "R-12 失败申请恢复不写数据 {$fs}");
        asUser($sales);
        $sr = $svc->saveRejectedApply(payload($fo, $fid, ['expected_work_hash' => $hash, 'shipping_remark' => '恢复后修改']));
        ok(code0($sr), "R-09 恢复后失败申请可保存 {$fs}", $sr);
        $hash = workHash($fid);
        $rr = $svc->resubmitRejectedApply(['apply_id' => $fid, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => $hash]);
        ok(code0($rr), "R-09 恢复后可再提 {$fs}", $rr);
        same(2, (int)applyRow($fid)['approval_round'], "R-09 再提进入新轮次 {$fs}");
    }
    ok(denied(decide($b, $pm1, 'approve', $tb)), 'R-11 旧轮次任务拒绝');
    ok(code0(decide($b, $pm1)), 'R-17 新轮次通过');
    same(50, (int)applyRow($b)['status'], 'R-21 审批通过');
    recycle($o2);
    $pg = page('applyDetail', ['id' => (string)$b], $sales);
    same('关联订单已移入订单回收。', $pg['detail']['order_link_notice'], 'R-21 回收订单历史详情仅陈述事实');
    same(2, occ($o2), 'OCC 已通过申请回收后仍占量');
    restore($o2);

    // 失去归属
    $o3 = mkOrder([$pm1]);
    $d3 = mkDraft($o3);
    Db::name('crm_client_order')->where('id', $o3['id'])->update(['pr_user_id' => $other, 'at_user_id' => $other]);
    $pg = page('createShip', ['id' => (string)$d3], $sales);
    ok($pg['ret'] === 'ship/create_ship' && $pg['vars']['draftDataJson'] === '', 'R-15 失去归属不误判为回收');
    asUser($sales);
    ok(denied($svc->saveDraft(payload($o3, $d3))), 'R-11 失去归属不能保存');

    // R-13 取消
    $o4 = mkOrder([$pm1]);
    $c4 = mkApply($o4);
    Db::name('crm_shipping_apply')->where('id', $c4)->update(['status' => 60, 'current_stage' => 0]);
    Db::name('crm_shipping_approval_task')->where('shipping_apply_id', $c4)->update(['status' => 4]);
    recycle($o4);
    $pg = page('applyDetail', ['id' => (string)$c4], $sales);
    same('关联订单已移入订单回收。', $pg['detail']['order_link_notice'], 'R-13 已取消仅陈述事实');
    restore($o4);
    same(60, (int)applyRow($c4)['status'], 'R-13 恢复后仍取消');
    same(0, occ($o4), 'R-13 取消不占量');

    // R-22 缺失数据
    $o5 = mkOrder([$pm1]);
    $d5 = mkDraft($o5);
    Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $d5)->update([
        'apply_unit_price' => null, 'apply_sales_amount' => null, 'apply_purchase_unit_price' => null, 'apply_purchase_amount' => null,
        'apply_product_name' => null, 'apply_spec_model' => null,
    ]);
    Db::name('crm_order_item')->where('order_id', $o5['id'])->delete();
    asUser($sales);
    $x = $svc->getApplyDetailForView($d5)['data']['items'][0];
    ok($x['apply_unit_price'] === null && $x['apply_sales_amount'] === null && $x['apply_purchase_unit_price'] === null && $x['apply_purchase_amount'] === null, 'R-22 空价格保持null', $x);
    same(['产品0', '规格0'], [$x['apply_product_name'], $x['apply_spec_model']], 'R-22 失效产品行沿用已保存名称');
    $pg = page('createShip', ['id' => (string)$d5], $sales);
    ok($pg['ret'] === 'ship/create_ship', 'R-15 订单无明细不误判为回收');
    Db::name('crm_shipping_apply_item')->where('shipping_apply_id', $d5)->delete();
    asUser($sales);
    same([], $svc->getApplyDetailForView($d5)['data']['items'], 'R-22 空明细不补齐');
    Db::name('crm_client_order')->where('id', $o5['id'])->delete();
    $pg = page('applyDetail', ['id' => (string)$d5], $sales);
    same('missing', $pg['detail']['order_link_state'], 'R-22 缺失订单草稿可查看');
    ok($pg['detail']['apply']['receiver_phone'] !== '13812345678', 'R-22 缺失订单按无负责人脱敏');
    $pg = page('createShip', ['id' => (string)$d5], $sales);
    ok(isset($pg['ret']['redirect']), 'R-15 缺失订单转只读');

    $o6 = mkOrder([$pm1]);
    $c6 = mkApply($o6);
    $t6 = taskOf($c6, $pm1);
    $snap = shipSnap();
    Db::name('crm_client_order')->where('id', $o6['id'])->update(['check_status' => 1]);
    ok(denied(decide($c6, $pm1), '不是审核通过状态'), 'R-22 资格异常审批拒绝');
    $pg = page('applyDetail', ['id' => (string)$c6], $pm1);
    ok($pg['detail']['order_link_state'] === 'ineligible' && $pg['csrf'] === 0, 'R-22 资格异常详情');
    Db::name('crm_client_order')->where('id', $o6['id'])->update(['check_status' => 2]);
    $svc->forceLockOrderId = $o1b['id'];
    ok(denied(decide($c6, $pm1), '关联订单已变化'), 'LOCK 预读与锁内不一致拒绝');
    $svc->forceLockOrderId = 0;
    ok(denied(decide($c6, $pm1), '关联订单已变化'), 'LOCK 未加订单锁拒绝');
    ok(!in_array('lock_order', $svc->trace, true), 'LOCK 不反向补锁订单');
    $svc->forceLockOrderId = null;
    $svc->stateFail = true;
    $pg = page('applyDetail', ['id' => (string)$c6], $pm1);
    ok($pg['detail']['order_link_state'] === 'unknown' && $pg['detail']['can_approve'] === false && $pg['csrf'] === 0, 'R-22 查询异常详情关闭审批');
    asUser($pm1);
    same(1, listRow($svc->listPendingApplies(['limit' => 50]), $c6)['approval_paused'], 'R-22 查询异常待审暂停');
    asUser($sales);
    same(0, listRow($svc->listDrafts(['limit' => 50]), $d1b)['can_edit_draft'], 'R-22 查询异常草稿不可编辑');
    ok(!$svc->canRedirectEditToReadonlyDetail($d1b, 'draft'), 'R-15 查询异常不跳转');
    $svc->stateFail = false;
    same($snap, shipSnap(), 'R-22 异常拒绝后数据不变');
    Db::name('crm_client_order')->where('id', $o6['id'])->delete();
    ok(denied(decide($c6, $pm1), '关联订单不存在'), 'R-22 缺失订单审批拒绝');
    ok(denied(decide($c6, $other, 'approve', $t6), '无权审批该任务'), 'R-16 缺失订单无权者原提示');
    Db::name('crm_shipping_apply')->where('id', $c6)->update(['order_id' => 0]);
    ok(denied(decide($c6, $pm1), '关联订单不存在'), 'R-22 无效关联审批拒绝');
    Db::name('crm_shipping_apply')->where('id', $c6)->update(['order_id' => $o6['id']]);

    $o7 = mkOrder([$pm1]);
    $c7 = mkApply($o7);
    rejectApply($c7, $pm1);
    $h7 = workHash($c7);
    Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $c7)->delete();
    asUser($sales);
    ok(code0($svc->getApplyDetailForView($c7)), 'R-22 缺快照仍可查看');
    $r = listRow($svc->listFailedApplies(['limit' => 50]), $c7);
    ok($r['can_edit_rejected'] === 0 && $r['edit_block_reason'] === '', 'R-22 缺快照保留原不可编辑');
    $pg = page('editRejectedShip', ['id' => (string)$c7], $sales);
    ok(isset($pg['ret']['error']), 'R-15 缺快照不误判为回收');
    asUser($sales);
    ok(denied($svc->resubmitRejectedApply(['apply_id' => $c7, 'expected_round' => 1, 'resubmit_token' => token(), 'expected_work_hash' => $h7])), 'R-22 缺快照再提门禁不变');
    same(0, Db::name('crm_shipping_apply_round_snapshot')->where('shipping_apply_id', $c7)->count(), 'R-22 不补存快照');
    recycle($o7);
    asUser($sales);
    ok(strpos(listRow($svc->listFailedApplies(['limit' => 50]), $c7)['edit_block_reason'], '回收') !== false, 'R-03 回收且缺快照显示回收原因');

    // C-02
    asUser($super2);
    ok(denied($svc->softDeleteRejectedApply($c7, 'x')), 'C-02 非1号超管不能删失败申请');
    asUser($sales);
    ok(denied($svc->softDeleteRejectedApply($c7, 'x')), 'C-02 申请人不能删失败申请');
    asUser(1);
    $x = $svc->softDeleteRejectedApply($c7, '回收期间清理');
    ok(code0($x), 'C-02 回收期间指定admin可删失败申请', $x);
    restore($o7);
    same(1, (int)applyRow($c7)['is_deleted'], 'C-02 恢复订单不恢复已删失败申请');
    asUser($sales);
    ok(denied($svc->getApplyDetailForView($c7)), 'C-02 已删失败申请不可查看');

    // C-01
    $o8 = mkOrder([$pm1]);
    $d8 = mkDraft($o8);
    $d8b = mkDraft($o8);
    recycle($o8);
    asUser($other);
    ok(denied($svc->deleteDraft($d8)), 'C-01 他人不能删草稿');
    asUser($sales);
    ok(code0($svc->deleteDraft($d8)), 'C-01 回收期间申请人可删草稿');
    asUser($super2);
    ok(code0($svc->deleteDraft($d8b)), 'C-01 回收期间超管可删草稿');
    restore($o8);
    same([1, 1], [(int)applyRow($d8)['is_deleted'], (int)applyRow($d8b)['is_deleted']], 'C-01 恢复订单不恢复已删草稿');
    asUser($sales);
    ok(denied($svc->getApplyDetailForView($d8)), 'R-18 已删草稿不可查看');
    ok(!$svc->canRedirectEditToReadonlyDetail($d8, 'draft'), 'R-15 已删草稿不跳转');

    // C-03
    $o9 = mkOrder(['']);
    $d9 = mkDraft($o9);
    $iid = $o9['items'][0];
    asUser(1);
    $sub = $svc->listDraftPmSubstituteTargets($d9)['data'];
    same(1, $sub['items'][0]['can_authorize'], 'C-03 正常订单可授权');
    $x = $svc->authorizePmSubstitute(['apply_id' => $d9, 'order_item_id' => $iid, 'substitute_manager_id' => $pm1, 'reason' => 'ISO_SUB_AUDIT', 'expected_version_token' => $sub['items'][0]['version_token']]);
    ok(code0($x), 'C-03 正常订单指定授权', $x);
    $vt = $svc->listDraftPmSubstituteTargets($d9)['data']['items'][0]['version_token'];
    recycle($o9);
    asUser(1);
    $sub = $svc->listDraftPmSubstituteTargets($d9)['data'];
    ok($sub['order_link_state'] === 'recycled' && $sub['items'][0]['can_authorize'] === 0, 'C-03 回收后弹窗数据关闭授权');
    $snap = shipSnap();
    ok(denied($svc->authorizePmSubstitute(['apply_id' => $d9, 'order_item_id' => $iid, 'substitute_manager_id' => $pm2, 'reason' => '改', 'expected_version_token' => $vt]), '回收'), 'C-03 回收期间修改授权拒绝');
    ok(denied($svc->revokePmSubstitute(['apply_id' => $d9, 'order_item_id' => $iid, 'reason' => '撤', 'expected_version_token' => $vt]), '回收'), 'C-03 回收期间撤销授权拒绝');
    same($snap, shipSnap(), 'C-03 授权数据不变');
    foreach ([$sales, 1] as $u) {
        asUser($u);
        $js = json_encode($svc->getApplyDetailForView($d9), JSON_UNESCAPED_UNICODE);
        ok(strpos($js, 'ISO_SUB_AUDIT') === false && strpos($js, 'pm_substitute') === false, "C-03 草稿详情不泄露替代授权审计 {$u}");
    }
    restore($o9);

    // R-23 并发：回收先持锁
    $pdo = isoPdo();
    $o10 = mkOrder([$pm1], '5000.00');
    $c10 = mkApply($o10);
    $t10 = taskOf($c10, $pm1);
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$o10['id']} FOR UPDATE")->fetchAll();
    $pdo->exec("UPDATE crm_client_order SET is_deleted=1 WHERE id={$o10['id']}");
    $w = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'params' => ['apply_id' => $c10, 'task_id' => $t10]]);
    waitFile($w[1] . '.started');
    usleep(800000);
    ok(!is_file($w[1] . '.out'), 'R-23 审批等待订单锁');
    $pdo->query("SELECT id FROM crm_shipping_apply WHERE id={$c10} FOR UPDATE")->fetchAll();
    ok(true, 'R-23 等待订单锁时未持有申请锁');
    $pdo->commit();
    $res = joinWorker($w);
    ok(denied($res['res'], '审批已暂停'), 'R-23 回收先提交则审批拒绝', $res);
    same(10, (int)applyRow($c10)['status'], 'R-23 状态不变');

    // R-24 恢复先持锁
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$o10['id']} FOR UPDATE")->fetchAll();
    $pdo->exec("UPDATE crm_client_order SET is_deleted=0 WHERE id={$o10['id']}");
    $w = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'params' => ['apply_id' => $c10, 'task_id' => $t10]]);
    waitFile($w[1] . '.started');
    usleep(800000);
    ok(!is_file($w[1] . '.out'), 'R-24 审批等待恢复事务');
    $pdo->commit();
    $res = joinWorker($w);
    ok(code0($res['res']), 'R-24 恢复先提交则审批继续', $res);

    // 审批先持锁，回收随后
    $o11 = mkOrder([$pm1], '5000.00');
    $c11 = mkApply($o11);
    $w1 = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'hold' => 1500, 'params' => ['apply_id' => $c11, 'task_id' => taskOf($c11, $pm1)]]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['op' => 'recycle', 'aid' => 1, 'order_id' => $o11['id']]);
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    ok(code0($r1['res']) && code0($r2['res']) && $r2['elapsed'] > 0.3, 'R-23 审批先持锁则回收等待后完成', [$r1, $r2]);
    same([50, 1], [(int)applyRow($c11)['status'], (int)Db::name('crm_client_order')->where('id', $o11['id'])->value('is_deleted')], 'R-23 串行结果正确');

    // 审批持锁拒绝，恢复随后
    $o12 = mkOrder([$pm1], '5000.00');
    $c12 = mkApply($o12);
    $t12 = taskOf($c12, $pm1);
    recycle($o12);
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$o12['id']} FOR UPDATE")->fetchAll();
    $w1 = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'reject', 'params' => ['apply_id' => $c12, 'task_id' => $t12, 'opinion' => 'x']]);
    waitFile($w1[1] . '.started');
    usleep(600000);
    $w2 = spawn(['op' => 'restore', 'aid' => 1, 'order_id' => $o12['id']]);
    waitFile($w2[1] . '.started');
    usleep(600000);
    $pdo->commit();
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    ok(denied($r1['res'], '审批已暂停') && code0($r2['res']), 'R-24 审批先排队则拒绝且恢复随后完成', [$r1, $r2]);
    same(10, (int)applyRow($c12)['status'], 'R-24 恢复不自动审批');

    // R-25 审批与提交并发
    $o13 = mkOrder([$pm1], '5000.00');
    $c13 = mkApply($o13);
    $w1 = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'hold' => 1200, 'params' => ['apply_id' => $c13, 'task_id' => taskOf($c13, $pm1)]]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['op' => 'submit', 'aid' => $sales, 'params' => payload($o13, 0, ['submit_token' => token()])]);
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    ok(code0($r1['res']) && code0($r2['res']), 'R-25 同订单审批与提交并发成功', [$r1, $r2]);
    same(4, occ($o13), 'R-25 同订单占量正确');

    $o14 = mkOrder([$pm1], '5000.00');
    $o15 = mkOrder([$pm2], '5000.00');
    $c14 = mkApply($o14);
    $w1 = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'hold' => 1200, 'params' => ['apply_id' => $c14, 'task_id' => taskOf($c14, $pm1)]]);
    waitFile($w1[1] . '.held');
    $w2 = spawn(['op' => 'submit', 'aid' => $sales, 'params' => payload($o15, 0, ['submit_token' => token()])]);
    $r1 = joinWorker($w1);
    $r2 = joinWorker($w2);
    ok(code0($r1['res']) && code0($r2['res']), 'R-25 其他订单提交与审批并发成功', [$r1, $r2]);
    same([2, 2], [occ($o14), occ($o15)], 'R-25 其他订单占量正确');

    // 提交先持锁，审批随后
    $o16 = mkOrder([$pm1], '5000.00');
    $c16 = mkApply($o16);
    $pdo->beginTransaction();
    $pdo->query("SELECT id FROM crm_client_order WHERE id={$o16['id']} FOR UPDATE")->fetchAll();
    $w1 = spawn(['op' => 'decide', 'aid' => $pm1, 'decision' => 'approve', 'params' => ['apply_id' => $c16, 'task_id' => taskOf($c16, $pm1)]]);
    waitFile($w1[1] . '.started');
    usleep(600000);
    $pdo->query('SELECT id FROM crm_shipping_apply FOR UPDATE')->fetchAll();
    $pdo->commit();
    $r1 = joinWorker($w1);
    ok(code0($r1['res']), 'R-25 持订单锁方全表锁申请无反向等待', $r1);
} catch (Throwable $e) {
    ok(false, 'DB 执行异常', $e->getMessage() . ' @ ' . $e->getFile() . ':' . $e->getLine());
} finally {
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
    Db::name('crm_product_category')->where('id', $factory)->delete();
    foreach ($origCfg as $k => $v) {
        Db::name('crm_shipping_config')->where('config_key', $k)->update(['config_value' => $v]);
    }
    Db::name('admin')->whereIn('admin_id', $createdAdmins)->delete();
    same(0, Db::name('crm_shipping_apply')->whereIn('applicant_id', $createdAdmins)->count(), 'CLEAN 隔离库夹具已清理');
}

runUi($uiDetails);
finish();
