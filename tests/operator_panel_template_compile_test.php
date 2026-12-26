<?php
/**
 * 内贸 CRM 控制面板 ThinkPHP 模板编译语法专项测试
 *
 * 覆盖：
 * - 禁止在 {$...} 中混合 PHP ?? 与 ThinkPHP 管道过滤器
 * - 使用项目真实 ThinkPHP 模板引擎编译 main_content / op_main / get_detail
 * - 对真实生成的编译缓存执行 PHP 7.4 语法检查
 * - 唯一询盘数为 0、summary 缺失、空列表、多端口归属次数大于唯一询盘数等渲染场景
 * - Operator::main() 真实渲染 op_main（含 main_content）
 *
 * 数据安全保障：
 * - 只读本地库，不写业务数据，不执行 DDL
 * - 不清理 Redis 业务键
 */

declare(strict_types=1);

namespace think;

$_SERVER['SCRIPT_FILENAME'] = dirname(__DIR__) . '/public/index.php';
$_SERVER['SCRIPT_NAME'] = '/index.php';
$_SERVER['REQUEST_METHOD'] = 'GET';
$_SERVER['REQUEST_URI'] = '/admin/operator/main';
$_COOKIE['skin'] = '1';

require dirname(__DIR__) . '/thinkphp/base.php';

$app = Container::get('app');
$app->path(dirname(__DIR__) . '/application/');
$app->initialize();
$request = Container::get('request');
$request->setModule('admin');
$request->setController('Operator');
$request->setAction('main');
$app->setModulePath(dirname(__DIR__) . '/application/admin/');
$app->__set('Clientmodel', new \app\admin\model\Client());
\think\facade\Session::init();

use app\admin\controller\Operator;
use think\facade\Session;

$root = dirname(__DIR__);
$viewPath = $root . '/application/admin/view/';
$tempPath = $root . '/runtime/temp/';

$view = Container::get('view');
$view->init(array_merge((array)config('template.'), [
    'view_path' => $viewPath,
]));

$stats = [
    'ENV' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'SCAN' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'COMPILE' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'RENDER' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'PANEL' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
];
$failures = [];

function recordPass(string $group, string $label, string $detail = ''): void
{
    global $stats;
    $stats[$group]['pass']++;
    echo "[PASS][{$group}] {$label}" . ($detail !== '' ? " ({$detail})" : '') . PHP_EOL;
}

function recordFail(string $group, string $label, string $detail = ''): void
{
    global $stats, $failures;
    $stats[$group]['fail']++;
    $msg = "[FAIL][{$group}] {$label}" . ($detail !== '' ? " :: {$detail}" : '');
    $failures[] = $msg;
    echo $msg . PHP_EOL;
}

function assertTrue(string $group, bool $cond, string $label, string $detail = ''): void
{
    if ($cond) {
        recordPass($group, $label, $detail);
    } else {
        recordFail($group, $label, $detail !== '' ? $detail : 'expected true, got false');
    }
}

function assertSameVal(string $group, $expected, $actual, string $label): void
{
    if ($expected === $actual) {
        $shown = is_scalar($actual) ? (string)$actual : json_encode($actual, JSON_UNESCAPED_UNICODE);
        recordPass($group, $label, $shown);
    } else {
        recordFail(
            $group,
            $label,
            'expected=' . json_encode($expected, JSON_UNESCAPED_UNICODE)
            . ' actual=' . json_encode($actual, JSON_UNESCAPED_UNICODE)
        );
    }
}

function phpLint(string $file): array
{
    $out = [];
    $code = 0;
    exec('"' . PHP_BINARY . '" -l ' . escapeshellarg($file) . ' 2>&1', $out, $code);
    return [$code, implode("\n", $out)];
}

function findCompiledCaches(string $tempPath, string $needle): array
{
    $hits = [];
    foreach (glob($tempPath . '*.php') ?: [] as $file) {
        $head = (string)@file_get_contents($file, false, null, 0, 800);
        if ($head !== '' && strpos($head, $needle) !== false) {
            $hits[] = $file;
        }
    }
    return $hits;
}

function switchUser(int $aid): array
{
    $row = \think\Db::table('admin')->where('admin_id', $aid)->find();
    if (!is_array($row) || empty($row)) {
        throw new \RuntimeException("admin_id={$aid} 不存在");
    }
    Session::set('aid', (int)$row['admin_id']);
    Session::set('user_info', $row);
    Session::set('username', (string)$row['username']);
    Session::set('gid', (int)$row['group_id']);
    return $row;
}

function makeController()
{
    $ref = new \ReflectionClass(Operator::class);
    $inst = $ref->newInstanceWithoutConstructor();
    foreach (['ywgid' => 10, 'ywzgid' => 11, 'yygid' => 12, 'org_fgx' => ','] as $prop => $val) {
        if ($ref->hasProperty($prop)) {
            $p = $ref->getProperty($prop);
            $p->setAccessible(true);
            $p->setValue($inst, $val);
        }
    }
    return $inst;
}

function callPrivate($obj, string $method, array $args = [])
{
    $ref = new \ReflectionMethod($obj, $method);
    $ref->setAccessible(true);
    return $ref->invokeArgs($obj, $args);
}

function extractUniqueLeadDisplays(string $html): array
{
    preg_match_all('/唯一询盘数：<span>(.*?)<\/span>/u', $html, $m);
    return $m[1] ?? [];
}

function baseRenderVars(array $data): array
{
    return [
        'data' => $data,
        'wenhou' => '尊敬的管理员',
        'today_count' => 0,
        'all_count' => 0,
        'genjinlv' => 0,
        'result' => [],
        'at_time' => '',
    ];
}

function fetchTemplate($view, string $absPath, array $vars): array
{
    try {
        $html = $view->fetch($absPath, $vars);
        return [true, (string)$html, ''];
    } catch (\Throwable $e) {
        return [false, '', get_class($e) . ': ' . $e->getMessage() . ' @ ' . $e->getFile() . ':' . $e->getLine()];
    }
}

echo "=====================================================================\n";
echo "内贸 CRM 控制面板 ThinkPHP 模板编译语法专项测试\n";
echo "=====================================================================\n";

assertSameVal('ENV', '7.4.3', PHP_VERSION, 'ENV-01: PHP 版本为 7.4.3');
assertTrue('ENV', is_file($root . '/application/admin/view/operator/main_content.html'), 'ENV-02: main_content.html 存在');
assertTrue('ENV', is_file($root . '/application/admin/view/operator/op_main.html'), 'ENV-03: op_main.html 存在');
assertTrue('ENV', is_file($root . '/application/admin/view/operator/get_detail.html'), 'ENV-04: get_detail.html 存在');

$srcMain = (string)file_get_contents($root . '/application/admin/view/operator/main_content.html');
assertTrue('SCAN', strpos($srcMain, "?? (\$data['yy_data']['list']|array_column") === false, 'SCAN-01: 人员汇总不再混合 ?? 与管道过滤器');
assertTrue('SCAN', strpos($srcMain, "?? (\$data['yy_data']['total']|array_column") === false, 'SCAN-02: 团队汇总不再混合 ?? 与管道过滤器');
assertTrue('SCAN', strpos($srcMain, "?? (\$data['total_inquiry_stats']|array_column") === false, 'SCAN-03: 总询盘统计不再混合 ?? 与管道过滤器');
assertTrue('SCAN', substr_count($srcMain, "{if isset(\$data['yy_data']['summary']['unique_lead_count'])}") === 2, 'SCAN-04: 人员/团队唯一询盘数改为 isset 分支');
assertTrue('SCAN', strpos($srcMain, "{if isset(\$data['total_inquiry_stats_summary']['unique_lead_count'])}") !== false, 'SCAN-05: 总询盘唯一询盘数改为 isset 分支');

$mixedHits = [];
$scanFiles = [];
$iterator = new \RecursiveIteratorIterator(new \RecursiveDirectoryIterator($root . '/application/admin/view'));
foreach ($iterator as $fileInfo) {
    if (!$fileInfo->isFile()) {
        continue;
    }
    $ext = strtolower($fileInfo->getExtension());
    if (!in_array($ext, ['html', 'htm'], true)) {
        continue;
    }
    $path = $fileInfo->getPathname();
    $scanFiles[] = $path;
    $txt = (string)file_get_contents($path);
    if (preg_match('/\{\$[^}]*\?\?[^}]*\|[^}]*\}/', $txt)) {
        $mixedHits[] = str_replace($root . DIRECTORY_SEPARATOR, '', $path);
    }
}
assertTrue('SCAN', count($scanFiles) > 0, 'SCAN-06: 已扫描后台 HTML 模板', 'files=' . count($scanFiles));
assertSameVal('SCAN', [], $mixedHits, 'SCAN-07: 后台模板不存在 {$...??...|...} 混合写法');

$relatedTemplates = [
    'application/admin/view/operator/main_content.html',
    'application/admin/view/operator/op_main.html',
    'application/admin/view/operator/get_detail.html',
    'application/admin/view/operator/order.html',
    'application/admin/view/products/main_content.html',
    'application/admin/view/client/check_order.html',
];

$compileVars = baseRenderVars([
    'org' => 'admin',
    'xp_count' => 0,
    'profit' => 0,
    'yw_data' => ['list' => [], 'total' => []],
    'yy_data' => [
        'list' => [],
        'total' => [],
        'summary' => [
            'unique_lead_count' => 1,
            'staff_attribution_total' => 1,
            'team_attribution_total' => 1,
            'has_multi_attribution' => false,
        ],
    ],
    'product_data' => ['order_prod' => [], 'oper_prod' => [], 'order_prod_category' => [], 'oper_prod_category' => []],
    'total_inquiry_stats' => [],
    'total_inquiry_stats_summary' => [
        'unique_lead_count' => 1,
        'port_attribution_total' => 1,
        'has_multi_port' => false,
    ],
]);

foreach ($relatedTemplates as $rel) {
    $abs = $root . '/' . str_replace('/', DIRECTORY_SEPARATOR, $rel);
    if (!is_file($abs)) {
        recordFail('COMPILE', "COMPILE-FILE {$rel}", 'file missing');
        continue;
    }
    [$ok, $html, $err] = fetchTemplate($view, $abs, $compileVars);
    assertTrue('COMPILE', $ok, "COMPILE-FETCH {$rel}", $ok ? ('len=' . strlen($html)) : $err);
    $caches = findCompiledCaches($tempPath, str_replace('/', DIRECTORY_SEPARATOR, $abs));
    if (!$caches) {
        $caches = findCompiledCaches($tempPath, $abs);
    }
    assertTrue('COMPILE', count($caches) > 0, "COMPILE-CACHE {$rel}", 'count=' . count($caches));
    foreach ($caches as $cacheFile) {
        [$lintCode, $lintOut] = phpLint($cacheFile);
        assertTrue('COMPILE', $lintCode === 0, 'COMPILE-LINT ' . basename($cacheFile), $lintOut);
        $compiled = (string)file_get_contents($cacheFile);
        assertTrue('COMPILE', strpos($compiled, "|array_column='") === false, 'COMPILE-NO-RAW-PIPE ' . basename($cacheFile));
        assertTrue('COMPILE', strpos($compiled, 'syntax error') === false, 'COMPILE-NO-SYNTAX-TEXT ' . basename($cacheFile));
    }
}

switchUser(1);
$opLite = makeController();
$livePanel = [];
$liveErr = '';
try {
    $livePanel = callPrivate($opLite, 'getPanelData', [['keyword' => ['timebucket' => 'today']]]);
} catch (\Throwable $e) {
    $liveErr = $e->getMessage();
}
assertTrue('PANEL', is_array($livePanel) && isset($livePanel['yy_data']['summary']['unique_lead_count']), 'PANEL-01: 超管 getPanelData 返回 unique_lead_count', $liveErr);
$liveUnique = (int)($livePanel['yy_data']['summary']['unique_lead_count'] ?? -1);
$liveStaffAttr = (int)($livePanel['yy_data']['summary']['staff_attribution_total'] ?? -1);
$livePortUnique = (int)($livePanel['total_inquiry_stats_summary']['unique_lead_count'] ?? -1);
$livePortAttr = (int)($livePanel['total_inquiry_stats_summary']['port_attribution_total'] ?? -1);
assertTrue('PANEL', $liveUnique >= 0, 'PANEL-02: 超管人员唯一询盘数为非负整数', (string)$liveUnique);
assertTrue('PANEL', $livePortUnique >= 0, 'PANEL-03: 超管总询盘唯一询盘数为非负整数', (string)$livePortUnique);

$mainAbs = $root . '/application/admin/view/operator/main_content.html';

[$okLive, $htmlLive, $errLive] = fetchTemplate($view, $mainAbs, baseRenderVars($livePanel));
assertTrue('RENDER', $okLive, 'RENDER-01: 使用真实 getPanelData 渲染 main_content', $errLive);
$liveDisplays = extractUniqueLeadDisplays($htmlLive);
assertSameVal('RENDER', 3, count($liveDisplays), 'RENDER-02: 控制面板出现 3 处唯一询盘数展示');
if (count($liveDisplays) === 3) {
    assertSameVal('RENDER', (string)$liveUnique, (string)$liveDisplays[0], 'RENDER-03: 人员汇总展示后端 unique_lead_count');
    assertSameVal('RENDER', (string)$liveUnique, (string)$liveDisplays[1], 'RENDER-04: 团队汇总展示后端 unique_lead_count');
    assertSameVal('RENDER', (string)$livePortUnique, (string)$liveDisplays[2], 'RENDER-05: 总询盘统计展示后端 unique_lead_count');
}

$zeroData = $livePanel;
$zeroData['yy_data']['summary']['unique_lead_count'] = 0;
$zeroData['yy_data']['summary']['staff_attribution_total'] = 9;
$zeroData['yy_data']['summary']['team_attribution_total'] = 8;
$zeroData['yy_data']['summary']['has_multi_attribution'] = true;
$zeroData['yy_data']['list'] = [['username' => '测', 'channel' => 'C端', 'yy_num' => 9]];
$zeroData['yy_data']['total'] = [['team_name' => '测队', 'yy_num' => 8]];
$zeroData['total_inquiry_stats_summary']['unique_lead_count'] = 0;
$zeroData['total_inquiry_stats_summary']['port_attribution_total'] = 7;
$zeroData['total_inquiry_stats_summary']['has_multi_port'] = true;
$zeroData['total_inquiry_stats'] = [['channel_name' => 'C端', 'port_name' => 'P1', 'count' => 7]];
[$okZero, $htmlZero, $errZero] = fetchTemplate($view, $mainAbs, baseRenderVars($zeroData));
assertTrue('RENDER', $okZero, 'RENDER-06: unique_lead_count=0 时可渲染', $errZero);
$zeroDisplays = extractUniqueLeadDisplays($htmlZero);
assertSameVal('RENDER', ['0', '0', '0'], $zeroDisplays, 'RENDER-07: unique_lead_count=0 时三处均展示 0，不回退到归属次数累加');

$missingData = $livePanel;
unset($missingData['yy_data']['summary']);
unset($missingData['total_inquiry_stats_summary']);
$missingData['yy_data']['list'] = [['username' => '测', 'channel' => 'C端', 'yy_num' => 11]];
$missingData['yy_data']['total'] = [['team_name' => '测队', 'yy_num' => 11]];
$missingData['total_inquiry_stats'] = [['channel_name' => 'C端', 'port_name' => 'P1', 'count' => 11]];
[$okMiss, $htmlMiss, $errMiss] = fetchTemplate($view, $mainAbs, baseRenderVars($missingData));
assertTrue('RENDER', $okMiss, 'RENDER-08: summary 缺失时可渲染', $errMiss);
$missDisplays = extractUniqueLeadDisplays($htmlMiss);
assertSameVal('RENDER', ['0', '0', '0'], $missDisplays, 'RENDER-09: summary 缺失时展示 0，不把归属次数累加当作唯一询盘数');

$emptyData = $livePanel;
$emptyData['yy_data']['list'] = [];
$emptyData['yy_data']['total'] = [];
$emptyData['yy_data']['summary'] = [
    'unique_lead_count' => 0,
    'staff_attribution_total' => 0,
    'team_attribution_total' => 0,
    'has_multi_attribution' => false,
];
$emptyData['total_inquiry_stats'] = [];
$emptyData['total_inquiry_stats_summary'] = [
    'unique_lead_count' => 0,
    'port_attribution_total' => 0,
    'has_multi_port' => false,
];
[$okEmpty, $htmlEmpty, $errEmpty] = fetchTemplate($view, $mainAbs, baseRenderVars($emptyData));
assertTrue('RENDER', $okEmpty, 'RENDER-10: 人员/团队/总询盘统计为空时可渲染', $errEmpty);
assertSameVal('RENDER', ['0', '0', '0'], extractUniqueLeadDisplays($htmlEmpty), 'RENDER-11: 空统计数据唯一询盘数展示 0');
assertTrue('RENDER', strpos($htmlEmpty, '暂无数据') !== false, 'RENDER-12: 空总询盘统计保留暂无数据提示');

$multiData = $livePanel;
$multiData['yy_data']['summary']['unique_lead_count'] = 4;
$multiData['yy_data']['summary']['staff_attribution_total'] = 7;
$multiData['yy_data']['summary']['team_attribution_total'] = 6;
$multiData['yy_data']['summary']['has_multi_attribution'] = true;
$multiData['total_inquiry_stats_summary']['unique_lead_count'] = 4;
$multiData['total_inquiry_stats_summary']['port_attribution_total'] = 9;
$multiData['total_inquiry_stats_summary']['has_multi_port'] = true;
[$okMulti, $htmlMulti, $errMulti] = fetchTemplate($view, $mainAbs, baseRenderVars($multiData));
assertTrue('RENDER', $okMulti, 'RENDER-13: 多端口归属次数大于唯一询盘数时可渲染', $errMulti);
assertSameVal('RENDER', ['4', '4', '4'], extractUniqueLeadDisplays($htmlMulti), 'RENDER-14: 多端口场景唯一询盘数仍取 unique_lead_count=4');
assertTrue('RENDER', strpos($htmlMulti, '归属次数：7') !== false, 'RENDER-15: 人员归属次数仍单独展示');
assertTrue('RENDER', strpos($htmlMulti, '团队归属次数：6') !== false, 'RENDER-16: 团队归属次数仍单独展示');
assertTrue('RENDER', strpos($htmlMulti, '端口归属次数：9') !== false, 'RENDER-17: 端口归属次数仍单独展示');

$positiveData = $livePanel;
$positiveData['yy_data']['summary']['unique_lead_count'] = 12;
$positiveData['total_inquiry_stats_summary']['unique_lead_count'] = 12;
[$okPos, $htmlPos, $errPos] = fetchTemplate($view, $mainAbs, baseRenderVars($positiveData));
assertTrue('RENDER', $okPos, 'RENDER-18: unique_lead_count 为正整数时可渲染', $errPos);
assertSameVal('RENDER', ['12', '12', '12'], extractUniqueLeadDisplays($htmlPos), 'RENDER-19: 正整数唯一询盘数按后端值展示');

$opMainAbs = $root . '/application/admin/view/operator/op_main.html';
$opMainVars = baseRenderVars($livePanel);
[$okOpMain, $htmlOpMain, $errOpMain] = fetchTemplate($view, $opMainAbs, $opMainVars);
assertTrue('RENDER', $okOpMain, 'RENDER-20: 真实编译并渲染 op_main（含 main_content）', $errOpMain);
assertTrue('RENDER', strpos($htmlOpMain, '唯一询盘数：') !== false, 'RENDER-21: op_main 输出包含唯一询盘数');
assertTrue('RENDER', strpos($htmlOpMain, 'syntax error') === false && strpos($htmlOpMain, 'ThrowableError') === false, 'RENDER-22: op_main 输出不含模板编译错误页');

$mainHtml = '';
$mainErr = '';
try {
    $request->setModule('admin');
    $request->setController('Operator');
    $request->setAction('main');
    $app->setModulePath($root . '/application/admin/');
    $view->init(array_merge((array)config('template.'), [
        'view_path' => $viewPath,
    ]));
    $ctrl = new Operator();
    $mainHtml = (string)$ctrl->main();
} catch (\Throwable $e) {
    $mainErr = get_class($e) . ': ' . $e->getMessage() . ' @ ' . $e->getFile() . ':' . $e->getLine();
}
assertTrue('PANEL', $mainHtml !== '' && $mainErr === '', 'PANEL-04: Operator::main() 成功返回 HTML', $mainErr);
assertTrue('PANEL', strpos($mainHtml, '唯一询盘数：') !== false, 'PANEL-05: Operator::main() 输出包含唯一询盘数');
assertTrue('PANEL', strpos($mainHtml, 'syntax error, unexpected') === false, 'PANEL-06: Operator::main() 输出不含模板语法错误');
assertTrue('PANEL', strpos($mainHtml, '运营询盘汇总') !== false, 'PANEL-07: Operator::main() 输出包含运营询盘汇总');
$mainDisplays = extractUniqueLeadDisplays($mainHtml);
assertSameVal('PANEL', 3, count($mainDisplays), 'PANEL-08: Operator::main() 输出 3 处唯一询盘数');
if (count($mainDisplays) === 3) {
    assertSameVal('PANEL', (string)$liveUnique, (string)$mainDisplays[0], 'PANEL-09: Operator::main() 人员唯一询盘数与 getPanelData 一致');
    assertSameVal('PANEL', (string)$livePortUnique, (string)$mainDisplays[2], 'PANEL-10: Operator::main() 总询盘唯一询盘数与 getPanelData 一致');
}

$oldBroken = $tempPath . '7321c364e06f1c08948ccbb3f8e97c6e.php';
if (is_file($oldBroken)) {
    [$oldCode, $oldOut] = phpLint($oldBroken);
    echo "[INFO] leftover old cache php -l exit={$oldCode}" . PHP_EOL;
}

echo "\n=====================================================================\n";
$totalPass = 0;
$totalFail = 0;
$totalSkip = 0;
foreach ($stats as $group => $row) {
    $totalPass += $row['pass'];
    $totalFail += $row['fail'];
    $totalSkip += $row['skip'];
    printf("  %-10s PASS=%-4d FAIL=%-4d SKIP=%-4d\n", $group, $row['pass'], $row['fail'], $row['skip']);
}
echo "---------------------------------------------------------------------\n";
echo "TOTAL: PASS={$totalPass}, FAIL={$totalFail}, SKIP={$totalSkip}\n";
echo "=====================================================================\n";

if ($totalFail > 0) {
    echo "FAILURES:\n";
    foreach ($failures as $f) {
        echo "  - {$f}\n";
    }
    exit(1);
}
exit(0);
