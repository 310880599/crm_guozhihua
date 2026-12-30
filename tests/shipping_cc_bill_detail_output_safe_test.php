<?php
/**
 * M4-3 抄送详情 / 厂家清单详情 输出安全：ThinkPHP 模板编译与 PHP 语法检查。
 * 不连接业务库，不写 Redis，不改菜单配置。
 *
 * 运行：php tests/shipping_cc_bill_detail_output_safe_test.php
 */

error_reporting(E_ALL);
ini_set('display_errors', '1');

$root = dirname(__DIR__);
$tmpDir = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_cc_bill_xss_' . bin2hex(random_bytes(4));
foreach (['', 'session', 'cache', 'log', 'tpl', 'html'] as $sub) {
    $d = $tmpDir . DIRECTORY_SEPARATOR . $sub;
    if (!is_dir($d)) {
        mkdir($d, 0777, true);
    }
}

$_SERVER['SCRIPT_FILENAME'] = $root . '/public/index.php';
$_SERVER['SCRIPT_NAME'] = '/index.php';
$_SERVER['REQUEST_METHOD'] = 'GET';
$_SERVER['REQUEST_URI'] = '/admin/ship/ccDetail';
$_SERVER['HTTP_HOST'] = 'guoneizuixinone.hnyugong.com';
$_COOKIE['skin'] = '1';

define('APP_PATH', $root . '/application/');
require $root . '/thinkphp/base.php';

use think\Container;
use think\Db;

$app = Container::get('app');
$app->path(APP_PATH)->initialize();
$origDb = Db::getConfig();
$dbCfg = array_merge($origDb, [
    'hostname' => '127.0.0.1',
    'hostport' => '1',
    'database' => 'crm_ship_recycle_iso',
    'username' => 'iso',
    'password' => 'iso_test_only',
    'dsn' => '',
    'charset' => 'utf8mb4',
    'debug' => true,
]);
config('database', $dbCfg);
Db::init($dbCfg);
Container::get('cache')->init(['type' => 'File', 'path' => $tmpDir . '/cache/', 'prefix' => 'xss_'], true);
Container::get('log')->init(['type' => 'File', 'path' => $tmpDir . '/log/', 'level' => ['error', 'warning']]);
session_save_path($tmpDir . '/session');

$request = Container::get('request');
$request->setModule('admin');
$request->setController('Ship');
$request->setAction('ccDetail');
$app->setModulePath($root . '/application/admin/');

$view = Container::get('view');
$view->init(array_merge((array)config('template.'), [
    'view_path' => $root . '/application/admin/view/',
    'cache_path' => $tmpDir . '/tpl/',
]));

$pass = 0;
$fail = 0;
function ok($cond, $label, $detail = '')
{
    global $pass, $fail;
    if ($cond) {
        $pass++;
        echo "[PASS] {$label}" . ($detail !== '' ? " ({$detail})" : '') . PHP_EOL;
    } else {
        $fail++;
        echo "[FAIL] {$label}" . ($detail !== '' ? " :: {$detail}" : '') . PHP_EOL;
    }
}
function lint($file)
{
    $out = [];
    exec(escapeshellarg(PHP_BINARY) . ' -l ' . escapeshellarg($file) . ' 2>&1', $out, $code);
    return [$code, implode("\n", $out)];
}

$jsonFlags = JSON_UNESCAPED_UNICODE | JSON_HEX_TAG | JSON_HEX_APOS | JSON_HEX_QUOT | JSON_HEX_AMP;
$xss = '<b>测试文本</b>';
$event = '<img src="data:," onerror="window.__xssMarker=1">';
$special = '甲<乙>&丙"丁\'戊';

$ccPayload = [
    'apply' => [
        'id' => 88,
        'apply_no' => $xss,
        'customer_name' => '客户' . $special,
        'receiver_name' => '收货人' . $xss,
        'receiver_phone' => '138****0001',
        'receiver_address' => '地址' . $event,
        'status_text' => '已通过' . $special,
        'approval_round' => 2,
        'view_round' => 2,
        'is_frozen' => 0,
    ],
    'items' => [[
        'apply_line_no' => 1,
        'apply_product_name' => '产品' . $xss,
        'apply_spec_model' => '规格' . $special,
        'apply_qty' => 3,
        'factory_name' => '厂家' . $event,
        'apply_purchase_unit_price' => '10.00',
        'apply_purchase_amount' => '30.00',
        'apply_unit_price' => '20.00',
        'apply_sales_amount' => '60.00',
    ]],
    'bills' => [
        ['id' => 12, 'bill_no' => 'QD' . $xss, 'factory_name' => '清单厂家' . $special, 'bill_status_text' => '已生成未下发'],
        ['id' => '0', 'bill_no' => '无效零', 'factory_name' => '厂A', 'bill_status_text' => '已生成未下发'],
        ['id' => '1;alert(1)', 'bill_no' => '无效注入', 'factory_name' => '厂B', 'bill_status_text' => '已生成未下发'],
        ['id' => -3, 'bill_no' => '无效负', 'factory_name' => '厂C', 'bill_status_text' => '已生成未下发'],
    ],
    'my_cc_type_text' => '主管' . $special,
    'is_read' => 0,
    'can_mark_read' => 1,
    'can_view_purchase' => 1,
    'can_view_sales' => 1,
    'cc_notice' => '抄送记录仅表示系统内知会，不代表短信、微信或邮件已送达。打开本页不会自动标记已读。',
    'bill_status_notice' => '厂家清单已生成，未下发。本页不代表已接单或已实发。',
];

$ccNoPurchase = $ccPayload;
$ccNoPurchase['can_view_purchase'] = 0;
unset($ccNoPurchase['items'][0]['apply_purchase_unit_price'], $ccNoPurchase['items'][0]['apply_purchase_amount']);

$billPayload = [
    'id' => 12,
    'bill_no' => 'QD' . $xss,
    'apply_no' => 'FH' . $special,
    'approval_round' => 2,
    'factory_name' => '厂家' . $event,
    'bill_status_text' => '已生成未下发' . $special,
    'receiver_name' => '收货人' . $xss,
    'receiver_phone' => '139****0002',
    'receiver_address' => '清单地址' . $event,
    'purchase_amount_total' => '30.00',
    'bill_status_notice' => '已生成，未下发。本页不代表已接单或已实发。',
    'items' => [[
        'apply_line_no' => 1,
        'product_name' => '产品' . $xss,
        'spec_model' => '规格' . $special,
        'apply_qty' => 3,
        'purchase_unit_price' => '10.00',
        'purchase_amount' => '30.00',
    ]],
];
$billNoPurchase = $billPayload;
unset($billNoPurchase['purchase_amount_total'], $billNoPurchase['items'][0]['purchase_unit_price'], $billNoPurchase['items'][0]['purchase_amount']);

$normalCc = [
    'apply' => [
        'id' => 1,
        'apply_no' => 'FH2026001',
        'customer_name' => '郑州客户',
        'receiver_name' => '张三',
        'receiver_phone' => '',
        'receiver_address' => '',
        'status_text' => '已通过',
        'approval_round' => 1,
        'view_round' => 1,
        'is_frozen' => 1,
    ],
    'items' => [[
        'apply_line_no' => 1,
        'apply_product_name' => '液压泵',
        'apply_spec_model' => '',
        'apply_qty' => 2,
        'factory_name' => '豫工厂家',
    ]],
    'bills' => [],
    'my_cc_type_text' => '财务',
    'is_read' => 1,
    'can_mark_read' => 0,
    'can_view_purchase' => 0,
    'can_view_sales' => 0,
    'cc_notice' => '打开本页不会自动标记已读。',
    'bill_status_notice' => '厂家清单已生成，未下发。',
];

function renderNamed($view, $root, $name, array $vars)
{
    return (string)$view->fetch($root . '/application/admin/view/ship/' . $name . '.html', $vars);
}

$cases = [
    'cc_xss' => ['cc_detail', [
        'detailJson' => json_encode($ccPayload, $jsonFlags),
        'ccReadCsrfTokenJson' => json_encode('csrf-test', JSON_UNESCAPED_SLASHES),
        'ccReadUrlJson' => json_encode('/admin/ship/markCcRead', JSON_UNESCAPED_SLASHES),
    ]],
    'cc_nopurchase' => ['cc_detail', [
        'detailJson' => json_encode($ccNoPurchase, $jsonFlags),
        'ccReadCsrfTokenJson' => json_encode('csrf-test', JSON_UNESCAPED_SLASHES),
        'ccReadUrlJson' => json_encode('/admin/ship/markCcRead', JSON_UNESCAPED_SLASHES),
    ]],
    'cc_normal' => ['cc_detail', [
        'detailJson' => json_encode($normalCc, $jsonFlags),
        'ccReadCsrfTokenJson' => json_encode('', JSON_UNESCAPED_SLASHES),
        'ccReadUrlJson' => json_encode('', JSON_UNESCAPED_SLASHES),
    ]],
    'bill_xss' => ['factory_bill_detail', [
        'detailJson' => json_encode($billPayload, $jsonFlags),
    ]],
    'bill_nopurchase' => ['factory_bill_detail', [
        'detailJson' => json_encode($billNoPurchase, $jsonFlags),
    ]],
    'bill_null' => ['factory_bill_detail', [
        'detailJson' => 'null',
    ]],
];

$htmlDir = $tmpDir . DIRECTORY_SEPARATOR . 'html';
foreach ($cases as $key => $case) {
    $before = glob($tmpDir . '/tpl/*.php') ?: [];
    try {
        $html = renderNamed($view, $root, $case[0], $case[1]);
        ok(strlen($html) > 400, "编译渲染 {$key}");
        ok(strpos($html, '{$detailJson') === false, "模板变量已替换 {$key}");
        $inject = '<script>window.__xssMarker=0;window.__readPostCount=0;</script>';
        $html = preg_replace('/<body([^>]*)>/i', '<body$1>' . $inject, $html, 1);
        file_put_contents($htmlDir . DIRECTORY_SEPARATOR . $key . '.html', $html);
    } catch (Throwable $e) {
        ok(false, "编译渲染 {$key}", $e->getMessage());
        continue;
    }
    $new = glob($tmpDir . '/tpl/*.php') ?: [];
    ok(count($new) >= 1, "已有编译缓存 {$key}");
}

$caches = glob($tmpDir . '/tpl/*.php') ?: [];
ok(count($caches) >= 2, '抄送详情与厂家清单详情均生成编译缓存');
foreach ($caches as $cache) {
    [$code, $out] = lint($cache);
    ok($code === 0, '编译 PHP 语法 ' . basename($cache), $out);
}

file_put_contents($tmpDir . DIRECTORY_SEPARATOR . 'outdir.txt', $htmlDir);
echo "HTML_DIR={$htmlDir}" . PHP_EOL;
echo "TMP_DIR={$tmpDir}" . PHP_EOL;
echo "RESULT pass={$pass} fail={$fail}" . PHP_EOL;
exit($fail > 0 ? 1 : 0);
