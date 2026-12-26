<?php
/**
 * 供应链分析产品排行「单数」专项测试。
 *
 * 覆盖：
 * - 直接调用生产方法 SupplyChainService::aggregateRowsByProductName()
 * - 同单同产品多明细只计 1 单；一单多产品分别计 1
 * - 名称 trim、空结果、异常缺失订单 ID、分页前统计
 * - 单数排序升/降序、默认销量降序、供应商行传入 order_count 回退销量
 * - 当前库只读对照 COUNT(DISTINCT o.id)
 * - 产品排行 Spreadsheet 六列结构（不走 HTTP 导出）
 *
 * 数据安全保障：只读业务库，不写测试样本，不执行 DDL。
 */

declare(strict_types=1);

namespace think;

$_SERVER['SCRIPT_FILENAME'] = dirname(__DIR__) . '/public/index.php';
$_SERVER['SCRIPT_NAME'] = '/index.php';
$_SERVER['REQUEST_METHOD'] = 'GET';
$_SERVER['REQUEST_URI'] = '/';

require dirname(__DIR__) . '/thinkphp/base.php';

$app = Container::get('app');
$app->path(dirname(__DIR__) . '/application/');
$app->initialize();
Container::get('request')->module('admin');
\think\facade\Session::init();

use app\admin\controller\SupplyChain;
use app\admin\service\SupplyChainService;
use think\Db;

$stats = ['pass' => 0, 'fail' => 0];
$failures = [];

function recordPass(string $label, string $detail = ''): void
{
    global $stats;
    $stats['pass']++;
    echo '[PASS] ' . $label . ($detail !== '' ? ' (' . $detail . ')' : '') . PHP_EOL;
}

function recordFail(string $label, string $detail = ''): void
{
    global $stats, $failures;
    $stats['fail']++;
    $msg = '[FAIL] ' . $label . ($detail !== '' ? ' :: ' . $detail : '');
    $failures[] = $msg;
    echo $msg . PHP_EOL;
}

function assertTrue(bool $cond, string $label, string $detail = ''): void
{
    if ($cond) {
        recordPass($label, $detail);
    } else {
        recordFail($label, $detail !== '' ? $detail : 'expected true');
    }
}

function assertSameVal($expected, $actual, string $label): void
{
    if ($expected === $actual) {
        $shown = is_scalar($actual) ? (string)$actual : json_encode($actual, JSON_UNESCAPED_UNICODE);
        recordPass($label, $shown);
    } else {
        recordFail(
            $label,
            'expected=' . json_encode($expected, JSON_UNESCAPED_UNICODE)
            . ' actual=' . json_encode($actual, JSON_UNESCAPED_UNICODE)
        );
    }
}

function invokePrivate($obj, string $method, array $args = [])
{
    $ref = new \ReflectionMethod($obj, $method);
    $ref->setAccessible(true);
    return $ref->invokeArgs($obj, $args);
}

function indexByName(array $list): array
{
    $map = [];
    foreach ($list as $item) {
        $map[(string)($item['product_name'] ?? '')] = $item;
    }
    return $map;
}

$svc = new SupplyChainService();

echo "PHP " . PHP_VERSION . PHP_EOL;

assertTrue(PHP_VERSION_ID >= 70400 && PHP_VERSION_ID < 80000, 'PHP 7.4 runtime');

// ------------------------------------------------------------
// 内存样本：直接调用生产聚合方法
// ------------------------------------------------------------
$sampleRows = [
    [
        'item_id' => 1,
        'order_id' => 101,
        'o_id' => 101,
        'product_name' => '产品 X',
        'qty' => 20,
        'total_price' => 200,
        'purchase_price' => 80,
        'allocated_profit' => 10,
    ],
    [
        'item_id' => 2,
        'order_id' => 101,
        'o_id' => 101,
        'product_name' => '产品 X',
        'qty' => 5,
        'total_price' => 50,
        'purchase_price' => 20,
        'allocated_profit' => 3,
    ],
    [
        'item_id' => 3,
        'order_id' => 102,
        'o_id' => 102,
        'product_name' => '产品 X',
        'qty' => 15,
        'total_price' => 150,
        'purchase_price' => 60,
        'allocated_profit' => 7,
    ],
    [
        'item_id' => 4,
        'order_id' => 101,
        'o_id' => 101,
        'product_name' => '产品 Y',
        'qty' => 2,
        'total_price' => 20,
        'purchase_price' => 8,
        'allocated_profit' => 2,
    ],
];

$agg = invokePrivate($svc, 'aggregateRowsByProductName', [$sampleRows]);
$map = indexByName($agg);

assertSameVal(2, count($agg), 'memory sample group count');
assertTrue(isset($map['产品 X'], $map['产品 Y']), 'memory sample product keys');
assertSameVal(2, $map['产品 X']['order_count'] ?? null, 'product X order_count');
assertSameVal(40.0, (float)($map['产品 X']['qty'] ?? -1), 'product X qty');
assertSameVal(1, $map['产品 Y']['order_count'] ?? null, 'product Y order_count');
assertSameVal(2.0, (float)($map['产品 Y']['qty'] ?? -1), 'product Y qty');
assertTrue(is_int($map['产品 X']['order_count']), 'order_count is int');
assertTrue(!array_key_exists('order_ids', $map['产品 X']), 'dedupe set not returned');
assertSameVal(
    ['product_name', 'qty', 'total_price', 'purchase_price', 'profit', 'order_count'],
    array_keys($map['产品 X']),
    'aggregated keys stay internal-safe'
);

$trimRows = [
    [
        'item_id' => 11,
        'order_id' => 201,
        'product_name' => '  扫雪机  ',
        'qty' => 1,
        'total_price' => 10,
        'purchase_price' => 4,
        'allocated_profit' => 1,
    ],
    [
        'item_id' => 12,
        'order_id' => 202,
        'product_name' => '扫雪机',
        'qty' => 2,
        'total_price' => 20,
        'purchase_price' => 8,
        'allocated_profit' => 2,
    ],
    [
        'item_id' => 13,
        'order_id' => 203,
        'product_name' => '   ',
        'qty' => 3,
        'total_price' => 30,
        'purchase_price' => 9,
        'allocated_profit' => 3,
    ],
];
$trimAgg = indexByName(invokePrivate($svc, 'aggregateRowsByProductName', [$trimRows]));
assertSameVal(2, count($trimAgg), 'trim/empty group count');
assertSameVal(2, $trimAgg['扫雪机']['order_count'] ?? null, 'trim names share order_count');
assertSameVal(3.0, (float)($trimAgg['扫雪机']['qty'] ?? -1), 'trim names qty sum');
assertSameVal(1, $trimAgg['未分类产品']['order_count'] ?? null, 'empty name unclassified order_count');

$emptyAgg = invokePrivate($svc, 'aggregateRowsByProductName', [[]]);
assertSameVal([], $emptyAgg, 'empty rows aggregate to empty list');
$emptyAgg2 = invokePrivate($svc, 'aggregateRowsByProductName', [[]]);
assertSameVal([], invokePrivate($svc, 'aggregateRowsByProductName', [[]]), 'empty aggregate stable');
unset($emptyAgg2);

$missingIdRows = [
    [
        'item_id' => 31,
        'order_id' => 0,
        'o_id' => 0,
        'product_name' => '异常产品',
        'qty' => 1,
        'total_price' => 1,
        'purchase_price' => 1,
        'allocated_profit' => 0,
    ],
    [
        'item_id' => 32,
        'order_id' => 0,
        'o_id' => 0,
        'product_name' => '异常产品',
        'qty' => 1,
        'total_price' => 1,
        'purchase_price' => 1,
        'allocated_profit' => 0,
    ],
];
$missingAgg = indexByName(invokePrivate($svc, 'aggregateRowsByProductName', [$missingIdRows]));
assertSameVal(2, $missingAgg['异常产品']['order_count'] ?? null, 'missing order id not merged into fake 1');

$qtyZeroRows = [
    [
        'item_id' => 41,
        'order_id' => 401,
        'product_name' => '零数量产品',
        'qty' => 0,
        'total_price' => 0,
        'purchase_price' => 0,
        'allocated_profit' => 0,
    ],
];
$qtyZeroAgg = indexByName(invokePrivate($svc, 'aggregateRowsByProductName', [$qtyZeroRows]));
assertSameVal(1, $qtyZeroAgg['零数量产品']['order_count'] ?? null, 'qty=0 still counts order');
assertSameVal(0.0, (float)($qtyZeroAgg['零数量产品']['qty'] ?? -1), 'qty=0 remains 0');

// 分页前统计：先聚合完整样本，再分页
$paged = invokePrivate($svc, 'sortAndPaginate', [
    $agg,
    ['sort_field' => 'qty', 'sort_order' => 'desc', 'page' => 1, 'limit' => 1],
]);
assertSameVal(2, $paged['total'] ?? null, 'pagination total is full group count');
assertSameVal(1, count($paged['list'] ?? []), 'pagination page size');
assertSameVal(2, $paged['list'][0]['order_count'] ?? null, 'paged first row keeps full-filter order_count');
assertSameVal('产品 X', $paged['list'][0]['product_name'] ?? null, 'default qty desc first is product X');

$sortedAsc = invokePrivate($svc, 'sortAndPaginate', [
    $agg,
    ['sort_field' => 'order_count', 'sort_order' => 'asc', 'page' => 1, 'limit' => 0],
]);
assertSameVal('产品 Y', $sortedAsc['list'][0]['product_name'] ?? null, 'order_count asc first is Y');
assertSameVal('产品 X', $sortedAsc['list'][1]['product_name'] ?? null, 'order_count asc second is X');

$sortedDesc = invokePrivate($svc, 'sortAndPaginate', [
    $agg,
    ['sort_field' => 'order_count', 'sort_order' => 'desc', 'page' => 1, 'limit' => 0],
]);
assertSameVal('产品 X', $sortedDesc['list'][0]['product_name'] ?? null, 'order_count desc first is X');

$invalidSort = invokePrivate($svc, 'sortAndPaginate', [
    $agg,
    ['sort_field' => 'not_a_field', 'sort_order' => 'desc', 'page' => 1, 'limit' => 0],
]);
assertSameVal('产品 X', $invalidSort['list'][0]['product_name'] ?? null, 'invalid sort falls back to qty desc');

$supplierLike = [
    ['supplier_id' => 's1', 'supplier_name' => 'S1', 'qty' => 9, 'product_count' => 2, 'total_price' => 1, 'purchase_price' => 1, 'profit' => 1],
    ['supplier_id' => 's2', 'supplier_name' => 'S2', 'qty' => 3, 'product_count' => 5, 'total_price' => 1, 'purchase_price' => 1, 'profit' => 1],
];
$supplierFallback = invokePrivate($svc, 'sortAndPaginate', [
    $supplierLike,
    ['sort_field' => 'order_count', 'sort_order' => 'desc', 'page' => 1, 'limit' => 0],
]);
assertSameVal('s1', $supplierFallback['list'][0]['supplier_id'] ?? null, 'supplier rows order_count sort falls back to qty');

assertTrue(in_array('order_count', SupplyChainService::SORT_FIELD_WHITELIST, true), 'whitelist contains order_count');
assertSameVal('qty', SupplyChainService::DEFAULT_SORT_FIELD, 'default sort remains qty');

// ------------------------------------------------------------
// 当前库只读：getProductRank vs COUNT(DISTINCT o.id)
// ------------------------------------------------------------
Db::execute('SET SESSION TRANSACTION READ ONLY');

$yearRank = $svc->getProductRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 0,
    'sort_field' => 'qty',
    'sort_order' => 'desc',
]);
assertTrue(!isset($yearRank['summary']['order_count']), 'summary has no order_count total');
assertSameVal(
    ['product_count', 'qty', 'total_price', 'purchase_price', 'profit'],
    array_keys($yearRank['summary']),
    'summary keys unchanged'
);

$sqlRows = Db::query(
    "SELECT TRIM(oi.product_name) AS pname,
            COUNT(DISTINCT o.id) AS order_count,
            SUM(IFNULL(oi.qty,0)) AS qty_sum
     FROM crm_order_item oi
     INNER JOIN crm_client_order o ON oi.order_id = o.id
     WHERE o.check_status = 2
       AND o.is_deleted = 0
       AND o.order_time >= ?
       AND o.order_time <= ?
     GROUP BY TRIM(oi.product_name)",
    [date('Y-01-01 00:00:00'), date('Y-12-31 23:59:59')]
);
$sqlMap = [];
foreach ($sqlRows as $row) {
    $name = (string)($row['pname'] ?? '');
    if ($name === '') {
        $name = SupplyChainService::UNCLASSIFIED_PRODUCT_NAME;
    }
    $sqlMap[$name] = [
        'order_count' => (int)$row['order_count'],
        'qty' => (float)$row['qty_sum'],
    ];
}

assertSameVal(count($sqlMap), count($yearRank['list']), 'year rank row count matches SQL groups');
$mismatch = 0;
foreach ($yearRank['list'] as $item) {
    $name = (string)$item['product_name'];
    $sql = $sqlMap[$name] ?? null;
    if ($sql === null) {
        $mismatch++;
        recordFail('year rank product missing in SQL', $name);
        continue;
    }
    if ((int)$item['order_count'] !== $sql['order_count'] || (float)$item['qty'] !== $sql['qty']) {
        $mismatch++;
        recordFail(
            'year rank vs SQL ' . $name,
            'rank_oc=' . $item['order_count'] . ' sql_oc=' . $sql['order_count']
            . ' rank_qty=' . $item['qty'] . ' sql_qty=' . $sql['qty']
        );
    }
}
if ($mismatch === 0) {
    recordPass('year rank order_count/qty match COUNT(DISTINCT o.id)', 'groups=' . count($sqlMap));
}

$monthRank = $svc->getProductRank([
    'timebucket' => 'month',
    'page' => 1,
    'limit' => 0,
]);
$monthSql = Db::query(
    "SELECT TRIM(oi.product_name) AS pname, COUNT(DISTINCT o.id) AS order_count
     FROM crm_order_item oi
     INNER JOIN crm_client_order o ON oi.order_id = o.id
     WHERE o.check_status = 2 AND o.is_deleted = 0
       AND o.order_time >= ? AND o.order_time <= ?
     GROUP BY TRIM(oi.product_name)",
    [date('Y-m-01 00:00:00'), date('Y-m-t 23:59:59')]
);
$monthSqlMap = [];
foreach ($monthSql as $row) {
    $monthSqlMap[(string)$row['pname']] = (int)$row['order_count'];
}
$monthOk = count($monthRank['list']) === count($monthSqlMap);
foreach ($monthRank['list'] as $item) {
    if (($monthSqlMap[$item['product_name']] ?? null) !== (int)$item['order_count']) {
        $monthOk = false;
    }
}
assertTrue($monthOk, 'month rank order_count matches SQL');

$deletedHit = Db::query(
    "SELECT COUNT(*) AS c
     FROM crm_order_item oi
     INNER JOIN crm_client_order o ON oi.order_id = o.id
     WHERE o.id = 239 AND o.check_status = 2 AND o.is_deleted = 0"
);
assertSameVal(0, (int)($deletedHit[0]['c'] ?? -1), 'soft-deleted order 239 excluded by is_deleted=0');

$itemDeleteCols = Db::query(
    "SELECT COUNT(*) AS c FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crm_order_item'
       AND COLUMN_NAME IN ('is_deleted','deleted','delete_time')"
);
assertSameVal(0, (int)($itemDeleteCols[0]['c'] ?? -1), 'crm_order_item has no soft-delete column');

$dupValid = Db::query(
    "SELECT oi.order_id, TRIM(oi.product_name) AS pname, COUNT(*) AS line_cnt
     FROM crm_order_item oi
     INNER JOIN crm_client_order o ON oi.order_id = o.id
     WHERE o.check_status = 2 AND o.is_deleted = 0
     GROUP BY oi.order_id, TRIM(oi.product_name)
     HAVING COUNT(*) > 1"
);
assertSameVal(0, count($dupValid), 'live DB still has no valid same-order same-product multi lines');

$yearOcAsc = $svc->getProductRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 0,
    'sort_field' => 'order_count',
    'sort_order' => 'asc',
]);
$yearOcDesc = $svc->getProductRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 0,
    'sort_field' => 'order_count',
    'sort_order' => 'desc',
]);
$ascCounts = array_map(static function ($row) {
    return (int)$row['order_count'];
}, $yearOcAsc['list']);
$descCounts = array_map(static function ($row) {
    return (int)$row['order_count'];
}, $yearOcDesc['list']);
$ascSorted = $ascCounts;
sort($ascSorted, SORT_NUMERIC);
$descSorted = $descCounts;
rsort($descSorted, SORT_NUMERIC);
assertSameVal($ascSorted, $ascCounts, 'year order_count asc is non-decreasing');
assertSameVal($descSorted, $descCounts, 'year order_count desc is non-increasing');

$defaultYear = $svc->getProductRank(['timebucket' => 'year', 'page' => 1, 'limit' => 0]);
$qtyList = array_map(static function ($row) {
    return (float)$row['qty'];
}, $defaultYear['list']);
$qtySorted = $qtyList;
rsort($qtySorted, SORT_NUMERIC);
assertSameVal($qtySorted, $qtyList, 'default year sort remains qty desc');

$page1 = $svc->getProductRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 1,
    'sort_field' => 'qty',
    'sort_order' => 'desc',
]);
assertTrue(count($page1['list']) === 1, 'page limit 1 returns one row');
$fullFirst = $defaultYear['list'][0] ?? [];
assertSameVal($fullFirst['product_name'] ?? null, $page1['list'][0]['product_name'] ?? null, 'paged first product matches full rank');
assertSameVal((int)($fullFirst['order_count'] ?? -1), (int)($page1['list'][0]['order_count'] ?? -2), 'paged order_count equals full-filter count');
assertSameVal($defaultYear['summary'], $page1['summary'], 'summary unchanged by pagination');

$supplierRank = $svc->getSupplierRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 0,
    'sort_field' => 'order_count',
    'sort_order' => 'desc',
]);
$supplierDefault = $svc->getSupplierRank([
    'timebucket' => 'year',
    'page' => 1,
    'limit' => 0,
    'sort_field' => 'qty',
    'sort_order' => 'desc',
]);
$supplierIdsA = array_map(static function ($row) {
    return (string)($row['supplier_id'] ?? '');
}, $supplierRank['list']);
$supplierIdsB = array_map(static function ($row) {
    return (string)($row['supplier_id'] ?? '');
}, $supplierDefault['list']);
assertSameVal($supplierIdsB, $supplierIdsA, 'supplier rank order_count sort falls back to qty desc');
if (!empty($supplierDefault['list'][0])) {
    assertTrue(!array_key_exists('order_count', $supplierDefault['list'][0]), 'supplier rank rows have no order_count');
}

// 供应商下钻可多返回 order_count
$anySupplierId = '';
if (!empty($supplierDefault['list'][0]['supplier_id'])) {
    $anySupplierId = (string)$supplierDefault['list'][0]['supplier_id'];
}
if ($anySupplierId !== '') {
    $drill = $svc->getProductBreakdownBySupplier($anySupplierId, [
        'timebucket' => 'year',
        'page' => 1,
        'limit' => 0,
    ]);
    if (!empty($drill['list'][0])) {
        assertTrue(array_key_exists('order_count', $drill['list'][0]), 'supplier product drill-down may return order_count');
        assertTrue(is_int($drill['list'][0]['order_count']), 'drill-down order_count is int');
    } else {
        recordPass('supplier product drill-down empty for sampled supplier');
    }
}

$keywordEmpty = $svc->getProductRank([
    'timebucket' => 'year',
    'keyword' => '__no_such_product_zzzz__',
    'page' => 1,
    'limit' => 0,
]);
assertSameVal([], $keywordEmpty['list'], 'empty keyword result list');
assertSameVal(0, $keywordEmpty['total'], 'empty keyword result total');

// ------------------------------------------------------------
// Spreadsheet 六列（反射调用生产构建方法，不走下载接口）
// ------------------------------------------------------------
$ctrlRef = new \ReflectionClass(SupplyChain::class);
$ctrl = $ctrlRef->newInstanceWithoutConstructor();
$spreadsheet = invokePrivate($ctrl, 'buildProductRankSpreadsheet', [$yearRank['list']]);
$sheet = $spreadsheet->getActiveSheet();
$headers = [];
for ($col = 1; $col <= 6; $col++) {
    $headers[] = (string)$sheet->getCellByColumnAndRow($col, 1)->getValue();
}
assertSameVal(['排名', '产品名称', '单数', '销量', '销售额', '利润'], $headers, 'xlsx headers');
assertSameVal('', (string)$sheet->getCellByColumnAndRow(7, 1)->getValue(), 'xlsx has no 7th header');

$first = $yearRank['list'][0];
assertSameVal(1, (int)$sheet->getCell('A2')->getValue(), 'xlsx rank starts at 1');
assertSameVal((string)$first['product_name'], (string)$sheet->getCell('B2')->getValue(), 'xlsx product name');
assertSameVal(\PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING, $sheet->getCell('B2')->getDataType(), 'xlsx product name is string');
assertSameVal(\PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC, $sheet->getCell('C2')->getDataType(), 'xlsx order_count numeric');
assertSameVal((int)$first['order_count'], (int)$sheet->getCell('C2')->getValue(), 'xlsx order_count value');
assertSameVal((float)$first['qty'], (float)$sheet->getCell('D2')->getValue(), 'xlsx qty value');
assertSameVal('#,##0', $sheet->getStyle('C2')->getNumberFormat()->getFormatCode(), 'xlsx order_count integer format');
assertSameVal('#,##0.####', $sheet->getStyle('D2')->getNumberFormat()->getFormatCode(), 'xlsx qty format kept');
assertSameVal('#,##0.00', $sheet->getStyle('E2')->getNumberFormat()->getFormatCode(), 'xlsx sales format kept');
assertSameVal('#,##0.00', $sheet->getStyle('F2')->getNumberFormat()->getFormatCode(), 'xlsx profit format kept');

$autoFilter = $sheet->getAutoFilter()->getRange();
$expectedLast = max(2, count($yearRank['list']) + 1);
assertSameVal('A1:F' . $expectedLast, $autoFilter, 'xlsx autofilter A:F');
assertSameVal(count($yearRank['list']) + 1, (int)$sheet->getHighestRow(), 'xlsx exports full filtered list');

$zeroSheet = invokePrivate($ctrl, 'buildProductRankSpreadsheet', [[
    'product_name' => '零值产品',
    'order_count' => 0,
    'qty' => 0,
    'total_price' => 0,
    'profit' => 0,
]]);
$zeroActive = $zeroSheet->getActiveSheet();
assertSameVal(0, (int)$zeroActive->getCell('C2')->getValue(), 'xlsx zero order_count written as 0');
$zeroSheet->disconnectWorksheets();
unset($zeroSheet);

$spreadsheet->disconnectWorksheets();
unset($spreadsheet);

$supplierSheet = invokePrivate($ctrl, 'buildSupplierRankSpreadsheet', [[
    'supplier_name' => 'S',
    'product_count' => 1,
    'qty' => 1,
    'total_price' => 1,
    'profit' => 1,
]]);
$sHeaders = [];
for ($col = 1; $col <= 6; $col++) {
    $sHeaders[] = (string)$supplierSheet->getActiveSheet()->getCellByColumnAndRow($col, 1)->getValue();
}
assertSameVal(['排名', '供应商名称', '产品数', '销量', '销售额', '利润'], $sHeaders, 'supplier xlsx columns unchanged');
$supplierSheet->disconnectWorksheets();
unset($supplierSheet);

echo PHP_EOL . 'PASS=' . $stats['pass'] . ' FAIL=' . $stats['fail'] . PHP_EOL;
if ($stats['fail'] > 0) {
    exit(1);
}
exit(0);
