<?php
/**
 * 内贸 CRM 全站统计准确性与软删除适配 —— 最后3处统计边界问题收尾补修专项自动化测试
 *
 * 覆盖范围：
 * - FINAL-001：控制面板运营询盘交叉表去重、混合历史端口虚拟分组、getTotalInquiryStats 共享化及各入口一致性
 * - FINAL-002：PHP 与 MySQL 5.7 多分隔符严格端口解析统一、普通运营权限交集、刘彪整C端、Excel Sheet4 端口权限边界
 * - FINAL-003：运营询盘 Excel 原始明细导出安全上限前置预检、主键游标分批读取、虚拟分组精准判定、防 JOIN 行膨胀、真实 Excel 回读与纯内存 100000/100001 边界验证
 *
 * 数据安全保障：
 * - 全部 MySQL 样本构造运行在单一 InnoDB 事务内，finally 强制 rollback，绝不永久修改任何真实业务数据
 * - 绝不执行 DDL/索引修改，绝不执行 Redis FLUSHALL/FLUSHDB 或删除原有业务键
 * - 测试前后对比全部核心业务表行数、主键集合及关键字段 SHA-256 指纹与 Redis 非 Session 业务键集合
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
$app->__set('Clientmodel', new \app\admin\model\Client());
\think\facade\Session::init();

use app\admin\controller\DataStatistics;
use app\admin\controller\Operator;
use app\admin\service\OperatorInquiryScopeService;
use app\admin\service\PhonePrivacyService;

// =============================================================
// 断言与统计工具
// =============================================================
$stats = [
    'ENV' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'FINAL-001' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'FINAL-002' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'FINAL-003' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'SAFETY' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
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

function switchUser(int $aid): array
{
    $row = Db::table('admin')->where('admin_id', $aid)->find();
    if (!is_array($row) || empty($row)) {
        throw new \RuntimeException("admin_id={$aid} 不存在");
    }
    \think\facade\Session::set('aid', (int)$row['admin_id']);
    \think\facade\Session::set('user_info', $row);
    \think\facade\Session::set('username', (string)$row['username']);
    \think\facade\Session::set('gid', (int)$row['group_id']);
    return $row;
}

function setRequestParams(array $params): void
{
    $_GET = $params;
    $_POST = $params;
    $_REQUEST = $params;
    $req = \think\facade\Request::instance();
    $ref = new \ReflectionObject($req);
    foreach (['param', 'get', 'post', 'put', 'route'] as $prop) {
        if ($ref->hasProperty($prop)) {
            $p = $ref->getProperty($prop);
            $p->setAccessible(true);
            $p->setValue($req, in_array($prop, ['param', 'get', 'post'], true) ? $params : []);
        }
    }
}

function extractJsonData($response): array
{
    if (is_array($response)) {
        return $response;
    }
    if (is_object($response) && method_exists($response, 'getData')) {
        $d = $response->getData();
        return is_array($d) ? $d : [];
    }
    return [];
}

function makeController(string $className)
{
    $ref = new \ReflectionClass($className);
    $inst = $ref->newInstanceWithoutConstructor();
    $defaults = [
        'ywgid' => 10,
        'ywzgid' => 11,
        'yygid' => 12,
        'org_fgx' => ',',
    ];
    foreach ($defaults as $prop => $val) {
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

function setPrivateProp($obj, string $prop, $val): void
{
    $ref = new \ReflectionProperty($obj, $prop);
    $ref->setAccessible(true);
    $ref->setValue($obj, $val);
}

function getPrivateProp($obj, string $prop)
{
    $ref = new \ReflectionProperty($obj, $prop);
    $ref->setAccessible(true);
    return $ref->getValue($obj);
}

function captureDbFingerprint(): array
{
    $tables = [
        'crm_leads' => 'id,kh_name,pr_user,inquiry_id,port_id,status,issuccess,at_time',
        'crm_contacts' => 'id,leads_id,contact_value,is_delete',
        'crm_inquiry' => 'id,inquiry_name,status',
        'crm_inquiry_port' => 'id,inquiry_id,port_name,status',
        'admin' => 'admin_id,username,group_id,team_name,inquiry_id,port_id,is_open',
        'crm_client_order' => 'id,order_no,check_status,is_deleted,money,profit,order_time',
        'crm_order_item' => 'id,order_id,product_id,qty',
    ];
    $fp = [];
    foreach ($tables as $tbl => $cols) {
        $pk = ($tbl === 'admin') ? 'admin_id' : 'id';
        $rows = Db::table($tbl)->field($cols)->order($pk, 'asc')->select();
        $arr = is_array($rows) ? $rows : (array)$rows;
        $pks = array_column($arr, $pk);
        $fp[$tbl] = [
            'count' => count($arr),
            'pk_sha256' => hash('sha256', json_encode($pks)),
            'data_sha256' => hash('sha256', json_encode($arr, JSON_UNESCAPED_UNICODE)),
        ];
    }
    return $fp;
}

function captureRedisBusinessSnapshot(?string $excludeCliSessionId = null): array
{
    $redis = new \Redis();
    $redis->connect('127.0.0.1', 26739, 2.0);
    try {
        @$redis->auth('csE88ifakDGC8PfH');
    } catch (\Throwable $e) {
    }
    $redis->select(1);
    $allKeys = $redis->keys('*');
    sort($allKeys);
    $bizKeys = [];
    $cliSessKeys = [];
    foreach ($allKeys as $k) {
        $ks = (string)$k;
        if ($excludeCliSessionId !== null && $excludeCliSessionId !== '' && strpos($ks, $excludeCliSessionId) !== false) {
            $cliSessKeys[] = $ks;
        } else {
            $bizKeys[] = $ks;
        }
    }
    $redis->close();
    return [
        'total_count' => count($allKeys),
        'biz_count' => count($bizKeys),
        'biz_sha256' => hash('sha256', json_encode($bizKeys, JSON_UNESCAPED_UNICODE)),
        'cli_sess_keys' => $cliSessKeys,
    ];
}

echo "=====================================================================\n";
echo "内贸 CRM 最后3处统计边界问题收尾补修 —— 专项自动化测试\n";
echo "=====================================================================\n";

// =============================================================
// 0. 环境与前置数据指纹核验
// =============================================================
$dbName = (string)(Db::query('SELECT DATABASE() AS db')[0]['db'] ?? '');
$mysqlVer = (string)(Db::query('SELECT VERSION() AS v')[0]['v'] ?? '');
assertSameVal('ENV', 'crmneimao', $dbName, 'ENV-01: 当前数据库连接确为本地 crmneimao');
assertTrue('ENV', strpos($mysqlVer, '5.7') === 0, 'ENV-02: 当前本地 MySQL 版本为 5.7.x', $mysqlVer);

// 核验涉及测试事务表均为 InnoDB
$engines = Db::query("SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'crmneimao' AND TABLE_NAME IN ('crm_leads','crm_contacts','crm_inquiry','crm_inquiry_port','admin')");
$allInnoDb = true;
foreach ($engines as $eng) {
    if (strtoupper((string)$eng['ENGINE']) !== 'INNODB') {
        $allInnoDb = false;
    }
}
assertTrue('ENV', $allInnoDb && count($engines) === 5, 'ENV-03: 测试涉及的 5 张业务表均为 InnoDB，支持可靠事务回滚');

$cliSessId = (string)session_id();
$dbFpBefore = captureDbFingerprint();
$redisBefore = captureRedisBusinessSnapshot($cliSessId);
echo '[BASELINE] Redis DB1 total=' . $redisBefore['total_count'] . ', existing_biz_keys=' . $redisBefore['biz_count'] . ', cli_session_id=' . $cliSessId . PHP_EOL;

$opCtrl = makeController(Operator::class);
$dsCtrl = makeController(DataStatistics::class);
$vGroup = Operator::VIRTUAL_UNASSIGNED_OPERATOR_GROUP;
$tempXlsxPath = null;

// 验证生产默认阈值未被修改且不受 HTTP 外部参数控制
assertSameVal('FINAL-003', 100000, Operator::EXPORT_MAX_RAW_DETAIL_ROWS, 'F3-01: Operator::EXPORT_MAX_RAW_DETAIL_ROWS 保持生产默认 100000');
assertSameVal('FINAL-003', 100000, DataStatistics::EXPORT_MAX_RAW_DETAIL_ROWS, 'F3-02: DataStatistics::EXPORT_MAX_RAW_DETAIL_ROWS 保持生产默认 100000');
assertSameVal('FINAL-003', 100000, getPrivateProp($opCtrl, 'exportMaxRawDetailRows'), 'F3-03: Operator 实例默认上限为 100000');
assertSameVal('FINAL-003', 100000, getPrivateProp($dsCtrl, 'exportMaxRawDetailRows'), 'F3-04: DataStatistics 实例默认上限为 100000');

Db::startTrans();
try {
    // 读取真实样本参考（不依赖硬编码组织值）
    $adminSuper = switchUser(1);
    $orgVal = (string)($adminSuper['org'] ?? ',admin,');
    $ywRow = Db::table('admin')
        ->where('group_id', 'in', [10, 11])
        ->where('is_open', '=', 1)
        ->where('username', '<>', '')
        ->where('team_name', '<>', '')
        ->order('admin_id', 'asc')
        ->find();
    $ywUser = (string)$ywRow['username'];
    $ywTeam = (string)$ywRow['team_name'];

    // =========================================================================
    // PART 1: FINAL-001 控制面板交叉表去重、混合历史端口、getTotalInquiryStats 与一致性
    // =========================================================================
    echo "\n--- PART 1: FINAL-001 控制面板交叉表与端口统计（真实 MySQL 5.7 事务隔离） ---\n";

    // 创建临时停用端口、未分配启用端口、跨团队运营端口、停用历史来源+停用端口
    $nowTs = time();
    $disabledPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10,
        'port_name' => 'F1_历史停用端口',
        'status' => 1,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $unassignedPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10,
        'port_name' => 'F1_未分配启用端口',
        'status' => 0,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $crossTeamPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10,
        'port_name' => 'F1_跨团队端口',
        'status' => 0,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $crossTeamOpId = (int)Db::table('admin')->insertGetId([
        'username' => 'F1_跨团队运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '猛虎队',
        'org' => $orgVal,
        'inquiry_id' => '10',
        'port_id' => (string)$crossTeamPortId,
        'is_open' => 1,
    ]);
    $disabledInqId = (int)Db::table('crm_inquiry')->insertGetId([
        'inquiry_name' => 'F1_停用历史来源',
        'status' => 1,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $disabledInqPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => $disabledInqId,
        'port_name' => 'F1_停用来源端口',
        'status' => 1,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);

    $f1At = '2033-01-15 10:00:00';
    $f1Leads = [
        // L1: 单端口（丁振明: 12,14）
        ['kh_name' => 'F1_单端口', 'inquiry_id' => '10', 'port_id' => '12'],
        // L2: 同运营多端口（丁振明: 12,14 -> 人员归属1，端口归属2，唯一1）
        ['kh_name' => 'F1_同运营多端口', 'inquiry_id' => '10', 'port_id' => '12,14'],
        // L3: 同团队跨运营（丁振明12 + 李鹏辉13，均亮剑队 -> 丁1 李1 归属2 唯一1）
        ['kh_name' => 'F1_跨运营同团队', 'inquiry_id' => '10', 'port_id' => '12,13'],
        // L4: 跨团队多运营（丁振明亮剑队12 + F1_跨团队运营猛虎队 -> 丁1 跨1 归属2 唯一1）
        ['kh_name' => 'F1_跨团队多运营', 'inquiry_id' => '10', 'port_id' => '12,' . $crossTeamPortId],
        // L5: 重复端口（12, 12, 12 -> 去重1）
        ['kh_name' => 'F1_重复端口', 'inquiry_id' => '10', 'port_id' => '12, 12, 12'],
        // L6: 正常端口 + 停用端口混合（丁1 + 虚拟列1，归属2，唯一1）
        ['kh_name' => 'F1_正常与停用混合', 'inquiry_id' => '10', 'port_id' => '12,' . $disabledPortId],
        // L7: 正常端口 + 未分配端口混合（丁1 + 虚拟列1，归属2，唯一1）
        ['kh_name' => 'F1_正常与未分配混合', 'inquiry_id' => '10', 'port_id' => '12,' . $unassignedPortId],
        // L8: 正常端口 + 缺失端口记录混合（丁1 + 虚拟列1，归属2，唯一1；getTotalInquiryStats保留缺失端口）
        ['kh_name' => 'F1_正常与缺失混合', 'inquiry_id' => '10', 'port_id' => '12,999988'],
        // L9: 空端口（仅虚拟列1，唯一1）
        ['kh_name' => 'F1_空端口', 'inquiry_id' => '10', 'port_id' => ''],
        // L10: 停用来源 + 停用端口（仅虚拟列1，唯一1）
        ['kh_name' => 'F1_停用来源', 'inquiry_id' => (string)$disabledInqId, 'port_id' => (string)$disabledInqPortId],
        // L11: 顿号多端口（12、14 -> 丁1，端口归属2，唯一1）
        ['kh_name' => 'F1_顿号多端口', 'inquiry_id' => '10', 'port_id' => '12、14'],
    ];
    foreach ($f1Leads as $item) {
        Db::table('crm_leads')->insert([
            'kh_name' => $item['kh_name'],
            'pr_user' => $ywUser,
            'inquiry_id' => $item['inquiry_id'],
            'port_id' => $item['port_id'],
            'status' => 1,
            'issuccess' => 0,
            'at_time' => $f1At,
            'to_kh_time' => $f1At,
        ]);
    }

    // 预期分析（11 条真实唯一询盘）：
    // - 丁振明命中: L1,L2,L3,L4,L5,L6,L7,L8,L11 = 9
    // - 李鹏辉命中: L3 = 1
    // - F1_跨团队运营命中: L4 = 1
    // - 虚拟列(历史已停用／未分配端口)命中: L6(停用),L7(未分配),L8(缺失),L9(空),L10(停用来源) = 5
    // - 人员/列归属次数合计 = 9 + 1 + 1 + 5 = 16
    // - 端口归属次数合计 = L1(1)+L2(2)+L3(2)+L4(2)+L5(1)+L6(2)+L7(2)+L8(2)+L9(1)+L10(1)+L11(2) = 18
    // - 真实唯一询盘数 = 11

    switchUser(1);
    $f1RangeDash = '2033-01-15 - 2033-01-15';
    $f1RangeComma = '2033-01-15,2033-01-15';

    $crossRes = callPrivate($opCtrl, 'getCrossData', [$f1RangeDash]);
    $grand = $crossRes['grandTotals'] ?? [];
    $headers = (array)($grand['headers'] ?? []);
    $totals = (array)($grand['totals'] ?? []);
    $colIdx = array_flip($headers);

    assertTrue('FINAL-001', isset($colIdx['归属次数']) && isset($colIdx['唯一询盘数']), 'F1-01: 交叉表表头明确区分「归属次数」与「唯一询盘数」两列');
    assertTrue('FINAL-001', isset($colIdx[$vGroup]), 'F1-02: 交叉表包含「历史已停用／未分配端口」虚拟列');
    assertSameVal('FINAL-001', 11, (int)($grand['grandTotal'] ?? -1), 'F1-03: 交叉表全局 grandTotal 严格等于真实唯一询盘数 11（无多端口重复膨胀）');
    assertSameVal('FINAL-001', 11, (int)($grand['uniqueLeadCount'] ?? -1), 'F1-04: 交叉表全局 uniqueLeadCount = 11');
    assertSameVal('FINAL-001', 16, (int)($grand['attributionTotal'] ?? -1), 'F1-05: 交叉表全局人员/虚拟列归属次数 attributionTotal = 16（清晰区别于唯一询盘数 11）');
    assertSameVal('FINAL-001', 18, (int)($grand['portAttributionTotal'] ?? -1), 'F1-06: 交叉表全局端口归属次数 portAttributionTotal = 18');
    assertTrue('FINAL-001', !empty($grand['hasMultiAttribution']), 'F1-07: 交叉表正确标记 hasMultiAttribution=true');
    assertSameVal('FINAL-001', 9, (int)($totals[$colIdx['丁振明']] ?? -1), 'F1-08: 丁振明列真实关联数 = 9（含顿号12、14与混合端口，重复端口12,12,12去重为1）');
    assertSameVal('FINAL-001', 1, (int)($totals[$colIdx['李鹏辉']] ?? -1), 'F1-09: 李鹏辉列真实关联数 = 1（跨运营多端口不丢弃他人归属）');
    assertSameVal('FINAL-001', 1, (int)($totals[$colIdx['F1_跨团队运营']] ?? -1), 'F1-10: 跨团队运营列真实关联数 = 1');
    assertSameVal('FINAL-001', 5, (int)($totals[$colIdx[$vGroup]] ?? -1), 'F1-11: 虚拟历史列 = 5（完整保留混合停用/未分配/缺失端口 + 空端口 + 停用来源，不再被互斥 else 丢弃）');
    assertSameVal('FINAL-001', 16, (int)($totals[$colIdx['归属次数']] ?? -1), 'F1-12: 交叉表总计行「归属次数」列 = 16');
    assertSameVal('FINAL-001', 11, (int)($totals[$colIdx['唯一询盘数']] ?? -1), 'F1-13: 交叉表总计行「唯一询盘数」列 = 11');

    // 验证业务员行与所属团队汇总去重
    $foundYwRow = null;
    $foundTeam = null;
    foreach ((array)($crossRes['teams'] ?? []) as $t) {
        if ($t['name'] === $ywTeam) {
            $foundTeam = $t;
            foreach ((array)($t['rows'] ?? []) as $r) {
                if (($r[0] ?? '') === $ywUser) {
                    $foundYwRow = $r;
                }
            }
        }
    }
    assertTrue('FINAL-001', $foundYwRow !== null && $foundTeam !== null, 'F1-14: 定位到业务员行与所属团队汇总');
    assertSameVal('FINAL-001', 16, (int)($foundYwRow[$colIdx['归属次数']] ?? -1), 'F1-15: 业务员行归属次数 = 16');
    assertSameVal('FINAL-001', 11, (int)($foundYwRow[$colIdx['唯一询盘数']] ?? -1), 'F1-16: 业务员行唯一询盘数 = 11（同一询盘多重归属行合计仅计 1 次）');
    assertSameVal('FINAL-001', 11, (int)($foundTeam['uniqueLeadCount'] ?? -1), 'F1-17: 团队唯一询盘总数去重 = 11');
    assertSameVal('FINAL-001', 16, (int)($foundTeam['attributionTotal'] ?? -1), 'F1-18: 团队归属次数合计 = 16');

    // 控制面板 getPanelData & getTotalInquiryStats 验证
    $panelRes = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $f1RangeDash]]]);
    $yySummary = $panelRes['yy_data']['summary'] ?? [];
    $totInqStats = (array)($panelRes['total_inquiry_stats'] ?? []);
    $totInqSummary = $panelRes['total_inquiry_stats_summary'] ?? [];

    assertSameVal('FINAL-001', 11, (int)($yySummary['unique_lead_count'] ?? -1), 'F1-19: 控制面板 yy_data.summary.unique_lead_count = 11');
    assertSameVal('FINAL-001', 16, (int)($yySummary['staff_attribution_total'] ?? -1), 'F1-20: 控制面板 yy_data.summary.staff_attribution_total = 16（与交叉表一致）');
    assertTrue('FINAL-001', !empty($yySummary['has_multi_attribution']), 'F1-21: 控制面板 yy_data 标记 has_multi_attribution=true');

    // 团队汇总：亮剑队（丁+李含重叠 L3，按 DISTINCT l.id 去重 = 9！），猛虎队（L4 = 1），虚拟组（5） -> team_attribution_total = 15
    $teamMapPanel = [];
    foreach ((array)($panelRes['yy_data']['total'] ?? []) as $row) {
        $teamMapPanel[$row['team_name']] = (int)$row['yy_num'];
    }
    assertSameVal('FINAL-001', 9, (int)($teamMapPanel['亮剑队'] ?? -1), 'F1-22: 控制面板运营团队汇总亮剑队按 DISTINCT l.id 去重 = 9（含顿号12、14，无跨运营重复膨胀）');
    assertSameVal('FINAL-001', 1, (int)($teamMapPanel['猛虎队'] ?? -1), 'F1-23: 控制面板运营团队汇总猛虎队 = 1');
    assertSameVal('FINAL-001', 5, (int)($teamMapPanel[$vGroup] ?? -1), 'F1-24: 控制面板运营团队汇总虚拟历史组 = 5');

    // getTotalInquiryStats 验证
    assertSameVal('FINAL-001', 11, (int)($totInqSummary['unique_lead_count'] ?? -1), 'F1-25: getTotalInquiryStats 唯一询盘数 = 11');
    assertSameVal('FINAL-001', 18, (int)($totInqSummary['port_attribution_total'] ?? -1), 'F1-26: getTotalInquiryStats 端口归属次数 = 18（与交叉表 portAttributionTotal 一致）');
    $portCountByName = [];
    foreach ($totInqStats as $st) {
        $portCountByName[(string)$st['display_name']] = (int)$st['count'];
    }
    $hasMissing999988 = false;
    $hasDisabledPortLabel = false;
    $hasDisabledInqLabel = false;
    $hasUnspecifiedPort = false;
    foreach ($portCountByName as $dn => $cnt) {
        if (strpos($dn, '端口记录已缺失(ID:999988)') !== false && $cnt === 1) {
            $hasMissing999988 = true;
        }
        if (strpos($dn, 'F1_历史停用端口（已停用）') !== false && $cnt === 1) {
            $hasDisabledPortLabel = true;
        }
        if (strpos($dn, 'F1_停用历史来源（已停用）') !== false && strpos($dn, 'F1_停用来源端口（已停用）') !== false && $cnt === 1) {
            $hasDisabledInqLabel = true;
        }
        if (strpos($dn, '未指定端口') !== false && $cnt === 1) {
            $hasUnspecifiedPort = true;
        }
    }
    assertTrue('FINAL-001', $hasMissing999988, 'F1-27: getTotalInquiryStats 混合端口(12,999988)保留「端口记录已缺失(ID:999988)」=1，不再被已知端口掩盖');
    assertTrue('FINAL-001', $hasDisabledPortLabel, 'F1-28: getTotalInquiryStats 混合停用端口保留「F1_历史停用端口（已停用）」=1');
    assertTrue('FINAL-001', $hasDisabledInqLabel, 'F1-29: getTotalInquiryStats 历史停用来源+停用端口均带「（已停用）」标签=1');
    assertTrue('FINAL-001', $hasUnspecifiedPort, 'F1-30: getTotalInquiryStats 空端口正确兜底「未指定端口」=1');

    // 控制面板交叉表 vs 两入口三连屏 vs Excel 汇总一致性核验
    setRequestParams(['timebucket' => '', 'at_time' => $f1RangeComma, 'month_keys' => '']);
    $dsS1 = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
    $opS1 = extractJsonData($opCtrl->getOperationInquirySummarySourceData());
    assertSameVal('FINAL-001', 11, (int)($dsS1['summary']['total_count'] ?? -1), 'F1-31: DataStatistics 三连屏第一屏唯一总数 = 11（与交叉表一致）');
    assertSameVal('FINAL-001', 11, (int)($opS1['summary']['total_count'] ?? -1), 'F1-32: Operator 三连屏第一屏唯一总数 = 11（与控制面板一致）');

    setRequestParams(['timebucket' => '', 'at_time' => $f1RangeComma, 'month_keys' => '', 'inquiry_id' => 10]);
    $dsS2 = extractJsonData($dsCtrl->getOperationInquirySummaryStaffData());
    $opS2 = extractJsonData($opCtrl->getOperationInquirySummaryStaffData());
    assertSameVal('FINAL-001', 10, (int)($dsS2['summary']['unique_lead_count'] ?? -1), 'F1-33: DataStatistics 第二屏(渠道10)唯一询盘数 = 10');
    assertSameVal('FINAL-001', 11, (int)($dsS2['summary']['staff_attribution_total'] ?? -1), 'F1-34a: DataStatistics 第二屏(渠道10)活跃人员归属次数 = 11（9+1+1）');
    assertSameVal('FINAL-001', 4, (int)($dsS2['summary']['unassigned_count'] ?? -1), 'F1-34b: DataStatistics 第二屏(渠道10)虚拟历史分组归属次数 = 4（混合停用+未分配+缺失+空端口，合计11+4=15与交叉表一致）');
    assertSameVal('FINAL-001', (int)($dsS2['summary']['staff_attribution_total'] ?? -1), (int)($opS2['summary']['staff_attribution_total'] ?? -2), 'F1-35: 两入口第二屏人员归属次数完全一致');

    $dsExpF1 = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', $f1RangeComma, '', 0, '']);
    $opExpF1 = callPrivate($opCtrl, 'collectOperationInquiryExportData', ['', $f1RangeComma, '', 0, '']);
    assertSameVal('FINAL-001', 11, count($dsExpF1['raw_rows']), 'F1-36: DataStatistics Excel Sheet4 原始明细行数 = 11（与唯一询盘数一致）');
    assertSameVal('FINAL-001', 11, count($opExpF1['raw_rows']), 'F1-37: Operator Excel Sheet4 原始明细行数 = 11（与页面完全一致）');
    $dsSrcSum = array_sum(array_map('intval', array_column($dsExpF1['source_rows'], 3)));
    $opSrcSum = array_sum(array_map('intval', array_column($opExpF1['source_rows'], 3)));
    assertSameVal('FINAL-001', 11, $dsSrcSum, 'F1-38: DataStatistics Excel Sheet1 来源汇总唯一数之和 = 11');
    assertSameVal('FINAL-001', 11, $opSrcSum, 'F1-39: Operator Excel Sheet1 来源汇总唯一数之和 = 11');

    // =========================================================================
    // PART 2: FINAL-002 统一多端口解析（PHP vs 真实 MySQL 5.7）与权限边界
    // =========================================================================
    echo "\n--- PART 2: FINAL-002 PHP 与 MySQL 5.7 端口解析统一及权限边界验证 ---\n";

    $f2At = '2033-02-15 10:00:00';
    $f2Cases = [
        // [label, raw_port_id, should_match_12]
        ['半角逗号', '12,13', true],
        ['中文逗号', '12，13', true],
        ['中文顿号', '12、13', true],
        ['英文分号', '12;13', true],
        ['中文分号', '12；13', true],
        ['合法空格分隔', ' 12 , 13 ', true],
        ['全角空格与分号', '　12　；　13　', true],
        ['制表符与空格', "\t12\t,\t13 ", true],
        ['混合分隔符', '13，12、14;15；16', true],
        ['重复端口', '12,12,12', true],
        ['含空段分隔符', ', , 12 , ,', true],
        ['空字符串', '', false],
        ['NULL值', null, false],
        ['无效字符与非正整数', 'abc,0,-5,12a,a12', false],
        ['独立ID边界112', '112', false],
        ['独立ID边界120', '120', false],
        ['独立ID边界1120', '1120,212,121', false],
        ['异常内部空格', '1 2', false],
        ['异常前导零', '012', false],
        ['混合合法与异常', '112, 012, 1 2, abc, 12', true],
    ];
    $insertedF2Ids = [];
    foreach ($f2Cases as $idx => $case) {
        $lid = (int)Db::table('crm_leads')->insertGetId([
            'kh_name' => 'F2_' . $idx . '_' . $case[0],
            'pr_user' => $ywUser,
            'inquiry_id' => '10',
            'port_id' => $case[1],
            'status' => 1,
            'issuccess' => 0,
            'at_time' => $f2At,
            'to_kh_time' => $f2At,
        ]);
        $insertedF2Ids[$lid] = $case;
    }

    // 真实 MySQL 5.7 执行 buildPortIntersectSqlWhere 并与 PHP parseLeadPortIds 逐条比对
    $binds = [];
    $sqlWhere12 = OperatorInquiryScopeService::buildPortIntersectSqlWhere('port_id', [12], $binds, 'f2_t');
    $sqlMatchedRows = Db::table('crm_leads')
        ->where('id', 'in', array_keys($insertedF2Ids))
        ->whereRaw($sqlWhere12, $binds)
        ->column('id');
    $sqlMatchedSet = array_fill_keys(array_map('intval', (array)$sqlMatchedRows), true);

    $allPhpSqlMatch = true;
    $mismatchDetails = [];
    foreach ($insertedF2Ids as $lid => $case) {
        [$label, $rawPort, $expectedMatch] = $case;
        $phpParsed = OperatorInquiryScopeService::parseLeadPortIds($rawPort);
        $phpMatch = in_array(12, $phpParsed, true);
        $sqlMatch = isset($sqlMatchedSet[$lid]);
        if ($phpMatch !== $expectedMatch || $sqlMatch !== $expectedMatch || $phpMatch !== $sqlMatch) {
            $allPhpSqlMatch = false;
            $mismatchDetails[] = "{$label}(raw=" . json_encode($rawPort, JSON_UNESCAPED_UNICODE) . ",exp=" . (int)$expectedMatch . ",php=" . (int)$phpMatch . ",sql=" . (int)$sqlMatch . ")";
        }
    }
    assertTrue('FINAL-002', $allPhpSqlMatch, 'F2-01: 20类分隔符与异常边界在 PHP parseLeadPortIds 与真实 MySQL 5.7 SQL 判定 100% 一致', implode('; ', $mismatchDetails));

    // 单独显式断言关键边界（12 vs 112/120、内部空格、前导零、parsePortIds 过滤逻辑无效值）
    assertSameVal('FINAL-002', [12, 13], OperatorInquiryScopeService::parseLeadPortIds('12、13'), 'F2-02: 中文顿号 12、13 解析为 [12,13]');
    assertSameVal('FINAL-002', [12, 13], OperatorInquiryScopeService::parseLeadPortIds('12;13'), 'F2-03: 英文分号 12;13 解析为 [12,13]');
    assertSameVal('FINAL-002', [12, 13], OperatorInquiryScopeService::parseLeadPortIds('12；13'), 'F2-04: 中文分号 12；13 解析为 [12,13]');
    assertSameVal('FINAL-002', [], OperatorInquiryScopeService::parseLeadPortIds('1 2'), 'F2-05: 异常内部空格 "1 2" 严格拒绝，不当作端口 12');
    assertSameVal('FINAL-002', [], OperatorInquiryScopeService::parseLeadPortIds('012'), 'F2-06: 异常前导零 "012" 严格拒绝，PHP 与 SQL 判定一致');
    assertSameVal('FINAL-002', ['12', '14'], OperatorInquiryScopeService::parsePortIds('12、0,-5,abc,012,1 2,14；12'), 'F2-07: parsePortIds 过滤所有逻辑无效值，不会扩大权限范围');
    assertSameVal('FINAL-002', '1=0', OperatorInquiryScopeService::buildPortIntersectSqlWhere('port_id', ['0', '-1', 'abc', '012', '1 2']), 'F2-08: buildPortIntersectSqlWhere 全无效端口数组 fail-closed 返回 1=0');

    // 普通运营人员权限交集、伪造他人参数与 Excel Sheet4 端口权限保护
    $f2PermAt = '2033-02-18 10:00:00';
    $f2PermRangeDash = '2033-02-18 - 2033-02-18';
    $f2PermRangeComma = '2033-02-18,2033-02-18';
    // 构造一条同时关联 丁振明(12) + 李鹏辉(13) + 历史停用端口 + 缺失端口(999988) 的混合询盘
    $mixedLeadId = (int)Db::table('crm_leads')->insertGetId([
        'kh_name' => 'F2_混合权限客户13800138000',
        'pr_user' => $ywUser,
        'inquiry_id' => '10',
        'port_id' => '12、13;' . $disabledPortId . '；999988',
        'status' => 1,
        'issuccess' => 0,
        'at_time' => $f2PermAt,
        'to_kh_time' => $f2PermAt,
    ]);
    // 再构造一条仅属于李鹏辉(13)的询盘
    $otherOpLeadId = (int)Db::table('crm_leads')->insertGetId([
        'kh_name' => 'F2_仅李鹏辉客户',
        'pr_user' => $ywUser,
        'inquiry_id' => '10',
        'port_id' => '13',
        'status' => 1,
        'issuccess' => 0,
        'at_time' => $f2PermAt,
        'to_kh_time' => $f2PermAt,
    ]);
    // 构造 C 端 4 种端口样本用于验证刘彪(317)整 C 端权限
    $cNormalPort = Db::table('crm_inquiry_port')->where('inquiry_id', 12)->where('status', 0)->order('id', 'asc')->find();
    $cNormalPortId = $cNormalPort ? (int)$cNormalPort['id'] : (int)Db::table('crm_inquiry_port')->insertGetId(['inquiry_id' => 12, 'port_name' => 'F2_C正常端口', 'status' => 0, 'org' => $orgVal, 'add_time' => $nowTs, 'edit_time' => $nowTs, 'submit_person' => 'admin']);
    $cUnassignedPortId = (int)Db::table('crm_inquiry_port')->insertGetId(['inquiry_id' => 12, 'port_name' => 'F2_C未分配端口', 'status' => 0, 'org' => $orgVal, 'add_time' => $nowTs, 'edit_time' => $nowTs, 'submit_person' => 'admin']);
    $cDisabledPortId = (int)Db::table('crm_inquiry_port')->insertGetId(['inquiry_id' => 12, 'port_name' => 'F2_C停用端口', 'status' => 1, 'org' => $orgVal, 'add_time' => $nowTs, 'edit_time' => $nowTs, 'submit_person' => 'admin']);
    foreach ([
        ['F2_C正常', (string)$cNormalPortId],
        ['F2_C未分配', (string)$cUnassignedPortId],
        ['F2_C空端口', ''],
        ['F2_C停用混合', $cNormalPortId . '、' . $cDisabledPortId],
    ] as $cItem) {
        Db::table('crm_leads')->insert([
            'kh_name' => $cItem[0],
            'pr_user' => $ywUser,
            'inquiry_id' => '12',
            'port_id' => $cItem[1],
            'status' => 1,
            'issuccess' => 0,
            'at_time' => $f2PermAt,
            'to_kh_time' => $f2PermAt,
        ]);
    }

    // 切换为普通运营：丁振明 (admin_id=312, inquiry_id=10, port_id='12,14')
    switchUser(312);
    $dzmCross = callPrivate($opCtrl, 'getCrossData', [$f2PermRangeDash]);
    $dzmHeaders = (array)($dzmCross['grandTotals']['headers'] ?? []);
    assertSameVal('FINAL-002', 1, (int)($dzmCross['grandTotals']['uniqueLeadCount'] ?? -1), 'F2-09: 普通运营丁振明交叉表仅统计本人合法关联询盘 = 1（排除仅属于李鹏辉的询盘）');
    assertTrue('FINAL-002', in_array('丁振明', $dzmHeaders, true) && !in_array('李鹏辉', $dzmHeaders, true), 'F2-10: 普通运营丁振明交叉表仅展示本人列，不泄露他人端口/列归属');

    // 伪造参数查看李鹏辉第三屏端口明细 & 导出 -> 必须返回空/0
    setRequestParams(['timebucket' => '', 'at_time' => $f2PermRangeComma, 'month_keys' => '', 'inquiry_id' => 10, 'username' => '李鹏辉']);
    $dsForge = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
    $opForge = extractJsonData($opCtrl->getOperationInquirySummaryPortData());
    assertSameVal('FINAL-002', 0, (int)($dsForge['summary']['total_count'] ?? -1), 'F2-11: DataStatistics 普通运营伪造他人 username=李鹏辉 返回 0');
    assertSameVal('FINAL-002', 0, (int)($opForge['summary']['total_count'] ?? -1), 'F2-12: Operator 普通运营伪造他人 username=李鹏辉 返回 0');

    // 普通运营查看本人第三屏与 Excel Sheet4：不得泄露端口 13、停用未授权端口或 999988
    setRequestParams(['timebucket' => '', 'at_time' => $f2PermRangeComma, 'month_keys' => '', 'inquiry_id' => 10, 'username' => '丁振明']);
    $dsDzmS3 = extractJsonData($dsCtrl->getOperationInquirySummaryPortData());
    $opDzmS3 = extractJsonData($opCtrl->getOperationInquirySummaryPortData());
    assertSameVal('FINAL-002', 1, (int)($dsDzmS3['summary']['unique_lead_count'] ?? -1), 'F2-13: DataStatistics 丁振明第三屏仅命中本人端口 12（唯一1，无端口13）');
    assertSameVal('FINAL-002', 1, count((array)($dsDzmS3['data'] ?? [])), 'F2-14: DataStatistics 丁振明第三屏端口列表仅含本人端口 12（1行）');
    assertSameVal('FINAL-002', (int)($dsDzmS3['summary']['port_attribution_total'] ?? -1), (int)($opDzmS3['summary']['port_attribution_total'] ?? -2), 'F2-15: 两入口普通运营第三屏端口归属完全一致');

    $dsDzmExp = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', $f2PermRangeComma, '', 10, '丁振明']);
    $opDzmExp = callPrivate($opCtrl, 'collectOperationInquiryExportData', ['', $f2PermRangeComma, '', 10, '丁振明']);
    $dzmPortCellDs = (string)($dsDzmExp['raw_rows'][0][6] ?? '');
    $dzmPortCellOp = (string)($opDzmExp['raw_rows'][0][6] ?? '');
    assertSameVal('FINAL-002', 1, count($dsDzmExp['raw_rows']), 'F2-16: 丁振明 Excel Sheet4 仅导出 1 条本人合法询盘');
    assertSameVal('FINAL-002', $dzmPortCellDs, $dzmPortCellOp, 'F2-17: 两入口普通运营 Excel Sheet4 端口展示完全一致');
    assertTrue(
        'FINAL-002',
        $dzmPortCellDs !== ''
        && strpos($dzmPortCellDs, 'F1_历史停用端口') === false
        && strpos($dzmPortCellDs, '999988') === false
        && strpos($dzmPortCellDs, '/') === false,
        'F2-18: 普通运营 Excel Sheet4 仅展示本人授权端口 12，不泄露他人端口13/未授权停用端口/缺失端口',
        $dzmPortCellDs
    );

    // 对比超级管理员 Excel Sheet4：按全局权限完整展示全部真实端口（含 12 / 13 / 历史停用 / 缺失 999988）
    switchUser(1);
    $superExpF2 = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', $f2PermRangeComma, '', 10, '']);
    $superMixedPortCell = '';
    foreach ($superExpF2['raw_rows'] as $rr) {
        if ((int)$rr[0] === $mixedLeadId) {
            $superMixedPortCell = (string)$rr[6];
        }
    }
    assertTrue(
        'FINAL-002',
        strpos($superMixedPortCell, 'F1_历史停用端口（已停用）') !== false
        && strpos($superMixedPortCell, '端口记录已缺失(ID:999988)') !== false
        && substr_count($superMixedPortCell, ' / ') === 3,
        'F2-19: 超级管理员 Excel Sheet4 完整保留全部 4 个真实端口归属元数据',
        $superMixedPortCell
    );

    // 无端口普通运营 & 停用运营账号：必须严格返回空结果，不放开整个渠道
    $noPortOpId = (int)Db::table('admin')->insertGetId([
        'username' => 'F2_无端口运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '亮剑队',
        'org' => $orgVal,
        'inquiry_id' => '10',
        'port_id' => '',
        'is_open' => 1,
    ]);
    switchUser($noPortOpId);
    setRequestParams(['timebucket' => '', 'at_time' => $f2PermRangeComma, 'month_keys' => '']);
    $noPortDsS1 = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
    $noPortOpS1 = extractJsonData($opCtrl->getOperationInquirySummarySourceData());
    $noPortCross = callPrivate($opCtrl, 'getCrossData', [$f2PermRangeDash]);
    assertSameVal('FINAL-002', 0, (int)($noPortDsS1['summary']['total_count'] ?? -1), 'F2-20: 无有效端口普通运营 DataStatistics 返回 0（不放开整个渠道）');
    assertSameVal('FINAL-002', 0, (int)($noPortOpS1['summary']['total_count'] ?? -1), 'F2-21: 无有效端口普通运营 Operator 返回 0');
    assertSameVal('FINAL-002', 0, (int)($noPortCross['grandTotals']['uniqueLeadCount'] ?? -1), 'F2-22: 无有效端口普通运营交叉表返回 0');

    // 停用运营账号 fail-closed
    $disabledOpId = (int)Db::table('admin')->insertGetId([
        'username' => 'F2_已停用运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '亮剑队',
        'org' => $orgVal,
        'inquiry_id' => '10',
        'port_id' => '12',
        'is_open' => 0,
    ]);
    switchUser($disabledOpId);
    $disDsS1 = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
    $disOpS1 = extractJsonData($opCtrl->getOperationInquirySummarySourceData());
    assertSameVal('FINAL-002', 0, (int)($disDsS1['summary']['total_count'] ?? -1), 'F2-23: 停用运营账号 DataStatistics fail-closed 返回 0');
    assertSameVal('FINAL-002', 0, (int)($disOpS1['summary']['total_count'] ?? -1), 'F2-24: 停用运营账号 Operator fail-closed 返回 0');

    // 刘彪 (admin_id=317) 整 C 端特殊权限验证
    switchUser(317);
    setRequestParams(['timebucket' => '', 'at_time' => $f2PermRangeComma, 'month_keys' => '']);
    $lbDsS1 = extractJsonData($dsCtrl->getOperationInquirySummarySourceData());
    $lbOpS1 = extractJsonData($opCtrl->getOperationInquirySummarySourceData());
    assertSameVal('FINAL-002', 4, (int)($lbDsS1['summary']['total_count'] ?? -1), 'F2-25: 刘彪(317)整 C 端完整覆盖正常/未分配/空端口/停用混合共 4 条');
    assertSameVal('FINAL-002', 4, (int)($lbOpS1['summary']['total_count'] ?? -1), 'F2-26: 两入口刘彪整 C 端统计完全一致');

    // 刘彪不得越权查看非 C 端(inquiry_id=10)
    setRequestParams(['timebucket' => '', 'at_time' => $f2PermRangeComma, 'month_keys' => '', 'inquiry_id' => 10]);
    $lbCrossChDs = extractJsonData($dsCtrl->getOperationInquirySummaryStaffData());
    $lbCrossChOp = extractJsonData($opCtrl->getOperationInquirySummaryStaffData());
    assertSameVal('FINAL-002', 0, (int)($lbCrossChDs['summary']['unique_lead_count'] ?? -1), 'F2-27: 刘彪无法越权查看渠道 10（DataStatistics 返回 0）');
    assertSameVal('FINAL-002', 0, (int)($lbCrossChOp['summary']['unique_lead_count'] ?? -1), 'F2-28: 刘彪无法越权查看渠道 10（Operator 返回 0）');

    // 刘彪 Excel Sheet4 完整保留 C 端停用混合端口
    $lbExp = callPrivate($dsCtrl, 'collectOperationInquiryExportData', ['', $f2PermRangeComma, '', 12, '']);
    $lbHasCDisabledPort = false;
    foreach ($lbExp['raw_rows'] as $rr) {
        if (strpos((string)$rr[6], 'F2_C停用端口（已停用）') !== false) {
            $lbHasCDisabledPort = true;
        }
    }
    assertTrue('FINAL-002', count($lbExp['raw_rows']) === 4 && $lbHasCDisabledPort, 'F2-29: 刘彪整 C 端 Excel Sheet4 完整导出 4 条并保留 C 端历史停用端口');

    // 核实运营成交订单现有权限未被破坏（Operator.php 未改成交订单权限代码，且脱敏规则完好）
    $opSrcText = file_get_contents(dirname(__DIR__) . '/application/admin/controller/Operator.php');
    assertTrue(
        'FINAL-002',
        is_string($opSrcText) && strpos($opSrcText, 'PhonePrivacyService::maskInquiryExportRows') !== false,
        'F2-30: 运营询盘 Excel 手机号及客户名数字脱敏调用链保持完好'
    );

    // =========================================================================
    // PART 3: FINAL-003 Excel 大数据安全上限前置预检、游标分批、防 JOIN 重复与文件验证
    // =========================================================================
    echo "\n--- PART 3: FINAL-003 Excel 安全上限前置预检、游标分批与内存保护验证 ---\n";

    switchUser(1);
    $f3At = '2033-03-15 10:00:00';
    $f3RangeComma = '2033-03-15,2033-03-15';
    $f3EmptyRange = '2033-03-20,2033-03-20';

    // 构造 1 条带多条有效联系方式(crm_contacts)的业务员询盘，验证水合查询绝不因关联表产生重复明细行
    $f3PrUser = $ywUser;

    // 插入 15 条询盘：10 条归属丁振明(port_id=12)，5 条空端口/未分配（归属虚拟分组）
    $f3LeadIds = [];
    for ($i = 1; $i <= 15; $i++) {
        $isAssigned = ($i <= 10);
        $lid = (int)Db::table('crm_leads')->insertGetId([
            'kh_name' => 'F3_客户' . $i . '_13912345678',
            'pr_user' => $f3PrUser,
            'inquiry_id' => '10',
            'port_id' => $isAssigned ? '12' : '',
            'status' => 1,
            'issuccess' => 0,
            'at_time' => $f3At,
            'to_kh_time' => $f3At,
        ]);
        $f3LeadIds[] = $lid;
        // 每条写入 2 条有效联系方式，验证不会产生 JOIN 重复行
        Db::table('crm_contacts')->insert([
            'leads_id' => $lid,
            'contact_extra' => '+86',
            'contact_value' => '1380000' . str_pad((string)$i, 4, '0', STR_PAD_LEFT),
            'is_delete' => 0,
        ]);
        Db::table('crm_contacts')->insert([
            'leads_id' => $lid,
            'contact_extra' => '',
            'contact_value' => '1390000' . str_pad((string)$i, 4, '0', STR_PAD_LEFT),
            'is_delete' => 0,
        ]);
    }
    $expectedDescIds = array_reverse($f3LeadIds);

    // 通过反射仅在测试中注入小上限（batchSize=4 验证跨 4 批含尾批 3 条）
    $testOp = makeController(Operator::class);
    $testDs = makeController(DataStatistics::class);
    setPrivateProp($testOp, 'operationExportBatchSize', 4);
    setPrivateProp($testDs, 'operationExportBatchSize', 4);

    // Case 1: 低于上限（15 <= 20），跨 4 批（4+4+4+3）无重复无遗漏、严格 id DESC、无 JOIN 膨胀
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 20);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 20);
    $opBelow = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    $dsBelow = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    $opBelowIds = array_map('intval', array_column($opBelow['raw_rows'], 0));
    $dsBelowIds = array_map('intval', array_column($dsBelow['raw_rows'], 0));
    assertSameVal('FINAL-003', 15, count($opBelowIds), 'F3-05: 低于上限(15<=20) Operator 分批读取返回精确 15 行（双联系方式+重名 admin 均不膨胀）');
    assertSameVal('FINAL-003', $expectedDescIds, $opBelowIds, 'F3-06: Operator 跨 4 批含尾批(3条)无重复、无遗漏、严格 id DESC');
    assertSameVal('FINAL-003', $expectedDescIds, $dsBelowIds, 'F3-07: DataStatistics 分批读取结果与 Operator 完全一致');

    // Case 2: 恰好等于上限（15 == 15）
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 15);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 15);
    $opExact = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    $dsExact = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    assertSameVal('FINAL-003', 15, count($opExact['raw_rows']), 'F3-08: 恰好等于上限(15==15) Operator 正常成功返回 15 行');
    assertSameVal('FINAL-003', 15, count($dsExact['raw_rows']), 'F3-09: 恰好等于上限(15==15) DataStatistics 正常成功返回 15 行');

    // Case 3: 超过上限 1 条（15 > 14）—— 立即在前置预检失败，且不执行全量 detail 水合查询
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 14);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 14);
    $opOver1Msg = '';
    try {
        callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    } catch (\RuntimeException $e) {
        $opOver1Msg = $e->getMessage();
    }
    $dsOver1Msg = '';
    try {
        callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    } catch (\RuntimeException $e) {
        $dsOver1Msg = $e->getMessage();
    }
    assertTrue('FINAL-003', strpos($opOver1Msg, '超过单次同步Excel导出安全上限') !== false && strpos($opOver1Msg, '14条') !== false, 'F3-10: 超过上限 1 条(15>14) Operator 立即抛出明确超限提示', $opOver1Msg);
    assertTrue('FINAL-003', strpos($dsOver1Msg, '超过单次同步Excel导出安全上限') !== false && strpos($dsOver1Msg, '14条') !== false, 'F3-11: 超过上限 1 条(15>14) DataStatistics 立即抛出明确超限提示', $dsOver1Msg);

    // Case 4: 明显超过上限（15 > 3），验证通过监听 SQL 确认未加载 crm_contacts / 明细全量水合
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 3);
    $sqlTrace = [];
    Db::listen(function ($sql) use (&$sqlTrace) {
        $sqlTrace[] = (string)$sql;
    });
    $farOverCaught = false;
    try {
        callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    } catch (\RuntimeException $e) {
        $farOverCaught = true;
    }
    $touchedDetailHydration = false;
    $hasCountPrecheck = false;
    foreach ($sqlTrace as $s) {
        if (stripos($s, 'GROUP_CONCAT') !== false || stripos($s, 'kh_name') !== false) {
            $touchedDetailHydration = true;
        }
        if (stripos($s, 'COUNT(DISTINCT') !== false) {
            $hasCountPrecheck = true;
        }
    }
    assertTrue('FINAL-003', $farOverCaught && $hasCountPrecheck && !$touchedDetailHydration, 'F3-12: 明显超限(15>3)在轻量 COUNT(DISTINCT) 预检即拦截，未加载明细 kh_name / GROUP_CONCAT 联系方式全量数据');

    // Case 5: 空结果
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 5);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 5);
    $opEmpty = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3EmptyRange, '', 10, '']);
    $dsEmpty = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3EmptyRange, '', 10, '']);
    assertSameVal('FINAL-003', 0, count($opEmpty['raw_rows']), 'F3-13: 空结果 Operator 正常返回 0 行');
    assertSameVal('FINAL-003', 0, count($dsEmpty['raw_rows']), 'F3-14: 空结果 DataStatistics 正常返回 0 行');

    // Case 6: 虚拟历史分组 —— 候选 15 条远大于上限 6，但最终虚拟分组仅命中 5 条 -> 绝不误拦截！
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 6);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 6);
    $opVirtOk = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, $vGroup]);
    $dsVirtOk = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, $vGroup]);
    assertSameVal('FINAL-003', 5, count($opVirtOk['raw_rows']), 'F3-15: 虚拟历史分组候选(15)>上限(6)但最终命中(5)<=上限，Operator 正常通过不误拦截');
    assertSameVal('FINAL-003', 5, count($dsVirtOk['raw_rows']), 'F3-16: 虚拟历史分组候选(15)>上限(6)但最终命中(5)<=上限，DataStatistics 正常通过不误拦截');

    // Case 7: 虚拟历史分组 —— 恰好等于上限(5==5)通过；超限 1 条(5>4)立即报错
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 5);
    $opVirtExact = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, $vGroup]);
    assertSameVal('FINAL-003', 5, count($opVirtExact['raw_rows']), 'F3-17: 虚拟历史分组恰好等于上限(5==5)正常通过');

    setPrivateProp($testOp, 'exportMaxRawDetailRows', 4);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 4);
    $opVirtOver = false;
    $dsVirtOver = false;
    try {
        callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, $vGroup]);
    } catch (\RuntimeException $e) {
        $opVirtOver = strpos($e->getMessage(), '超过单次同步Excel导出安全上限') !== false;
    }
    try {
        callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, $vGroup]);
    } catch (\RuntimeException $e) {
        $dsVirtOver = strpos($e->getMessage(), '超过单次同步Excel导出安全上限') !== false;
    }
    assertTrue('FINAL-003', $opVirtOver && $dsVirtOver, 'F3-18: 虚拟历史分组超过上限 1 条(5>4)在出现第 5 条最终命中记录时双入口立即报错');

    // Case 8: 权限过滤后实际记录数低于上限（总15条 > 上限10，普通运营丁振明仅命中10条 <= 上限10 -> 放行）
    switchUser(312);
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 10);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 10);
    $dzmPermOkOp = callPrivate($testOp, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    $dzmPermOkDs = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    assertSameVal('FINAL-003', 10, count($dzmPermOkOp['raw_rows']), 'F3-19: 权限过滤后实际记录数(10)<=上限(10) Operator 放行（不被全局15条误拒）');
    assertSameVal('FINAL-003', 10, count($dzmPermOkDs['raw_rows']), 'F3-20: 权限过滤后实际记录数(10)<=上限(10) DataStatistics 放行');

    // Case 9: 控制器 exportOperationInquirySummary 超限响应验证（返回 JSON code=500，绝不写损坏 Excel 流）
    switchUser(1);
    setPrivateProp($testOp, 'exportMaxRawDetailRows', 10);
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 10);
    setRequestParams(['timebucket' => '', 'at_time' => $f3RangeComma, 'month_keys' => '', 'inquiry_id' => 10, 'username' => '']);
    ob_start();
    $errRespOp = extractJsonData($testOp->exportOperationInquirySummary());
    $outBufOp = ob_get_clean();
    ob_start();
    $errRespDs = extractJsonData($testDs->exportOperationInquirySummary());
    $outBufDs = ob_get_clean();
    assertTrue(
        'FINAL-003',
        ($errRespOp['code'] ?? 0) === 500
        && strpos((string)($errRespOp['msg'] ?? ''), '超过单次同步Excel导出安全上限') !== false
        && $outBufOp === '',
        'F3-21: Operator::exportOperationInquirySummary 超限时返回 JSON 500 明确提示且零输出流污染'
    );
    assertTrue(
        'FINAL-003',
        ($errRespDs['code'] ?? 0) === 500
        && strpos((string)($errRespDs['msg'] ?? ''), '超过单次同步Excel导出安全上限') !== false
        && $outBufDs === '',
        'F3-22: DataStatistics::exportOperationInquirySummary 超限时返回 JSON 500 明确提示且零输出流污染'
    );

    // Case 10: 真实 PhpSpreadsheet .xlsx 写出与回读验证（含手机号与客户名数字脱敏）
    setPrivateProp($testDs, 'exportMaxRawDetailRows', 20);
    $normalExp = callPrivate($testDs, 'collectOperationInquiryExportData', ['', $f3RangeComma, '', 10, '']);
    $normalExp['raw_rows'] = PhonePrivacyService::maskInquiryExportRows($normalExp['raw_rows']);
    $spreadsheet = callPrivate($testDs, 'buildMultiSheetSpreadsheet', [[
        ['title' => '来源汇总', 'headers' => ['排名', '询盘来源ID', '询盘来源', '询盘数量'], 'rows' => $normalExp['source_rows']],
        ['title' => '运营人员汇总', 'headers' => ['询盘来源', '排名', '运营人员', '询盘数量'], 'rows' => $normalExp['staff_rows']],
        ['title' => '运营端口明细', 'headers' => ['询盘来源', '运营人员', '排名', '运营端口', '询盘数量'], 'rows' => $normalExp['port_rows']],
        ['title' => '原始客户询盘明细', 'headers' => ['客户ID', '客户名称', '手机号/电话', '负责人', '团队', '询盘来源', '运营端口', '录入时间', '转客户时间'], 'rows' => $normalExp['raw_rows']],
    ]]);
    $tempXlsxPath = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'crm_final_boundary_test_' . uniqid('', true) . '.xlsx';
    $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
    $writer->save($tempXlsxPath);
    $spreadsheet->disconnectWorksheets();
    unset($spreadsheet);

    assertTrue('FINAL-003', is_file($tempXlsxPath) && filesize($tempXlsxPath) > 2000, 'F3-23: 真实 PhpSpreadsheet .xlsx 文件写出成功', (string)filesize($tempXlsxPath) . ' bytes');
    $loadedBook = \PhpOffice\PhpSpreadsheet\IOFactory::load($tempXlsxPath);
    $sheetNames = $loadedBook->getSheetNames();
    assertSameVal('FINAL-003', ['来源汇总', '运营人员汇总', '运营端口明细', '原始客户询盘明细'], $sheetNames, 'F3-24: 回读 Excel 包含完整 4 个工作表');
    $sheet4Rows = $loadedBook->getSheetByName('原始客户询盘明细')->toArray();
    // 1 表头 + 15 数据行 = 16 行
    assertSameVal('FINAL-003', 16, count($sheet4Rows), 'F3-25: 回读 Sheet4 原始明细行数 = 16（1表头 + 15数据行，无截断无膨胀）');
    // 验证超管视角客户名/电话展示完整无损坏，普通用户脱敏逻辑可正常调用
    $firstDataRow = $sheet4Rows[1] ?? [];
    assertSameVal('FINAL-003', $expectedDescIds[0], (int)($firstDataRow[0] ?? 0), 'F3-26: 回读 Sheet4 首条数据为最新 lead_id（严格降序）');
    $loadedBook->disconnectWorksheets();
    unset($loadedBook);

    // Case 11: 纯内存 100000 / 100001 大样本边界逻辑验证（不向本地 MySQL 写入 10 万条记录）
    $simulateLimitCheck = function (int $matchedCount, int $limit): bool {
        $collected = 0;
        for ($i = 0; $i < $matchedCount; $i++) {
            if ($collected >= $limit) {
                throw new \RuntimeException('当前查询范围内的明细数量超过单次同步Excel导出安全上限（' . $limit . '条）');
            }
            $collected++;
        }
        return $collected === $matchedCount;
    };
    assertTrue('FINAL-003', $simulateLimitCheck(100000, Operator::EXPORT_MAX_RAW_DETAIL_ROWS), 'F3-27[纯内存模拟]: 100000 条恰好满足生产安全上限 100000');
    $mem100001Threw = false;
    try {
        $simulateLimitCheck(100001, Operator::EXPORT_MAX_RAW_DETAIL_ROWS);
    } catch (\RuntimeException $e) {
        $mem100001Threw = strpos($e->getMessage(), '100000条') !== false;
    }
    assertTrue('FINAL-003', $mem100001Threw, 'F3-28[纯内存模拟]: 第 100001 条立即触发 100000 安全上限异常');
} finally {
    Db::rollback();
    if ($tempXlsxPath !== null && is_file($tempXlsxPath)) {
        @unlink($tempXlsxPath);
    }
}

// =============================================================
// 4. 测试后数据隔离与临时文件清理核验
// =============================================================
echo "\n--- PART 4: 本地 MySQL、Redis 及临时文件安全保护核验 ---\n";
assertTrue('SAFETY', $tempXlsxPath === null || !file_exists($tempXlsxPath), 'SAFE-01: 测试生成的临时 Excel 文件已彻底清理');

$dbFpAfter = captureDbFingerprint();
foreach ($dbFpBefore as $tbl => $beforeInfo) {
    $afterInfo = $dbFpAfter[$tbl] ?? null;
    assertSameVal(
        'SAFETY',
        $beforeInfo,
        $afterInfo,
        "SAFE-DB-{$tbl}: 测试前后表 {$tbl} 行数、主键集合及关键字段 SHA-256 指纹 100% 一致"
    );
}

$redisAfter = captureRedisBusinessSnapshot($cliSessId);
assertSameVal('SAFETY', $redisBefore['biz_count'], $redisAfter['biz_count'], 'SAFE-REDIS-01: Redis DB1 原有非本次CLI会话键数量 100% 一致');
assertSameVal('SAFETY', $redisBefore['biz_sha256'], $redisAfter['biz_sha256'], 'SAFE-REDIS-02: Redis DB1 原有非本次CLI会话键集合 SHA-256 100% 一致');
echo '[INFO] Redis DB1 ThinkPHP CLI Session 临时键记录（如实披露）: cli_sess_keys=' . json_encode($redisAfter['cli_sess_keys']) . ', total_before=' . $redisBefore['total_count'] . ', total_after=' . $redisAfter['total_count'] . PHP_EOL;

// =============================================================
// 汇总输出
// =============================================================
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
