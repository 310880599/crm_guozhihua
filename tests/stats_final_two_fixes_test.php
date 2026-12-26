<?php
/**
 * 内贸 CRM 全站统计准确性与软删除适配 —— 最终两处代码微调专项自动化测试
 *
 * 覆盖范围：
 * - FINAL-FIX-001：getTotalInquiryStats() 端口权限参数名必须使用共享 Service 的 allowed_port_ids
 * - FINAL-FIX-002：getYyLeadsSubQuery() 空权限/空匹配分支必须具备 a/l 双别名，避免 Unknown column 'l.id'
 *
 * 数据安全保障：
 * - 全部 MySQL 样本构造运行在单一 InnoDB 事务内，finally 强制 rollback
 * - 绝不执行 DDL/索引修改，绝不执行 Redis FLUSHALL/FLUSHDB 或删除原有业务键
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

use app\admin\controller\Operator;
use app\admin\service\OperatorInquiryScopeService;

$stats = [
    'ENV' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'FIX-001' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
    'FIX-002' => ['pass' => 0, 'fail' => 0, 'skip' => 0],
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

function buildPanelLeadWhere(string $day): array
{
    $start = $day . ' 00:00:00';
    $end = $day . ' 23:59:59';
    return [
        ['status', '=', 1],
        function ($query) use ($start, $end) {
            $query->where([['at_time', 'between time', [$start, $end]]])
                ->whereOr([['to_kh_time', 'between time', [$start, $end]]]);
        },
    ];
}

function portNameMap(array $stats): array
{
    $map = [];
    foreach ($stats as $row) {
        $map[(string)($row['port_name'] ?? '')] = (int)($row['count'] ?? 0);
    }
    return $map;
}

function statsContainPortName(array $stats, string $portName): bool
{
    foreach ($stats as $row) {
        $pn = (string)($row['port_name'] ?? '');
        $dn = (string)($row['display_name'] ?? '');
        if ($pn === $portName || strpos($pn, $portName) !== false || strpos($dn, $portName) !== false) {
            return true;
        }
    }
    return false;
}

function runYyStaffSelect($ctrl, array $where, $scope): array
{
    $rows = callPrivate($ctrl, 'getYyLeadsSubQuery', [$where, $scope])
        ->group('a.username,a.team_name,a.inquiry_id,a.port_id')
        ->field('a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num')
        ->select();
    return is_array($rows) ? $rows : (array)$rows;
}

function runYyTeamSelect($ctrl, array $where, $scope): array
{
    $rows = callPrivate($ctrl, 'getYyLeadsSubQuery', [$where, $scope])
        ->where('a.team_name', '<>', '')
        ->group('a.team_name')
        ->field('a.team_name,count(DISTINCT l.id) as yy_num')
        ->select();
    return is_array($rows) ? $rows : (array)$rows;
}

echo "=====================================================================\n";
echo "内贸 CRM 最终两处代码微调 —— 专项自动化测试\n";
echo "=====================================================================\n";

$dbName = (string)(Db::query('SELECT DATABASE() AS db')[0]['db'] ?? '');
$mysqlVer = (string)(Db::query('SELECT VERSION() AS v')[0]['v'] ?? '');
assertSameVal('ENV', 'crmneimao', $dbName, 'ENV-01: 当前数据库连接确为本地 crmneimao');
assertTrue('ENV', strpos($mysqlVer, '5.7') === 0, 'ENV-02: 当前本地 MySQL 版本为 5.7.x', $mysqlVer);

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

$opCtrl = makeController();
$testDay = '2034-07-07';
$rangeDash = $testDay . ' - ' . $testDay;
$lWhere = buildPanelLeadWhere($testDay);
$emptyDay = '2034-07-08';
$emptyRangeDash = $emptyDay . ' - ' . $emptyDay;
$emptyWhere = buildPanelLeadWhere($emptyDay);

Db::startTrans();
try {
    $adminSuper = switchUser(1);
    $orgVal = (string)($adminSuper['org'] ?? ',admin,');
    $ywRow = Db::table('admin')
        ->where('group_id', 'in', [10, 11])
        ->where('is_open', '=', 1)
        ->where('username', '<>', '')
        ->order('admin_id', 'asc')
        ->find();
    $ywUser = (string)$ywRow['username'];

    $dzm = Db::table('admin')->where('admin_id', 312)->find();
    $lph = Db::table('admin')->where('admin_id', 311)->find();
    $lb = Db::table('admin')->where('admin_id', 317)->find();
    assertSameVal('ENV', '丁振明', (string)($dzm['username'] ?? ''), 'ENV-04: 普通运营测试账号确为丁振明(312)');
    assertSameVal('ENV', '12,14', (string)($dzm['port_id'] ?? ''), 'ENV-05: 丁振明合法端口为 12,14');
    assertSameVal('ENV', '李鹏辉', (string)($lph['username'] ?? ''), 'ENV-06: 他人端口对照账号确为李鹏辉(311)');
    assertSameVal('ENV', '刘彪', (string)($lb['username'] ?? ''), 'ENV-07: 整C端特例账号确为刘彪(317)');

    $port12 = Db::table('crm_inquiry_port')->where('id', 12)->find();
    $port13 = Db::table('crm_inquiry_port')->where('id', 13)->find();
    $port14 = Db::table('crm_inquiry_port')->where('id', 14)->find();
    $port12Name = (string)($port12['port_name'] ?? '');
    $port13Name = (string)($port13['port_name'] ?? '');
    $port14Name = (string)($port14['port_name'] ?? '');
    assertTrue('ENV', $port12Name !== '' && $port13Name !== '' && $port14Name !== '', 'ENV-08: 端口 12/13/14 元数据存在');

    $nowTs = time();
    $disabledPortId = (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 10,
        'port_name' => 'FIX1_未授权停用端口',
        'status' => 1,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $cPort = Db::table('crm_inquiry_port')->where('inquiry_id', 12)->where('status', 0)->order('id', 'asc')->find();
    $cPortId = $cPort ? (int)$cPort['id'] : (int)Db::table('crm_inquiry_port')->insertGetId([
        'inquiry_id' => 12,
        'port_name' => 'FIX1_C正常端口',
        'status' => 0,
        'org' => $orgVal,
        'add_time' => $nowTs,
        'edit_time' => $nowTs,
        'submit_person' => 'admin',
    ]);
    $cPortName = (string)Db::table('crm_inquiry_port')->where('id', $cPortId)->value('port_name');

    $leadRows = [
        ['FIX1_单授权端口', '10', '12'],
        ['FIX1_授权加他人端口', '10', '12,13'],
        ['FIX1_同账号多合法端口', '10', '12,14'],
        ['FIX1_授权加未授权停用', '10', '12,' . $disabledPortId],
        ['FIX1_授权加未授权缺失', '10', '12,999988'],
        ['FIX1_仅他人端口', '10', '13'],
        ['FIX1_C端正常端口', '12', (string)$cPortId],
        ['FIX1_C端对照跨渠道', '10', '12'],
    ];
    foreach ($leadRows as $item) {
        Db::table('crm_leads')->insert([
            'kh_name' => $item[0],
            'pr_user' => $ywUser,
            'inquiry_id' => $item[1],
            'port_id' => $item[2],
            'status' => 1,
            'issuccess' => 0,
            'at_time' => $testDay . ' 10:00:00',
            'to_kh_time' => $testDay . ' 10:00:00',
        ]);
    }

    $emptyAid = (int)Db::table('admin')->insertGetId([
        'username' => 'FIX2_空端口运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '亮剑队',
        'org' => $orgVal,
        'inquiry_id' => '10',
        'port_id' => '',
        'is_open' => 1,
    ]);
    $invalidAid = (int)Db::table('admin')->insertGetId([
        'username' => 'FIX2_无效端口运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '亮剑队',
        'org' => $orgVal,
        'inquiry_id' => '10',
        'port_id' => 'abc,xyz',
        'is_open' => 1,
    ]);
    $noChannelAid = (int)Db::table('admin')->insertGetId([
        'username' => 'FIX2_无渠道运营',
        'pwd' => md5('test_unused'),
        'group_id' => 12,
        'team_name' => '亮剑队',
        'org' => $orgVal,
        'inquiry_id' => '',
        'port_id' => '12',
        'is_open' => 1,
    ]);

    echo "\n--- PART 1: FINAL-FIX-001 getTotalInquiryStats 端口权限参数 ---\n";

    $src = file_get_contents(dirname(__DIR__) . '/application/admin/controller/Operator.php');
    assertTrue('FIX-001', strpos($src, "'allowed_port_ids'") !== false, 'F1-01: Operator.php 已使用共享协议参数名 allowed_port_ids');
    assertTrue(
        'FIX-001',
        preg_match("/summarizeLeadPortAttributions\\(\\s*\\\$leadsByInquiry\\[\\\$inquiry_id\\][\\s\\S]{0,400}'allowed_port_set'\\s*=>/", $src) !== 1,
        'F1-02: getTotalInquiryStats 调用处不再把 allowed_port_set 传给共享 summarizeLeadPortAttributions'
    );

    $svcRef = new \ReflectionMethod(OperatorInquiryScopeService::class, 'summarizeLeadPortAttributions');
    $svcDoc = (string)$svcRef->getDocComment();
    assertTrue('FIX-001', strpos($svcDoc, 'allowed_port_ids') !== false, 'F1-03: 共享 Service 真实参数协议为 allowed_port_ids');

    // 丁振明：核心缺陷样本 port_id='12,13'
    $dzmRow = switchUser(312);
    $dzmScope = OperatorInquiryScopeService::resolveScope($dzmRow);
    assertSameVal('FIX-001', 'channel_ports', (string)($dzmScope['mode'] ?? ''), 'F1-04: 丁振明权限模式为 channel_ports');
    $dzmSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $dzmStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$lWhere, $dzmScope, &$dzmSummary]);
    $dzmPortMap = portNameMap((array)$dzmStats);

    // 丁振明命中：单12、12+13、12+14、12+停用、12+缺失、C端对照跨渠道中的端口12 => 唯一询盘 6
    // 仅他人端口 13 与 C 端询盘不得计入
    assertSameVal('FIX-001', 6, (int)($dzmSummary['unique_lead_count'] ?? -1), 'F1-05: 丁振明 getTotalInquiryStats 唯一询盘数 = 6');
    assertTrue('FIX-001', statsContainPortName((array)$dzmStats, $port12Name), 'F1-06: 丁振明端口汇总包含授权端口 12');
    assertTrue('FIX-001', !statsContainPortName((array)$dzmStats, $port13Name), 'F1-07: 丁振明端口汇总不得出现无权端口 13');
    assertTrue('FIX-001', !statsContainPortName((array)$dzmStats, 'FIX1_未授权停用端口'), 'F1-08: 丁振明端口汇总不得出现未授权停用端口');
    assertTrue('FIX-001', !statsContainPortName((array)$dzmStats, '端口记录已缺失(ID:999988)'), 'F1-09: 丁振明端口汇总不得出现未授权缺失端口 999988');
    assertSameVal('FIX-001', 6, (int)($dzmPortMap[$port12Name] ?? -1), 'F1-10: 授权端口 12 归属数量 = 6（5条竞价混合/单端口 + 1条对照跨渠道样本）');
    assertSameVal('FIX-001', 1, (int)($dzmPortMap[$port14Name] ?? -1), 'F1-11: 同账号另一合法端口 14 归属数量 = 1');
    assertSameVal('FIX-001', 7, (int)($dzmSummary['port_attribution_total'] ?? -1), 'F1-12: 丁振明端口归属次数 = 7（端口12×6 + 端口14×1）');

    // 单询盘关联单个授权端口：隔离核对
    $singleWhere = $lWhere;
    $singleWhere[] = ['kh_name', '=', 'FIX1_单授权端口'];
    $singleSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $singleStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$singleWhere, $dzmScope, &$singleSummary]);
    assertSameVal('FIX-001', 1, (int)($singleSummary['unique_lead_count'] ?? -1), 'F1-13: 单询盘单授权端口唯一询盘数 = 1');
    assertSameVal('FIX-001', 1, (int)($singleSummary['port_attribution_total'] ?? -1), 'F1-14: 单询盘单授权端口归属次数 = 1');
    assertTrue('FIX-001', statsContainPortName((array)$singleStats, $port12Name) && !statsContainPortName((array)$singleStats, $port13Name), 'F1-15: 单询盘单授权端口仅返回端口 12');

    $mixWhere = $lWhere;
    $mixWhere[] = ['kh_name', '=', 'FIX1_授权加他人端口'];
    $mixSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $mixStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$mixWhere, $dzmScope, &$mixSummary]);
    $mixPortMap = portNameMap((array)$mixStats);
    assertSameVal('FIX-001', 1, (int)($mixSummary['unique_lead_count'] ?? -1), 'F1-16: 核心样本 port_id=12,13 唯一询盘数量 = 1');
    assertSameVal('FIX-001', 1, (int)($mixPortMap[$port12Name] ?? -1), 'F1-17: 核心样本授权端口 12 归属数量 = 1');
    assertTrue('FIX-001', !isset($mixPortMap[$port13Name]), 'F1-18: 核心样本无权端口 13 不得出现在 getTotalInquiryStats 返回的端口汇总中');
    assertSameVal('FIX-001', 1, (int)($mixSummary['port_attribution_total'] ?? -1), 'F1-19: 核心样本端口归属次数 = 1，不再把他人端口计入');

    $ownMultiWhere = $lWhere;
    $ownMultiWhere[] = ['kh_name', '=', 'FIX1_同账号多合法端口'];
    $ownMultiSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $ownMultiStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$ownMultiWhere, $dzmScope, &$ownMultiSummary]);
    $ownMultiMap = portNameMap((array)$ownMultiStats);
    assertSameVal('FIX-001', 1, (int)($ownMultiSummary['unique_lead_count'] ?? -1), 'F1-20: 同账号多合法端口唯一询盘数 = 1');
    assertSameVal('FIX-001', 1, (int)($ownMultiMap[$port12Name] ?? -1), 'F1-21: 同账号多合法端口保留端口 12');
    assertSameVal('FIX-001', 1, (int)($ownMultiMap[$port14Name] ?? -1), 'F1-22: 同账号多合法端口保留端口 14');
    assertSameVal('FIX-001', 2, (int)($ownMultiSummary['port_attribution_total'] ?? -1), 'F1-23: 同账号多合法端口归属次数 = 2');

    $disabledMixWhere = $lWhere;
    $disabledMixWhere[] = ['kh_name', '=', 'FIX1_授权加未授权停用'];
    $disabledMixSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $disabledMixStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$disabledMixWhere, $dzmScope, &$disabledMixSummary]);
    assertSameVal('FIX-001', 1, (int)($disabledMixSummary['unique_lead_count'] ?? -1), 'F1-24: 授权端口+未授权停用端口唯一询盘数 = 1');
    assertTrue('FIX-001', statsContainPortName((array)$disabledMixStats, $port12Name) && !statsContainPortName((array)$disabledMixStats, 'FIX1_未授权停用端口'), 'F1-25: 仅保留授权端口 12，排除未授权停用端口');

    $missingMixWhere = $lWhere;
    $missingMixWhere[] = ['kh_name', '=', 'FIX1_授权加未授权缺失'];
    $missingMixSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $missingMixStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$missingMixWhere, $dzmScope, &$missingMixSummary]);
    assertSameVal('FIX-001', 1, (int)($missingMixSummary['unique_lead_count'] ?? -1), 'F1-26: 授权端口+未授权缺失端口唯一询盘数 = 1');
    assertTrue('FIX-001', statsContainPortName((array)$missingMixStats, $port12Name) && !statsContainPortName((array)$missingMixStats, '端口记录已缺失(ID:999988)'), 'F1-27: 仅保留授权端口 12，排除未授权缺失端口');

    // 无合法端口：mode=empty 与显式空数组协议
    $emptyAdmin = switchUser($emptyAid);
    $emptyScope = OperatorInquiryScopeService::resolveScope($emptyAdmin);
    assertSameVal('FIX-001', 'empty', (string)($emptyScope['mode'] ?? ''), 'F1-28: 无端口运营账号 resolveScope.mode = empty');
    $emptySummary = ['unique_lead_count' => -1, 'port_attribution_total' => -1, 'has_multi_port' => true];
    $emptyStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$lWhere, $emptyScope, &$emptySummary]);
    assertSameVal('FIX-001', [], $emptyStats, 'F1-29: 无合法端口权限 getTotalInquiryStats 返回空结果');
    assertSameVal('FIX-001', 0, (int)($emptySummary['unique_lead_count'] ?? -1), 'F1-30: 无合法端口权限唯一询盘数 = 0');

    $emptyArrayScope = ['mode' => 'channel_ports', 'inquiry_id' => 10, 'port_ids' => [], 'is_c_end_manager' => false];
    $emptyArraySummary = ['unique_lead_count' => -1, 'port_attribution_total' => -1, 'has_multi_port' => true];
    $emptyArrayStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$lWhere, $emptyArrayScope, &$emptyArraySummary]);
    assertSameVal('FIX-001', [], $emptyArrayStats, 'F1-31: channel_ports 且 port_ids=[] 必须返回空结果，不得提升为全局权限');
    assertSameVal('FIX-001', 0, (int)($emptyArraySummary['unique_lead_count'] ?? -1), 'F1-32: 空端口数组合法权限唯一询盘数 = 0');

    // 刘彪整 C 端：null 表示不追加端口级限制，但仍只能统计 C 端
    $lbRow = switchUser(317);
    $lbScope = OperatorInquiryScopeService::resolveScope($lbRow);
    assertSameVal('FIX-001', 'whole_channel', (string)($lbScope['mode'] ?? ''), 'F1-33: 刘彪权限模式保持 whole_channel');
    assertSameVal('FIX-001', 12, (int)($lbScope['inquiry_id'] ?? 0), 'F1-34: 刘彪整 C 端锁定 inquiry_id=12');
    $lbSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $lbStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$lWhere, $lbScope, &$lbSummary]);
    assertSameVal('FIX-001', 1, (int)($lbSummary['unique_lead_count'] ?? -1), 'F1-35: 刘彪整 C 端仅统计 C 端测试询盘 = 1');
    assertTrue('FIX-001', statsContainPortName((array)$lbStats, $cPortName), 'F1-36: 刘彪整 C 端正常统计 C 端端口');
    assertTrue('FIX-001', !statsContainPortName((array)$lbStats, $port12Name) && !statsContainPortName((array)$lbStats, $port13Name), 'F1-37: 刘彪不得跨渠道统计竞价端口 12/13');

    // 超管全局：scope=null，allowed_port_ids 保持 null，不得丢失合法端口
    switchUser(1);
    $superSummary = ['unique_lead_count' => 0, 'port_attribution_total' => 0, 'has_multi_port' => false];
    $superStats = callPrivate($opCtrl, 'getTotalInquiryStats', [$lWhere, null, &$superSummary]);
    $superPortMap = portNameMap((array)$superStats);
    assertTrue('FIX-001', (int)($superSummary['unique_lead_count'] ?? 0) >= 8, 'F1-38: 超管全局唯一询盘数覆盖本批测试样本');
    assertTrue('FIX-001', isset($superPortMap[$port12Name]) && isset($superPortMap[$port13Name]), 'F1-39: 超管全局统计同时保留端口 12 与端口 13');
    assertTrue('FIX-001', statsContainPortName((array)$superStats, 'FIX1_未授权停用端口（已停用）') || statsContainPortName((array)$superStats, 'FIX1_未授权停用端口'), 'F1-40: 超管全局仍保留历史停用端口统计');
    assertTrue('FIX-001', statsContainPortName((array)$superStats, '端口记录已缺失(ID:999988)'), 'F1-41: 超管全局仍保留缺失端口统计');

    // 页面链路：getPanelData 实际调用 getTotalInquiryStats
    switchUser(312);
    $dzmPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
    $dzmPanelStats = (array)($dzmPanel['total_inquiry_stats'] ?? []);
    $dzmPanelSummary = (array)($dzmPanel['total_inquiry_stats_summary'] ?? []);
    assertSameVal('FIX-001', 6, (int)($dzmPanelSummary['unique_lead_count'] ?? -1), 'F1-42: 丁振明控制面板页面唯一询盘数 = 6');
    assertTrue('FIX-001', statsContainPortName($dzmPanelStats, $port12Name) && !statsContainPortName($dzmPanelStats, $port13Name), 'F1-43: 控制面板总询盘统计与合法端口范围一致，不出现无权端口 13');
    assertSameVal('FIX-001', 7, (int)($dzmPanelSummary['port_attribution_total'] ?? -1), 'F1-44: 控制面板端口归属次数与合法统计范围一致 = 7');

    echo "\n--- PART 2: FINAL-FIX-002 空权限查询 a/l 别名 ---\n";

    $emptyModeScope = ['mode' => 'empty', 'inquiry_id' => 0, 'port_ids' => [], 'is_c_end_manager' => false];
    switchUser($emptyAid);
    $emptySql = '';
    $emptyStaffOk = false;
    $emptyStaffErr = '';
    try {
        $emptySql = (string)callPrivate($opCtrl, 'getYyLeadsSubQuery', [$lWhere, $emptyModeScope])
            ->group('a.username,a.team_name,a.inquiry_id,a.port_id')
            ->field('a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num')
            ->fetchSql(true)
            ->select();
        $emptyStaffRows = runYyStaffSelect($opCtrl, $lWhere, $emptyModeScope);
        $emptyTeamRows = runYyTeamSelect($opCtrl, $lWhere, $emptyModeScope);
        $emptyStaffOk = true;
    } catch (\Throwable $e) {
        $emptyStaffErr = $e->getMessage();
        $emptyStaffRows = null;
        $emptyTeamRows = null;
    }
    echo '[SQL] FIX-002 empty-mode SQL=' . $emptySql . PHP_EOL;
    assertTrue('FIX-002', $emptyStaffOk, 'F2-01: scope.mode=empty 时人员汇总 SQL 可在 MySQL 5.7 执行', $emptyStaffErr);
    assertTrue('FIX-002', strpos($emptySql, 'l.id') !== false && (strpos($emptySql, '`l`') !== false || strpos($emptySql, ' l ') !== false || preg_match('/\bl\b/', $emptySql) === 1), 'F2-02: 空权限查询 SQL 已定义询盘表别名 l');
    assertTrue('FIX-002', strpos($emptySql, '1=0') !== false || strpos($emptySql, '1 = 0') !== false, 'F2-03: 空权限查询仍保持 1=0 空集语义');
    assertSameVal('FIX-002', 0, is_array($emptyStaffRows) ? count($emptyStaffRows) : -1, 'F2-04: scope.mode=empty 人员汇总返回空数组');
    assertSameVal('FIX-002', 0, is_array($emptyTeamRows) ? count($emptyTeamRows) : -1, 'F2-05: scope.mode=empty 团队汇总返回空数组');

    $explainRows = [];
    if ($emptySql !== '') {
        $explainRows = Db::query('EXPLAIN ' . $emptySql);
        echo '[EXPLAIN] ' . json_encode($explainRows, JSON_UNESCAPED_UNICODE) . PHP_EOL;
    }
    $impossible = false;
    foreach ((array)$explainRows as $er) {
        $extra = strtolower((string)($er['Extra'] ?? $er['extra'] ?? ''));
        $rowsEst = (string)($er['rows'] ?? '');
        if (strpos($extra, 'impossible where') !== false || $rowsEst === '0') {
            $impossible = true;
        }
    }
    assertTrue('FIX-002', $impossible || $emptySql === '', 'F2-06: 空查询执行计划显示 Impossible WHERE 或 0 行，未做无意义全表扫描');

    $emptyPanelOk = false;
    $emptyPanelErr = '';
    $emptyPanel = [];
    try {
        $emptyPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
        $emptyPanelOk = true;
    } catch (\Throwable $e) {
        $emptyPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $emptyPanelOk, 'F2-07: 无端口运营账号 getPanelData 不再抛出 Unknown column 错误', $emptyPanelErr);
    assertSameVal('FIX-002', 0, count((array)($emptyPanel['yy_data']['list'] ?? ['x'])), 'F2-08: 无端口运营账号人员询盘统计为空');
    assertSameVal('FIX-002', 0, count((array)($emptyPanel['yy_data']['total'] ?? ['x'])), 'F2-09: 无端口运营账号团队询盘统计为空');
    assertSameVal('FIX-002', 0, (int)($emptyPanel['yy_data']['summary']['unique_lead_count'] ?? -1), 'F2-10: 无端口运营账号唯一询盘数量 = 0');
    assertSameVal('FIX-002', 0, (int)($emptyPanel['total_inquiry_stats_summary']['port_attribution_total'] ?? -1), 'F2-11: 无端口运营账号端口归属次数 = 0');
    assertSameVal('FIX-002', [], (array)($emptyPanel['total_inquiry_stats'] ?? ['x']), 'F2-12: 无端口运营账号总询盘统计为空数组');

    $invalidAdmin = switchUser($invalidAid);
    $invalidScope = OperatorInquiryScopeService::resolveScope($invalidAdmin);
    assertSameVal('FIX-002', 'empty', (string)($invalidScope['mode'] ?? ''), 'F2-13: 无效端口字符串 resolveScope.mode = empty');
    $invalidPanelOk = false;
    $invalidPanelErr = '';
    $invalidPanel = [];
    try {
        $invalidPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
        $invalidPanelOk = true;
    } catch (\Throwable $e) {
        $invalidPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $invalidPanelOk, 'F2-14: 无效端口运营账号控制面板可正常统计', $invalidPanelErr);
    assertSameVal('FIX-002', 0, (int)($invalidPanel['yy_data']['summary']['unique_lead_count'] ?? -1), 'F2-15: 无效端口运营账号唯一询盘数量 = 0');

    $noChannelAdmin = switchUser($noChannelAid);
    $noChannelScope = OperatorInquiryScopeService::resolveScope($noChannelAdmin);
    assertSameVal('FIX-002', 'empty', (string)($noChannelScope['mode'] ?? ''), 'F2-16: 无合法渠道配置 resolveScope.mode = empty');
    $noChannelPanelOk = false;
    $noChannelPanelErr = '';
    $noChannelPanel = [];
    try {
        $noChannelPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
        $noChannelPanelOk = true;
    } catch (\Throwable $e) {
        $noChannelPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $noChannelPanelOk, 'F2-17: 无合法渠道运营账号控制面板可正常统计', $noChannelPanelErr);
    assertSameVal('FIX-002', 0, (int)($noChannelPanel['yy_data']['summary']['unique_lead_count'] ?? -1), 'F2-18: 无合法渠道运营账号唯一询盘数量 = 0');

    switchUser(1);
    $noMatchScope = ['mode' => 'channel_ports', 'inquiry_id' => 999991, 'port_ids' => ['12'], 'is_c_end_manager' => false];
    $noMatchOk = false;
    $noMatchErr = '';
    $noMatchStaff = null;
    $noMatchTeam = null;
    $noMatchSql = '';
    try {
        $noMatchSql = (string)callPrivate($opCtrl, 'getYyLeadsSubQuery', [$lWhere, $noMatchScope])
            ->group('a.username,a.team_name,a.inquiry_id,a.port_id')
            ->field('a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num')
            ->fetchSql(true)
            ->select();
        $noMatchStaff = runYyStaffSelect($opCtrl, $lWhere, $noMatchScope);
        $noMatchTeam = runYyTeamSelect($opCtrl, $lWhere, $noMatchScope);
        $noMatchOk = true;
    } catch (\Throwable $e) {
        $noMatchErr = $e->getMessage();
    }
    echo '[SQL] FIX-002 joinConditions/matchedAdminIds empty SQL=' . $noMatchSql . PHP_EOL;
    assertTrue('FIX-002', $noMatchOk, 'F2-19: joinConditions/matchedAdminIds 为空时人员与团队汇总 SQL 可执行', $noMatchErr);
    assertSameVal('FIX-002', 0, is_array($noMatchStaff) ? count($noMatchStaff) : -1, 'F2-20: joinConditions 为空时人员汇总返回空数组');
    assertSameVal('FIX-002', 0, is_array($noMatchTeam) ? count($noMatchTeam) : -1, 'F2-21: matchedAdminIds 为空时团队汇总返回空数组');

    $dzmAdmin = switchUser(312);
    $dzmScope2 = OperatorInquiryScopeService::resolveScope($dzmAdmin);
    $noLeadPanelOk = false;
    $noLeadPanelErr = '';
    $noLeadPanel = [];
    try {
        $noLeadPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $emptyRangeDash]]]);
        $noLeadPanelOk = true;
    } catch (\Throwable $e) {
        $noLeadPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $noLeadPanelOk, 'F2-22: 有合法权限但当前时间范围没有询盘时控制面板正常返回', $noLeadPanelErr);
    $dzmEmptyStaff = runYyStaffSelect($opCtrl, $emptyWhere, $dzmScope2);
    $dzmEmptyTeam = runYyTeamSelect($opCtrl, $emptyWhere, $dzmScope2);
    $dzmEmptyStaffSum = array_sum(array_map('intval', array_column($dzmEmptyStaff, 'yy_num')));
    $dzmEmptyTeamSum = array_sum(array_map('intval', array_column($dzmEmptyTeam, 'yy_num')));
    assertSameVal('FIX-002', 0, $dzmEmptyStaffSum, 'F2-23: 有合法权限但无询盘时人员汇总数 = 0');
    assertSameVal('FIX-002', 0, $dzmEmptyTeamSum, 'F2-24: 有合法权限但无询盘时团队汇总数 = 0');
    assertSameVal('FIX-002', 0, (int)($noLeadPanel['yy_data']['summary']['unique_lead_count'] ?? -1), 'F2-25: 有合法权限但无询盘时控制面板唯一询盘数 = 0');

    $dzmHasLeadPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
    assertTrue('FIX-002', (int)($dzmHasLeadPanel['yy_data']['summary']['unique_lead_count'] ?? 0) > 0, 'F2-26: 普通运营有合法端口时控制面板正常统计');
    $dzmStaffRows = runYyStaffSelect($opCtrl, $lWhere, $dzmScope2);
    $dzmTeamRows = runYyTeamSelect($opCtrl, $lWhere, $dzmScope2);
    assertTrue('FIX-002', count($dzmStaffRows) > 0, 'F2-27: 普通运营人员汇总查询正常返回');
    assertTrue('FIX-002', count($dzmTeamRows) > 0, 'F2-28: 普通运营团队汇总查询正常返回');
    $dzmStaffNames = array_column($dzmStaffRows, 'username');
    assertTrue('FIX-002', in_array('丁振明', $dzmStaffNames, true) && !in_array('李鹏辉', $dzmStaffNames, true), 'F2-29: 普通运营人员汇总仅含本人，不泄露李鹏辉');

    switchUser(317);
    $lbPanelOk = false;
    $lbPanelErr = '';
    $lbPanel = [];
    try {
        $lbPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
        $lbPanelOk = true;
    } catch (\Throwable $e) {
        $lbPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $lbPanelOk, 'F2-30: 刘彪整 C 端控制面板正常统计', $lbPanelErr);
    assertSameVal('FIX-002', 1, (int)($lbPanel['yy_data']['summary']['unique_lead_count'] ?? -1), 'F2-31: 刘彪整 C 端控制面板唯一询盘数 = 1');
    $lbStaff = runYyStaffSelect($opCtrl, $lWhere, OperatorInquiryScopeService::resolveScope($lb));
    $lbTeam = runYyTeamSelect($opCtrl, $lWhere, OperatorInquiryScopeService::resolveScope($lb));
    assertTrue('FIX-002', is_array($lbStaff) && is_array($lbTeam), 'F2-32: 刘彪人员/团队汇总查询可执行');

    switchUser(1);
    $superPanelOk = false;
    $superPanelErr = '';
    $superPanel = [];
    try {
        $superPanel = callPrivate($opCtrl, 'getPanelData', [['keyword' => ['at_time' => $rangeDash]]]);
        $superPanelOk = true;
    } catch (\Throwable $e) {
        $superPanelErr = $e->getMessage();
    }
    assertTrue('FIX-002', $superPanelOk, 'F2-33: 超级管理员控制面板正常统计', $superPanelErr);
    assertTrue('FIX-002', (int)($superPanel['yy_data']['summary']['unique_lead_count'] ?? 0) >= 8, 'F2-34: 超级管理员控制面板唯一询盘数覆盖本批样本');
    $superStaff = runYyStaffSelect($opCtrl, $lWhere, null);
    $superTeam = runYyTeamSelect($opCtrl, $lWhere, null);
    assertTrue('FIX-002', count($superStaff) > 0, 'F2-35: 超级管理员运营人员汇总查询正常');
    assertTrue('FIX-002', count($superTeam) > 0, 'F2-36: 超级管理员运营团队汇总查询正常');
    $superStaffNames = array_column($superStaff, 'username');
    assertTrue('FIX-002', in_array('丁振明', $superStaffNames, true) && in_array('李鹏辉', $superStaffNames, true), 'F2-37: 超级管理员人员汇总同时保留丁振明与李鹏辉');
} finally {
    Db::rollback();
}

echo "\n--- PART 3: 本地 MySQL、Redis 安全保护核验 ---\n";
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
