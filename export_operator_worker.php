<?php
/**
 * 内贸版 CRM「运营管理 → 我的询盘 → 导出全部数据」后台常驻导出 Worker。
 *
 * 启动方式：
 *   php export_operator_worker.php
 * 可选参数（便于调试/自动化测试）：
 *   --once          处理 1 个任务（或空闲 1 轮）后退出
 *   --max-tasks=N   处理满 N 个任务后优雅退出（交给 Supervisor 自动拉起，防止长驻内存碎片）
 *   --block=N       BLPOP 阻塞秒数（默认 5，范围 1..15）
 */

if (PHP_SAPI !== 'cli') {
    http_response_code(403);
    exit('CLI only');
}

set_time_limit(0);

require __DIR__ . '/thinkphp/base.php';
\think\Container::get('app')->path(__DIR__ . '/application/')->initialize();

use app\admin\service\OperatorExportTaskService;

/**
 * 解析命令行参数。
 */
function export_worker_parse_args(array $argv): array
{
    $opts = [
        'once' => false,
        'max_tasks' => 0,
        'block' => 5,
    ];
    foreach (array_slice($argv, 1) as $arg) {
        if ($arg === '--once') {
            $opts['once'] = true;
        } elseif (strpos($arg, '--max-tasks=') === 0) {
            $opts['max_tasks'] = max(0, (int)substr($arg, 12));
        } elseif (strpos($arg, '--block=') === 0) {
            $opts['block'] = max(1, min(15, (int)substr($arg, 8)));
        }
    }
    return $opts;
}

/**
 * 识别明确的 MySQL 连接断开（2006 / 2013 / SQLSTATE 08S01）。
 */
function export_worker_is_db_connection_lost(\Throwable $e): bool
{
    $sqlstate = '';
    $driverCode = '';
    if ($e instanceof \PDOException && isset($e->errorInfo) && is_array($e->errorInfo)) {
        $sqlstate = isset($e->errorInfo[0]) ? (string)$e->errorInfo[0] : '';
        $driverCode = isset($e->errorInfo[1]) ? (string)$e->errorInfo[1] : '';
    }
    if (method_exists($e, 'getData')) {
        try {
            $data = $e->getData();
            if (is_array($data) && isset($data['PDO Error Info']) && is_array($data['PDO Error Info'])) {
                $pdoInfo = $data['PDO Error Info'];
                if ($sqlstate === '' && isset($pdoInfo['SQLSTATE'])) {
                    $sqlstate = (string)$pdoInfo['SQLSTATE'];
                }
                if ($driverCode === '' && isset($pdoInfo['Driver Error Code'])) {
                    $driverCode = (string)$pdoInfo['Driver Error Code'];
                }
            }
        } catch (\Throwable $ignore) {
        }
    }
    if ($driverCode === '2006' || $driverCode === '2013' || $sqlstate === '08S01') {
        return true;
    }
    $msg = strtolower($e->getMessage());
    return strpos($msg, 'server has gone away') !== false
        || strpos($msg, 'lost connection to mysql') !== false;
}

/**
 * 强制关闭失效 PDO 并重建 ThinkPHP 5.1 数据库连接，使用 SELECT 1 校验。
 */
function export_worker_force_db_reconnect(): bool
{
    try {
        try {
            $q = \think\Db::connect();
            if ($q && method_exists($q, 'getConnection')) {
                $conn = $q->getConnection();
                if ($conn && method_exists($conn, 'close')) {
                    $conn->close();
                }
            }
        } catch (\Throwable $ignore) {
        }
        \think\Db::connect([], true);
        \think\Db::query('SELECT 1');
        return true;
    } catch (\Throwable $e) {
        return false;
    }
}

/**
 * 输出单行脱敏运行日志（严禁打印手机号、客户名、SQL 参数或密码）。
 */
function export_worker_log(string $event, array $fields = []): void
{
    $line = '[' . date('Y-m-d H:i:s') . '] [operator_export_worker] event=' . $event;
    foreach ($fields as $k => $v) {
        if (!preg_match('/^[a-z0-9_]+$/i', (string)$k)) {
            continue;
        }
        $valStr = is_bool($v) ? ($v ? '1' : '0') : (string)$v;
        $valStr = preg_replace('/[\r\n\t]+/', ' ', $valStr);
        $line .= ' ' . $k . '=' . $valStr;
    }
    echo $line . PHP_EOL;
}

$opts = export_worker_parse_args($argv ?? []);
$workerId = 'op_exp_' . getmypid() . '_' . bin2hex(random_bytes(3));
$processedTasks = 0;
$reconnectAttempts = 0;
$lastCleanupAt = 0;

$redis = null;
try {
    $redis = OperatorExportTaskService::connectRedis();
} catch (\Throwable $e) {
    fwrite(STDERR, '[' . date('Y-m-d H:i:s') . "] [operator_export_worker] redis connect failed on startup\n");
    exit(1);
}

export_worker_log('started', [
    'worker_id' => $workerId,
    'pid' => getmypid(),
    'once' => $opts['once'],
    'max_tasks' => $opts['max_tasks'],
]);

// 启动时先清理一次过期文件与租约失效任务
try {
    $reclaimedInit = OperatorExportTaskService::reclaimStaleTasks($redis);
    $cleanedInit = OperatorExportTaskService::cleanupExpiredFiles($redis);
    $lastCleanupAt = time();
    if ($reclaimedInit > 0 || $cleanedInit > 0) {
        export_worker_log('startup_maintenance', [
            'reclaimed' => $reclaimedInit,
            'cleaned_files' => $cleanedInit,
        ]);
    }
} catch (\Throwable $ignore) {
}

while (true) {
    try {
        $now = time();
        if (($now - $lastCleanupAt) >= 60) {
            $cleaned = OperatorExportTaskService::cleanupExpiredFiles($redis, $now);
            $lastCleanupAt = $now;
            if ($cleaned > 0) {
                export_worker_log('cleanup', ['cleaned_files' => $cleaned]);
            }
        }

        $task = OperatorExportTaskService::claimNextTask($redis, $workerId, $opts['block']);
        $reconnectAttempts = 0;

        if ($task === null) {
            if ($opts['once']) {
                break;
            }
            continue;
        }

        $taskId = (string)($task['task_id'] ?? '');
        $ownerAdminId = (int)($task['owner_admin_id'] ?? 0);

        export_worker_log('task_claimed', [
            'task_id' => $taskId,
            'owner_admin_id' => $ownerAdminId,
            'attempts' => (int)($task['attempts'] ?? 1),
        ]);

        OperatorExportTaskService::executeClaimedTask($redis, $task, $workerId, [
            'logger' => 'export_worker_log',
            'is_db_lost' => 'export_worker_is_db_connection_lost',
            'reconnect_db' => 'export_worker_force_db_reconnect',
            'reconnect_redis' => function () {
                return OperatorExportTaskService::connectRedis();
            },
        ]);

        $processedTasks++;
        if (function_exists('gc_collect_cycles')) {
            gc_collect_cycles();
        }

        if ($opts['once'] || ($opts['max_tasks'] > 0 && $processedTasks >= $opts['max_tasks'])) {
            break;
        }
    } catch (\Throwable $e) {
        $reconnectAttempts++;
        export_worker_log('worker_loop_exception', [
            'attempt' => $reconnectAttempts,
            'exception_class' => get_class($e),
        ]);
        if ($opts['once'] || $reconnectAttempts > 10) {
            fwrite(STDERR, '[' . date('Y-m-d H:i:s') . "] [operator_export_worker] max reconnect attempts reached, exiting\n");
            exit(1);
        }
        sleep(min(5, $reconnectAttempts));
        try {
            $redis = OperatorExportTaskService::connectRedis();
        } catch (\Throwable $ignore) {
        }
    }
}

export_worker_log('stopped', [
    'worker_id' => $workerId,
    'processed_tasks' => $processedTasks,
]);
