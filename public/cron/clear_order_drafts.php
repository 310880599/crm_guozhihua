<?php
/**
 * 订单草稿每日自动清理脚本（供宝塔计划任务调用）
 *
 * 安全清理口径：
 * - 保持原清理期限（$keepDays = 1）；
 * - 候选查询与事务锁内均双重确认：真正未审核草稿（check_status=0 且 status∈{'草稿',''}）、
 *   is_deleted=0、COALESCE(ut_time, create_time) < cutoff，且无发货等业务关联；
 * - 候选 ID 不直接作为最终删除名单；加行锁后重检状态和时间，跳过刚提交/刚保存或状态冲突记录；
 * - 按主键 id 升序游标推进，确保持续被跳过的异常记录不会引发无限循环。
 */

// 保留天数：1=只保留今天草稿清理昨天及更早；3/7 等=保留最近 N 天的草稿
$keepDays = 1;

$batchSize = 500;
$logFile   = __DIR__ . '/clear_order_drafts.log';

define('APP_PATH', __DIR__ . '/../../application/');
require __DIR__ . '/../../thinkphp/base.php';
\think\Container::get('app')->path(APP_PATH)->initialize();

use app\admin\service\OrderRecycleService;

function logLine($msg, $logFile) {
    $line = '[' . date('Y-m-d H:i:s') . '] ' . $msg . "\n";
    @file_put_contents($logFile, $line, FILE_APPEND | LOCK_EX);
}

$startTime = date('Y-m-d H:i:s');
if ($keepDays <= 1) {
    $cutoff = date('Y-m-d 00:00:00');
} else {
    $cutoff = date('Y-m-d 00:00:00', strtotime("-{$keepDays} days"));
}

logLine("======== 开始清理 ========", $logFile);
logLine("开始时间: {$startTime}, cutoff: {$cutoff}, keepDays: {$keepDays}", $logFile);

$totalDeleted = 0;
$totalSkipped = 0;
$lastId = 0;

try {
    $abnormalCount = OrderRecycleService::countAbnormalExpiredDraftCandidates($cutoff);
    if ($abnormalCount > 0) {
        logLine("告警：检测到 {$abnormalCount} 条 check_status=0 但 status 非草稿/空的异常过期记录，已按 Fail-Closed 规则跳过，请人工核查。", $logFile);
    }

    while (true) {
        $batch = OrderRecycleService::cleanExpiredDraftsBatch($cutoff, $batchSize, $lastId);
        $candidateCount = count($batch['candidate_ids']);
        if ($candidateCount === 0) {
            break;
        }

        $deletedCount = count($batch['deleted_ids']);
        $skippedCount = count($batch['skipped']);
        $totalDeleted += $deletedCount;
        $totalSkipped += $skippedCount;

        logLine("本批候选: {$candidateCount} 条，安全删除: {$deletedCount} 条，跳过: {$skippedCount} 条（游标 id: {$lastId} -> {$batch['next_last_id']}）", $logFile);

        if (!empty($batch['skipped'])) {
            foreach ($batch['skipped'] as $skipId => $skipReason) {
                logLine("  跳过记录 id={$skipId}: {$skipReason}", $logFile);
            }
        }

        // 循环进度防死循环保护：游标未前进则立即终止
        if ((int)$batch['next_last_id'] <= $lastId) {
            logLine("告警：游标未前进（lastId={$lastId}, nextLastId={$batch['next_last_id']}），已强制结束循环。", $logFile);
            break;
        }
        $lastId = (int)$batch['next_last_id'];

        if (empty($batch['has_more'])) {
            break;
        }
    }

    logLine("总删除数量: {$totalDeleted}，总跳过数量: {$totalSkipped}", $logFile);
    logLine("======== 清理结束 ========" . "\n", $logFile);
} catch (\Throwable $e) {
    logLine("异常: " . $e->getMessage(), $logFile);
    logLine("======== 清理异常结束 ========" . "\n", $logFile);
}
