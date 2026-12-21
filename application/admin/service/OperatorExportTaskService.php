<?php

namespace app\admin\service;

/**
 * 「运营管理 → 我的询盘」后台异步导出任务编排 Service（Redis 队列 + 状态机 + 任务级 Fencing + 隔离临时文件管理）。
 *
 * 关键安全与可靠性保障：
 * 1. task_id 为 32 位加密随机十六进制串，仅在 Redis 中按 admin_id 绑定所有权（先绑 owner 再入队）；
 * 2. 下载与状态查询均强校验 owner_admin_id === current_admin_id，跨账号统一按不存在处理；
 * 3. 下载接口仅接受 task_id，实际文件路径仅由 Redis 已提交的受控 file_key（与 task_id 强绑定）在 Web 根目录外推导；
 * 4. 每次领取生成独立 16 位 lease_token（fencing token）与独立尝试产物路径 export_<taskId>_a<attempt>_<leaseToken>_r<round>.xlsx；
 *    续约、ZIP 打包前后校验、completeTask、failTask 均在 Redis Lua 中强校验 status/worker_id/lease_token/lease_expire_at；
 * 5. 不同尝试/Worker 的临时文件与成品文件完全隔离，旧 Worker 永不覆盖、改名或删除新 Worker 文件；
 *    所有清理操作均核验当前任务归属与已发布 file_key，Redis 不可用时采取保守跳过策略；
 * 6. 单用户并发防重（同条件幂等复用，异条件提示排队中）+ 全局队列长度上限 + 下载保护计数；对外错误信息全部走白名单映射。
 */
class OperatorExportTaskService
{
    const REDIS_PREFIX = 'crm_in_op_export:';

    /** Worker 处理租约时长（秒），每批及打包前后续约 */
    const LEASE_TTL = 60;

    /** 单任务最大尝试次数（含首次 + Worker 异常重启自动恢复 1 次） */
    const MAX_ATTEMPTS = 2;

    /** pending 状态最长等待时间（秒），超时未领取则明确失败并释放用户锁 */
    const PENDING_TIMEOUT = 180;

    /** 导出完成文件与任务元数据保留时长（秒，默认 30 分钟） */
    const FILE_RETENTION_TTL = 1800;

    /** 失败任务元数据保留时长（秒，默认 10 分钟） */
    const FAILED_TASK_TTL = 600;

    /** 活跃任务与归属键基础 TTL（秒） */
    const ACTIVE_TASK_TTL = 3600;

    /** 单次下载租约最大保护时间（秒） */
    const DOWNLOAD_LEASE_TTL = 600;

    /** Worker 心跳 TTL（秒） */
    const WORKER_HEARTBEAT_TTL = 30;

    /** 全局最大排队长度 */
    const MAX_QUEUE_LENGTH = 50;

    /** 失效/被取代尝试的遗留文件清理宽限期（秒） */
    const STALE_ATTEMPT_CLEANUP_GRACE = 30;

    /** 白名单用户可见错误信息（严禁向前端透出路径/SQL/堆栈） */
    const SAFE_ERROR_MESSAGES = [
        'NO_DATA' => '没有可导出的数据',
        'PERMISSION_DENIED' => '当前账号无权导出或账号状态已变更，请重新登录后重试',
        'DISK_UNAVAILABLE' => '导出临时存储不可用，请联系管理员检查',
        'ROW_LIMIT_EXCEEDED' => '导出数据量超过单次最大限制，请缩小筛选范围后重试',
        'DB_ERROR' => '查询导出数据异常，请稍后重试',
        'WRITE_ERROR' => '生成导出文件失败，请稍后重试',
        'WORKER_INTERRUPTED' => '导出任务处理中断，请重新发起导出',
        'TASK_TIMEOUT' => '导出任务等待超时，后台服务可能繁忙或未就绪，请稍后重试',
        'FILE_EXPIRED' => '导出文件已过期或已被清理，请重新发起导出',
        'QUEUE_BUSY' => '当前导出排队任务较多，请稍后再试',
        'REDIS_UNAVAILABLE' => '后台导出队列服务暂不可用，请稍后重试',
    ];

    /** @var string|null 测试或特殊场景可覆盖导出根目录 */
    private static $customExportDir = null;

    /** @var string 测试隔离可覆盖 Redis 前缀 */
    private static $redisPrefix = self::REDIS_PREFIX;

    /**
     * 仅供 CLI 自动化测试隔离导出目录或 Redis 键前缀使用。
     */
    public static function configureForTest(?string $exportDir = null, ?string $redisPrefix = null): void
    {
        if (PHP_SAPI !== 'cli' && PHP_SAPI !== 'phpdbg') {
            throw new \RuntimeException('configureForTest is only allowed in CLI');
        }
        self::$customExportDir = $exportDir;
        self::$redisPrefix = ($redisPrefix !== null && $redisPrefix !== '') ? $redisPrefix : self::REDIS_PREFIX;
    }

    public static function resetTestConfig(): void
    {
        self::$customExportDir = null;
        self::$redisPrefix = self::REDIS_PREFIX;
    }

    /**
     * 获取导出文件存放目录（位于项目 runtime/ 下，完全处于 public/ Web 根目录之外）。
     */
    public static function getExportDir(): string
    {
        if (self::$customExportDir !== null && self::$customExportDir !== '') {
            return rtrim(self::$customExportDir, "\\/");
        }
        $rootDir = dirname(__DIR__, 3);
        return $rootDir . DIRECTORY_SEPARATOR . 'runtime' . DIRECTORY_SEPARATOR . 'exports' . DIRECTORY_SEPARATOR . 'operator_inquiry';
    }

    /**
     * 确保导出目录存在且可写（不泄露目录路径）。
     */
    public static function ensureExportDirWritable(): bool
    {
        $dir = self::getExportDir();
        if (!is_dir($dir)) {
            if (!@mkdir($dir, 0750, true) && !is_dir($dir)) {
                return false;
            }
        }
        if (!is_writable($dir)) {
            return false;
        }
        // 真实探针写入，避免 Windows/Linux 权限位误判
        $probe = $dir . DIRECTORY_SEPARATOR . '.write_probe_' . bin2hex(random_bytes(4));
        $fp = @fopen($probe, 'wb');
        if ($fp === false) {
            return false;
        }
        fclose($fp);
        @unlink($probe);
        return true;
    }

    public static function isValidTaskId(string $taskId): bool
    {
        return (bool)preg_match('/^[a-f0-9]{32}$/', $taskId);
    }

    public static function isValidLeaseToken(string $leaseToken): bool
    {
        return (bool)preg_match('/^[a-f0-9]{16}$/', $leaseToken);
    }

    public static function getSafeErrorMessage(string $errorCode): string
    {
        return self::SAFE_ERROR_MESSAGES[$errorCode] ?? '导出失败，请稍后重试';
    }

    /**
     * 按 task_id 推导历史默认路径（仅用于兼容无 file_key 的历史任务或目录边界参考，绝不信任外部路径）。
     */
    public static function getFinalFilePath(string $taskId): string
    {
        if (!self::isValidTaskId($taskId)) {
            throw new \InvalidArgumentException('Invalid task_id');
        }
        return self::getExportDir() . DIRECTORY_SEPARATOR . 'export_' . $taskId . '.xlsx';
    }

    /**
     * 构造某次尝试/轮次隔离的成品文件名（仅文件名，不含目录分隔符）。
     */
    public static function buildAttemptFileName(string $taskId, int $attempt, string $leaseToken, int $round = 1): string
    {
        if (!self::isValidTaskId($taskId)) {
            throw new \InvalidArgumentException('Invalid task_id');
        }
        if ($attempt < 1) {
            throw new \InvalidArgumentException('Invalid attempt');
        }
        if (!self::isValidLeaseToken($leaseToken)) {
            throw new \InvalidArgumentException('Invalid lease_token');
        }
        if ($round < 1) {
            throw new \InvalidArgumentException('Invalid round');
        }
        return sprintf('export_%s_a%d_%s_r%d.xlsx', $taskId, $attempt, $leaseToken, $round);
    }

    /**
     * 构造某次尝试/轮次隔离的成品完整路径（位于 Web 根目录外）。
     */
    public static function getAttemptFilePath(string $taskId, int $attempt, string $leaseToken, int $round = 1): string
    {
        return self::getExportDir() . DIRECTORY_SEPARATOR . self::buildAttemptFileName($taskId, $attempt, $leaseToken, $round);
    }

    /**
     * 校验某文件名是否严格属于指定 task_id 与 lease_token 的隔离成品文件。
     */
    public static function isValidAttemptArtifactForLease(string $fileKey, string $taskId, string $leaseToken): bool
    {
        if (!self::isValidTaskId($taskId) || !self::isValidLeaseToken($leaseToken)) {
            return false;
        }
        if ($fileKey === '' || strpos($fileKey, '/') !== false || strpos($fileKey, '\\') !== false || strpos($fileKey, '..') !== false) {
            return false;
        }
        $pattern = '/^export_' . preg_quote($taskId, '/') . '_a[1-9][0-9]*_' . preg_quote($leaseToken, '/') . '_r[1-9][0-9]*\.xlsx$/';
        return (bool)preg_match($pattern, $fileKey);
    }

    /**
     * 校验某 file_key 是否严格属于指定 task_id 的合法产物文件名（支持隔离尝试名与兼容历史名）。
     */
    public static function isValidTaskArtifactFileName(string $fileKey, string $taskId): bool
    {
        if (!self::isValidTaskId($taskId)) {
            return false;
        }
        if ($fileKey === '' || strpos($fileKey, '/') !== false || strpos($fileKey, '\\') !== false || strpos($fileKey, '..') !== false) {
            return false;
        }
        if ($fileKey === ('export_' . $taskId . '.xlsx')) {
            return true;
        }
        $pattern = '/^export_' . preg_quote($taskId, '/') . '_a[1-9][0-9]*_[a-f0-9]{16}_r[1-9][0-9]*\.xlsx$/';
        return (bool)preg_match($pattern, $fileKey);
    }

    /**
     * 解析导出目录内受管文件名的结构（用于归属校验与过期清理）。
     *
     * @param string $name 仅文件名
     * @return array{kind:string,task_id:string,lease_token:string,attempt:int,round:int,legacy:bool}|null
     */
    public static function parseManagedFileName(string $name): ?array
    {
        // 1. 隔离尝试临时文件：export_<32hex>_a<attempt>_<16hex>_r<round>.xlsx.<8hex>.(sheet|zip).tmp
        if (preg_match('/^export_([a-f0-9]{32})_a([1-9][0-9]*)_([a-f0-9]{16})_r([1-9][0-9]*)\.xlsx\.[a-f0-9]{8}\.(?:sheet|zip)\.tmp$/', $name, $m)) {
            return [
                'kind' => 'tmp',
                'task_id' => $m[1],
                'attempt' => (int)$m[2],
                'lease_token' => $m[3],
                'round' => (int)$m[4],
                'legacy' => false,
            ];
        }
        // 2. 隔离尝试成品文件：export_<32hex>_a<attempt>_<16hex>_r<round>.xlsx
        if (preg_match('/^export_([a-f0-9]{32})_a([1-9][0-9]*)_([a-f0-9]{16})_r([1-9][0-9]*)\.xlsx$/', $name, $m)) {
            return [
                'kind' => 'xlsx',
                'task_id' => $m[1],
                'attempt' => (int)$m[2],
                'lease_token' => $m[3],
                'round' => (int)$m[4],
                'legacy' => false,
            ];
        }
        // 3. 兼容旧版临时文件：export_<32hex>.xlsx.<suffix>.tmp
        if (preg_match('/^export_([a-f0-9]{32})\.xlsx\..+\.tmp$/', $name, $m)) {
            return [
                'kind' => 'tmp',
                'task_id' => $m[1],
                'attempt' => 0,
                'lease_token' => '',
                'round' => 0,
                'legacy' => true,
            ];
        }
        // 4. 兼容旧版成品文件：export_<32hex>.xlsx
        if (preg_match('/^export_([a-f0-9]{32})\.xlsx$/', $name, $m)) {
            return [
                'kind' => 'xlsx',
                'task_id' => $m[1],
                'attempt' => 0,
                'lease_token' => '',
                'round' => 0,
                'legacy' => true,
            ];
        }
        return null;
    }

    /**
     * 根据 Redis 已提交的任务元数据推导最终已发布可下载文件路径。
     */
    public static function resolvePublishedFilePath(string $taskId, array $task): ?string
    {
        if (!self::isValidTaskId($taskId)) {
            return null;
        }
        $fileKey = trim((string)($task['file_key'] ?? ''));
        if ($fileKey !== '') {
            if (!self::isValidTaskArtifactFileName($fileKey, $taskId)) {
                return null;
            }
            return self::getExportDir() . DIRECTORY_SEPARATOR . $fileKey;
        }
        return self::getFinalFilePath($taskId);
    }

    /**
     * 建立 Redis 连接（统一读取 config/cache.php 配置，保证 Web 与 Worker 访问同一实例与库号）。
     *
     * @param \Redis|null $redis
     * @return \Redis
     */
    public static function connectRedis(?\Redis $redis = null): \Redis
    {
        if (!class_exists('\Redis')) {
            throw new \RuntimeException('REDIS_UNAVAILABLE');
        }
        $host = (string)(config('cache.host') ?: '127.0.0.1');
        $port = (int)(config('cache.port') ?: 26739);
        $password = (string)(config('cache.password') ?? '');
        $select = config('cache.select');
        $dbIndex = ($select === null || $select === '') ? 1 : (int)$select;

        if ($redis === null) {
            $redis = new \Redis();
        }
        if (!$redis->connect($host, $port, 2.5)) {
            throw new \RuntimeException('REDIS_UNAVAILABLE');
        }
        if ($password !== '') {
            $authOk = false;
            try {
                $authOk = (bool)$redis->auth($password);
            } catch (\Throwable $e) {
                $authOk = false;
            }
            if (!$authOk) {
                // 兼容未配置 requirepass 的本地环境
                $pingOk = false;
                try {
                    $pingOk = ($redis->ping() !== false);
                } catch (\Throwable $e) {
                    $pingOk = false;
                }
                if (!$pingOk) {
                    throw new \RuntimeException('REDIS_UNAVAILABLE');
                }
                if (method_exists($redis, 'clearLastError')) {
                    $redis->clearLastError();
                }
            }
        }
        if ($dbIndex >= 0) {
            $redis->select($dbIndex);
        }
        return $redis;
    }

    /**
     * 创建（或幂等复用）导出任务。
     *
     * @param int         $adminId
     * @param array       $keyword
     * @param \Redis|null $redis
     * @return array{ok:bool,code:int,msg:string,task_id?:string,status?:string,reused?:bool,active_task_id?:string}
     */
    public static function createTask(int $adminId, array $keyword, ?\Redis $redis = null): array
    {
        if ($adminId <= 0) {
            return ['ok' => false, 'code' => 403, 'msg' => self::getSafeErrorMessage('PERMISSION_DENIED')];
        }

        if (!self::ensureExportDirWritable()) {
            return ['ok' => false, 'code' => 500, 'msg' => self::getSafeErrorMessage('DISK_UNAVAILABLE')];
        }

        $normalizedKeyword = OperatorInquiryExportService::normalizeKeyword($keyword);
        $keywordJson = json_encode($normalizedKeyword, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        if ($keywordJson === false) {
            return ['ok' => false, 'code' => 400, 'msg' => '筛选参数异常'];
        }
        $filterHash = hash('sha256', $adminId . '|' . $keywordJson);

        try {
            $r = $redis ?: self::connectRedis();
        } catch (\Throwable $e) {
            return ['ok' => false, 'code' => 500, 'msg' => self::getSafeErrorMessage('REDIS_UNAVAILABLE')];
        }

        $now = time();

        try {
            // 先回收租约已过期的 processing 任务
            self::reclaimStaleTasks($r, $now);

            // 检查当前用户是否已有进行中的任务（防重复点击）
            $userActiveKey = self::keyUserActive($adminId);
            $existingTaskId = $r->get($userActiveKey);
            if (is_string($existingTaskId) && self::isValidTaskId($existingTaskId)) {
                $existing = $r->hGetAll(self::keyTask($existingTaskId));
                $existingStatus = isset($existing['status']) ? (string)$existing['status'] : '';

                // 若 pending 已超时，自动置为失败并释放锁
                if ($existingStatus === 'pending' && ($now - (int)($existing['created_at'] ?? 0)) > self::PENDING_TIMEOUT) {
                    self::failTask($existingTaskId, 'TASK_TIMEOUT', null, $r);
                    $existingStatus = 'failed';
                }

                if ($existingStatus === 'pending' || $existingStatus === 'processing') {
                    if (isset($existing['filter_hash']) && (string)$existing['filter_hash'] === $filterHash) {
                        return [
                            'ok' => true,
                            'code' => 0,
                            'msg' => '已有相同条件的导出任务正在进行中，已自动为您续接进度',
                            'task_id' => $existingTaskId,
                            'status' => $existingStatus,
                            'reused' => true,
                        ];
                    }
                    return [
                        'ok' => false,
                        'code' => 429,
                        'msg' => '您当前有一个导出任务正在进行中，请等待完成后再发起新任务',
                        'active_task_id' => $existingTaskId,
                    ];
                } else {
                    // 清理残留指针
                    $r->del($userActiveKey);
                }
            }

            // 全局队列背压保护
            $queueLen = (int)$r->lLen(self::keyQueue());
            if ($queueLen >= self::MAX_QUEUE_LENGTH) {
                return ['ok' => false, 'code' => 429, 'msg' => self::getSafeErrorMessage('QUEUE_BUSY')];
            }

            $taskId = bin2hex(random_bytes(16));
            $ownerKey = self::keyOwner($taskId);
            $taskKey = self::keyTask($taskId);
            $queueKey = self::keyQueue();

            // 严格先绑定所有权键（NX + EX），失败则拒绝入队
            $ownerBound = (bool)$r->set($ownerKey, (string)$adminId, ['nx', 'ex' => self::ACTIVE_TASK_TTL]);
            if (!$ownerBound) {
                return ['ok' => false, 'code' => 500, 'msg' => self::getSafeErrorMessage('REDIS_UNAVAILABLE')];
            }

            // 原子初始化任务 Hash、设置用户活跃锁并入队（防并发竞态）
            $lua = <<<'LUA'
local taskKey = KEYS[1]
local queueKey = KEYS[2]
local userActiveKey = KEYS[3]

local curActive = redis.call('GET', userActiveKey)
if curActive and curActive ~= '' then
  local curTaskKey = ARGV[1] .. curActive
  local curStatus = redis.call('HGET', curTaskKey, 'status')
  if curStatus == 'pending' or curStatus == 'processing' then
    return -2
  end
end

if redis.call('EXISTS', taskKey) == 1 then
  return -1
end

local ttl = tonumber(ARGV[2])
local taskId = ARGV[3]
local adminId = ARGV[4]
local keywordJson = ARGV[5]
local filterHash = ARGV[6]
local nowTs = ARGV[7]
local userLockTtl = tonumber(ARGV[8])

redis.call('HMSET', taskKey,
  'task_id', taskId,
  'owner_admin_id', adminId,
  'status', 'pending',
  'keyword_json', keywordJson,
  'filter_hash', filterHash,
  'exported_rows', '0',
  'batch_count', '0',
  'has_file', '0',
  'file_name', '',
  'file_key', '',
  'file_size', '0',
  'error_code', '',
  'error_message', '',
  'attempts', '0',
  'worker_id', '',
  'lease_token', '',
  'created_at', nowTs,
  'started_at', '0',
  'heartbeat_at', nowTs,
  'lease_expire_at', '0',
  'finished_at', '0'
)
redis.call('EXPIRE', taskKey, ttl)
redis.call('SET', userActiveKey, taskId, 'EX', userLockTtl)
local qlen = redis.call('RPUSH', queueKey, taskId)
if (not qlen) or (tonumber(qlen) < 1) then
  redis.call('DEL', taskKey)
  redis.call('DEL', userActiveKey)
  return 0
end
return qlen
LUA;

            $userLockTtl = self::PENDING_TIMEOUT + 900;
            $ret = $r->eval(
                $lua,
                [
                    $taskKey,
                    $queueKey,
                    $userActiveKey,
                    self::$redisPrefix . 'task:',
                    (string)self::ACTIVE_TASK_TTL,
                    $taskId,
                    (string)$adminId,
                    $keywordJson,
                    $filterHash,
                    (string)$now,
                    (string)$userLockTtl,
                ],
                3
            );

            if ((int)$ret === -2) {
                $r->del($ownerKey);
                return [
                    'ok' => false,
                    'code' => 429,
                    'msg' => '您当前有一个导出任务正在进行中，请等待完成后再发起新任务',
                ];
            }

            if (!is_numeric($ret) || (int)$ret < 1) {
                $r->del($ownerKey);
                return ['ok' => false, 'code' => 500, 'msg' => self::getSafeErrorMessage('REDIS_UNAVAILABLE')];
            }

            return [
                'ok' => true,
                'code' => 0,
                'msg' => '导出任务已创建，正在后台生成文件',
                'task_id' => $taskId,
                'status' => 'pending',
                'reused' => false,
            ];
        } catch (\Throwable $e) {
            return ['ok' => false, 'code' => 500, 'msg' => self::getSafeErrorMessage('REDIS_UNAVAILABLE')];
        }
    }

    /**
     * Worker 阻塞领取下一个待处理任务（领取前自动检查并恢复过期租约）。
     *
     * @param \Redis $redis
     * @param string $workerId
     * @param int    $blockSeconds
     * @return array|null
     */
    public static function claimNextTask(\Redis $redis, string $workerId, int $blockSeconds = 5): ?array
    {
        self::touchWorkerHeartbeat($redis, $workerId);
        self::reclaimStaleTasks($redis);

        $pop = $redis->blPop([self::keyQueue()], max(1, $blockSeconds));
        if (!is_array($pop) || empty($pop[1])) {
            return null;
        }

        $taskId = trim((string)$pop[1]);
        if (!self::isValidTaskId($taskId)) {
            return null;
        }

        return self::claimSpecificTask($redis, $taskId, $workerId);
    }

    /**
     * 原子领取指定 pending 任务进入 processing 状态，生成本次尝试专属 lease_token（fencing token）并写入租约 ZSET。
     */
    public static function claimSpecificTask(\Redis $redis, string $taskId, string $workerId, ?int $nowTs = null): ?array
    {
        if (!self::isValidTaskId($taskId) || $workerId === '') {
            return null;
        }
        $now = $nowTs !== null ? $nowTs : time();
        $leaseExpireAt = $now + self::LEASE_TTL;
        $leaseToken = bin2hex(random_bytes(8));

        $lua = <<<'LUA'
local taskKey = KEYS[1]
local processingKey = KEYS[2]
local ownerKey = KEYS[3]

local st = redis.call('HGET', taskKey, 'status')
if st ~= 'pending' then
  return 0
end

local attempts = tonumber(redis.call('HGET', taskKey, 'attempts') or '0') + 1
local workerId = ARGV[1]
local leaseToken = ARGV[2]
local nowTs = ARGV[3]
local leaseExpireAt = ARGV[4]
local activeTtl = tonumber(ARGV[5])

redis.call('HMSET', taskKey,
  'status', 'processing',
  'worker_id', workerId,
  'lease_token', leaseToken,
  'attempts', tostring(attempts),
  'started_at', nowTs,
  'heartbeat_at', nowTs,
  'lease_expire_at', leaseExpireAt,
  'exported_rows', '0',
  'batch_count', '0',
  'file_key', ''
)
redis.call('EXPIRE', taskKey, activeTtl)
if redis.call('EXISTS', ownerKey) == 1 then
  redis.call('EXPIRE', ownerKey, activeTtl)
end
redis.call('ZADD', processingKey, tonumber(leaseExpireAt), ARGV[6])
return 1
LUA;

        $claimed = (int)$redis->eval(
            $lua,
            [
                self::keyTask($taskId),
                self::keyProcessing(),
                self::keyOwner($taskId),
                $workerId,
                $leaseToken,
                (string)$now,
                (string)$leaseExpireAt,
                (string)self::ACTIVE_TASK_TTL,
                $taskId,
            ],
            3
        );

        if ($claimed !== 1) {
            return null;
        }

        $data = $redis->hGetAll(self::keyTask($taskId));
        return is_array($data) && !empty($data) ? $data : null;
    }

    /**
     * 只读核验指定 Worker + lease_token 是否仍持有当前任务的有效未过期租约。
     */
    public static function verifyTaskLease(
        \Redis $redis,
        string $taskId,
        string $workerId,
        string $leaseToken,
        ?int $nowTs = null
    ): bool {
        if (!self::isValidTaskId($taskId) || $workerId === '' || !self::isValidLeaseToken($leaseToken)) {
            return false;
        }
        $now = $nowTs !== null ? $nowTs : time();

        $lua = <<<'LUA'
local taskKey = KEYS[1]
local st = redis.call('HGET', taskKey, 'status')
local wid = redis.call('HGET', taskKey, 'worker_id')
local tok = redis.call('HGET', taskKey, 'lease_token') or ''
local leaseExp = tonumber(redis.call('HGET', taskKey, 'lease_expire_at') or '0')
if st ~= 'processing' or wid ~= ARGV[1] or tok == '' or tok ~= ARGV[2] or leaseExp <= tonumber(ARGV[3]) then
  return 0
end
return 1
LUA;

        $ok = (int)$redis->eval(
            $lua,
            [
                self::keyTask($taskId),
                $workerId,
                $leaseToken,
                (string)$now,
            ],
            1
        );
        return $ok === 1;
    }

    /**
     * Worker 处理批次或打包前后续约租约并更新进度（强校验 worker_id + lease_token + lease_expire_at > now）。
     */
    public static function renewTaskLease(
        \Redis $redis,
        string $taskId,
        string $workerId,
        string $leaseToken,
        int $exportedRows,
        int $batchCount,
        ?int $nowTs = null
    ): bool {
        if (!self::isValidTaskId($taskId) || $workerId === '' || !self::isValidLeaseToken($leaseToken)) {
            return false;
        }
        $now = $nowTs !== null ? $nowTs : time();
        $leaseExpireAt = $now + self::LEASE_TTL;

        $lua = <<<'LUA'
local taskKey = KEYS[1]
local processingKey = KEYS[2]
local st = redis.call('HGET', taskKey, 'status')
local wid = redis.call('HGET', taskKey, 'worker_id')
local tok = redis.call('HGET', taskKey, 'lease_token') or ''
local leaseExp = tonumber(redis.call('HGET', taskKey, 'lease_expire_at') or '0')
if st ~= 'processing' or wid ~= ARGV[1] or tok == '' or tok ~= ARGV[2] or leaseExp <= tonumber(ARGV[5]) then
  return 0
end
redis.call('HMSET', taskKey,
  'exported_rows', ARGV[3],
  'batch_count', ARGV[4],
  'heartbeat_at', ARGV[5],
  'lease_expire_at', ARGV[6]
)
redis.call('ZADD', processingKey, tonumber(ARGV[6]), ARGV[7])
return 1
LUA;

        $ok = (int)$redis->eval(
            $lua,
            [
                self::keyTask($taskId),
                self::keyProcessing(),
                $workerId,
                $leaseToken,
                (string)$exportedRows,
                (string)$batchCount,
                (string)$now,
                (string)$leaseExpireAt,
                $taskId,
            ],
            2
        );
        self::touchWorkerHeartbeat($redis, $workerId);
        return $ok === 1;
    }

    /**
     * 带单次 Redis 断线重连兜底的强制续约：若返回 false 或重连后仍失败，返回 false 供调用方立即中止生成。
     */
    public static function renewTaskLeaseWithReconnect(
        \Redis &$redis,
        string $taskId,
        string $workerId,
        string $leaseToken,
        int $exportedRows,
        int $batchCount,
        ?callable $reconnectRedis = null,
        ?int $nowTs = null
    ): bool {
        try {
            return self::renewTaskLease($redis, $taskId, $workerId, $leaseToken, $exportedRows, $batchCount, $nowTs);
        } catch (\Throwable $renewEx) {
            try {
                $redis = $reconnectRedis !== null ? $reconnectRedis() : self::connectRedis();
                if (!($redis instanceof \Redis)) {
                    return false;
                }
                return self::renewTaskLease($redis, $taskId, $workerId, $leaseToken, $exportedRows, $batchCount, $nowTs);
            } catch (\Throwable $retryEx) {
                return false;
            }
        }
    }

    /**
     * 原子提交任务完成态与已发布文件指针 file_key（支持 exported_rows=0 且 has_file=0 的空结果完成态）。
     * 强校验 status=='processing'、worker_id、lease_token 与 lease_expire_at > now。
     */
    public static function completeTask(
        \Redis $redis,
        string $taskId,
        string $workerId,
        string $leaseToken,
        array $result,
        ?int $nowTs = null
    ): bool {
        if (!self::isValidTaskId($taskId) || $workerId === '' || !self::isValidLeaseToken($leaseToken)) {
            return false;
        }

        $hasFile = !empty($result['has_file']);
        $fileKey = '';
        $fileSize = 0;
        if ($hasFile) {
            $fileKey = trim((string)($result['file_key'] ?? ''));
            if (!self::isValidAttemptArtifactForLease($fileKey, $taskId, $leaseToken)) {
                return false;
            }
            $artifactPath = self::getExportDir() . DIRECTORY_SEPARATOR . $fileKey;
            clearstatcache(true, $artifactPath);
            if (!is_file($artifactPath) || !is_readable($artifactPath)) {
                return false;
            }
            $diskSize = (int)@filesize($artifactPath);
            if ($diskSize <= 0) {
                return false;
            }
            $fileSize = (int)($result['file_size'] ?? $diskSize);
            if ($fileSize <= 0) {
                $fileSize = $diskSize;
            }
        }

        $now = $nowTs !== null ? $nowTs : time();
        $ownerAdminId = (int)$redis->hGet(self::keyTask($taskId), 'owner_admin_id');

        $lua = <<<'LUA'
local taskKey = KEYS[1]
local processingKey = KEYS[2]
local ownerKey = KEYS[3]
local userActiveKey = KEYS[4]

local st = redis.call('HGET', taskKey, 'status')
local wid = redis.call('HGET', taskKey, 'worker_id')
local tok = redis.call('HGET', taskKey, 'lease_token') or ''

if st == 'done' and wid == ARGV[1] and tok ~= '' and tok == ARGV[2] and (redis.call('HGET', taskKey, 'file_key') or '') == ARGV[10] then
  return 1
end

local leaseExp = tonumber(redis.call('HGET', taskKey, 'lease_expire_at') or '0')
if st ~= 'processing' or wid ~= ARGV[1] or tok == '' or tok ~= ARGV[2] or leaseExp <= tonumber(ARGV[8]) then
  return 0
end

local ttl = tonumber(ARGV[7])
redis.call('HMSET', taskKey,
  'status', 'done',
  'exported_rows', ARGV[3],
  'has_file', ARGV[4],
  'file_name', ARGV[5],
  'file_key', ARGV[10],
  'file_size', ARGV[6],
  'finished_at', ARGV[8],
  'heartbeat_at', ARGV[8],
  'lease_expire_at', '0',
  'error_code', '',
  'error_message', ''
)
redis.call('EXPIRE', taskKey, ttl)
if redis.call('EXISTS', ownerKey) == 1 then
  redis.call('EXPIRE', ownerKey, ttl + 120)
end
redis.call('ZREM', processingKey, ARGV[9])
if redis.call('GET', userActiveKey) == ARGV[9] then
  redis.call('DEL', userActiveKey)
end
return 1
LUA;

        $ret = (int)$redis->eval(
            $lua,
            [
                self::keyTask($taskId),
                self::keyProcessing(),
                self::keyOwner($taskId),
                self::keyUserActive($ownerAdminId),
                $workerId,
                $leaseToken,
                (string)(int)($result['exported_rows'] ?? 0),
                $hasFile ? '1' : '0',
                (string)($result['file_name'] ?? ''),
                (string)$fileSize,
                (string)self::FILE_RETENTION_TTL,
                (string)$now,
                $taskId,
                $fileKey,
            ],
            4
        );

        return $ret === 1;
    }

    /**
     * 安全标记任务失败并按归属清理对应尝试文件（绝不覆盖 done，绝不在未核验归属前删除任务文件）。
     * - Worker 发起（$workerId 非空）：强制校验 status=='processing' + worker_id + lease_token + 未过期租约，且仅清理本次 lease_token 隔离文件；
     * - 系统级超时（$workerId 为空）：仅允许将 pending 任务置为 failed，绝不干扰 processing 或 done。
     */
    public static function failTask(
        string $taskId,
        string $errorCode,
        ?string $workerId = null,
        ?\Redis $redis = null,
        ?int $nowTs = null,
        ?string $leaseToken = null
    ): bool {
        if (!self::isValidTaskId($taskId)) {
            return false;
        }

        $isWorkerScoped = ($workerId !== null && $workerId !== '');
        if ($isWorkerScoped && !self::isValidLeaseToken((string)$leaseToken)) {
            return false;
        }

        try {
            $r = $redis ?: self::connectRedis();
        } catch (\Throwable $e) {
            return false;
        }

        $now = $nowTs !== null ? $nowTs : time();
        $ownerAdminId = (int)$r->hGet(self::keyTask($taskId), 'owner_admin_id');
        $safeMsg = self::getSafeErrorMessage($errorCode);

        $lua = <<<'LUA'
local taskKey = KEYS[1]
local processingKey = KEYS[2]
local ownerKey = KEYS[3]
local userActiveKey = KEYS[4]

local st = redis.call('HGET', taskKey, 'status')
local expectedWid = ARGV[1]
local expectedTok = ARGV[2]
local nowTs = tonumber(ARGV[6])

if expectedWid ~= '' then
  local wid = redis.call('HGET', taskKey, 'worker_id')
  local tok = redis.call('HGET', taskKey, 'lease_token') or ''
  local leaseExp = tonumber(redis.call('HGET', taskKey, 'lease_expire_at') or '0')
  if st ~= 'processing' or wid ~= expectedWid or expectedTok == '' or tok ~= expectedTok or leaseExp <= nowTs then
    return 0
  end
else
  if st ~= 'pending' then
    return 0
  end
end

local ttl = tonumber(ARGV[5])
redis.call('HMSET', taskKey,
  'status', 'failed',
  'error_code', ARGV[3],
  'error_message', ARGV[4],
  'worker_id', '',
  'lease_token', '',
  'file_key', '',
  'has_file', '0',
  'file_size', '0',
  'lease_expire_at', '0',
  'finished_at', ARGV[6],
  'heartbeat_at', ARGV[6]
)
redis.call('EXPIRE', taskKey, ttl)
if redis.call('EXISTS', ownerKey) == 1 then
  redis.call('EXPIRE', ownerKey, ttl + 120)
end
redis.call('ZREM', processingKey, ARGV[7])
if redis.call('GET', userActiveKey) == ARGV[7] then
  redis.call('DEL', userActiveKey)
end
return 1
LUA;

        $ret = (int)$r->eval(
            $lua,
            [
                self::keyTask($taskId),
                self::keyProcessing(),
                self::keyOwner($taskId),
                self::keyUserActive($ownerAdminId),
                $isWorkerScoped ? $workerId : '',
                $isWorkerScoped ? (string)$leaseToken : '',
                $errorCode,
                $safeMsg,
                (string)self::FAILED_TASK_TTL,
                (string)$now,
                $taskId,
            ],
            4
        );

        if ($isWorkerScoped) {
            // 仅清理本尝试隔离文件，且在 Redis 中核验绝非已发布成品文件
            self::removeAttemptFiles($taskId, (string)$leaseToken, $r);
        } elseif ($ret === 1) {
            // pending 超时已确认转入 failed，按归属核验清理遗留文件
            self::removeTaskFiles($taskId, $r);
        }

        return $ret === 1;
    }

    /**
     * 回收租约过期的 processing 任务（Worker 崩溃/重启后避免任务永久卡在“处理中”）。
     * 未达最大尝试次数则清理过期尝试（old_lease_token）遗留文件并重投队首；达到上限则置为 failed 并释放用户锁。
     *
     * @param \Redis   $redis
     * @param int|null $nowTs
     * @return int 回收处理的任务数量
     */
    public static function reclaimStaleTasks(\Redis $redis, ?int $nowTs = null): int
    {
        $now = $nowTs !== null ? $nowTs : time();
        $processingKey = self::keyProcessing();
        $staleIds = $redis->zRangeByScore($processingKey, '-inf', (string)$now, ['limit' => [0, 50]]);
        if (empty($staleIds) || !is_array($staleIds)) {
            return 0;
        }

        $reclaimed = 0;
        $lua = <<<'LUA'
local taskKey = KEYS[1]
local processingKey = KEYS[2]
local queueKey = KEYS[3]
local ownerKey = KEYS[4]
local userActiveKey = KEYS[5]

local taskId = ARGV[1]
local nowTs = tonumber(ARGV[2])
local maxAttempts = tonumber(ARGV[3])
local failMsg = ARGV[4]
local failTtl = tonumber(ARGV[5])

local st = redis.call('HGET', taskKey, 'status')
if st ~= 'processing' then
  redis.call('ZREM', processingKey, taskId)
  return '0|'
end

local leaseExp = tonumber(redis.call('HGET', taskKey, 'lease_expire_at') or '0')
if leaseExp > nowTs then
  return '0|'
end

local oldTok = redis.call('HGET', taskKey, 'lease_token') or ''
local attempts = tonumber(redis.call('HGET', taskKey, 'attempts') or '0')
redis.call('ZREM', processingKey, taskId)

if attempts < maxAttempts then
  redis.call('HMSET', taskKey,
    'status', 'pending',
    'worker_id', '',
    'lease_token', '',
    'file_key', '',
    'exported_rows', '0',
    'batch_count', '0',
    'lease_expire_at', '0',
    'heartbeat_at', tostring(nowTs)
  )
  redis.call('LPUSH', queueKey, taskId)
  return '1|' .. oldTok
else
  redis.call('HMSET', taskKey,
    'status', 'failed',
    'error_code', 'WORKER_INTERRUPTED',
    'error_message', failMsg,
    'worker_id', '',
    'lease_token', '',
    'file_key', '',
    'has_file', '0',
    'file_size', '0',
    'lease_expire_at', '0',
    'finished_at', tostring(nowTs),
    'heartbeat_at', tostring(nowTs)
  )
  redis.call('EXPIRE', taskKey, failTtl)
  if redis.call('EXISTS', ownerKey) == 1 then
    redis.call('EXPIRE', ownerKey, failTtl + 120)
  end
  if redis.call('GET', userActiveKey) == taskId then
    redis.call('DEL', userActiveKey)
  end
  return '2|' .. oldTok
end
LUA;

        foreach ($staleIds as $taskId) {
            $taskId = (string)$taskId;
            if (!self::isValidTaskId($taskId)) {
                $redis->zRem($processingKey, $taskId);
                continue;
            }
            $ownerAdminId = (int)$redis->hGet(self::keyTask($taskId), 'owner_admin_id');
            $res = (string)$redis->eval(
                $lua,
                [
                    self::keyTask($taskId),
                    $processingKey,
                    self::keyQueue(),
                    self::keyOwner($taskId),
                    self::keyUserActive($ownerAdminId),
                    $taskId,
                    (string)$now,
                    (string)self::MAX_ATTEMPTS,
                    self::getSafeErrorMessage('WORKER_INTERRUPTED'),
                    (string)self::FAILED_TASK_TTL,
                ],
                5
            );
            $parts = explode('|', $res, 2);
            $code = (int)($parts[0] ?? 0);
            $oldTok = (string)($parts[1] ?? '');
            if ($code === 1 || $code === 2) {
                // 严格按过期尝试的 old_lease_token 清理半成品，绝不误删新 Worker 已领取的隔离文件
                if (self::isValidLeaseToken($oldTok)) {
                    self::removeAttemptFiles($taskId, $oldTok, $redis);
                } else {
                    self::removeTaskFiles($taskId, $redis);
                }
                $reclaimed++;
            }
        }

        return $reclaimed;
    }

    /**
     * 按所有权查询任务状态（跨账号或不存在返回 null，防止 IDOR 越权探测）。
     *
     * @param string      $taskId
     * @param int         $adminId
     * @param \Redis|null $redis
     * @return array|null
     */
    public static function getTaskStatusForOwner(string $taskId, int $adminId, ?\Redis $redis = null): ?array
    {
        if (!self::isValidTaskId($taskId) || $adminId <= 0) {
            return null;
        }

        $r = $redis ?: self::connectRedis();

        // 双重校验任务所有权（独立 owner 键 + task Hash owner_admin_id）
        $ownerVal = $r->get(self::keyOwner($taskId));
        if ($ownerVal === false || $ownerVal === null || (int)$ownerVal !== $adminId) {
            return null;
        }

        $task = $r->hGetAll(self::keyTask($taskId));
        if (empty($task) || !is_array($task)) {
            return null;
        }
        if ((int)($task['owner_admin_id'] ?? 0) !== $adminId) {
            return null;
        }

        $now = time();
        $status = (string)($task['status'] ?? '');

        // 若 processing 租约已过期，主动触发一次回收并刷新状态
        if ($status === 'processing' && (int)($task['lease_expire_at'] ?? 0) > 0 && (int)$task['lease_expire_at'] <= $now) {
            self::reclaimStaleTasks($r, $now);
            $task = $r->hGetAll(self::keyTask($taskId));
            $status = (string)($task['status'] ?? '');
        }

        // 若 pending 超过等待上限，明确失败并释放用户锁
        if ($status === 'pending' && ($now - (int)($task['created_at'] ?? 0)) > self::PENDING_TIMEOUT) {
            self::failTask($taskId, 'TASK_TIMEOUT', null, $r, $now);
            $task = $r->hGetAll(self::keyTask($taskId));
            $status = (string)($task['status'] ?? '');
        }

        $hasFile = ((int)($task['has_file'] ?? 0)) === 1;
        $exportedRows = (int)($task['exported_rows'] ?? 0);
        $errorCode = (string)($task['error_code'] ?? '');
        $errorMessage = (string)($task['error_message'] ?? '');

        // 若标记已完成且应有文件，核实已发布的磁盘文件仍存在
        if ($status === 'done' && $hasFile) {
            $path = self::resolvePublishedFilePath($taskId, $task);
            if ($path === null || !is_file($path) || !is_readable($path) || (int)@filesize($path) <= 0) {
                $status = 'failed';
                $hasFile = false;
                $errorCode = 'FILE_EXPIRED';
                $errorMessage = self::getSafeErrorMessage('FILE_EXPIRED');
            }
        }

        $workerOnline = (bool)$r->exists(self::keyWorkerHeartbeat());

        return [
            'task_id' => $taskId,
            'status' => $status,
            'exported_rows' => $exportedRows,
            'batch_count' => (int)($task['batch_count'] ?? 0),
            'has_file' => $hasFile,
            'file_name' => (string)($task['file_name'] ?? ''),
            'file_size' => (int)($task['file_size'] ?? 0),
            'error_code' => $errorCode,
            'error_message' => $errorMessage,
            'notice' => ($status === 'done' && !$hasFile && $exportedRows === 0) ? self::getSafeErrorMessage('NO_DATA') : '',
            'attempts' => (int)($task['attempts'] ?? 0),
            'created_at' => (int)($task['created_at'] ?? 0),
            'started_at' => (int)($task['started_at'] ?? 0),
            'finished_at' => (int)($task['finished_at'] ?? 0),
            'worker_online' => $workerOnline,
        ];
    }

    /**
     * 校验下载权限、状态和磁盘路径，并加下载保护租约（防止下载过程中被过期清理删除）。
     *
     * @param string      $taskId
     * @param int         $adminId
     * @param \Redis|null $redis
     * @return array{ok:bool,http_status:int,msg:string,path?:string,file_name?:string,ascii_file_name?:string,file_size?:int,task_id?:string}
     */
    public static function prepareDownloadForOwner(string $taskId, int $adminId, ?\Redis $redis = null): array
    {
        if (!self::isValidTaskId($taskId) || $adminId <= 0) {
            return ['ok' => false, 'http_status' => 404, 'msg' => '导出任务不存在或已过期'];
        }

        try {
            $r = $redis ?: self::connectRedis();
        } catch (\Throwable $e) {
            return ['ok' => false, 'http_status' => 503, 'msg' => self::getSafeErrorMessage('REDIS_UNAVAILABLE')];
        }

        $ownerVal = $r->get(self::keyOwner($taskId));
        if ($ownerVal === false || $ownerVal === null || (int)$ownerVal !== $adminId) {
            return ['ok' => false, 'http_status' => 404, 'msg' => '导出任务不存在或已过期'];
        }

        $task = $r->hGetAll(self::keyTask($taskId));
        if (empty($task) || (int)($task['owner_admin_id'] ?? 0) !== $adminId) {
            return ['ok' => false, 'http_status' => 404, 'msg' => '导出任务不存在或已过期'];
        }

        if ((string)($task['status'] ?? '') !== 'done' || ((int)($task['has_file'] ?? 0)) !== 1) {
            return ['ok' => false, 'http_status' => 409, 'msg' => '导出文件尚未就绪或无数据可下载'];
        }

        $baseDirReal = realpath(self::getExportDir());
        $targetPath = self::resolvePublishedFilePath($taskId, $task);
        $targetReal = ($targetPath !== null) ? realpath($targetPath) : false;

        if ($baseDirReal === false || $targetReal === false) {
            return ['ok' => false, 'http_status' => 404, 'msg' => self::getSafeErrorMessage('FILE_EXPIRED')];
        }

        $basePrefix = rtrim($baseDirReal, "\\/") . DIRECTORY_SEPARATOR;
        if (strpos($targetReal, $basePrefix) !== 0 || !is_file($targetReal) || !is_readable($targetReal)) {
            return ['ok' => false, 'http_status' => 404, 'msg' => self::getSafeErrorMessage('FILE_EXPIRED')];
        }

        clearstatcache(true, $targetReal);
        $fileSize = (int)@filesize($targetReal);
        if ($fileSize <= 0) {
            return ['ok' => false, 'http_status' => 404, 'msg' => self::getSafeErrorMessage('FILE_EXPIRED')];
        }

        // 先加下载保护计数，防止后台清理在下载传输期间误删文件
        $dlKey = self::keyDownloading($taskId);
        $r->incr($dlKey);
        $r->expire($dlKey, self::DOWNLOAD_LEASE_TTL);

        // 加锁后再次确认文件未被并发删除
        if (!is_file($targetReal) || !is_readable($targetReal)) {
            self::releaseDownloadLease($taskId, $r);
            return ['ok' => false, 'http_status' => 404, 'msg' => self::getSafeErrorMessage('FILE_EXPIRED')];
        }

        $fileName = trim((string)($task['file_name'] ?? ''));
        if ($fileName === '' || strpos($fileName, "\r") !== false || strpos($fileName, "\n") !== false || strpos($fileName, '/') !== false || strpos($fileName, '\\') !== false) {
            $fileName = '客户列表_' . date('Ymd') . '.xlsx';
        }
        $datePart = date('Ymd', (int)($task['created_at'] ?? time()));
        $asciiFileName = 'customer_list_' . $datePart . '.xlsx';

        return [
            'ok' => true,
            'http_status' => 200,
            'msg' => 'ok',
            'path' => $targetReal,
            'file_name' => $fileName,
            'ascii_file_name' => $asciiFileName,
            'file_size' => $fileSize,
            'task_id' => $taskId,
        ];
    }

    /**
     * 释放下载保护租约。
     */
    public static function releaseDownloadLease(string $taskId, ?\Redis $redis = null): void
    {
        if (!self::isValidTaskId($taskId)) {
            return;
        }
        try {
            $r = $redis ?: self::connectRedis();
            $dlKey = self::keyDownloading($taskId);
            $val = (int)$r->decr($dlKey);
            if ($val <= 0) {
                $r->del($dlKey);
            }
        } catch (\Throwable $ignore) {
        }
    }

    /**
     * 写入 Worker 存活心跳。
     */
    public static function touchWorkerHeartbeat(\Redis $redis, string $workerId): void
    {
        try {
            $redis->set(self::keyWorkerHeartbeat(), $workerId . '|' . time(), ['ex' => self::WORKER_HEARTBEAT_TTL]);
        } catch (\Throwable $ignore) {
        }
    }

    /**
     * 清理过期导出文件及已失效任务的遗留文件。
     *
     * 严格规则：
     * 1. Redis 不可用（连接失败或查询异常）时采取保守策略：跳过删除，避免误删仍在生成/打包/下载中的文件；
     * 2. 正在生成或打包且持有有效未过期租约（status=='processing' && lease_expire_at > now && lease_token 匹配）
     *    的临时文件与未提交成品文件，即使耗时超过 600 秒也绝不清理；
     * 3. 正在下载中（downloading:{taskId} > 0）的成品文件绝不清理；
     * 4. 任务失效（过期消失/failed/pending/租约过期超过宽限期）或被新尝试取代的旧尝试文件，超过宽限期后清理；
     * 5. 已发布完成的成品文件仅在超过 FILE_RETENTION_TTL（默认 1800s）且无下载保护时清理。
     *
     * @param \Redis|null $redis
     * @param int|null    $nowTs
     * @return int 清理的文件数
     */
    public static function cleanupExpiredFiles(?\Redis $redis = null, ?int $nowTs = null): int
    {
        $dir = self::getExportDir();
        if (!is_dir($dir)) {
            return 0;
        }

        $now = $nowTs !== null ? $nowTs : time();
        $r = $redis;
        if ($r === null) {
            try {
                $r = self::connectRedis();
            } catch (\Throwable $e) {
                // Redis 不可用时采取保守行为：不做任何删除
                return 0;
            }
        }

        $deleted = 0;
        $entries = @scandir($dir);
        if (!is_array($entries)) {
            return 0;
        }

        $taskStateCache = [];
        $grace = self::STALE_ATTEMPT_CLEANUP_GRACE;

        foreach ($entries as $name) {
            if ($name === '.' || $name === '..') {
                continue;
            }
            $meta = self::parseManagedFileName($name);
            if ($meta === null) {
                continue;
            }

            $fullPath = $dir . DIRECTORY_SEPARATOR . $name;
            if (!is_file($fullPath)) {
                continue;
            }

            $tid = $meta['task_id'];
            if (!array_key_exists($tid, $taskStateCache)) {
                try {
                    $taskHash = $r->hGetAll(self::keyTask($tid));
                    $dlCount = (int)$r->get(self::keyDownloading($tid));
                    $taskStateCache[$tid] = [
                        'task' => is_array($taskHash) ? $taskHash : [],
                        'dl_count' => $dlCount,
                    ];
                } catch (\Throwable $e) {
                    // Redis 查询异常时保守跳过该任务所有文件
                    $taskStateCache[$tid] = null;
                }
            }

            $state = $taskStateCache[$tid];
            if ($state === null) {
                continue;
            }

            $task = $state['task'];
            $dlCount = (int)$state['dl_count'];
            $status = isset($task['status']) ? (string)$task['status'] : '';
            $activeTok = isset($task['lease_token']) ? (string)$task['lease_token'] : '';
            $leaseExp = (int)($task['lease_expire_at'] ?? 0);
            $publishedFileKey = isset($task['file_key']) ? (string)$task['file_key'] : '';
            $isValidLease = ($status === 'processing' && $leaseExp > $now);

            clearstatcache(true, $fullPath);
            $mtime = (int)@filemtime($fullPath);
            $age = $now - $mtime;

            // 1. 临时文件（*.sheet.tmp / *.zip.tmp / 历史 *.tmp）
            if ($meta['kind'] === 'tmp') {
                $isActiveOwned = $meta['legacy']
                    ? $isValidLease
                    : ($isValidLease && $activeTok !== '' && $activeTok === $meta['lease_token']);

                // 正在生成或打包且持有有效租约的临时文件，无论超过 600 秒多久都绝不清理
                if ($isActiveOwned) {
                    continue;
                }

                $shouldDelete = false;
                if ($status === 'processing' && $leaseExp <= $now && ($meta['legacy'] || $activeTok === $meta['lease_token'])) {
                    // 租约已过期但尚未回收：等待租约过期超过宽限期后再清理
                    $shouldDelete = (($now - $leaseExp) >= $grace && $age > $grace);
                } else {
                    // 任务已消失/failed/done/pending，或属于已被新 Worker 取代的旧尝试
                    $shouldDelete = ($age > $grace);
                }

                if ($shouldDelete && @unlink($fullPath)) {
                    $deleted++;
                }
                continue;
            }

            // 2. 成品/尝试 .xlsx 文件
            if ($meta['kind'] === 'xlsx') {
                // 正在下载中的任务文件绝不删除
                if ($dlCount > 0) {
                    continue;
                }

                $isActiveOwned = $meta['legacy']
                    ? $isValidLease
                    : ($isValidLease && $activeTok !== '' && $activeTok === $meta['lease_token']);
                if ($isActiveOwned) {
                    continue;
                }

                $isPublished = ($status === 'done') && (
                    ($publishedFileKey !== '' && $publishedFileKey === $name)
                    || ($publishedFileKey === '' && $meta['legacy'])
                );

                $shouldDelete = false;
                if ($isPublished) {
                    $shouldDelete = ($age >= self::FILE_RETENTION_TTL);
                } elseif (empty($task)) {
                    $shouldDelete = ($age >= 60);
                } elseif ($status === 'failed' || $status === 'pending' || $status === 'done') {
                    // 任务已失败/回到 pending，或该文件并非 done 任务已发布的 file_key
                    $shouldDelete = ($age > $grace);
                } elseif ($status === 'processing') {
                    if (!$meta['legacy'] && $activeTok !== '' && $activeTok !== $meta['lease_token']) {
                        $shouldDelete = ($age > $grace);
                    } elseif ($leaseExp <= $now && ($now - $leaseExp) >= $grace && $age > $grace) {
                        $shouldDelete = true;
                    }
                } elseif ($age >= self::FILE_RETENTION_TTL) {
                    $shouldDelete = true;
                }

                if ($shouldDelete && @unlink($fullPath)) {
                    $deleted++;
                }
            }
        }

        return $deleted;
    }

    /**
     * 仅清理指定 task_id + lease_token（及可选 round）的隔离尝试文件。
     * 清理 .xlsx 前必须向 Redis 核验其不是当前已发布 file_key 且未处于下载保护；Redis 不可用时保守不删 .xlsx。
     *
     * @param string      $taskId
     * @param string      $leaseToken
     * @param \Redis|null $redis
     * @param int|null    $round
     * @return int 删除的文件数量
     */
    public static function removeAttemptFiles(string $taskId, string $leaseToken, ?\Redis $redis = null, ?int $round = null): int
    {
        if (!self::isValidTaskId($taskId) || !self::isValidLeaseToken($leaseToken)) {
            return 0;
        }
        $dir = self::getExportDir();
        if (!is_dir($dir)) {
            return 0;
        }

        $entries = @scandir($dir);
        if (!is_array($entries)) {
            return 0;
        }

        $redisVerified = false;
        $isTaskDone = false;
        $publishedFileKey = '';
        $dlCount = 0;

        $r = $redis;
        if ($r === null) {
            try {
                $r = self::connectRedis();
            } catch (\Throwable $e) {
                $r = null;
            }
        }
        if ($r !== null) {
            try {
                $task = $r->hGetAll(self::keyTask($taskId));
                $dlCount = (int)$r->get(self::keyDownloading($taskId));
                $redisVerified = true;
                if (is_array($task) && !empty($task)) {
                    $isTaskDone = ((string)($task['status'] ?? '') === 'done');
                    $publishedFileKey = (string)($task['file_key'] ?? '');
                }
            } catch (\Throwable $ignore) {
                $redisVerified = false;
            }
        }

        $deleted = 0;
        foreach ($entries as $name) {
            if ($name === '.' || $name === '..') {
                continue;
            }
            $meta = self::parseManagedFileName($name);
            if ($meta === null || $meta['legacy']) {
                continue;
            }
            if ($meta['task_id'] !== $taskId || $meta['lease_token'] !== $leaseToken) {
                continue;
            }
            if ($round !== null && $meta['round'] !== $round) {
                continue;
            }

            $fullPath = $dir . DIRECTORY_SEPARATOR . $name;
            if (!is_file($fullPath)) {
                continue;
            }

            if ($meta['kind'] === 'xlsx') {
                // Redis 不可核验、或该文件正是当前已发布成品、或存在下载保护时，严禁删除
                if (!$redisVerified) {
                    continue;
                }
                if ($isTaskDone && $publishedFileKey === $name) {
                    continue;
                }
                if ($dlCount > 0 && ($publishedFileKey === '' || $publishedFileKey === $name)) {
                    continue;
                }
            }

            if (@unlink($fullPath)) {
                $deleted++;
            }
        }

        return $deleted;
    }

    /**
     * 按归属核验清理某任务对应的非活跃/未发布遗留磁盘文件。
     * 绝不删除：正在持有有效租约的尝试文件、已发布的 done 成品文件、正在下载中的文件；
     * Redis 不可用时采取保守策略不执行删除。
     *
     * @param string      $taskId
     * @param \Redis|null $redis
     * @return int 删除的文件数量
     */
    public static function removeTaskFiles(string $taskId, ?\Redis $redis = null): int
    {
        if (!self::isValidTaskId($taskId)) {
            return 0;
        }
        $dir = self::getExportDir();
        if (!is_dir($dir)) {
            return 0;
        }

        try {
            $r = $redis ?: self::connectRedis();
            $task = $r->hGetAll(self::keyTask($taskId));
            $dlCount = (int)$r->get(self::keyDownloading($taskId));
        } catch (\Throwable $e) {
            // Redis 不可用时拒绝盲删，防止误删其他 Worker 正在生成或已完成的文件
            return 0;
        }

        $entries = @scandir($dir);
        if (!is_array($entries)) {
            return 0;
        }

        $now = time();
        $task = is_array($task) ? $task : [];
        $status = isset($task['status']) ? (string)$task['status'] : '';
        $activeTok = isset($task['lease_token']) ? (string)$task['lease_token'] : '';
        $leaseExp = (int)($task['lease_expire_at'] ?? 0);
        $publishedFileKey = isset($task['file_key']) ? (string)$task['file_key'] : '';
        $hasValidLease = ($status === 'processing' && $leaseExp > $now);

        $deleted = 0;
        foreach ($entries as $name) {
            if ($name === '.' || $name === '..') {
                continue;
            }
            $meta = self::parseManagedFileName($name);
            if ($meta === null || $meta['task_id'] !== $taskId) {
                continue;
            }

            $fullPath = $dir . DIRECTORY_SEPARATOR . $name;
            if (!is_file($fullPath)) {
                continue;
            }

            $isActiveOwned = $meta['legacy']
                ? $hasValidLease
                : ($hasValidLease && $activeTok !== '' && $activeTok === $meta['lease_token']);
            if ($isActiveOwned) {
                continue;
            }

            if ($meta['kind'] === 'xlsx') {
                if ($dlCount > 0) {
                    continue;
                }
                $isPublished = ($status === 'done') && (
                    ($publishedFileKey !== '' && $publishedFileKey === $name)
                    || ($publishedFileKey === '' && $meta['legacy'])
                );
                if ($isPublished) {
                    continue;
                }
            }

            if (@unlink($fullPath)) {
                $deleted++;
            }
        }

        return $deleted;
    }

    /**
     * 以任务级 fencing 执行已领取的导出任务（供 export_operator_worker.php 与并发故障测试共用同一生产路径）。
     *
     * 保障要点：
     * 1. 仅在持有当前有效 worker_id + lease_token + 未过期租约时继续处理、打包与发布；
     * 2. 每批续约、ZIP 打包前与 ZIP 打包后落盘前均执行强制续约校验；续租返回 false 或 Redis 无法恢复时立即中止并清理本尝试文件；
     * 3. 每次尝试/轮次写入独立隔离文件 export_<taskId>_a<attempt>_<leaseToken>_r<round>.xlsx，绝不覆盖/删除其他 Worker 文件；
     * 4. finish 已完成但 completeTask 被拒绝时，仅核验后清理本尝试隔离文件，绝不触碰已发布或其他 Worker 文件。
     *
     * @param \Redis $redis
     * @param array  $task
     * @param string $workerId
     * @param array  $options 可选回调与测试注入项：
     *                        logger, is_db_lost, reconnect_db, reconnect_redis,
     *                        leads_table, contacts_table, batch_size, allow_small_batch, max_rows,
     *                        on_before_batch, on_before_renew, on_before_zip, on_after_zip, on_after_finish_before_complete
     * @return array{outcome:string,task_id:string,lease_token:string,error_code?:string,file_key?:string,result?:array,fail_committed?:bool}
     */
    public static function executeClaimedTask(
        \Redis &$redis,
        array $task,
        string $workerId,
        array $options = []
    ): array {
        $taskId = (string)($task['task_id'] ?? '');
        $ownerAdminId = (int)($task['owner_admin_id'] ?? 0);
        $createdAt = (int)($task['created_at'] ?? time());
        $attempts = max(1, (int)($task['attempts'] ?? 1));
        $leaseToken = (string)($task['lease_token'] ?? '');
        $keywordJson = (string)($task['keyword_json'] ?? '{}');
        $keyword = json_decode($keywordJson, true);
        if (!is_array($keyword)) {
            $keyword = [];
        }

        $log = (isset($options['logger']) && is_callable($options['logger']))
            ? $options['logger']
            : function (string $event, array $fields = []): void {
            };
        $isDbLost = (isset($options['is_db_lost']) && is_callable($options['is_db_lost']))
            ? $options['is_db_lost']
            : function (\Throwable $e): bool {
                return false;
            };
        $reconnectDb = (isset($options['reconnect_db']) && is_callable($options['reconnect_db']))
            ? $options['reconnect_db']
            : function (): bool {
                return false;
            };
        $reconnectRedis = (isset($options['reconnect_redis']) && is_callable($options['reconnect_redis']))
            ? $options['reconnect_redis']
            : null;

        if (!self::isValidTaskId($taskId) || !self::isValidLeaseToken($leaseToken)) {
            $log('task_invalid_lease_token', ['task_id' => $taskId]);
            return [
                'outcome' => 'invalid_task',
                'task_id' => $taskId,
                'lease_token' => $leaseToken,
            ];
        }

        if (!self::ensureExportDirWritable()) {
            $failCommitted = self::failTask($taskId, 'DISK_UNAVAILABLE', $workerId, $redis, null, $leaseToken);
            $log('task_failed', [
                'task_id' => $taskId,
                'error_code' => 'DISK_UNAVAILABLE',
                'fail_committed' => $failCommitted,
            ]);
            return [
                'outcome' => 'failed',
                'task_id' => $taskId,
                'lease_token' => $leaseToken,
                'error_code' => 'DISK_UNAVAILABLE',
                'fail_committed' => $failCommitted,
            ];
        }

        $lastExportedRows = 0;
        $lastBatchCount = 0;
        $producedFileKey = '';
        $leaseLost = false;
        $taskSuccess = false;
        $finalResult = null;
        $failCode = 'WRITE_ERROR';
        $dbReconnectUsed = false;

        $assertLease = function (int $rows, int $batches, string $stage) use (&$redis, $taskId, $workerId, $leaseToken, $attempts, $reconnectRedis, $log): void {
            $renewed = self::renewTaskLeaseWithReconnect(
                $redis,
                $taskId,
                $workerId,
                $leaseToken,
                $rows,
                $batches,
                $reconnectRedis
            );
            if (!$renewed) {
                $log('lease_lost', [
                    'task_id' => $taskId,
                    'stage' => $stage,
                    'attempts' => $attempts,
                    'batches' => $batches,
                ]);
                throw new \RuntimeException('LEASE_LOST');
            }
        };

        for ($round = 1; $round <= 2; $round++) {
            $fileKey = self::buildAttemptFileName($taskId, $attempts, $leaseToken, $round);
            $targetFile = self::getExportDir() . DIRECTORY_SEPARATOR . $fileKey;
            $lastExportedRows = 0;
            $lastBatchCount = 0;

            try {
                // 每轮开始前先核验仍持有有效租约，且仅清理本尝试本轮可能存在的残留
                $assertLease(0, 0, 'before_round_' . $round);
                self::removeAttemptFiles($taskId, $leaseToken, $redis, $round);

                $exportOptions = [
                    'now_ts' => $createdAt > 0 ? $createdAt : time(),
                    'allow_overwrite' => false,
                    'on_before_zip' => function () use (&$lastExportedRows, &$lastBatchCount, $assertLease, $options): void {
                        if (isset($options['on_before_zip']) && is_callable($options['on_before_zip'])) {
                            $options['on_before_zip']();
                        }
                        $assertLease($lastExportedRows, $lastBatchCount, 'before_zip');
                    },
                    'on_before_publish' => function () use (&$lastExportedRows, &$lastBatchCount, $assertLease, $options): void {
                        if (isset($options['on_after_zip']) && is_callable($options['on_after_zip'])) {
                            $options['on_after_zip']();
                        }
                        $assertLease($lastExportedRows, $lastBatchCount, 'after_zip_before_move');
                    },
                ];
                foreach (['leads_table', 'contacts_table', 'batch_size', 'allow_small_batch', 'max_rows', 'on_before_batch'] as $optKey) {
                    if (array_key_exists($optKey, $options)) {
                        $exportOptions[$optKey] = $options[$optKey];
                    }
                }

                $finalResult = OperatorInquiryExportService::exportToXlsxFile(
                    $ownerAdminId,
                    $keyword,
                    $targetFile,
                    function (int $exportedRows, int $batchCount) use (&$lastExportedRows, &$lastBatchCount, $assertLease, $options): bool {
                        $lastExportedRows = $exportedRows;
                        $lastBatchCount = $batchCount;
                        if (isset($options['on_before_renew']) && is_callable($options['on_before_renew'])) {
                            $options['on_before_renew']($exportedRows, $batchCount);
                        }
                        $assertLease($exportedRows, $batchCount, 'batch');
                        return true;
                    },
                    $exportOptions
                );

                $finalResult['file_key'] = !empty($finalResult['has_file']) ? $fileKey : '';
                $producedFileKey = (string)$finalResult['file_key'];
                $taskSuccess = true;
                break;
            } catch (\Throwable $e) {
                self::removeAttemptFiles($taskId, $leaseToken, $redis, $round);

                if ($e->getMessage() === 'LEASE_LOST') {
                    $leaseLost = true;
                    $log('task_aborted_lease_lost', [
                        'task_id' => $taskId,
                        'attempts' => $attempts,
                        'round' => $round,
                    ]);
                    break;
                }

                if (!$dbReconnectUsed && $round < 2 && $isDbLost($e)) {
                    $dbReconnectUsed = true;
                    $log('db_reconnect_start', ['task_id' => $taskId]);
                    if ($reconnectDb()) {
                        $log('db_reconnect_ok', ['task_id' => $taskId]);
                        continue;
                    }
                    $log('db_reconnect_failed', ['task_id' => $taskId]);
                }

                $failCode = self::classifyExceptionToErrorCode($e);
                $log('task_exception', [
                    'task_id' => $taskId,
                    'error_code' => $failCode,
                    'exception_class' => get_class($e),
                ]);
                break;
            }
        }

        if ($leaseLost) {
            self::removeAttemptFiles($taskId, $leaseToken, $redis);
            return [
                'outcome' => 'lease_lost',
                'task_id' => $taskId,
                'lease_token' => $leaseToken,
            ];
        }

        if ($taskSuccess && is_array($finalResult)) {
            if (isset($options['on_after_finish_before_complete']) && is_callable($options['on_after_finish_before_complete'])) {
                $options['on_after_finish_before_complete']($finalResult);
            }

            $saved = false;
            try {
                $saved = self::completeTask($redis, $taskId, $workerId, $leaseToken, $finalResult);
            } catch (\Throwable $saveEx) {
                try {
                    $redis = $reconnectRedis !== null ? $reconnectRedis() : self::connectRedis();
                    if ($redis instanceof \Redis) {
                        $saved = self::completeTask($redis, $taskId, $workerId, $leaseToken, $finalResult);
                    }
                } catch (\Throwable $retryEx) {
                    $saved = false;
                }
            }

            if (!$saved) {
                // finish 已完成但 completeTask 被拒绝：仅核验归属后清理本尝试隔离文件，绝不触碰其他 Worker 或已发布文件
                self::removeAttemptFiles($taskId, $leaseToken, $redis);
                $log('task_complete_rejected', [
                    'task_id' => $taskId,
                    'attempts' => $attempts,
                ]);
                return [
                    'outcome' => 'complete_rejected',
                    'task_id' => $taskId,
                    'lease_token' => $leaseToken,
                    'file_key' => $producedFileKey,
                ];
            }

            $log('task_done', [
                'task_id' => $taskId,
                'attempts' => $attempts,
                'rows' => (int)($finalResult['exported_rows'] ?? 0),
                'has_file' => !empty($finalResult['has_file']),
                'file_size' => (int)($finalResult['file_size'] ?? 0),
                'elapsed_ms' => (float)($finalResult['elapsed_ms'] ?? 0),
                'peak_mem_mb' => round(((int)($finalResult['peak_memory_bytes'] ?? 0)) / 1048576, 2),
            ]);
            return [
                'outcome' => 'done',
                'task_id' => $taskId,
                'lease_token' => $leaseToken,
                'file_key' => $producedFileKey,
                'result' => $finalResult,
            ];
        }

        $failCommitted = self::failTask($taskId, $failCode, $workerId, $redis, null, $leaseToken);
        $log($failCommitted ? 'task_failed' : 'task_fail_rejected', [
            'task_id' => $taskId,
            'error_code' => $failCode,
        ]);
        return [
            'outcome' => 'failed',
            'task_id' => $taskId,
            'lease_token' => $leaseToken,
            'error_code' => $failCode,
            'fail_committed' => $failCommitted,
        ];
    }

    /**
     * 将内部异常映射为对外安全的白名单错误码（不泄露路径/SQL）。
     */
    public static function classifyExceptionToErrorCode(\Throwable $e): string
    {
        $msg = (string)$e->getMessage();
        if (isset(self::SAFE_ERROR_MESSAGES[$msg])) {
            return $msg;
        }
        if ($e instanceof \PDOException || strpos(get_class($e), 'think\\db\\exception\\') === 0) {
            return 'DB_ERROR';
        }
        $lower = strtolower($msg);
        if (strpos($lower, 'not writable') !== false || strpos($lower, 'cannot be created') !== false || strpos($lower, 'disk') !== false) {
            return 'DISK_UNAVAILABLE';
        }
        if (strpos($lower, 'xlsx') !== false || strpos($lower, 'zip') !== false || strpos($lower, 'xml') !== false) {
            return 'WRITE_ERROR';
        }
        return 'WRITE_ERROR';
    }

    public static function keyQueue(): string
    {
        return self::$redisPrefix . 'queue';
    }

    public static function keyProcessing(): string
    {
        return self::$redisPrefix . 'processing';
    }

    public static function keyTask(string $taskId): string
    {
        return self::$redisPrefix . 'task:' . $taskId;
    }

    public static function keyOwner(string $taskId): string
    {
        return self::$redisPrefix . 'owner:' . $taskId;
    }

    public static function keyUserActive(int $adminId): string
    {
        return self::$redisPrefix . 'user_active:' . $adminId;
    }

    public static function keyDownloading(string $taskId): string
    {
        return self::$redisPrefix . 'downloading:' . $taskId;
    }

    public static function keyWorkerHeartbeat(): string
    {
        return self::$redisPrefix . 'worker_heartbeat';
    }
}
