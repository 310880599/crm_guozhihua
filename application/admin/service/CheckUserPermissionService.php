<?php

namespace app\admin\service;

use app\admin\model\CheckUserPermission;
use think\Db;
use think\exception\PDOException;
use think\facade\Log;

/**
 * 员工级检查订单本团队权限。
 * 本次只处理 check_order_team，不决定检查客户范围。
 */
class CheckUserPermissionService
{
    const PERMISSION_KEY = 'check_order_team';
    const PERMISSION_NAME = '检查本团队订单';
    /** 检查订单菜单路由。节点 ID 按当前库 auth_rule.href 动态解析，不写死 344 或 341。 */
    const CHECK_ORDER_RULE_HREF = 'Client/checkOrder';

    /** 检查订单跨团队白名单。与 CheckOrderService::getAllowedUsernames 保持同一份，不得在此扩大。 */
    const CROSS_TEAM_ADMIN_IDS = [1, 395, 391, 405, 407];

    /** 角色本身已有本团队订单查看，不作为新增扩展候选。 */
    const ROLE_TEAM_GROUP_IDS = [17, 18];

    /** @var array<int, array<int, string>|null> */
    private static $effectiveTeamCache = [];

    /** @var array<int, bool> */
    private $groupRuleCache = [];

    /**
     * 同一次请求、同一个服务实例内的检查订单节点 ID。
     * null 表示尚未查询；0 表示节点无效；正整数为当前库中的节点 ID。
     *
     * @var int|null
     */
    private $checkOrderRuleIdCache = null;

    /** @var array<string, string[]> */
    private $teamUsernameCache = [];

    public static function isStrictSuperAdminId($raw): bool
    {
        if (is_int($raw)) {
            return $raw === 1;
        }
        return is_string($raw) && $raw === '1';
    }

    /**
     * 只接受正整数字面量。拒绝 01、1abc、小数和布尔值。
     */
    public static function normalizePositiveAdminId($raw): int
    {
        if (is_int($raw)) {
            return $raw > 0 ? $raw : 0;
        }
        if (!is_string($raw) || preg_match('/^[1-9][0-9]{0,9}$/', $raw) !== 1) {
            return 0;
        }
        $number = (int)$raw;
        if ((string)$number !== $raw) {
            return 0;
        }
        return $number;
    }

    /**
     * 状态只接受整数 0/1 或字符串 0/1。
     */
    public static function normalizeEnabledFlag($raw): ?int
    {
        if (is_int($raw) && ($raw === 0 || $raw === 1)) {
            return $raw;
        }
        if (is_string($raw) && ($raw === '0' || $raw === '1')) {
            return (int)$raw;
        }
        return null;
    }

    public static function isValidCsrfToken($token): bool
    {
        return is_string($token) && preg_match('/^[a-f0-9]{64}$/', $token) === 1;
    }

    public static function csrfTokensMatch($stored, $provided): bool
    {
        if (!self::isValidCsrfToken($stored) || !self::isValidCsrfToken($provided)) {
            return false;
        }
        return hash_equals($stored, $provided);
    }

    /**
     * 逗号包裹的组织标记。空标记视为无法解析。
     *
     * @param mixed $org
     * @return string[]
     */
    public static function parseOrgTokens($org): array
    {
        $raw = trim((string)$org);
        if ($raw === '') {
            return [];
        }
        $parts = explode(',', trim($raw, ','));
        $tokens = [];
        foreach ($parts as $part) {
            $token = trim((string)$part);
            if ($token === '' || in_array($token, $tokens, true)) {
                continue;
            }
            $tokens[] = $token;
        }
        return $tokens;
    }

    public static function orgTokensIntersect(array $left, array $right): bool
    {
        if (empty($left) || empty($right)) {
            return false;
        }
        $rightSet = array_flip($right);
        foreach ($left as $token) {
            if (isset($rightSet[$token])) {
                return true;
            }
        }
        return false;
    }

    /**
     * 当前员工是否拥有已生效的本团队订单扩展。
     * 查询失败、未开启、员工或范围不合法时返回 null，调用方回退原有权限。
     *
     * @return string[]|null
     */
    public function getEffectiveTeamUsernames(int $adminId): ?array
    {
        if ($adminId <= 0) {
            return null;
        }
        if (array_key_exists($adminId, self::$effectiveTeamCache)) {
            return self::$effectiveTeamCache[$adminId];
        }
        try {
            $names = $this->resolveEffectiveTeamUsernames($adminId);
        } catch (\Throwable $e) {
            $names = null;
        }
        self::$effectiveTeamCache[$adminId] = $names;
        return $names;
    }

    /**
     * @return array{code:int,msg:string,count:int,data:array<int,array<string,mixed>>}
     */
    public function listPermissions(string $username, $enabledRaw, int $page, int $limit): array
    {
        $username = trim($username);
        if (mb_strlen($username) > 50) {
            return $this->fail('员工姓名过长');
        }
        $enabled = null;
        if ($enabledRaw !== null && $enabledRaw !== '') {
            $enabled = self::normalizeEnabledFlag($enabledRaw);
            if ($enabled === null) {
                return $this->fail('权限状态无效');
            }
        }
        if ($page < 1) {
            $page = 1;
        }
        if ($limit < 1) {
            $limit = 20;
        }
        if ($limit > 100) {
            $limit = 100;
        }

        $paged = (new CheckUserPermission())->paginateConfig(self::PERMISSION_KEY, $username, $enabled, $page, $limit);
        $data = [];
        foreach ($paged['rows'] as $row) {
            $data[] = $this->presentConfigRow($row);
        }
        return [
            'code' => 0,
            'msg' => '获取成功',
            'count' => (int)$paged['count'],
            'data' => $data,
        ];
    }

    /**
     * @return array{code:int,msg:string,data:array<int,array<string,mixed>>}
     */
    public function listCandidates(string $username): array
    {
        $username = trim($username);
        if (mb_strlen($username) > 50) {
            return $this->fail('员工姓名过长');
        }
        $groupIds = $this->groupIdsWithCheckOrderRule();
        if (empty($groupIds)) {
            return ['code' => 0, 'msg' => '获取成功', 'data' => []];
        }

        $query = Db::name('admin')->alias('a')
            ->leftJoin('auth_group g', 'g.group_id = a.group_id')
            ->where('a.is_open', 1)
            ->where('a.team_name', '<>', '')
            ->where('a.username', '<>', '')
            ->where('a.group_id', 'in', $groupIds)
            ->where('a.admin_id', 'not in', self::CROSS_TEAM_ADMIN_IDS)
            ->where('a.group_id', 'not in', self::ROLE_TEAM_GROUP_IDS)
            ->field('a.admin_id,a.username,a.group_id,a.team_name,a.org,a.is_open,g.title as group_name')
            ->order('a.username', 'asc');
        if ($username !== '') {
            $query->where('a.username', 'like', '%' . $username . '%');
        }
        $rows = $query->select();
        $existing = array_flip((new CheckUserPermission())->columnAdminIds(self::PERMISSION_KEY));
        $data = [];
        foreach ((array)$rows as $row) {
            $adminId = (int)($row['admin_id'] ?? 0);
            if ($adminId <= 0 || isset($existing[$adminId])) {
                continue;
            }
            if (!$this->adminMeetsRuntimeGrant($row)) {
                continue;
            }
            $data[] = [
                'admin_id' => $adminId,
                'username' => trim((string)($row['username'] ?? '')),
                'group_id' => (int)($row['group_id'] ?? 0),
                'group_name' => trim((string)($row['group_name'] ?? '')),
                'team_name' => trim((string)($row['team_name'] ?? '')),
            ];
        }
        return ['code' => 0, 'msg' => '获取成功', 'data' => $data];
    }

    /**
     * 新增授权固定为关闭。忽略调用方传入的开关、操作人和员工资料。
     *
     * @return array{code:int,msg:string,data?:array<string,mixed>}
     */
    public function addPermission(int $targetAdminId, int $operatorId): array
    {
        if ($operatorId <= 0) {
            return $this->fail('登录状态已失效，请重新登录');
        }
        if ($targetAdminId <= 0) {
            return $this->fail('员工不存在');
        }
        $eligibility = $this->evaluateForAdd($targetAdminId);
        if ($eligibility['ok'] !== true) {
            return $this->fail($eligibility['msg']);
        }

        $model = new CheckUserPermission();
        $existing = $model->findByAdminAndPermission($targetAdminId, self::PERMISSION_KEY);
        if ($existing) {
            return $this->fail('该员工已有此权限配置');
        }

        try {
            $id = $model->insertDisabled($targetAdminId, self::PERMISSION_KEY, $operatorId);
        } catch (\Throwable $e) {
            if ($this->isDuplicateKey($e)) {
                return $this->fail('该员工已有此权限配置');
            }
            return $this->fail('操作失败，请稍后重试');
        }
        $this->forgetEffectiveCache($targetAdminId);
        $saved = $model->findById($id);
        if (!$saved || (int)($saved['is_enabled'] ?? 1) !== 0) {
            return $this->fail('操作失败，请稍后重试');
        }
        return [
            'code' => 0,
            'msg' => '新增成功，权限默认关闭',
            'data' => [
                'id' => (int)$saved['id'],
                'admin_id' => (int)$saved['admin_id'],
                'permission_key' => self::PERMISSION_KEY,
                'is_enabled' => 0,
            ],
        ];
    }

    /**
     * @return array{code:int,msg:string,data?:array<string,mixed>}
     */
    public function updateStatus(int $id, int $isEnabled, int $operatorId): array
    {
        if ($operatorId <= 0) {
            return $this->fail('登录状态已失效，请重新登录');
        }
        if ($id <= 0) {
            return $this->fail('授权记录不存在');
        }
        if ($isEnabled !== 0 && $isEnabled !== 1) {
            return $this->fail('状态值无效');
        }

        $model = new CheckUserPermission();
        $record = $model->findById($id);
        if (!$record) {
            return $this->fail('授权记录不存在');
        }
        if ((string)($record['permission_key'] ?? '') !== self::PERMISSION_KEY) {
            return $this->fail('权限类型不正确');
        }

        $targetAdminId = (int)($record['admin_id'] ?? 0);
        if ((int)($record['is_enabled'] ?? 0) === $isEnabled) {
            $this->forgetEffectiveCache($targetAdminId);
            return $this->savedRowResult($id);
        }

        if ($isEnabled === 1) {
            $eligibility = $this->evaluateForEnable($targetAdminId);
            if ($eligibility['ok'] !== true) {
                return $this->fail($eligibility['msg']);
            }
        }

        try {
            $model->updateEnabled($id, $isEnabled, $operatorId);
        } catch (\Throwable $e) {
            return $this->fail('操作失败，请稍后重试');
        }
        $this->forgetEffectiveCache($targetAdminId);
        $fresh = $model->findById($id);
        if (!$fresh || (int)($fresh['is_enabled'] ?? -1) !== $isEnabled) {
            return $this->fail('操作失败，请稍后重试');
        }
        return $this->savedRowResult($id);
    }

    /**
     * @return array{code:int,msg:string,data?:array<string,mixed>}
     */
    private function savedRowResult(int $id): array
    {
        $row = $this->reloadPresentedRow($id);
        if ($row === []) {
            return $this->fail('操作失败，请稍后重试');
        }
        return [
            'code' => 0,
            'msg' => '保存成功',
            'data' => $this->presentConfigRow($row),
        ];
    }

    /**
     * @return string[]|null
     */
    private function resolveEffectiveTeamUsernames(int $adminId): ?array
    {
        $record = (new CheckUserPermission())->findByAdminAndPermission($adminId, self::PERMISSION_KEY);
        if (!$record || (int)($record['is_enabled'] ?? 0) !== 1) {
            return null;
        }
        if ((string)($record['permission_key'] ?? '') !== self::PERMISSION_KEY) {
            return null;
        }
        $admin = $this->findAdmin($adminId);
        if (!$this->adminMeetsRuntimeGrant($admin)) {
            return null;
        }
        $names = $this->listTeamUsernames(
            trim((string)$admin['team_name']),
            self::parseOrgTokens($admin['org'] ?? '')
        );
        return empty($names) ? null : $names;
    }

    /**
     * @param array<string, mixed>|null $admin
     */
    private function adminMeetsRuntimeGrant($admin): bool
    {
        if (!is_array($admin) || empty($admin)) {
            return false;
        }
        if ((int)($admin['is_open'] ?? 0) !== 1) {
            return false;
        }
        if (trim((string)($admin['team_name'] ?? '')) === '') {
            return false;
        }
        if (trim((string)($admin['username'] ?? '')) === '') {
            return false;
        }
        if (empty(self::parseOrgTokens($admin['org'] ?? ''))) {
            return false;
        }
        return $this->groupHasCheckOrderRule((int)($admin['group_id'] ?? 0));
    }

    /**
     * @return array{ok:bool,msg:string}
     */
    private function evaluateForAdd(int $adminId): array
    {
        $admin = $this->findAdmin($adminId);
        if (!$admin) {
            return ['ok' => false, 'msg' => '员工不存在'];
        }
        if ((int)($admin['is_open'] ?? 0) !== 1) {
            return ['ok' => false, 'msg' => '该员工已停用，不能新增授权'];
        }
        if (in_array($adminId, self::CROSS_TEAM_ADMIN_IDS, true)) {
            return ['ok' => false, 'msg' => '该员工已拥有检查订单跨团队权限，无需新增'];
        }
        $groupId = (int)($admin['group_id'] ?? 0);
        $teamName = trim((string)($admin['team_name'] ?? ''));
        if (in_array($groupId, self::ROLE_TEAM_GROUP_IDS, true) && $teamName !== '') {
            return ['ok' => false, 'msg' => '该员工已拥有角色本团队订单权限，无需新增'];
        }
        if ($teamName === '') {
            return ['ok' => false, 'msg' => '该员工当前没有团队，不能新增授权'];
        }
        if (empty(self::parseOrgTokens($admin['org'] ?? ''))) {
            return ['ok' => false, 'msg' => '该员工组织无法解析，不能新增授权'];
        }
        if (trim((string)($admin['username'] ?? '')) === '') {
            return ['ok' => false, 'msg' => '该员工用户名为空，不能新增授权'];
        }
        if (!$this->groupHasCheckOrderRule($groupId)) {
            return ['ok' => false, 'msg' => '该员工没有检查订单权限，不能新增授权'];
        }
        return ['ok' => true, 'msg' => ''];
    }

    /**
     * @return array{ok:bool,msg:string}
     */
    private function evaluateForEnable(int $adminId): array
    {
        $admin = $this->findAdmin($adminId);
        if (!$admin) {
            return ['ok' => false, 'msg' => '员工不存在，不能开启'];
        }
        if ((int)($admin['is_open'] ?? 0) !== 1) {
            return ['ok' => false, 'msg' => '该员工已停用，不能开启'];
        }
        if (trim((string)($admin['team_name'] ?? '')) === '') {
            return ['ok' => false, 'msg' => '该员工当前没有团队，不能开启'];
        }
        if (empty(self::parseOrgTokens($admin['org'] ?? ''))) {
            return ['ok' => false, 'msg' => '该员工组织无法解析，不能开启'];
        }
        if (trim((string)($admin['username'] ?? '')) === '') {
            return ['ok' => false, 'msg' => '该员工用户名为空，不能开启'];
        }
        if (!$this->groupHasCheckOrderRule((int)($admin['group_id'] ?? 0))) {
            return ['ok' => false, 'msg' => '该员工没有检查订单权限，不能开启'];
        }
        $names = $this->listTeamUsernames(
            trim((string)$admin['team_name']),
            self::parseOrgTokens($admin['org'] ?? '')
        );
        if (empty($names)) {
            return ['ok' => false, 'msg' => '当前团队没有可查看的订单负责人，不能开启'];
        }
        return ['ok' => true, 'msg' => ''];
    }

    /**
     * @return array<string, mixed>|null
     */
    private function findAdmin(int $adminId): ?array
    {
        if ($adminId <= 0) {
            return null;
        }
        $row = Db::name('admin')
            ->where('admin_id', $adminId)
            ->field('admin_id,username,group_id,team_name,org,is_open')
            ->find();
        return is_array($row) && !empty($row) ? $row : null;
    }

    /**
     * 当前库中 Client/checkOrder 的 auth_rule.id。
     * 与 Common::initialize() 一样只按 href 定位，不按 status、menustatus、authopen 过滤。
     * 未找到、重复节点或查询异常时返回 0，调用方不得据此授予扩展权限。
     */
    private function getCheckOrderRuleId(): int
    {
        if ($this->checkOrderRuleIdCache !== null) {
            return $this->checkOrderRuleIdCache;
        }
        $ruleId = 0;
        try {
            $rows = Db::name('auth_rule')
                ->whereRaw('LOWER(href) = ?', [strtolower(self::CHECK_ORDER_RULE_HREF)])
                ->field('id,href')
                ->select();
            $ruleId = $this->resolveUniqueCheckOrderRuleId(is_array($rows) ? $rows : []);
        } catch (\Throwable $e) {
            Log::error('[CheckUserPermission] auth_rule lookup failed: ' . $e->getMessage());
            $ruleId = 0;
        }
        $this->checkOrderRuleIdCache = $ruleId;
        return $ruleId;
    }

    /**
     * 只接受与检查订单路由完全一致（忽略大小写）的一个正整数节点。
     *
     * @param array<int, mixed> $rows
     */
    private function resolveUniqueCheckOrderRuleId(array $rows): int
    {
        $expected = strtolower(self::CHECK_ORDER_RULE_HREF);
        $ids = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            // auth_rule.href 是 CHAR，取出后可能带尾部空格。只去掉尾部空格，与 SQL 等值比较一致。
            $href = rtrim((string)($row['href'] ?? ''));
            if (strtolower($href) !== $expected) {
                continue;
            }
            $id = (int)($row['id'] ?? 0);
            if ($id <= 0) {
                continue;
            }
            $ids[$id] = $id;
        }
        if (count($ids) === 1) {
            return (int)reset($ids);
        }
        if (count($ids) > 1) {
            Log::error(
                '[CheckUserPermission] multiple auth_rule rows for '
                . self::CHECK_ORDER_RULE_HREF
                . ', ids=' . implode(',', $ids)
            );
        }
        return 0;
    }

    /**
     * 按逗号拆分后精确匹配节点 ID，避免 341 命中 1341。
     *
     * @param mixed $rules
     */
    private function rulesContainCheckOrderId($rules, int $ruleId): bool
    {
        if ($ruleId <= 0 || !is_string($rules) || $rules === '') {
            return false;
        }
        $ids = array_map('trim', explode(',', $rules));
        return in_array((string)$ruleId, $ids, true);
    }

    /**
     * 角色是否具备检查订单菜单访问资格（Client/checkOrder 动态节点）。
     * 供合同附件等只读场景复用，不写死 344/341，不复制节点解析逻辑。
     */
    public function groupHasCheckOrderMenuAccess(int $groupId): bool
    {
        return $this->groupHasCheckOrderRule($groupId);
    }

    private function groupHasCheckOrderRule(int $groupId): bool
    {
        if ($groupId <= 0) {
            return false;
        }
        if (array_key_exists($groupId, $this->groupRuleCache)) {
            return $this->groupRuleCache[$groupId];
        }
        $ruleId = $this->getCheckOrderRuleId();
        if ($ruleId <= 0) {
            $this->groupRuleCache[$groupId] = false;
            return false;
        }
        try {
            $rules = Db::name('auth_group')->where('group_id', $groupId)->value('rules');
        } catch (\Throwable $e) {
            Log::error('[CheckUserPermission] auth_group lookup failed: ' . $e->getMessage());
            $this->groupRuleCache[$groupId] = false;
            return false;
        }
        $matched = $this->rulesContainCheckOrderId($rules, $ruleId);
        $this->groupRuleCache[$groupId] = $matched;
        return $matched;
    }

    /**
     * @return int[]
     */
    private function groupIdsWithCheckOrderRule(): array
    {
        $ruleId = $this->getCheckOrderRuleId();
        if ($ruleId <= 0) {
            return [];
        }
        try {
            $rows = Db::name('auth_group')->field('group_id,rules')->select();
        } catch (\Throwable $e) {
            Log::error('[CheckUserPermission] auth_group list failed: ' . $e->getMessage());
            return [];
        }
        $ids = [];
        foreach ((array)$rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            $groupId = (int)($row['group_id'] ?? 0);
            if ($groupId <= 0) {
                continue;
            }
            if ($this->rulesContainCheckOrderId($row['rules'] ?? '', $ruleId)) {
                $ids[] = $groupId;
                $this->groupRuleCache[$groupId] = true;
            } else {
                $this->groupRuleCache[$groupId] = false;
            }
        }
        return $ids;
    }

    /**
     * 当前团队 + 组织标记交集。不按角色过滤，也不因同事停用排除历史订单。
     *
     * @param string[] $orgTokens
     * @return string[]
     */
    private function listTeamUsernames(string $teamName, array $orgTokens): array
    {
        $teamName = trim($teamName);
        if ($teamName === '' || empty($orgTokens)) {
            return [];
        }
        $cacheKey = $teamName . "\n" . implode("\n", $orgTokens);
        if (isset($this->teamUsernameCache[$cacheKey])) {
            return $this->teamUsernameCache[$cacheKey];
        }
        $rows = Db::name('admin')
            ->where('team_name', $teamName)
            ->where('username', '<>', '')
            ->field('username,org')
            ->select();
        $names = [];
        foreach ((array)$rows as $row) {
            $name = trim((string)($row['username'] ?? ''));
            if ($name === '') {
                continue;
            }
            if (!self::orgTokensIntersect($orgTokens, self::parseOrgTokens($row['org'] ?? ''))) {
                continue;
            }
            $names[] = $name;
        }
        $names = array_values(array_unique($names));
        $this->teamUsernameCache[$cacheKey] = $names;
        return $names;
    }

    /**
     * @param array<string, mixed> $row
     * @return array<string, mixed>
     */
    private function presentConfigRow(array $row): array
    {
        $adminId = (int)($row['admin_id'] ?? 0);
        $adminExists = array_key_exists('username', $row) && $row['username'] !== null && trim((string)$row['username']) !== '';
        $groupId = (int)($row['group_id'] ?? 0);
        $teamName = trim((string)($row['team_name'] ?? ''));
        $isOpen = (int)($row['is_open'] ?? 0) === 1;
        $dbEnabled = (int)($row['is_enabled'] ?? 0) === 1;
        $orgTokens = self::parseOrgTokens($row['org'] ?? '');
        $hasRule = $adminExists && $this->groupHasCheckOrderRule($groupId);
        $anomalies = [];

        if (!$adminExists) {
            $anomalies[] = '员工不存在';
        } else {
            if (!$isOpen) {
                $anomalies[] = '已停用';
            }
            if ($teamName === '') {
                $anomalies[] = '团队为空';
            }
            if (empty($orgTokens)) {
                $anomalies[] = '组织无法解析';
            }
            if (!$hasRule) {
                $anomalies[] = '无检查订单权限';
            }
        }

        $original = $this->originalScopeText($adminId, $groupId, $teamName, $adminExists);
        $runtimeOk = $adminExists && $isOpen && $teamName !== '' && !empty($orgTokens) && $hasRule;
        $teamNames = [];
        if ($runtimeOk) {
            $teamNames = $this->listTeamUsernames($teamName, $orgTokens);
            if (empty($teamNames)) {
                $anomalies[] = '团队范围内没有可查看的订单负责人';
                $runtimeOk = false;
            }
        }

        $priorityOriginal = $this->hasPriorityOriginalScope($adminId, $groupId, $teamName);
        $effective = $dbEnabled && $runtimeOk && !$priorityOriginal;
        if ($effective) {
            $actual = '本团队审核通过订单';
        } elseif (!$adminExists) {
            $actual = '扩展未生效';
        } else {
            $actual = $original;
        }
        if ($dbEnabled && !$effective && $adminExists) {
            if ($priorityOriginal) {
                $anomalies[] = '原有权限优先，扩展不改变范围';
            } elseif (!$runtimeOk) {
                $anomalies[] = '扩展未生效';
            }
        }
        $anomalies = array_values(array_unique($anomalies));

        $operatorName = trim((string)($row['updated_by_name'] ?? ''));
        $operatorId = (int)($row['updated_by'] ?? 0);
        if ($operatorName === '' && $operatorId > 0) {
            $operatorName = '员工不存在（' . $operatorId . '）';
        }

        return [
            'id' => (int)($row['id'] ?? 0),
            'admin_id' => $adminId,
            'username' => $adminExists ? trim((string)$row['username']) : '员工不存在',
            'group_name' => $adminExists ? trim((string)($row['group_name'] ?? '')) : '',
            'team_name' => $adminExists ? ($teamName !== '' ? $teamName : '团队为空') : '',
            'permission_key' => self::PERMISSION_KEY,
            'permission_name' => self::PERMISSION_NAME,
            'is_enabled' => $dbEnabled ? 1 : 0,
            'effective' => $effective ? 1 : 0,
            'anomaly' => implode('；', $anomalies),
            'original_scope' => $original,
            'actual_scope' => $actual,
            'created_at' => $this->formatDateTime($row['created_at'] ?? ''),
            'updated_at' => $this->formatDateTime($row['updated_at'] ?? ''),
            'updated_by' => $operatorId,
            'updated_by_name' => $operatorName,
        ];
    }

    private function originalScopeText(int $adminId, int $groupId, string $teamName, bool $adminExists): string
    {
        if (!$adminExists) {
            return '无法计算';
        }
        if (in_array($adminId, self::CROSS_TEAM_ADMIN_IDS, true)) {
            return '跨团队审核通过订单';
        }
        if (in_array($groupId, self::ROLE_TEAM_GROUP_IDS, true) && $teamName !== '') {
            return '本团队审核通过订单';
        }
        return '本人负责的审核通过订单';
    }

    private function hasPriorityOriginalScope(int $adminId, int $groupId, string $teamName): bool
    {
        if (in_array($adminId, self::CROSS_TEAM_ADMIN_IDS, true)) {
            return true;
        }
        return in_array($groupId, self::ROLE_TEAM_GROUP_IDS, true) && $teamName !== '';
    }

    /**
     * @return array<string, mixed>
     */
    private function reloadPresentedRow(int $id): array
    {
        $row = (new CheckUserPermission())->findPresentedById($id, self::PERMISSION_KEY);
        return is_array($row) ? $row : [];
    }

    /**
     * @param mixed $value
     */
    private function formatDateTime($value): string
    {
        if ($value === null || $value === '') {
            return '';
        }
        if ($value instanceof \DateTimeInterface) {
            return $value->format('Y-m-d H:i:s');
        }
        if (is_numeric($value)) {
            $timestamp = (int)$value;
            if ($timestamp > 1000000000) {
                return date('Y-m-d H:i:s', $timestamp);
            }
        }
        return trim((string)$value);
    }

    private function forgetEffectiveCache(int $adminId): void
    {
        unset(self::$effectiveTeamCache[$adminId]);
        $this->teamUsernameCache = [];
    }

    private function isDuplicateKey(\Throwable $e): bool
    {
        $message = $e->getMessage();
        if (stripos($message, '1062') !== false || stripos($message, 'Duplicate') !== false) {
            return true;
        }
        if ($e instanceof PDOException) {
            $data = $e->getData();
            $pdoMessage = is_array($data) ? (string)($data['PDO Error Info']['Driver Error Message'] ?? '') : '';
            if ($pdoMessage !== '' && (stripos($pdoMessage, '1062') !== false || stripos($pdoMessage, 'Duplicate') !== false)) {
                return true;
            }
        }
        $previous = $e->getPrevious();
        return $previous instanceof \Throwable && $previous !== $e && $this->isDuplicateKey($previous);
    }

    /**
     * @return array{code:int,msg:string}
     */
    private function fail(string $message): array
    {
        return ['code' => 1, 'msg' => $message];
    }
}
