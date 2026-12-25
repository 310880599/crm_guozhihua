<?php

namespace app\admin\service;

use think\Db;
use think\facade\Session;

/**
 * 客户/订单电话号码完整查看权限与输出脱敏。
 * 仅处理输出副本与保存保护判断，不修改内部查重、保存、Redis 所用真实号码。
 */
class PhonePrivacyService
{
    const FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395];

    const SAFE_MASK = '***********';

    const CONFLICT_OWNER_KEY_PREFIX = 'waimao_conflict_owner:';

    /**
     * 冲突任务归属元数据 TTL（秒）：
     * 覆盖 pending(<=300s) + processing(<=300s) + done/result(300s) 的理论最大生命周期 900s，
     * 避免 Worker 排队或处理耗时较长时归属键先于结果键过期，同时保持有限生命周期。
     */
    const CONFLICT_OWNER_TTL = 900;

    /** @var array|null */
    private static $identityCache = null;

    /** @var string */
    private static $identityCacheKey = '';

    /** @var array|null 仅 CLI 测试脚本注入 */
    private static $testIdentity = null;

    /** @var array<string,string> 请求内已脱敏客户名称映射（防止嵌套重复脱敏，且不因原值含 * 跳过） */
    private static $maskedNameRegistry = [];

    /** @var array<string,bool> 请求内已脱敏结构化文本指纹映射 */
    private static $maskedStructuredTextRegistry = [];

    const MAX_MASKED_REGISTRY_SIZE = 4096;

    /**
     * 仅 CLI 测试环境使用，禁止在任何 Web 请求中调用。
     *
     * @param array|null $identity
     * @return void
     */
    public static function useIdentityForTest($identity)
    {
        if (PHP_SAPI !== 'cli' && PHP_SAPI !== 'phpdbg') {
            throw new \RuntimeException('PhonePrivacyService::useIdentityForTest() is only allowed in CLI test environment.');
        }
        self::$testIdentity = $identity;
        self::$identityCache = null;
        self::$identityCacheKey = '';
        self::$maskedNameRegistry = [];
        self::$maskedStructuredTextRegistry = [];
    }

    /**
     * 仅 CLI 测试环境清理重复脱敏防线缓存。
     *
     * @return void
     */
    public static function resetMaskedNameGuardForTest()
    {
        if (PHP_SAPI !== 'cli' && PHP_SAPI !== 'phpdbg') {
            throw new \RuntimeException('PhonePrivacyService::resetMaskedNameGuardForTest() is only allowed in CLI test environment.');
        }
        self::$maskedNameRegistry = [];
        self::$maskedStructuredTextRegistry = [];
    }

    public static function applyPrivateNoStoreHeaders()
    {
        if (headers_sent()) {
            return;
        }
        header('Cache-Control: private, no-store, no-cache, must-revalidate');
        header('Pragma: no-cache');
    }

    /**
     * @return array{valid:bool,admin_id:int,username:string,is_open:int}
     */
    public static function currentIdentity()
    {
        if ((PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg') && self::$testIdentity !== null) {
            return self::normalizeIdentity(self::$testIdentity);
        }

        $sessionAid = (int)Session::get('aid');
        $sessionUsername = trim((string)Session::get('username'));
        $cacheKey = (string)session_id() . '|' . $sessionAid . '|' . $sessionUsername;
        if (self::$identityCache !== null && self::$identityCacheKey === $cacheKey) {
            return self::$identityCache;
        }

        $identity = [
            'valid' => false,
            'admin_id' => 0,
            'username' => '',
            'is_open' => 0,
        ];

        if ($sessionAid <= 0) {
            self::$identityCache = $identity;
            self::$identityCacheKey = $cacheKey;
            return $identity;
        }

        try {
            $row = Db::name('admin')
                ->where('admin_id', $sessionAid)
                ->field('admin_id,username,is_open')
                ->find();
        } catch (\Throwable $e) {
            $row = null;
        }

        if (empty($row)) {
            self::$identityCache = $identity;
            self::$identityCacheKey = $cacheKey;
            return $identity;
        }

        $dbUsername = trim((string)($row['username'] ?? ''));
        $isOpen = (int)($row['is_open'] ?? 0);
        if ($isOpen !== 1) {
            self::$identityCache = $identity;
            self::$identityCacheKey = $cacheKey;
            return $identity;
        }
        if ($sessionUsername === '' || $dbUsername === '' || $sessionUsername !== $dbUsername) {
            self::$identityCache = $identity;
            self::$identityCacheKey = $cacheKey;
            return $identity;
        }

        $identity = [
            'valid' => true,
            'admin_id' => (int)$row['admin_id'],
            'username' => $dbUsername,
            'is_open' => 1,
        ];
        self::$identityCache = $identity;
        self::$identityCacheKey = $cacheKey;
        return $identity;
    }

    /**
     * 按显式 admin_id 实时从数据库核验有效身份（供后台异步 Worker 使用，不依赖浏览器 Session）。
     * 账号不存在、未启用(is_open!=1)或异常时严格 fail-closed 返回 valid=false。
     *
     * @param int $adminId
     * @return array{valid:bool,admin_id:int,username:string,is_open:int}
     */
    public static function resolveIdentityByAdminId(int $adminId): array
    {
        $invalid = [
            'valid' => false,
            'admin_id' => 0,
            'username' => '',
            'is_open' => 0,
        ];
        if ($adminId <= 0) {
            return $invalid;
        }
        try {
            $row = Db::name('admin')
                ->where('admin_id', $adminId)
                ->field('admin_id,username,is_open')
                ->find();
        } catch (\Throwable $e) {
            return $invalid;
        }
        if (empty($row)) {
            return $invalid;
        }
        $dbUsername = trim((string)($row['username'] ?? ''));
        $isOpen = (int)($row['is_open'] ?? 0);
        if ($isOpen !== 1 || $dbUsername === '') {
            return $invalid;
        }
        return [
            'valid' => true,
            'admin_id' => (int)$row['admin_id'],
            'username' => $dbUsername,
            'is_open' => 1,
        ];
    }

    public static function hasFullPhonePrivilegeForIdentity(array $identity): bool
    {
        $normalized = self::normalizeIdentity($identity);
        if (empty($normalized['valid'])) {
            return false;
        }
        return in_array((int)$normalized['admin_id'], self::FULL_PHONE_ACCESS_ADMIN_IDS, true);
    }

    public static function hasFullPhonePrivilege()
    {
        return self::hasFullPhonePrivilegeForIdentity(self::currentIdentity());
    }

    public static function canViewFullClientPhoneForIdentity($clientRow, array $identity): bool
    {
        if (!is_array($clientRow)) {
            return false;
        }
        $normalized = self::normalizeIdentity($identity);
        if (empty($normalized['valid'])) {
            return false;
        }
        if (self::hasFullPhonePrivilegeForIdentity($normalized)) {
            return true;
        }

        $status = isset($clientRow['status']) ? (string)$clientRow['status'] : '';
        if ($status === '2' || $status === '3') {
            return false;
        }

        $ownerId = (int)($clientRow['pr_user_id'] ?? 0);
        if ($ownerId <= 0) {
            return false;
        }
        return $ownerId === (int)$normalized['admin_id'];
    }

    public static function canViewFullClientPhone($clientRow)
    {
        return self::canViewFullClientPhoneForIdentity($clientRow, self::currentIdentity());
    }

    public static function canViewFullOrderPhoneForIdentity($orderRow, array $identity): bool
    {
        if (!is_array($orderRow)) {
            return false;
        }
        $normalized = self::normalizeIdentity($identity);
        if (empty($normalized['valid'])) {
            return false;
        }
        if (self::hasFullPhonePrivilegeForIdentity($normalized)) {
            return true;
        }
        $ownerId = (int)($orderRow['pr_user_id'] ?? 0);
        if ($ownerId <= 0) {
            return false;
        }
        return $ownerId === (int)$normalized['admin_id'];
    }

    public static function canViewFullOrderPhone($orderRow)
    {
        return self::canViewFullOrderPhoneForIdentity($orderRow, self::currentIdentity());
    }

    public static function canViewFullHistoryOrderPhone($orderRow)
    {
        return self::canViewFullOrderPhone($orderRow);
    }

    public static function canViewFullShippingPhone($orderRow)
    {
        return self::canViewFullOrderPhone($orderRow);
    }

    public static function canEditClientPhone($clientRow)
    {
        return self::canViewFullClientPhone($clientRow);
    }

    public static function canEditOrderPhone($orderRow)
    {
        return self::canViewFullOrderPhone($orderRow);
    }

    public static function canEditHistoryOrderPhone($orderRow)
    {
        return self::canViewFullHistoryOrderPhone($orderRow);
    }

    public static function canEditShippingPhone($orderRow)
    {
        return self::canViewFullShippingPhone($orderRow);
    }

    public static function canEditClientName($clientRow)
    {
        return self::canEditClientPhone($clientRow);
    }

    public static function canEditOrderName($orderRow)
    {
        return self::canEditOrderPhone($orderRow);
    }

    /**
     * 客户名称数字脱敏（累计 ASCII 数字 0-9，仅隐藏第 4~7 位）：
     * - 0~3 位数字：原样保留
     * - 4 位：隐藏第 4 位
     * - 5 位：隐藏第 4~5 位
     * - 6 位：隐藏第 4~6 位
     * - >=7 位：仅隐藏第 4~7 位，第 8 位及以后原样保留
     * - 非 ASCII 数字（中英文、空格、横杠、标点、原始星号、全角/Unicode数字）不计数且原样保留
     *
     * @param mixed $name
     * @return mixed
     */
    public static function maskCustomerName($name)
    {
        if ($name === null) {
            return null;
        }
        $text = (string)$name;
        if ($text === '') {
            return '';
        }
        $digitIndex = 0;
        $masked = preg_replace_callback(
            '/[0-9]/',
            function ($m) use (&$digitIndex) {
                $digitIndex++;
                if ($digitIndex >= 4 && $digitIndex <= 7) {
                    return '*';
                }
                return $m[0];
            },
            $text
        );
        return is_string($masked) ? $masked : $text;
    }

    /**
     * 按显式身份与客户归属判断并脱敏单个客户名称。
     *
     * @param mixed $name
     * @param mixed $clientRow
     * @param array $identity
     * @return mixed
     */
    public static function maskCustomerNameForIdentity($name, $clientRow, array $identity)
    {
        if (self::canViewFullClientPhoneForIdentity(is_array($clientRow) ? $clientRow : [], $identity)) {
            return $name;
        }
        return self::maskCustomerName($name);
    }

    /**
     * 按当前会话身份与客户归属判断并脱敏单个客户名称。
     *
     * @param mixed $name
     * @param mixed $clientRow
     * @return mixed
     */
    public static function maskCustomerNameForClient($name, $clientRow)
    {
        if (self::canViewFullClientPhone(is_array($clientRow) ? $clientRow : [])) {
            return $name;
        }
        return self::maskCustomerName($name);
    }

    /**
     * 按当前会话身份与订单归属判断并脱敏单个订单客户名称。
     *
     * @param mixed $name
     * @param mixed $orderRow
     * @return mixed
     */
    public static function maskCustomerNameForOrder($name, $orderRow)
    {
        if (self::canViewFullOrderPhone(is_array($orderRow) ? $orderRow : [])) {
            return $name;
        }
        return self::maskCustomerName($name);
    }

    /**
     * 按当前会话身份与发货关联订单归属判断并脱敏单个客户名称。
     *
     * @param mixed $name
     * @param mixed $orderRow
     * @return mixed
     */
    public static function maskCustomerNameForShipping($name, $orderRow)
    {
        if (self::canViewFullShippingPhone(is_array($orderRow) ? $orderRow : [])) {
            return $name;
        }
        return self::maskCustomerName($name);
    }

    public static function isMaskedPhoneValue($value)
    {
        if ($value === null) {
            return false;
        }
        $text = trim((string)$value);
        if ($text === '') {
            return false;
        }
        return strpos($text, '*') !== false;
    }

    public static function containsMaskedPhone($value)
    {
        return self::isMaskedPhoneValue($value);
    }

    /**
     * @param mixed $phone
     * @return mixed
     */
    public static function maskPhone($phone)
    {
        if ($phone === null) {
            return null;
        }
        $raw = (string)$phone;
        if ($raw === '') {
            return '';
        }

        $trimmed = trim($raw);
        if ($trimmed === '') {
            return $raw;
        }

        if (self::isAlreadyMaskedValue($trimmed)) {
            return $raw;
        }

        if (preg_match('/\A[0-9]{11}\z/', $trimmed)) {
            return substr($trimmed, 0, 3) . '****' . substr($trimmed, 7, 4);
        }

        $digits = preg_replace('/\D+/', '', $trimmed);
        if ($digits === null) {
            $digits = '';
        }
        if (strlen($digits) === 13 && strpos($digits, '86') === 0) {
            $digits = substr($digits, 2);
        }
        if (preg_match('/^1\d{10}$/', $digits)) {
            return substr($digits, 0, 3) . '****' . substr($digits, -4);
        }

        if (preg_match('/\d/', $trimmed)) {
            return self::SAFE_MASK;
        }

        return $raw;
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    public static function maskPhoneListValue($value)
    {
        if ($value === null) {
            return null;
        }
        if (is_array($value)) {
            $out = [];
            foreach ($value as $key => $item) {
                $out[$key] = self::maskPhoneListValue($item);
            }
            return $out;
        }
        $text = (string)$value;
        if ($text === '') {
            return '';
        }

        $parts = preg_split('/(\s*\/\s*|,|<br\s*\/?>|，|、|;|；|\r\n|\r|\n)/iu', $text, -1, PREG_SPLIT_DELIM_CAPTURE);
        if (!is_array($parts) || empty($parts)) {
            return self::maskPhoneWithPosition($text);
        }

        $out = '';
        foreach ($parts as $part) {
            if ($part === '') {
                continue;
            }
            if (preg_match('/^(\s*\/\s*|,|<br\s*\/?>|，|、|;|；|\r\n|\r|\n)$/iu', $part)) {
                $out .= $part;
                continue;
            }
            $out .= self::maskPhoneWithPosition($part);
        }
        return $out;
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    public static function maskPhoneWithPosition($value)
    {
        if ($value === null) {
            return null;
        }
        $text = (string)$value;
        if ($text === '') {
            return '';
        }

        if (!preg_match('/^(\s*)(.*?)(\s*)$/s', $text, $ws)) {
            return self::SAFE_MASK;
        }
        $leadWs = $ws[1];
        $core = $ws[2];
        $trailWs = $ws[3];
        if ($core === '') {
            return $text;
        }

        if (self::isAlreadyMaskedValue($core)) {
            return $text;
        }

        // 1) 纯号码/多号码组合（仅含数字、+、-、空格、括号、*）
        if (preg_match('/^[\d\+\-\s\(\)\*]+$/', $core)) {
            return $leadWs . self::maskPurePhoneSegment($core) . $trailWs;
        }

        // 2) 带前缀标签的联系方式，如 phone:13812345689、whatsapp:+86 138 1234 5689、主电话：037112345678
        if (preg_match('/^([^\d\*]+)(:|：)(.+)$/u', $core, $m)) {
            return $leadWs . $m[1] . $m[2] . self::maskPhoneWithPosition($m[3]) . $trailWs;
        }

        // 3) 号码（含格式化/多号/已脱敏/固话）+ 分隔符 + 职位说明（非纯数字）
        //    左侧贪婪匹配号码字符，保证 138-1234-5689-经理 / +86 138 1234 5689-经理 正确切分；
        //    右侧再做一次结构化号码替换，防止右侧夹带第二个真实号码或异常数字片段。
        if (preg_match('/^([\d\+\-\s\(\)\*]+)(-|：|:|\s+)(\D.*)$/u', $core, $m)) {
            $leftMasked = self::maskPurePhoneSegment($m[1]);
            $rightMasked = self::replaceStructuredPhoneTokens($m[3]);
            if (self::hasUnmaskedLongDigits($rightMasked)) {
                return $leadWs . self::SAFE_MASK . $trailWs;
            }
            return $leadWs . $leftMasked . $m[2] . $rightMasked . $trailWs;
        }

        // 4) 异常字母数字混合号码 + 分隔符 + 职位说明，如 12345abc-财务
        if (preg_match('/^([^\-:：\s]*\d[^\-:：\s]*)(-|：|:|\s+)(\D.*)$/u', $core, $m)) {
            $leftMasked = self::maskPhone($m[1]);
            $rightMasked = self::replaceStructuredPhoneTokens($m[3]);
            if (self::hasUnmaskedLongDigits($rightMasked)) {
                return $leadWs . self::SAFE_MASK . $trailWs;
            }
            return $leadWs . $leftMasked . $m[2] . $rightMasked . $trailWs;
        }

        // 5) 其余含数字的结构化号码与职位混合文本（如 48412346151（老板） / 0371-12345678（财务））：
        //    在结构化字段范围内识别并脱敏明确号码；若无法识别或仍残留长数字则统一安全掩码。
        if (preg_match('/\d/', $core)) {
            $replaced = self::replaceStructuredPhoneTokens($core);
            if (($replaced !== $core || self::containsMaskedToken($core)) && !self::hasUnmaskedLongDigits($replaced)) {
                return $leadWs . $replaced . $trailWs;
            }
            return $leadWs . self::SAFE_MASK . $trailWs;
        }

        return $text;
    }

    public static function maskStructuredText($text)
    {
        if ($text === null) {
            return null;
        }
        $raw = (string)$text;
        if ($raw === '') {
            return '';
        }

        $rawHash = hash('sha256', $raw);
        if (isset(self::$maskedStructuredTextRegistry[$rawHash])) {
            return $raw;
        }

        $trimmed = trim($raw);
        if ($trimmed !== '' && ($trimmed[0] === '{' || $trimmed[0] === '[')) {
            $decoded = json_decode($raw, true);
            if (json_last_error() === JSON_ERROR_NONE && is_array($decoded)) {
                $maskedArr = self::maskStructuredArray($decoded);
                $encoded = json_encode($maskedArr, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
                if (is_string($encoded)) {
                    self::rememberMaskedStructuredText($raw, $encoded);
                    return $encoded;
                }
            }
        }

        // 已知结构化前缀（如 repeat_info 的 主电话：xxx / 辅助电话：xxx）按号码段安全脱敏
        $labeled = preg_replace_callback(
            '/(主电话|辅助电话|客户电话|收货电话|联系电话|手机号|电话)(：|:)([^\s,，;；\|]+)/u',
            function ($m) {
                return $m[1] . $m[2] . self::maskPhoneWithPosition($m[3]);
            },
            $raw
        );
        if (!is_string($labeled)) {
            return self::SAFE_MASK;
        }

        // 系统固定结构化客户名称模板：客户[xxx]
        $labeled = preg_replace_callback(
            '/客户\[([^\]\r\n]+)\]/u',
            function ($m) {
                return '客户[' . self::maskCustomerName($m[1]) . ']';
            },
            $labeled
        );
        if (!is_string($labeled)) {
            return self::SAFE_MASK;
        }

        // 系统固定结构化客户名称模板：客户名称:xxx / 客户名称：xxx
        $labeled = preg_replace_callback(
            '/(客户名称)(：|:)([^,，;；\r\n\]\[]+?)(?=\s*\[超级管理员操作\]|\s*(?:,|，|;|；|$|\r|\n))/u',
            function ($m) {
                return $m[1] . $m[2] . self::maskCustomerName($m[3]);
            },
            $labeled
        );
        if (!is_string($labeled)) {
            return self::SAFE_MASK;
        }

        $result = self::replacePhoneTokens($labeled);
        self::rememberMaskedStructuredText($raw, $result);
        return $result;
    }

    public static function maskClientRowForIdentity(array $row, array $identity): array
    {
        $out = $row;
        $canView = self::canViewFullClientPhoneForIdentity($out, $identity);
        if ($canView) {
            if (array_key_exists('vdigits', $out)) {
                unset($out['vdigits']);
            }
            return $out;
        }
        return self::maskClientPhoneFields($out);
    }

    public static function maskClientRow(array $row)
    {
        return self::maskClientRowForIdentity($row, self::currentIdentity());
    }

    public static function maskClientListForIdentity($rows, array $identity)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $normalized = self::normalizeIdentity($identity);
        $rows = self::fillClientOwnerFields($rows, 'id');
        $out = [];
        foreach ($rows as $key => $row) {
            $out[$key] = is_array($row) ? self::maskClientRowForIdentity($row, $normalized) : $row;
        }
        return $out;
    }

    public static function maskClientListForAdminId($rows, int $adminId)
    {
        return self::maskClientListForIdentity($rows, self::resolveIdentityByAdminId($adminId));
    }

    public static function maskClientList($rows)
    {
        return self::maskClientListForIdentity($rows, self::currentIdentity());
    }

    public static function maskOrderRowForIdentity(array $row, array $identity): array
    {
        $out = $row;
        if (self::canViewFullOrderPhoneForIdentity($out, $identity)) {
            return $out;
        }
        foreach (['contact', 'cphone', 'phone', 'client_phone'] as $field) {
            if (array_key_exists($field, $out)) {
                $out[$field] = self::maskPhoneListValue($out[$field]);
            }
        }
        $orderId = (int)($out['id'] ?? ($out['order_id'] ?? 0));
        foreach (['cname', 'kh_name', 'customer_name'] as $nameField) {
            if (array_key_exists($nameField, $out)) {
                $scopeKey = self::buildRowNameScopeKey('order', $out, $nameField, $orderId);
                $out[$nameField] = self::maskCustomerNameScoped($out[$nameField], $scopeKey);
            }
        }
        return $out;
    }

    public static function maskOrderRow(array $row)
    {
        return self::maskOrderRowForIdentity($row, self::currentIdentity());
    }

    public static function maskOrderListForIdentity($rows, array $identity)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $normalized = self::normalizeIdentity($identity);
        $rows = self::fillOrderOwnerFields($rows, 'id');
        $out = [];
        foreach ($rows as $key => $row) {
            $out[$key] = is_array($row) ? self::maskOrderRowForIdentity($row, $normalized) : $row;
        }
        return $out;
    }

    public static function maskOrderList($rows)
    {
        return self::maskOrderListForIdentity($rows, self::currentIdentity());
    }

    public static function maskHistoryOrderRow(array $row)
    {
        $out = $row;
        if (self::canViewFullHistoryOrderPhone($out)) {
            return $out;
        }
        if (array_key_exists('client_phone', $out)) {
            $out['client_phone'] = self::maskPhoneListValue($out['client_phone']);
        }
        return $out;
    }

    public static function maskHistoryOrderList($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $rows = self::fillHistoryOrderOwnerFields($rows, 'id');
        $out = [];
        foreach ($rows as $key => $row) {
            $out[$key] = is_array($row) ? self::maskHistoryOrderRow($row) : $row;
        }
        return $out;
    }

    public static function maskExcelClientPhones($rows)
    {
        return self::maskClientList($rows);
    }

    public static function maskExcelOrderPhones($rows)
    {
        return self::maskOrderList($rows);
    }

    public static function maskInquiryExportRows($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $needIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            $isListRow = self::isNumericListRow($row);
            $leadId = $isListRow
                ? (int)($row[0] ?? 0)
                : (int)($row['lead_id'] ?? ($row['leads_id'] ?? ($row['id'] ?? 0)));
            if ($leadId > 0) {
                $needIds[] = $leadId;
            }
        }
        $ownerMap = self::loadClientOwnerMap($needIds);
        $out = [];
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                $out[$key] = $row;
                continue;
            }
            $isListRow = self::isNumericListRow($row);
            $leadId = $isListRow
                ? (int)($row[0] ?? 0)
                : (int)($row['lead_id'] ?? ($row['leads_id'] ?? ($row['id'] ?? 0)));
            $judgeRow = $isListRow ? ['id' => $leadId] : $row;
            if ($leadId > 0 && isset($ownerMap[$leadId])) {
                $judgeRow['pr_user_id'] = $ownerMap[$leadId]['pr_user_id'];
                $judgeRow['status'] = $ownerMap[$leadId]['status'];
                if (!$isListRow) {
                    if (!isset($row['pr_user_id'])) {
                        $row['pr_user_id'] = $ownerMap[$leadId]['pr_user_id'];
                    }
                    if (!isset($row['status'])) {
                        $row['status'] = $ownerMap[$leadId]['status'];
                    }
                }
            }
            if (!self::canViewFullClientPhone($judgeRow)) {
                if ($isListRow) {
                    if (array_key_exists(1, $row)) {
                        $nameScope = self::buildRowNameScopeKey('inquiry_export', $row, '1', $leadId);
                        $row[1] = self::maskCustomerNameScoped($row[1], $nameScope);
                    }
                    if (array_key_exists(2, $row)) {
                        $row[2] = self::maskPhoneListValue($row[2]);
                    }
                } else {
                    if (array_key_exists('kh_name', $row)) {
                        $nameScope = self::buildRowNameScopeKey('inquiry_export', $row, 'kh_name', $leadId);
                        $row['kh_name'] = self::maskCustomerNameScoped($row['kh_name'], $nameScope);
                    }
                    if (array_key_exists('contact_text', $row)) {
                        $row['contact_text'] = self::maskPhoneListValue($row['contact_text']);
                    }
                }
            }
            $out[$key] = $row;
        }
        return $out;
    }

    public static function maskConflictResultList($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $ids = [];
        foreach ($rows as $row) {
            if (is_array($row) && !empty($row['id'])) {
                $ids[] = (int)$row['id'];
            }
        }
        $ownerMap = self::loadClientOwnerMap($ids);
        $out = [];
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                $out[$key] = $row;
                continue;
            }
            $copy = $row;
            $leadId = (int)($copy['id'] ?? 0);
            $judgeRow = ['pr_user_id' => 0, 'status' => ''];
            if ($leadId > 0 && isset($ownerMap[$leadId])) {
                $judgeRow['pr_user_id'] = $ownerMap[$leadId]['pr_user_id'];
                $judgeRow['status'] = $ownerMap[$leadId]['status'];
                $copy['pr_user_id'] = $ownerMap[$leadId]['pr_user_id'];
                $copy['status'] = $ownerMap[$leadId]['status'];
            }
            if (!self::canViewFullClientPhone($judgeRow)) {
                foreach (['phone', 'main_phone', 'assist_phone', 'aux_phone', 'matched_contact'] as $field) {
                    if (!array_key_exists($field, $copy)) {
                        continue;
                    }
                    if ($field === 'matched_contact' && is_array($copy[$field])) {
                        if (isset($copy[$field]['value']) && in_array((int)($copy[$field]['type'] ?? 0), [1, 3], true)) {
                            $copy[$field]['value'] = self::maskPhoneListValue($copy[$field]['value']);
                        }
                    } else {
                        $copy[$field] = self::maskPhoneListValue($copy[$field]);
                    }
                }
                if (array_key_exists('repeat_info', $copy)) {
                    $copy['repeat_info'] = self::maskStructuredText($copy['repeat_info']);
                }
                if (array_key_exists('kh_name', $copy)) {
                    $nameScope = self::buildRowNameScopeKey('conflict', $copy, 'kh_name', $leadId);
                    $copy['kh_name'] = self::maskCustomerNameScoped($copy['kh_name'], $nameScope);
                }
            }
            unset($copy['vdigits'], $copy['contact_value']);
            $out[$key] = $copy;
        }
        return $out;
    }

    public static function maskFollowClientPayload(array $client)
    {
        $payload = $client;
        $leadId = (int)($payload['id'] ?? ($payload['leads_id'] ?? 0));
        if ($leadId > 0 && (!isset($payload['pr_user_id']) || !isset($payload['status']))) {
            $map = self::loadClientOwnerMap([$leadId]);
            if (isset($map[$leadId])) {
                if (!isset($payload['pr_user_id'])) {
                    $payload['pr_user_id'] = $map[$leadId]['pr_user_id'];
                }
                if (!isset($payload['status'])) {
                    $payload['status'] = $map[$leadId]['status'];
                }
            }
        }
        return self::maskClientRow($payload);
    }

    public static function maskDetailViewData(array $viewData, array $clientRow)
    {
        $out = $viewData;
        $canView = self::canViewFullClientPhone($clientRow);
        $out['can_view_full_phone'] = $canView ? 1 : 0;
        $out['can_edit_phone'] = $canView ? 1 : 0;
        if ($canView) {
            return $out;
        }
        if (isset($out['mainPhoneList']) && is_array($out['mainPhoneList'])) {
            foreach ($out['mainPhoneList'] as $idx => $item) {
                if (is_array($item) && array_key_exists('phone', $item)) {
                    $out['mainPhoneList'][$idx]['phone'] = self::maskPhone($item['phone']);
                }
            }
        }
        if (array_key_exists('auxPhone', $out)) {
            $out['auxPhone'] = self::maskPhone($out['auxPhone']);
        }
        return $out;
    }

    public static function maskNotificationRows($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $orderIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            $oid = (int)($row['order_id'] ?? 0);
            if ($oid > 0) {
                $orderIds[] = $oid;
            }
        }
        $ownerMap = self::loadOrderOwnerMap($orderIds);
        $out = [];
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                $out[$key] = $row;
                continue;
            }
            $copy = $row;
            $oid = (int)($copy['order_id'] ?? 0);
            $orderRow = ['pr_user_id' => 0];
            if ($oid > 0 && isset($ownerMap[$oid])) {
                $orderRow['pr_user_id'] = $ownerMap[$oid];
            }
            if (!self::canViewFullOrderPhone($orderRow)) {
                if (array_key_exists('contact', $copy)) {
                    $copy['contact'] = self::maskPhoneListValue($copy['contact']);
                }
                if (array_key_exists('message', $copy)) {
                    $copy['message'] = self::maskStructuredText($copy['message']);
                }
            }
            $out[$key] = $copy;
        }
        return $out;
    }

    public static function maskShippingHeader(array $header, $orderRow)
    {
        $out = $header;
        $orderRowArr = is_array($orderRow) ? $orderRow : [];
        if (self::canViewFullShippingPhone($orderRowArr)) {
            return $out;
        }
        foreach (['customer_phone', 'receiver_phone', 'default_receiver_phone', 'contact', 'cphone'] as $field) {
            if (array_key_exists($field, $out)) {
                $out[$field] = self::maskPhoneListValue($out[$field]);
            }
        }
        $scopePrefix = array_key_exists('apply_no', $out) ? 'ship_apply' : 'ship_header';
        $scopeId = (int)($out['id'] ?? ($orderRowArr['id'] ?? ($out['order_id'] ?? 0)));
        foreach (['customer_name', 'cname'] as $nameField) {
            if (array_key_exists($nameField, $out)) {
                $scopeKey = self::buildRowNameScopeKey($scopePrefix, $out, $nameField, $scopeId);
                $out[$nameField] = self::maskCustomerNameScoped($out[$nameField], $scopeKey);
            }
        }
        if (array_key_exists('header_json', $out) && is_string($out['header_json']) && trim($out['header_json']) !== '') {
            $decoded = json_decode($out['header_json'], true);
            if (json_last_error() === JSON_ERROR_NONE && is_array($decoded)) {
                $maskedDecoded = self::maskShippingHeader($decoded, $orderRowArr);
                $encoded = json_encode($maskedDecoded, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
                if (is_string($encoded)) {
                    $out['header_json'] = $encoded;
                }
            }
        }
        return $out;
    }

    /**
     * 批量脱敏发货申请列表（按关联订单 order_id 批量加载订单负责人，零 N+1）。
     *
     * @param mixed $rows
     * @return mixed
     */
    public static function maskShippingApplyList($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $orderIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            $oid = (int)($row['_mask_order_id'] ?? ($row['order_id'] ?? 0));
            if ($oid > 0) {
                $orderIds[] = $oid;
            }
        }
        $ownerMap = self::loadOrderOwnerMap($orderIds);
        $out = [];
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                $out[$key] = $row;
                continue;
            }
            $copy = $row;
            $oid = (int)($copy['_mask_order_id'] ?? ($copy['order_id'] ?? 0));
            $hasTempKey = array_key_exists('_mask_order_id', $copy);
            if ($hasTempKey) {
                unset($copy['_mask_order_id']);
            }
            $orderRow = [
                'id' => $oid,
                'pr_user_id' => ($oid > 0 && isset($ownerMap[$oid])) ? (int)$ownerMap[$oid] : 0,
            ];
            if (!self::canViewFullShippingPhone($orderRow)) {
                $applyId = (int)($copy['id'] ?? 0);
                foreach (['customer_name', 'cname'] as $nameField) {
                    if (array_key_exists($nameField, $copy)) {
                        $scopeKey = self::buildRowNameScopeKey('ship_apply_list', $copy, $nameField, $applyId);
                        $copy[$nameField] = self::maskCustomerNameScoped($copy[$nameField], $scopeKey);
                    }
                }
            }
            $out[$key] = $copy;
        }
        return $out;
    }

    public static function maskOperationLogRows($rows)
    {
        if (!is_array($rows)) {
            return $rows;
        }
        $leadIds = [];
        foreach ($rows as $row) {
            if (is_array($row) && !empty($row['leads_id'])) {
                $leadIds[] = (int)$row['leads_id'];
            }
        }
        $ownerMap = self::loadClientOwnerMap($leadIds);
        $out = [];
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                $out[$key] = $row;
                continue;
            }
            $copy = $row;
            $leadId = (int)($copy['leads_id'] ?? 0);
            $clientRow = ['pr_user_id' => 0, 'status' => ''];
            if ($leadId > 0 && isset($ownerMap[$leadId])) {
                $clientRow = $ownerMap[$leadId];
            }
            if (!self::canViewFullClientPhone($clientRow)) {
                if (array_key_exists('main_phone', $copy)) {
                    $copy['main_phone'] = self::maskPhoneListValue($copy['main_phone']);
                }
                if (array_key_exists('description', $copy)) {
                    $copy['description'] = self::maskStructuredText($copy['description']);
                }
            } elseif ($leadId <= 0 && !self::hasFullPhonePrivilege()) {
                if (array_key_exists('main_phone', $copy)) {
                    $copy['main_phone'] = self::maskPhoneListValue($copy['main_phone']);
                }
                if (array_key_exists('description', $copy)) {
                    $copy['description'] = self::maskStructuredText($copy['description']);
                }
            }
            $out[$key] = $copy;
        }
        return $out;
    }

    public static function protectSubmittedPhone($submitted, $original, $canEdit)
    {
        $original = $original === null ? '' : (string)$original;
        if ($canEdit) {
            $submittedText = $submitted === null ? '' : (string)$submitted;
            if (self::containsMaskedPhone($submittedText)) {
                return $original;
            }
            return $submittedText;
        }
        return $original;
    }

    public static function rejectMaskedPersistValue($value)
    {
        return self::containsMaskedPhone($value);
    }

    public static function bindConflictTaskOwner($redis, $taskId, $adminId)
    {
        $taskId = trim((string)$taskId);
        $adminId = (int)$adminId;
        if ($taskId === '' || $adminId <= 0 || !is_object($redis)) {
            return false;
        }
        $key = self::CONFLICT_OWNER_KEY_PREFIX . $taskId;
        try {
            if (method_exists($redis, 'set')) {
                return (bool)$redis->set($key, (string)$adminId, ['nx', 'ex' => self::CONFLICT_OWNER_TTL]);
            }
            if (method_exists($redis, 'setex')) {
                return (bool)$redis->setex($key, self::CONFLICT_OWNER_TTL, (string)$adminId);
            }
        } catch (\Throwable $e) {
            return false;
        }
        return false;
    }

    public static function assertConflictTaskOwner($redis, $taskId)
    {
        $identity = self::currentIdentity();
        if (empty($identity['valid'])) {
            return false;
        }
        $taskId = trim((string)$taskId);
        if ($taskId === '' || !is_object($redis)) {
            return false;
        }
        $owner = $redis->get(self::CONFLICT_OWNER_KEY_PREFIX . $taskId);
        if ($owner === false || $owner === null || $owner === '') {
            return false;
        }
        return (int)$owner === (int)$identity['admin_id'];
    }

    public static function maskDuplicatePhoneMessage($phone, $ownerName, $clientRow = null)
    {
        $displayPhone = (string)$phone;
        $canView = false;
        if (is_array($clientRow)) {
            $canView = self::canViewFullClientPhone($clientRow);
        } else {
            $canView = self::hasFullPhonePrivilege();
        }
        if (!$canView) {
            $displayPhone = (string)self::maskPhone($displayPhone);
        }
        return $displayPhone . '客户信息已存在，当前所属人' . (string)$ownerName;
    }

    public static function maskDuplicatePhoneOnlyMessage($phone, $clientRow = null)
    {
        $displayPhone = (string)$phone;
        $canView = is_array($clientRow) ? self::canViewFullClientPhone($clientRow) : self::hasFullPhonePrivilege();
        if (!$canView) {
            $displayPhone = (string)self::maskPhone($displayPhone);
        }
        return '电话号码 ' . $displayPhone . ' 已存在于其他客户信息中，请更换号码';
    }

    public static function resolveClientRowByContactValue($contactValue)
    {
        $contactValue = trim((string)$contactValue);
        if ($contactValue === '') {
            return null;
        }
        $contact = Db::table('crm_contacts')
            ->where('is_delete', 0)
            ->where('contact_value', $contactValue)
            ->field('leads_id,contact_value')
            ->find();
        if (empty($contact['leads_id'])) {
            return null;
        }
        return Db::table('crm_leads')
            ->where('id', (int)$contact['leads_id'])
            ->field('id,pr_user,pr_user_id,status')
            ->find();
    }

    public static function loadOrderOwnerRow($orderId)
    {
        $orderId = (int)$orderId;
        if ($orderId <= 0) {
            return null;
        }
        return Db::name('crm_client_order')
            ->where('id', $orderId)
            ->field('id,pr_user_id,pr_user,at_user_id,at_user,joint_person,team_name,contact,cphone,check_status,is_deleted')
            ->find();
    }

    private static function normalizeIdentity(array $identity)
    {
        $adminId = (int)($identity['admin_id'] ?? 0);
        $username = trim((string)($identity['username'] ?? ''));
        $isOpen = (int)($identity['is_open'] ?? 0);
        $valid = !empty($identity['valid']) && $adminId > 0 && $isOpen === 1 && $username !== '';
        return [
            'valid' => $valid,
            'admin_id' => $valid ? $adminId : 0,
            'username' => $valid ? $username : '',
            'is_open' => $valid ? 1 : 0,
        ];
    }

    private static function isAlreadyMaskedStandard($text)
    {
        return (bool)preg_match('/^\d{3}\*{4}\d{4}$/', trim((string)$text));
    }

    private static function isAlreadyMaskedValue($text)
    {
        $trimmed = trim((string)$text);
        return self::isAlreadyMaskedStandard($trimmed) || $trimmed === self::SAFE_MASK;
    }

    private static function isNumericListRow(array $row)
    {
        if ($row === []) {
            return false;
        }
        return array_keys($row) === range(0, count($row) - 1);
    }

    private static function looksLikePhoneToken($text, $allowAny11Digits = false)
    {
        $trimmed = trim((string)$text);
        if ($trimmed === '' || !preg_match('/^[\d\+\-\s\(\)]+$/', $trimmed)) {
            return false;
        }
        if ($allowAny11Digits && preg_match('/\A[0-9]{11}\z/', $trimmed)) {
            return true;
        }
        $digits = preg_replace('/\D+/', '', $trimmed);
        if ($digits === null) {
            return false;
        }
        if (strlen($digits) === 13 && strpos($digits, '86') === 0) {
            $digits = substr($digits, 2);
        }
        return (bool)preg_match('/^1\d{10}$/', $digits);
    }

    private static function maskPurePhoneSegment($core)
    {
        $core = (string)$core;
        if ($core === '') {
            return '';
        }
        if (self::isAlreadyMaskedValue($core)) {
            return $core;
        }
        if (self::looksLikePhoneToken($core, true)) {
            return (string)self::maskPhone($core);
        }

        // 多号码或混合格式段：先保留已脱敏占位，再逐个替换 11 位手机（含 +86 / 空格 / 横杠）或任意 11 位纯数字
        $step1 = preg_replace_callback(
            '/\d{3}\*{4}\d{4}|\*{11}|(?<![\d\*])(?:\+?86[\s\-]?)?1\d{2}[\s\-]?\d{4}[\s\-]?\d{4}(?![\d\*])|(?<!\+86 )(?<!\+86-)(?<![\d\*])[0-9]{11}(?![\d\*])/',
            function ($m) {
                if (self::isAlreadyMaskedValue($m[0])) {
                    return $m[0];
                }
                return (string)self::maskPhone($m[0]);
            },
            $core
        );
        if (!is_string($step1)) {
            return self::SAFE_MASK;
        }

        // 其余未脱敏残余数字段（例如 037112345678 / 0371-12345678 / 400-123-4567 / 短异常号码）统一安全掩码
        $segments = preg_split('/(\d{3}\*{4}\d{4}|\*{11})/', $step1, -1, PREG_SPLIT_DELIM_CAPTURE);
        if (!is_array($segments)) {
            return self::SAFE_MASK;
        }
        $out = '';
        foreach ($segments as $seg) {
            if ($seg === '') {
                continue;
            }
            if (self::isAlreadyMaskedValue($seg)) {
                $out .= $seg;
                continue;
            }
            if (preg_match('/\d/', $seg)) {
                // 保留紧贴已脱敏号码的空白/分隔符，仅把含数字部分替换为安全掩码
                if (preg_match('/^([\s\-]*)(.*?)([\s\-]*)$/', $seg, $sm)) {
                    $out .= $sm[1] . self::SAFE_MASK . $sm[3];
                } else {
                    $out .= self::SAFE_MASK;
                }
            } else {
                $out .= $seg;
            }
        }
        return $out;
    }

    private static function containsMaskedToken($text)
    {
        return (bool)preg_match('/\d{3}\*{4}\d{4}|\*{11}/', (string)$text);
    }

    private static function replaceStructuredPhoneTokens($text)
    {
        $masked = self::replacePhoneTokens($text);
        $masked = preg_replace_callback(
            '/\d{3}\*{4}\d{4}|\*{11}|(?<!\+86 )(?<!\+86-)(?<![\d\*])[0-9]{11}(?![\d\*])/',
            function ($m) {
                if (self::isAlreadyMaskedValue($m[0])) {
                    return $m[0];
                }
                return (string)self::maskPhone($m[0]);
            },
            $masked
        );
        if (!is_string($masked)) {
            return self::SAFE_MASK;
        }
        return $masked;
    }

    private static function hasUnmaskedLongDigits($text)
    {
        $stripped = preg_replace('/\d{3}\*{4}\d{4}|\*{11}/', '', (string)$text);
        if (!is_string($stripped)) {
            return true;
        }
        return (bool)preg_match('/\d{7,}/', $stripped);
    }

    private static function maskStructuredArray(array $data)
    {
        $phoneKeys = [
            'main_phone', 'aux_phone', 'assist_phone', 'phone', 'phone2', 'contact',
            'contact_value', 'client_phone', 'customer_phone', 'receiver_phone',
            'default_receiver_phone', 'cphone', 'mobile', 'tel',
            '主电话', '辅助电话', '电话', '手机号', '联系电话', '客户电话', '收货电话',
        ];
        $customerNameKeys = [
            'kh_name', 'cname', 'client_name', 'customer_name', 'custname', '客户名称',
        ];
        $out = [];
        foreach ($data as $key => $val) {
            $keyStr = is_string($key) ? trim($key) : '';
            $keyLower = strtolower($keyStr);
            $isPhoneKey = ($keyStr !== '') && (in_array($keyLower, $phoneKeys, true) || in_array($keyStr, $phoneKeys, true));
            if ($isPhoneKey) {
                $out[$key] = self::maskPhoneListValue($val);
                continue;
            }
            $isCustomerNameKey = ($keyStr !== '') && (in_array($keyLower, $customerNameKeys, true) || in_array($keyStr, $customerNameKeys, true));
            if ($isCustomerNameKey && (is_string($val) || is_numeric($val))) {
                $out[$key] = self::maskCustomerName($val);
                continue;
            }
            if ($keyStr === '联系方式' && is_array($val)) {
                $out[$key] = self::maskStructuredArray($val);
                continue;
            }
            if (is_array($val)) {
                $out[$key] = self::maskStructuredArray($val);
            } elseif (is_string($val)) {
                $out[$key] = self::replacePhoneTokens($val);
            } else {
                $out[$key] = $val;
            }
        }
        return $out;
    }

    private static function replacePhoneTokens($text)
    {
        $text = (string)$text;
        // 1) 匹配标准 11 位手机号（含 +86 / 空格 / 横杠分隔），跳过已脱敏占位
        $masked = preg_replace_callback(
            '/\d{3}\*{4}\d{4}|\*{11}|(?<![\d\*])(?:\+?86[\s\-]?)?1\d{2}[\s\-]?\d{4}[\s\-]?\d{4}(?![\d\*])/',
            function ($m) {
                if (self::isAlreadyMaskedValue($m[0])) {
                    return $m[0];
                }
                return (string)self::maskPhone($m[0]);
            },
            $text
        );
        if (!is_string($masked)) {
            return self::SAFE_MASK;
        }
        // 2) 匹配明确带区号分隔符的固话（如 0371-12345678 / 010 12345678），不误伤订单号、日期、金额
        $masked = preg_replace_callback(
            '/(?<![\d\*])0\d{2,3}[\-\s]\d{7,8}(?![\d\*])/',
            function () {
                return self::SAFE_MASK;
            },
            $masked
        );
        if (!is_string($masked)) {
            return self::SAFE_MASK;
        }
        if (preg_match('/(?<![\d\*])1\d{10}(?![\d\*])/', $masked)) {
            return self::SAFE_MASK;
        }
        return $masked;
    }

    private static function maskClientPhoneFields(array $row)
    {
        $fields = [
            'main_phone', 'aux_phone', 'assist_phone', 'phone', 'phone2', 'contact',
            'contact_value', 'client_phone', 'display_phone', 'main_phone_display',
            'aux_phone_display', 'phone_summary', 'contact_text',
        ];
        foreach ($fields as $field) {
            if (array_key_exists($field, $row)) {
                $row[$field] = self::maskPhoneListValue($row[$field]);
            }
        }
        foreach (['main_phone_position_titles', 'aux_phone_position_titles'] as $field) {
            if (array_key_exists($field, $row)) {
                $row[$field] = self::maskPhoneListValue($row[$field]);
            }
        }
        if (isset($row['mainPhoneList']) && is_array($row['mainPhoneList'])) {
            foreach ($row['mainPhoneList'] as $idx => $item) {
                if (is_array($item) && array_key_exists('phone', $item)) {
                    $row['mainPhoneList'][$idx]['phone'] = self::maskPhone($item['phone']);
                }
            }
        }
        if (array_key_exists('auxPhone', $row)) {
            $row['auxPhone'] = self::maskPhone($row['auxPhone']);
        }
        if (array_key_exists('vdigits', $row)) {
            unset($row['vdigits']);
        }
        if (array_key_exists('whatsapp', $row) && self::looksLikePhoneToken($row['whatsapp'])) {
            $row['whatsapp'] = self::maskPhone($row['whatsapp']);
        }
        $clientId = self::resolveClientIdFromRow($row, 'id');
        foreach (['kh_name', 'kh_name_display', 'client_name', 'xs_name'] as $nameField) {
            if (array_key_exists($nameField, $row)) {
                $scopeKey = self::buildRowNameScopeKey('client', $row, $nameField, $clientId);
                $row[$nameField] = self::maskCustomerNameScoped($row[$nameField], $scopeKey);
            }
        }
        return $row;
    }

    /**
     * 作用域内幂等脱敏客户名称：
     * 仅跳过“同一作用域此前已由本服务脱敏生成的精确结果”，绝不因原始字符串含 '*' 而跳过。
     *
     * @param mixed  $value
     * @param string $scopeKey
     * @return mixed
     */
    private static function maskCustomerNameScoped($value, string $scopeKey)
    {
        if ($value === null) {
            return null;
        }
        $text = (string)$value;
        if ($text === '') {
            return '';
        }
        if (isset(self::$maskedNameRegistry[$scopeKey]) && self::$maskedNameRegistry[$scopeKey] === $text) {
            return $text;
        }
        $masked = self::maskCustomerName($text);
        if (is_string($masked) && $masked !== $text) {
            if (count(self::$maskedNameRegistry) >= self::MAX_MASKED_REGISTRY_SIZE) {
                self::$maskedNameRegistry = [];
            }
            self::$maskedNameRegistry[$scopeKey] = $masked;
        }
        return $masked;
    }

    /**
     * 生成行级客户名称作用域键（优先实体主键；无主键时基于非名称字段生成确定性指纹）。
     *
     * @param string $scope
     * @param array  $row
     * @param string $field
     * @param int    $entityId
     * @return string
     */
    private static function buildRowNameScopeKey(string $scope, array $row, string $field, int $entityId = 0): string
    {
        if ($entityId > 0) {
            return $scope . ':' . $entityId . ':' . $field;
        }
        $nameFields = ['kh_name', 'kh_name_display', 'client_name', 'xs_name', 'cname', 'customer_name', 'custname'];
        $sig = [];
        foreach ($row as $k => $v) {
            if (in_array((string)$k, $nameFields, true) || $k === 1) {
                continue;
            }
            if (is_scalar($v) || $v === null) {
                $sig[(string)$k] = $v;
            }
        }
        ksort($sig);
        return $scope . ':0:' . $field . ':' . md5(json_encode($sig, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES));
    }

    private static function rememberMaskedStructuredText(string $raw, string $masked): void
    {
        if ($masked === $raw) {
            return;
        }
        if (count(self::$maskedStructuredTextRegistry) >= self::MAX_MASKED_REGISTRY_SIZE) {
            self::$maskedStructuredTextRegistry = [];
        }
        self::$maskedStructuredTextRegistry[hash('sha256', $masked)] = true;
    }

    private static function fillClientOwnerFields(array $rows, $idField)
    {
        $needIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            $id = self::resolveClientIdFromRow($row, $idField);
            if ($id > 0 && (!array_key_exists('pr_user_id', $row) || !array_key_exists('status', $row))) {
                $needIds[] = $id;
            }
        }
        if (empty($needIds)) {
            return $rows;
        }
        $map = self::loadClientOwnerMap($needIds);
        foreach ($rows as $key => $row) {
            if (!is_array($row)) {
                continue;
            }
            $id = self::resolveClientIdFromRow($row, $idField);
            if ($id > 0 && isset($map[$id])) {
                if (!array_key_exists('pr_user_id', $row)) {
                    $rows[$key]['pr_user_id'] = $map[$id]['pr_user_id'];
                }
                if (!array_key_exists('status', $row)) {
                    $rows[$key]['status'] = $map[$id]['status'];
                }
            }
        }
        return $rows;
    }

    private static function fillOrderOwnerFields(array $rows, $idField)
    {
        $needIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            if (!array_key_exists('pr_user_id', $row)) {
                $id = (int)($row[$idField] ?? 0);
                if ($id > 0) {
                    $needIds[] = $id;
                }
            }
        }
        if (empty($needIds)) {
            return $rows;
        }
        $map = self::loadOrderOwnerMap($needIds);
        foreach ($rows as $key => $row) {
            if (!is_array($row) || array_key_exists('pr_user_id', $row)) {
                continue;
            }
            $id = (int)($row[$idField] ?? 0);
            if ($id > 0 && isset($map[$id])) {
                $rows[$key]['pr_user_id'] = $map[$id];
            }
        }
        return $rows;
    }

    private static function fillHistoryOrderOwnerFields(array $rows, $idField)
    {
        $needIds = [];
        foreach ($rows as $row) {
            if (!is_array($row)) {
                continue;
            }
            if (!array_key_exists('pr_user_id', $row)) {
                $id = (int)($row[$idField] ?? 0);
                if ($id > 0) {
                    $needIds[] = $id;
                }
            }
        }
        if (empty($needIds)) {
            return $rows;
        }
        $map = [];
        $list = Db::name('crm_client_history_order')
            ->whereIn('id', array_values(array_unique($needIds)))
            ->field('id,pr_user_id')
            ->select();
        foreach ((array)$list as $item) {
            $map[(int)$item['id']] = (int)($item['pr_user_id'] ?? 0);
        }
        foreach ($rows as $key => $row) {
            if (!is_array($row) || array_key_exists('pr_user_id', $row)) {
                continue;
            }
            $id = (int)($row[$idField] ?? 0);
            if ($id > 0 && isset($map[$id])) {
                $rows[$key]['pr_user_id'] = $map[$id];
            }
        }
        return $rows;
    }

    private static function resolveClientIdFromRow(array $row, $idField)
    {
        if (!empty($row['leads_id'])) {
            return (int)$row['leads_id'];
        }
        if (!empty($row['client_id'])) {
            return (int)$row['client_id'];
        }
        if (!empty($row['lead_id'])) {
            return (int)$row['lead_id'];
        }
        return (int)($row[$idField] ?? 0);
    }

    private static function loadClientOwnerMap(array $ids)
    {
        $ids = array_values(array_unique(array_filter(array_map('intval', $ids))));
        if (empty($ids)) {
            return [];
        }
        $map = [];
        $list = Db::table('crm_leads')
            ->whereIn('id', $ids)
            ->field('id,pr_user_id,status')
            ->select();
        foreach ((array)$list as $item) {
            $map[(int)$item['id']] = [
                'pr_user_id' => (int)($item['pr_user_id'] ?? 0),
                'status' => (string)($item['status'] ?? ''),
            ];
        }
        return $map;
    }

    private static function loadOrderOwnerMap(array $ids)
    {
        $ids = array_values(array_unique(array_filter(array_map('intval', $ids))));
        if (empty($ids)) {
            return [];
        }
        $map = [];
        $list = Db::name('crm_client_order')
            ->whereIn('id', $ids)
            ->field('id,pr_user_id')
            ->select();
        foreach ((array)$list as $item) {
            $map[(int)$item['id']] = (int)($item['pr_user_id'] ?? 0);
        }
        return $map;
    }
}
